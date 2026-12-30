import { fork, type ChildProcess } from 'node:child_process'
import { join, resolve, sep } from 'node:path'
import { deserialize, ObjectId, Timestamp } from '../bson/bson.js'
import { fileStorage } from '../storage/file.js'
import type { Running } from '../operations.js'
import { CommitQueue } from '../storage/persistence.js'
import { Channel, type Address, type ToMember, type ToSupervisor } from './replica-channel.js'
import { openDirectory } from './replica-directory.js'
import { validateReplica, type ReplicaSetOptions } from './replica-set.js'
import { Member, Topology } from './topology.js'
import { AccountDirectory } from '../security/user-store.js'
import { check } from '../values.js'

export interface ProcessReplicaSetOptions extends Omit<ReplicaSetOptions, 'client' | 'clientPath'> {
  directory: string
}
export interface ProcessReplicaMember extends Address {
  readonly id: number
  readonly pid?: number
  readonly directory: string
  readonly online: boolean
  readonly secondary: boolean
  stop(): Promise<void>
  restart(): Promise<void>
}
interface Worker {
  child: ChildProcess
  channel: Channel<ToMember, ToSupervisor>
  exited: Promise<void>
  active: boolean
  commands: Map<number, Running>
}

export async function startProcessReplicaSet(options: ProcessReplicaSetOptions) {
  const {
    directory,
    setName = 'rs0',
    ports,
    members = ports?.length ?? 3,
    elections = true,
    auth,
    incremental,
    ...settings
  } = options
  validateReplica(setName, members, ports, elections)
  check(typeof directory === 'string' && directory.length > 0, 'Expected a replica data directory')
  for (const key of [
    'client',
    'db',
    'path',
    'port',
    'clientPath',
    'storage',
    'indexedDB',
    'transactions',
    'retryWrites',
  ])
    check(
      (settings as Record<string, unknown>)[key] === undefined,
      'Configure process replicas with directory and ports',
    )
  const path = resolve(directory)
  const lease = await fileStorage(join(path, 'supervisor'))
  const release = await lease.acquireBackup!(undefined)
  const workers = new Map<Member, Worker>()
  const addresses: Address[] = []
  const commits = new CommitQueue()
  let closing: Promise<void> | undefined
  let topology: Topology | undefined
  async function terminate(worker: Worker, graceful = true) {
    worker.active = false
    if (graceful && worker.child.connected) {
      try {
        await worker.channel.call({ action: 'close' }, 5000)
        if (worker.child.connected) worker.child.disconnect()
      } catch {
        worker.child.kill('SIGKILL')
      }
    } else worker.child.kill('SIGKILL')
    await worker.exited
  }
  function close() {
    return (closing ??= (async () => {
      topology?.close()
      await topology?.pending
      await commits.pending
      try {
        await Promise.all([...workers.values()].map((w) => terminate(w)))
      } finally {
        await release()
      }
    })())
  }
  try {
    if (auth !== undefined)
      check(
        auth &&
          typeof auth === 'object' &&
          (auth.storePath === undefined ||
            (typeof auth.storePath === 'string' && auth.storePath.length)),
        'Expected an authentication configuration and a valid store path',
      )
    const accounts =
      auth === undefined ? undefined : resolve(auth?.storePath ?? join(path, 'accounts.bson'))
    if (accounts) {
      check(
        accounts !== join(path, 'replica.bson') &&
          accounts !== join(path, 'supervisor') &&
          !Array.from(
            { length: members },
            (_, i) =>
              accounts === join(path, 'member-' + i) ||
              accounts.startsWith(join(path, 'member-' + i) + sep),
          ).some(Boolean),
        'Use a separate account store path',
      )
      await AccountDirectory.open({ ...auth, storePath: accounts }, settings.tls?.ca !== undefined)
    }
    const store = await openDirectory(path, setName, members, accounts, incremental)
    const set = (topology = new Topology(setName, elections, new ObjectId(store.id)))
    set.term = store.term
    let starting = true
    const active = () => set.members.filter((m) => workers.get(m)?.active)
    const owns = (m: Member, term: number) =>
      !set.closed && m === set.primary && m.online && term === set.term && workers.get(m)?.active
    async function send(m: Member, msg: ToMember) {
      const w = workers.get(m)
      if (!w?.active) return false
      try {
        await w.channel.call(msg, 30000)
        return true
      } catch {
        // A failed prepare, publication or role update takes this copy out
        // of service until it can rejoin from the committed generation.
        await terminate(w, false)
        return false
      }
    }
    async function propose(m: Member, msg: Extract<ToSupervisor, { action: 'propose' }>) {
      check(owns(m, msg.term), 'not primary', 10107)
      return commits.run(async () => {
        check(owns(m, msg.term), 'not primary', 10107)
        const time = new Timestamp(msg.time)
        check(time.compare(store.time) > 0, 'Stale replica proposal', 112)
        // Keep the preceding slot intact until any outstanding metadata
        // directory flush has completed.
        await store.sync()
        const generation = store.generation + 1
        const voters = active()
        const votes = await Promise.all(
          voters.map((n) =>
            send(n, { action: 'stage', generation, change: n === m ? undefined : msg.change }),
          ),
        )
        const accepted = voters.filter((n, i) => votes[i] && workers.get(n)?.active)
        check(
          accepted.includes(m) && accepted.length >= set.majority,
          'Replica write lost its majority',
          10107,
        )
        const warning = await store.commit(
          msg.change.data,
          time,
          generation,
          msg.term,
          store.local.with(m.id, msg.local),
        )
        for (const n of accepted) n.remoteTime = time
        const applied = accepted.map((n) => n.id)
        await Promise.all(
          accepted.map((n) =>
            send(n, { action: 'publish', applied, time: time.toBigInt(), durable: !warning }),
          ),
        )
        set.notify()
        return warning
      })
    }
    async function handle(m: Member, w: Worker, msg: ToSupervisor) {
      check(workers.get(m) === w && !set.closed, 'Replica process is offline', 91)
      if (msg.action === 'fetch') return store.fetch(msg.id)
      check(w.active, 'Replica process is offline', 91)
      if (msg.action === 'sync') return store.sync()
      if (msg.action === 'propose') return propose(m, msg)
      if (msg.action === 'output') {
        const primary = set.primary
        check(primary && owns(primary, msg.term) && m !== primary, 'not primary', 10107)
        return workers.get(primary)!.channel.call<Uint8Array>(msg)
      }
      if (msg.action === 'interrupt') return w.commands.get(msg.id)?.interrupt?.()
      const cmd = deserialize(msg.body, { promoteLongs: false })
      const op: Running = { cmd, host: m.address(), id: msg.id, started: Date.now() }
      w.commands.set(op.id, op)
      try {
        return await set.command(m, cmd, op)
      } finally {
        w.commands.delete(op.id)
      }
    }
    async function spawn(m: Member) {
      const id = m.id
      const child = fork(new URL('./replica-process.js', import.meta.url), [], {
        serialization: 'advanced',
        execArgv: [],
        stdio: ['ignore', 'inherit', 'inherit', 'ipc'],
      })
      const channel: Channel<ToMember, ToSupervisor> = new Channel(
        (packet, done) => child.send(packet, done),
        async (msg) => handle(m, w, msg),
      )
      const exited = new Promise<void>((resolve) => {
        child.once('exit', () => resolve())
        child.once('error', () => {
          if (!child.pid) resolve()
        })
      })
      const w: Worker = { child, channel, exited, active: false, commands: new Map() }
      workers.set(m, w)
      child.on('message', channel.receive)
      child.once('disconnect', () => channel.close())
      void exited.then(() => {
        channel.close()
        for (const op of w.commands.values()) op.interrupt?.()
        w.active = false
        if (!starting && workers.get(m) === w && !set.closed && m.online)
          void set.stop(m).catch(() => {})
      })
      try {
        const address = await channel.call<Address>(
          {
            action: 'open',
            local: store.local[id],
            directory: store.path(id),
            name: setName,
            setId: store.id,
            id,
            count: members,
            elections,
            generation: store.generation,
            interval: store.interval,
            data: store.data,
            options: {
              ...settings,
              auth: accounts ? { storePath: accounts } : undefined,
              port: addresses[id]?.port ?? ports?.[id],
            },
          },
          30000,
        )
        check(child.connected, 'Replica process exited during startup', 91)
        addresses[id] = address
        m.remoteTime = store.time
        w.active = true
      } catch (e) {
        await terminate(w, false)
        throw e
      }
    }
    for (let i = 0; i < members; i++) {
      const m = new Member(set, { operationTime: store.time }, () => addresses[i].host)
      m.startListener = () => commits.run(() => spawn(m))
      m.stopListener = () => terminate(workers.get(m)!)
    }
    const boot = await Promise.allSettled(set.members.map(spawn))
    for (const outcome of boot) if (outcome.status === 'rejected') throw outcome.reason
    set.fence = async () => {
      await commits.pending
      await send(set.latest, { action: 'fence' })
    }
    set.afterElection = () =>
      commits.run(async () => {
        if (set.closed) return
        try {
          if (store.term !== set.term)
            check(
              !(await store.commit(store.data, store.time, store.generation, set.term)),
              'Replica election flush failed',
              64,
            )
        } catch (e) {
          // No process can assume a writable role without a durable term.
          void close()
          throw e
        }
        const view = set.view()
        await Promise.all(active().map((m) => send(m, { action: 'view', view })))
      })
    await set.afterElection()
    check(active().length === members, 'Replica process exited during startup', 91)
    starting = false
    const nodes = set.members.map((m): ProcessReplicaMember =>
      Object.freeze({
        ...addresses[m.id],
        id: m.id,
        directory: store.path(m.id),
        get pid() {
          const w = workers.get(m)
          return w?.active ? w.child.pid : undefined
        },
        get online() {
          return m.online && !!workers.get(m)?.active
        },
        get secondary() {
          return m.secondary
        },
        stop: () => set.stop(m),
        restart: () => set.restart(m),
      }),
    )
    const uri =
      'mongodb://' +
      nodes.map((n) => n.host).join(',') +
      '/' +
      (settings.database ?? 'test') +
      '?replicaSet=' +
      setName +
      (settings.tls ? '&tls=true' : '')
    return {
      uri,
      setName,
      members: Object.freeze(nodes),
      get primary() {
        const m = set.primary
        return m && nodes[m.id].online ? nodes[m.id] : undefined
      },
      close,
    }
  } catch (e) {
    await close()
    throw e
  }
}
