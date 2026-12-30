import { EmbeddedClient, clientGroup } from '../client.js'
import { listen, type ServerOptions } from '../network/listener.js'
import { sessionCache } from '../write/sessions.js'
import { Topology } from './topology.js'
import { AccountDirectory } from '../security/user-store.js'
import { check } from '../values.js'

export interface ReplicaSetOptions extends Omit<
  ServerOptions,
  'db' | 'path' | 'transactions' | 'retryWrites' | 'port'
> {
  elections?: boolean
  setName?: string
  members?: number
  ports?: readonly number[]
}
export interface ReplicaSetMember {
  readonly id: number
  readonly host: string
  readonly port: number
  readonly uri: string
  readonly secondary: boolean
  readonly paused: boolean
  readonly online: boolean
  stop(): Promise<void>
  restart(): Promise<void>
  pauseReplication(): void
  resumeReplication(): void
}

export async function startReplicaSet(options: ReplicaSetOptions = {}) {
  const {
    setName = 'rs0',
    elections = true,
    ports,
    members = ports?.length ?? 3,
    database = 'test',
    host,
    tls,
    compressors,
    requireApiVersion,
    auth,
    clientPath,
    client,
    logicalSessionRefreshMillis,
    incremental,
    ...limits
  } = options
  validateReplica(setName, members, ports, elections)
  check(
    !client ||
      (clientPath === undefined && incremental === undefined && !Object.keys(limits).length),
    'Configure storage and engine options on the supplied client',
  )
  check(
    !('db' in limits || 'path' in limits || 'port' in limits),
    'Use a client or clientPath and a ports array',
  )
  const topology = new Topology(setName, elections)
  const users =
    auth === undefined
      ? undefined
      : await AccountDirectory.open(auth, tls?.ca !== undefined, clientPath)
  const primary =
    client ?? (await EmbeddedClient.open({ ...limits, path: clientPath, incremental }))
  const engines = [primary]
  const listeners: Awaited<ReturnType<typeof listen>>[] = []
  const links = new Map<number, () => void>()
  const nodes: ReplicaSetMember[] = []
  let closing: Promise<void> | undefined
  let intervalMS = 0
  let source = 0
  const group = (id: number) => engines[id][clientGroup]
  function current() {
    check(topology.primary && !topology.closed, 'No writable primary', 10107)
    return topology.primary.id
  }
  function detach(id: number) {
    links.get(id)?.()
    links.delete(id)
  }
  function attach(id: number) {
    detach(id)
    if (id === source) return
    const receive = group(id).receiver((name) => group(current()).db(name))
    links.set(
      id,
      group(source).subscribe((states, history, initial) => {
        receive(states, history, initial)
        topology.notify()
      }),
    )
  }
  topology.attach = (m) => attach(m.id)
  topology.detach = (m) => detach(m.id)
  topology.fence = async () => {
    intervalMS = await group(source).demote()
  }
  function handoff(id: number) {
    for (const member of links.keys()) detach(member)
    const storage = group(source).detachStorage()
    group(id).promote(storage, intervalMS)
    source = id
  }
  topology.promote = (m) => {
    handoff(m.id)
    for (const node of topology.members)
      if (node.online && !node.paused && node.id !== source) attach(node.id)
  }
  function close() {
    return (closing ??= (async () => {
      topology.close()
      await topology.pending
      try {
        await Promise.all(listeners.map((s) => s.close()))
      } finally {
        if (client && topology.members.length && topology.primary?.id !== 0) {
          if (topology.primary) await topology.fence!()
          if (source !== 0) attach(0)
          handoff(0)
        }
        for (const stop of links.values()) stop()
        await Promise.all(engines.filter((e) => e !== client).map((e) => e.close()))
      }
    })())
  }
  try {
    if (users)
      users.onRevoke = (uids) =>
        Promise.all(
          listeners.map(({ db }) =>
            db[sessionCache].kill((key) => uids.has(key.slice(key.indexOf(':') + 1))),
          ),
        )
    for (let id = 0; id < members; id++) {
      const engine = id ? new EmbeddedClient({ ...limits, ttlMonitorIntervalMS: 0 }) : primary
      if (id) engines.push(engine)
      if (id) attach(id)
      const listener = await listen(
        {
          host,
          port: ports?.[id],
          tls,
          compressors,
          requireApiVersion,
          database,
          client: engine,
          transactions: true,
          logicalSessionRefreshMillis,
        },
        undefined,
        { topology, users },
      )
      listeners.push(listener)
      const member = topology.members[id]
      nodes.push(
        Object.freeze({
          id,
          host: topology.members[id].address(),
          port: listener.port,
          uri: listener.uri,
          get secondary() {
            return member.secondary
          },
          get paused() {
            return member.paused
          },
          get online() {
            return member.online
          },
          stop: () => topology.stop(member),
          restart: () => topology.restart(member),
          pauseReplication: () => topology.pause(member),
          resumeReplication: () => topology.resume(member),
        }),
      )
    }
    const uri =
      'mongodb://' +
      nodes.map((n) => n.host).join(',') +
      '/' +
      database +
      '?replicaSet=' +
      setName +
      (tls ? '&tls=true' : '')
    return {
      uri,
      setName,
      get primary() {
        return topology.primary ? nodes[topology.primary.id] : undefined
      },
      get client() {
        return engines[current()]
      },
      get db() {
        return listeners[current()].db
      },
      members: Object.freeze(nodes),
      close,
    }
  } catch (error) {
    await close()
    throw error
  }
}

export function validateReplica(
  setName: string,
  members: number,
  ports: readonly number[] | undefined,
  elections: boolean,
  trustedPeers = false,
) {
  check(typeof setName === 'string' && /^[A-Za-z0-9_-]+$/.test(setName), 'Invalid replica set name')
  check(
    Number.isSafeInteger(members) && members >= 1 && members <= (trustedPeers ? 50 : 7),
    trustedPeers ? 'Expected one to fifty trusted peers' : 'Expected one to seven voting members',
  )
  check(
    !ports ||
      (Array.isArray(ports) &&
        ports.length === members &&
        ports.every((n) => Number.isInteger(n) && n >= 0 && n <= 65535)),
    'Expected one port per member',
  )
  check(typeof elections === 'boolean', 'Expected a boolean elections option')
}
