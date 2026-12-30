import { join } from 'node:path'
import { grants } from '../security/auth.js'
import { ObjectId, Timestamp, serialize, deserialize } from '../bson/bson.js'
import { EmbeddedClient, clientGroup } from '../client.js'
import { fileStorage, FileCommitError, filesystemUsage } from '../storage/file.js'
import { listen } from '../network/listener.js'
import { Channel, type ToMember, type ToSupervisor } from './replica-channel.js'
import { sessionCache } from '../write/sessions.js'
import { digest, memberStorage } from './replica-segments.js'
import { decode, encode } from '../storage/storage.js'
import { Member, Topology } from './topology.js'
import { interval } from '../catalog/ttl.js'
import { AccountDirectory } from '../security/user-store.js'
import { check, type Doc } from '../values.js'

async function open(input: Extract<ToMember, { action: 'open' }>) {
  const { id, count, setId, elections, name, directory, generation, options, data } = input
  const { database = 'test', host, port, auth, tls, logicalSessionRefreshMillis } = options
  const delay = interval(options.ttlMonitorIntervalMS)
  const replica = await memberStorage(directory, setId, generation, data, input.interval, (part) =>
    channel.call<Uint8Array>({ action: 'fetch', id: part }),
  )
  const topology = new Topology(name, elections, new ObjectId(setId))
  const client = new EmbeddedClient({
    changeHistory: options.changeHistory,
    snapshotHistory: options.snapshotHistory,
    pipelineLengthLimit: options.pipelineLengthLimit,
    maxBSONDepth: options.maxBSONDepth,
    aggregationLimits: options.aggregationLimits,
    allowDiskUseByDefault: options.allowDiskUseByDefault,
    ttlMonitorIntervalMS: 0,
  })
  const group = client[clientGroup]
  let copy = input.local
  let prior: import('../indexes/indexes.js').State | undefined
  const localStore = (slot: number) => fileStorage(join(directory, 'local-' + slot + '.bson'))
  await group.loadStore(
    {
      reserve: undefined,
      filesystemUsage: (scale) => filesystemUsage(directory, scale),
      close: () => undefined,
      async load() {
        const image = await replica.load()
        if (copy) {
          const bytes = await (await localStore(copy.slot)).load()
          check(bytes && digest(bytes) === copy.digest, 'Missing member-local snapshot', 14)
          prior = (await decode(bytes)).state
          image.states.set('local', prior)
        }
        return image
      },
      async save(states, history) {
        check(topology.primary === topology.local, 'not primary', 10107)
        const state = states.get('local')
        states.delete('local')
        let next = copy
        if (state && prior !== state && (prior || state.size)) {
          const slot = copy?.slot === 0 ? 1 : 0
          const file = await localStore(slot)
          const bytes = await encode(state, { id: history.id, position: 0, bytes: 0, entries: [] })
          await file.save(bytes, await file.load())
          next = { slot, digest: digest(bytes) }
        }
        const change = await replica.propose({ states, history })
        const warning = await channel.call<boolean>({
          action: 'propose',
          local: next,
          change,
          term: topology.term,
          time: history.operationTime!.toBigInt(),
        })
        copy = next
        prior = state
        if (warning) return new FileCommitError(undefined, () => channel.call({ action: 'sync' }))
      },
    },
    true,
  )
  await group.demote()
  const root = client.db(database)
  for (let i = 0; i < count; i++) new Member(topology, root, () => '')
  const local = (topology.local = topology.members[id])
  topology.follow({ ...topology.view(), leader: undefined })
  topology.output = async (cmd) => {
    const bytes = await channel.call<Uint8Array>({
      action: 'output',
      body: serialize(cmd),
      roles: grants.getStore() ?? [],
      term: topology.term,
    })
    return deserialize(bytes, { promoteLongs: false })
  }
  topology.forward = async (cmd, op) => {
    op.interrupt = () => {
      void channel.call({ action: 'interrupt', id: op.id }).catch(() => {})
    }
    try {
      return await channel.call<Doc>({
        action: 'command',
        body: serialize(cmd),
        id: op.id,
      })
    } finally {
      op.interrupt = undefined
    }
  }
  const users = auth && (await AccountDirectory.open(auth, tls?.ca !== undefined))
  if (users)
    users.onRevoke = (uids) =>
      root[sessionCache].kill((key) => uids.has(key.slice(key.indexOf(':') + 1)))
  let ready = false
  const listener = await listen(
    {
      database,
      host,
      port,
      tls,
      compressors: options.compressors,
      requireApiVersion: options.requireApiVersion,
      logicalSessionRefreshMillis,
      transactions: true,
      client,
    },
    undefined,
    { topology, users, ready: () => ready },
  )
  let publish: (() => void) | undefined
  return {
    address: {
      port: listener.port,
      uri: listener.uri,
      host: (host === '::1' ? '[::1]' : '127.0.0.1') + ':' + listener.port,
    },
    async handle(msg: Exclude<ToMember, { action: 'open' }>) {
      switch (msg.action) {
        case 'output': {
          check(msg.term === topology.term && !local.secondary, 'not primary', 10107)
          const cmd = deserialize(msg.body, { promoteLongs: false })
          return serialize(await grants.run(msg.roles, () => topology.executeOutput!(cmd)))
        }
        case 'fence': {
          topology.follow({ ...topology.view(), leader: undefined })
          await Promise.all([group.demote(), local.retire?.()])
          return
        }
        case 'view': {
          if (msg.view.leader === id && local.secondary) group.promote(group.detachStorage(), delay)
          topology.follow(msg.view)
          ready = true
          return
        }
        case 'stage': {
          const image = await replica.stage(msg.generation, msg.change)
          publish = image && group.prepareReplica(image.states, image.history, image.shared)
          return
        }
        case 'publish': {
          await replica.publish(msg.durable)
          if (local.secondary) {
            check(publish, 'Missing staged snapshot')
            publish()
            publish = undefined
          }
          for (const i of msg.applied)
            if (i !== id) topology.members[i].remoteTime = new Timestamp(msg.time)
          topology.notify()
          return
        }
        case 'close':
          ready = false
          topology.close()
          await listener.close()
          await client.close()
      }
    },
  }
}
let instance: Awaited<ReturnType<typeof open>> | undefined
const channel = new Channel<ToSupervisor, ToMember>(
  (packet, done) => process.send!(packet, done),
  async (msg) => {
    if (msg.action === 'open') {
      instance = await open(msg)
      return instance.address
    }
    check(instance, 'Replica process is starting', 91)
    return instance.handle(msg)
  },
)
process.on('message', channel.receive)
process.on('disconnect', () => process.exit(0))
