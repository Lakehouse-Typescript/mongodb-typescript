import { bootstrap } from './peer-membership.js'
import { X509Certificate } from 'node:crypto'
import { endpoint, hostName, hostPort, loopback, verifyName } from './peer-address.js'
import { join } from 'node:path'
import { ObjectId } from '../bson/bson.js'
import { EmbeddedClient, clientGroup, type ClientOptions } from '../client.js'
import { fileStorage, filesystemUsage } from '../storage/file.js'
import { interval as checkpoint } from '../aggregation/incremental.js'
import { listen } from '../network/listener.js'
import { elections } from './peer-election.js'
import { peerStore } from './peer-store.js'
import { configuration, transport, type PeerConfig } from './peer-transport.js'
import type { ServerAuth } from '../security/scram.js'
import type { ServerTLS } from '../security/tls.js'
import { Member, Topology } from './topology.js'
import { interval } from '../catalog/ttl.js'
import { AccountDirectory } from '../security/user-store.js'
import { check } from '../values.js'

export interface ReplicaMemberOptions extends PeerConfig, ClientOptions {
  directory: string
  /** IDs of the bootstrap voters in the trusted peer list. */
  initialMembers?: readonly number[]
  /** Local driver interface. Defaults to the advertised host. */
  bindHost?: string
  database?: string
  tls?: ServerTLS
  requireApiVersion?: boolean
  compressors?: readonly import('../network/wire-compression.js').WireCompressor[]
  auth?: Omit<ServerAuth, 'storePath'>
  logicalSessionRefreshMillis?: number
  electionTimeoutMS?: number
  checkpointInterval?: number
  onError?: (error: unknown) => void
}
export async function startReplicaMember(options: ReplicaMemberOptions) {
  const {
    directory,
    id,
    setName,
    setId,
    peerTLS,
    database = 'test',
    tls,
    auth,
    logicalSessionRefreshMillis,
    electionTimeoutMS = 1500,
  } = options
  check(typeof directory === 'string' && directory.length, 'Expected a private member directory')
  check(
    Number.isInteger(electionTimeoutMS) && electionTimeoutMS >= 300 && electionTimeoutMS <= 120000,
    'Expected an election timeout from 300 to 120000 ms',
  )
  check(
    auth === undefined || (auth && typeof auth === 'object' && !('storePath' in auth)),
    'Supply static driver accounts for independent members',
  )
  check(Array.isArray(options.members), 'Expected a peer list')
  const members = options.members.map(endpoint)
  const arbiter = members.findIndex((m) => m.arbiterOnly)
  const initial = bootstrap(members.length, options.initialMembers, arbiter)
  const own = members[id]
  check(Number.isInteger(id) && own, 'Invalid member id')
  const bindHost = options.bindHost === undefined ? own.host : hostName(options.bindHost, true)
  const peerBindHost =
    options.peerBindHost === undefined
      ? own.peerHost === own.host
        ? bindHost
        : own.peerHost
      : hostName(options.peerBindHost, true)
  const settings = { id, setName, setId, members, peerTLS, peerBindHost }
  if (!loopback(bindHost) || members.some((m) => !loopback(m.host)))
    check(tls && auth, 'Remote driver addresses require TLS and authenticated driver accounts')
  if (tls) verifyName(new X509Certificate(tls.cert), own.host, 'Driver')
  check(
    bindHost !== peerBindHost || own.port !== own.peerPort,
    'Expected distinct driver and peer bind addresses',
  )
  const limit = checkpoint({ checkpointInterval: options.checkpointInterval }) ?? 64
  const config = JSON.stringify([
    configuration(settings),
    limit,
    tls !== undefined,
    auth !== undefined,
    ...(initial.members.length === members.length && initial.members.every((m, i) => m.id === i)
      ? []
      : [initial.members.map((m) => m.id)]),
  ])
  const delay = interval(options.ttlMonitorIntervalMS)
  const users =
    auth === undefined ? undefined : await AccountDirectory.open(auth, tls?.ca !== undefined)
  if (users) users.staticAccounts = true
  const set = new Topology(setName, true, new ObjectId(setId))
  set.electionMS = electionTimeoutMS
  set.heartbeatMS = Math.min(2000, Math.floor(electionTimeoutMS / 5))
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
  let release: (() => Promise<void>) | undefined,
    network: Awaited<ReturnType<typeof transport>> | undefined
  let listener: Awaited<ReturnType<typeof listen>> | undefined,
    protocol: ReturnType<typeof elections> | undefined
  let closing: Promise<void> | undefined
  function close() {
    return (closing ??= (async () => {
      try {
        await Promise.all([network?.close(), protocol?.stop()])
        await listener?.close()
      } finally {
        try {
          await client.close()
        } finally {
          await release?.()
        }
      }
    })())
  }
  try {
    release = await (await fileStorage(join(directory, 'peer-owner'))).acquireBackup!(undefined)
    const store = await peerStore(
      directory,
      setId,
      JSON.stringify([config, id]),
      limit,
      members.length,
      initial,
      id,
      arbiter,
    )
    await group.loadStore(
      {
        reserve: undefined,
        filesystemUsage: (scale) => filesystemUsage(directory, scale),
        close: () => undefined,
        load: async () => store.load(),
        async save(states, history) {
          await protocol!.write({ states, history })
          return undefined
        },
      },
      true,
    )
    await group.demote()
    const root = client.db(database)
    for (const peer of members)
      new Member(set, root, () => hostPort(peer.host, peer.port), peer.arbiterOnly)
    set.local = set.members[id]
    if (arbiter >= 0) {
      let committed = set.committed
      const wake = group.limitChangeStreams(() => set.committed)
      set.waiting.add(() => {
        const next = set.committed
        if (!next.equals(committed)) {
          committed = next
          wake()
        }
      })
    }
    protocol = elections(set, store, {
      call: (target, message) => network!.call(target, message),
      demote: () => group.demote(),
      promote: () => group.promote(group.detachStorage(), delay),
      apply: ({ states, history }, shared, rollback) =>
        group.prepareReplica(new Map(states), history, shared, rollback)(),
      failed(error) {
        if (!closing) {
          void close().catch(() => {})
          options.onError?.(error)
        }
      },
    })
    listener = await listen(
      {
        database,
        port: members[id].port,
        compressors: options.compressors,
        requireApiVersion: options.requireApiVersion,
        tls,
        logicalSessionRefreshMillis,
        transactions: true,
        client,
      },
      undefined,
      {
        topology: set,
        users,
        ready: () => !!network && !closing,
        endpoint: { bindHost, address: set.local.address() },
      },
    )
    network = await transport(
      settings,
      config,
      Math.floor(electionTimeoutMS * 0.6),
      protocol.receive,
    )
    protocol.start()
    return {
      get uri() {
        return (
          'mongodb://' +
          set.dataMembers
            .filter((m) => !m.hidden && !m.delay)
            .map((m) => m.address())
            .join(',') +
          '/' +
          database +
          '?replicaSet=' +
          setName +
          (tls ? '&tls=true' : '')
        )
      },
      directUri: listener.uri,
      port: listener.port,
      id,
      setId,
      setName,
      get isPrimary() {
        return !closing && set.primary === set.local
      },
      get term() {
        return set.term
      },
      close,
    }
  } catch (error) {
    await close()
    throw error
  }
}
