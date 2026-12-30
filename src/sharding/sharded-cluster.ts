import { routedWritePlan } from './shard-write-plan.js'
import { uuidReads } from '../catalog/collection-uuid.js'
import {
  indexError,
  mergeMetadata,
  metadataOptions,
  routedMetadata,
  type ValidateDBMetadataOptions,
  type ValidateDBMetadataResult,
} from '../commands/api-metadata.js'
import { checkDatabaseName } from '../database.js'
import {
  databaseStatsReply,
  emptyCopies,
  mergeDatabaseLists,
  mergeDatabaseStats,
  shardDatabaseList,
  type ShardDatabaseStats,
  type ShardedListDatabasesResult,
} from './shard-databases.js'
import type {
  DatabaseNamesResult,
  ListDatabasesOptions,
  ListDatabasesResult,
} from '../catalog/catalog.js'
import type { DatabaseStatsOptions } from '../aggregation/window/statistics.js'
import { distribution, distributionSource, type ShardTotals } from './shard-distribution.js'
import { mergeStats, statsOwners, statisticsRequest, statisticsPlan } from './shard-statistics.js'
import { routedStatistics } from '../aggregation/window/statistics.js'
import { shardScan } from '../query/query-stats.js'
import {
  sampledChanges,
  enabledAnalyzer,
  analysisRouting,
  captureSamples,
  appendSamples,
  type Sample,
} from '../query/query-sampling.js'
import { catalogRouting } from '../cluster/cluster-catalog.js'
import type { ShardNetwork } from './shard-network.js'
import { bindChanges, shardBatches } from './shard-changes.js'
import type { Mutation } from '../change-streams/changes.js'
import type { Tags, Pattern } from '../replication/peer-membership.js'
import { matchesTags } from '../replication/topology.js'
import { readPreference, type ShardReadPreference } from './shard-replicas.js'
import { validateWriteConcern } from '../commands/commands.js'
import { balance, collectionStatus } from './shard-balancer.js'
import { deserialize, serialize } from '../bson/bson.js'
import { EmbeddedClient, clientGroup } from '../client.js'
import { listen, type ServerOptions } from '../network/listener.js'
import { CommitQueue } from '../storage/persistence.js'
import { check, clone, equal, object, own, numeric, MongoError, type Doc } from '../values.js'
import {
  administer,
  clusterCommands,
  placementCommands,
  configState,
  listShards,
  primary,
  type Roots,
  type ShardCatalog,
} from './shard-catalog.js'
import { openShards, type SnapshotTargets } from './shard-storage.js'
import { placementNamespace, targetShards } from './shard-key.js'
import type { ShardServer, ShardReplicaMember } from './shard-host.js'
import type { State } from '../indexes/indexes.js'
export type { ShardServer, ShardReplicaMember }

export interface ShardedClusterOptions extends Pick<
  ServerOptions,
  | 'database'
  | 'host'
  | 'port'
  | 'tls'
  | 'compressors'
  | 'requireApiVersion'
  | 'auth'
  | 'changeHistory'
  | 'maxBSONDepth'
  | 'aggregationLimits'
  | 'allowDiskUseByDefault'
  | 'pipelineLengthLimit'
> {
  directory: string
  shards?: number | readonly string[]
  configServers?: number
  networkShards?: ShardNetwork
  replicasPerShard?: number
  replicaTags?: readonly Tags[]
  writeConcernModes?: Record<string, Pattern>
  balancerIntervalMS?: number
  onBalancerError?: (error: unknown) => void
}

const local = new Set([
  'reIndex',
  'listCommands',
  'getParameter',
  'ping',
  'getMore',
  'killCursors',
  'killOp',
  'currentOp',
  'buildInfo',
  'buildinfo',
  'endSessions',
  'killSessions',
  'connectionStatus',
])
const reads = new Set([
  'analyzeShardKey',
  'find',
  'count',
  'distinct',
  'listCollections',
  'listIndexes',
  'listDatabases',
  'validateDBMetadata',
  'dbStats',
  'dbstats',
  'collStats',
  'collstats',
  'listShards',
  'balancerCollectionStatus',
  'getMore',
  'balancerStatus',
])
function snapshotRead(cmd: Doc) {
  const body = Object.keys(cmd)[0] === 'explain' && object(cmd.explain) ? cmd.explain : cmd
  const op = Object.keys(body)[0]
  if (op !== 'aggregate') return reads.has(op)
  return (
    Array.isArray(body.pipeline) &&
    !body.pipeline.some((stage: unknown) => object(stage) && ('$out' in stage || '$merge' in stage))
  )
}

const simple = new Set([
  'find',
  'count',
  'distinct',
  'insert',
  'delete',
  'update',
  'findAndModify',
  'findandmodify',
  'aggregate',
])
const independent = new Set([
  '$match',
  '$project',
  '$addFields',
  '$set',
  '$sort',
  '$skip',
  '$limit',
  '$count',
  '$group',
  '$unwind',
  '$unset',
  '$replaceRoot',
  '$replaceWith',
  '$sortByCount',
  '$bucket',
  '$bucketAuto',
  '$sample',
  '$setWindowFields',
])

function independentTail(body: Doc) {
  return (
    Array.isArray(body.pipeline) &&
    body.pipeline
      .slice(1)
      .every(
        (s: unknown) =>
          object(s) && Object.keys(s).length === 1 && independent.has(Object.keys(s)[0]),
      )
  )
}
function catalogQuery(cmd: Doc) {
  if (cmd.autocommit === false || cmd.readConcern?.level === 'snapshot') return
  const body = object(cmd.explain) ? cmd.explain : cmd
  if (Object.keys(body)[0] === 'listCollections') return { catalog: true as const, db: cmd.$db }
  if (
    Object.keys(body)[0] !== 'aggregate' ||
    body.aggregate !== 1 ||
    !Array.isArray(body.pipeline) ||
    !Object.hasOwn(body.pipeline[0] ?? {}, '$listClusterCatalog')
  )
    return
  // Joins and output stages need the complete document snapshot.
  if (independentTail(body))
    return { catalog: true as const, db: cmd.$db === 'admin' ? undefined : cmd.$db }
}

function targets(c: ShardCatalog, cmd: Doc, names: string[]) {
  const ids = operationTargets(c, cmd, names)
  const body = object(cmd.explain) ? cmd.explain : cmd
  if (body.collectionUUID == null || ids.length === names.length) return ids
  // For a mismatch we need the name that now owns the UUID. Tracked
  // collections have a placement, all other names live on the primary.
  const owner = c.collections.find(
    (r) => r._id.startsWith(cmd.$db + '.') && equal(r.uuid, body.collectionUUID),
  )
  if (owner && owner._id === cmd.$db + '.' + body[Object.keys(body)[0]]) return ids
  const extra = owner?.chunks[0]?.shard ?? primary(c, cmd.$db)
  return ids.includes(extra) ? ids : [...ids, extra]
}

function operationTargets(c: ShardCatalog, cmd: Doc, names: string[]) {
  const catalog = catalogQuery(cmd)
  if (catalog?.db) {
    const ids = new Set([primary(c, catalog.db)])
    for (const route of c.collections)
      if (route._id.startsWith(catalog.db + '.'))
        for (const chunk of route.chunks) ids.add(chunk.shard)
    return names.filter((id) => ids.has(id))
  }
  if (cmd.autocommit === false || cmd.readConcern?.level === 'snapshot') return names
  const body = object(cmd.explain) ? cmd.explain : cmd
  const op = Object.keys(body)[0]
  if (
    (op === 'analyzeShardKey' || op === 'configureQueryAnalyzer') &&
    typeof body[op] === 'string'
  ) {
    const entry = c.collections.find((r) => r._id === body[op])
    return entry
      ? [...new Set(entry.chunks.map((x) => x.shard))]
      : [primary(c, body[op].split('.')[0])]
  }
  const stats = statisticsRequest(body)
  if (
    stats &&
    (!stats.stage || independentTail(body)) &&
    !c.views?.includes(cmd.$db + '.' + stats.name)
  )
    return statsOwners(c, cmd.$db, stats.name).ids
  if (!simple.has(op) || typeof body[op] !== 'string') return names
  if (
    op === 'aggregate' &&
    (!Array.isArray(body.pipeline) ||
      body.pipeline.some((s: Doc) => !object(s) || !independent.has(Object.keys(s)[0])))
  )
    return names
  const ns = cmd.$db + '.' + body[op]
  const r = c.collections.find((r) => r._id === ns || (r.buckets && placementNamespace(r) === ns))
  // Writes to time series also maintain system.views on the database primary.
  if (r?.buckets && !snapshotRead(cmd))
    return [...new Set([r.chunks[0].shard, primary(c, cmd.$db)])]
  if (r) return targetShards(r, body) ?? names
  if (
    c.views?.includes(cmd.$db + '.' + body[op]) &&
    ['find', 'aggregate', 'distinct', 'count'].includes(op)
  )
    return names
  return [primary(c, cmd.$db)]
}

// Only deterministic predicates can run twice. Each worker scans its own
// indexes, then the router applies global ordering, projection and limits.
function localQuery(c: ShardCatalog, cmd: Doc, single: boolean) {
  const op = Object.keys(cmd)[0]
  if (
    cmd.autocommit === false ||
    cmd.readConcern?.level === 'snapshot' ||
    cmd.collation ||
    cmd.hint ||
    cmd.min ||
    cmd.max ||
    cmd.showRecordId ||
    cmd.returnKey ||
    cmd.explain
  )
    return
  if (!['find', 'count', 'distinct'].includes(op)) return
  const db = cmd.$db,
    coll = cmd[op]
  const route = c.collections.find((r) => !r.unsplittable && r._id === db + '.' + coll)
  if (!route || (cmd.collectionUUID != null && !equal(route.uuid, cmd.collectionUUID))) return
  const filter = op === 'find' ? cmd.filter : cmd.query
  if (!object(filter)) return
  const safe = new Set(['$eq', '$gt', '$gte', '$lt', '$lte', '$in', '$ne', '$nin', '$exists'])
  if (
    Object.entries(filter).some(
      ([k, v]) =>
        k.startsWith('$') ||
        (object(v) && Object.keys(v).some((field) => field.startsWith('$') && !safe.has(field))),
    )
  )
    return
  // A single owner can apply skip before fetching rows. With multiple
  // owners the router applies it once after merging their candidates.
  const page = op === 'find' && !cmd.sort
  const skip =
    page && single && Number(cmd.skip) > 0 && Number.isSafeInteger(Number(cmd.skip))
      ? Number(cmd.skip)
      : 0
  const limit =
    page && Number(cmd.limit) > 0 ? Number(cmd.limit) + (single ? 0 : Number(cmd.skip ?? 0)) : 0
  return {
    db,
    coll,
    filter: serialize(filter),
    ...(cmd.apiStrict && { apiStrict: true }),
    ...(skip && { skip }),
    ...(limit > 0 && Number.isSafeInteger(limit) && { limit }),
  }
}

export function startShardedCluster(options: ShardedClusterOptions) {
  return openRouter(options)
}

export async function openRouter(
  {
    directory,
    shards,
    configServers,
    networkShards,
    replicasPerShard,
    replicaTags,
    writeConcernModes,
    balancerIntervalMS = 10000,
    onBalancerError,
    host,
    port,
    database,
    tls,
    compressors,
    requireApiVersion,
    auth,
    changeHistory,
    maxBSONDepth,
    aggregationLimits,
    allowDiskUseByDefault,
    pipelineLengthLimit,
  }: ShardedClusterOptions,
  fixtures?: Parameters<typeof listen>[1],
) {
  check(
    Number.isSafeInteger(balancerIntervalMS) &&
      balancerIntervalMS >= 1 &&
      balancerIntervalMS <= 2147483647,
    'Invalid balancer interval',
  )
  if (typeof shards === 'number')
    check(Number.isSafeInteger(shards) && shards >= 1 && shards <= 64, 'Expected 1 to 64 shards')
  else check(shards === undefined || Array.isArray(shards), 'Expected shard names or a count')
  const client = new EmbeddedClient({
    ttlMonitorIntervalMS: 0,
    changeHistory,
    maxBSONDepth,
    aggregationLimits,
    allowDiskUseByDefault,
    pipelineLengthLimit,
  })
  const group = client[clientGroup]
  const queue = new CommitQueue()
  let closing: Promise<void> | undefined
  const storage = await openShards(
    directory,
    group.journal.current,
    typeof shards === 'number' ? Array.from({ length: shards }, (_, i) => 'shard' + i) : shards,
    replicasPerShard,
    replicaTags,
    writeConcernModes,
    configServers,
    networkShards,
    (work) =>
      queue.run(() => {
        check(!closing, 'Router closed', 91)
        return work()
      }),
    (work) => {
      if (!closing)
        void queue.run(work).catch(() => {
          /* The next operation can retry the election. */
        })
    },
  )
  const { names, hosts } = storage
  const catalogOnly = () => []
  const allShards = () => names
  async function databaseReports<T>(
    request: (id: string) => Doc,
    preference?: ShardReadPreference,
  ) {
    storage.guard()
    return Promise.all(
      names.map(async (id): Promise<[string, T]> => {
        const generation = storage.generation(id)
        const detail = serialize(request(id))
        const data = await hosts
          .get(id)!
          .call<Uint8Array>({ action: 'stats', generation, detail }, preference)
        const reply = deserialize(data, { promoteLongs: false })
        check(
          reply.generation === generation && object(reply.result),
          'Shard database revision mismatch',
          14,
        )
        return [id, reply.result as T]
      }),
    )
  }
  function* emptyCopyErrors(options: ValidateDBMetadataOptions) {
    if (!options.apiParameters.strict || options.apiParameters.version !== '1') return
    for (const route of storage.catalog.collections) {
      if (!route.emptyCopies) continue
      const ns = placementNamespace(route)
      const dot = ns.indexOf('.')
      if (options.db !== undefined && options.db !== ns.slice(0, dot)) continue
      if (options.collection !== undefined && options.collection !== ns.slice(dot + 1)) continue
      for (const copy of route.emptyCopies)
        for (const name of copy.unstableIndexes ?? [])
          yield { shard: copy.shard, ...indexError(ns, name) }
    }
  }
  async function readMetadata(
    options: ValidateDBMetadataOptions,
    preference?: ShardReadPreference,
  ) {
    const parts = await databaseReports<ValidateDBMetadataResult>(
      () => ({ kind: 'validateDBMetadata', options }),
      preference,
    )
    return mergeMetadata(parts, emptyCopyErrors(options))
  }
  async function readDatabaseStats(
    db: string,
    options: DatabaseStatsOptions,
    preference?: ShardReadPreference,
  ) {
    checkDatabaseName(db)
    const copies = emptyCopies(storage.catalog, db)
    const opts = { scale: options.scale, freeStorage: options.freeStorage }
    const parts = await databaseReports<ShardDatabaseStats>(
      (id) => ({ kind: 'dbStats', db, options: opts, copies: copies.get(id)?.get(db) }),
      preference,
    )
    return mergeDatabaseStats(db, Object.fromEntries(parts), opts.scale)
  }
  async function readDatabases(options: ListDatabasesOptions, preference?: ShardReadPreference) {
    const catalog = storage.catalog
    const { filter, nameOnly, authorizedDatabases } = options
    const opts = { filter, nameOnly, authorizedDatabases }
    const config = shardDatabaseList(
      new Map([['config', configState(catalog, !!nameOnly)]]),
      opts,
      ['admin'],
    )
    const copies = emptyCopies(catalog)
    const parts = await databaseReports<DatabaseNamesResult | ListDatabasesResult>(
      (id) => ({
        kind: 'listDatabases',
        options: opts,
        namesOnly: !('totalSize' in config),
        empty: Array.from(copies.get(id)?.keys() ?? []),
      }),
      preference,
    )
    parts.push(['config', config])
    return mergeDatabaseLists(parts, !('totalSize' in config))
  }
  function listDatabases(
    options: ListDatabasesOptions & { nameOnly: true },
  ): Promise<DatabaseNamesResult>
  function listDatabases(
    options?: ListDatabasesOptions & { nameOnly?: false },
  ): Promise<ShardedListDatabasesResult>
  function listDatabases(
    options?: ListDatabasesOptions,
  ): Promise<DatabaseNamesResult | ShardedListDatabasesResult>
  function listDatabases(options: ListDatabasesOptions = {}) {
    return coordinated(() => readDatabases(options), allShards)
  }
  async function readDistribution(preference?: ShardReadPreference, namespace?: string) {
    storage.guard()
    const routes = storage.catalog.collections.filter(
      (r) => !r.unsplittable && (namespace === undefined || namespace === r._id),
    )
    const reports = await Promise.all(
      names.map(async (id) => {
        const namespaces = routes
          .filter((r) => r.chunks.some((chunk) => chunk.shard === id))
          .map((r) => r._id)
        const generation = storage.generation(id)
        const bytes = await hosts
          .get(id)!
          .call<Uint8Array>(
            { action: 'catalog', generation, distribution: true, namespaces },
            preference,
          )
        const reply = deserialize(bytes)
        check(
          reply.generation === generation && Array.isArray(reply.totals),
          'Shard statistics revision mismatch',
          14,
        )
        return [id, reply.totals as ShardTotals[]] as const
      }),
    )
    return distribution(routes, new Map(reports))
  }
  async function readStatistics(
    db: string,
    body: Doc,
    request: NonNullable<ReturnType<typeof statisticsRequest>>,
    preference: ShardReadPreference,
    explain: boolean,
    plannerOnly: boolean,
  ) {
    const catalog = storage.catalog
    let coll = request.name
    if (
      request.stage &&
      '$indexStats' in request.stage &&
      catalog.views?.includes(db + '.' + coll)
    ) {
      const roots = await storage.mount([primary(catalog, db)], { catalog: true, db }, preference)
      const state = roots.get(db)
      let depth = 0
      while (state?.get(coll)?.options.viewOn) {
        const opts = state.get(coll)!.options
        check(++depth <= 20, 'View depth exceeded', 166)
        check(!opts.pipeline?.length, '$indexStats must be the first stage', 40602)
        coll = opts.viewOn!
      }
    }
    const { ids } = statsOwners(catalog, db, coll)
    const detail = serialize({
      db,
      coll,
      stage: request.stage,
      scale: request.scale,
      explain,
      plannerOnly,
    })
    const parts = await Promise.all(
      ids.map(async (id) => {
        const generation = storage.generation(id)
        const data = await hosts
          .get(id)!
          .call<Uint8Array>({ action: 'stats', generation, detail }, preference)
        const reply = deserialize(data, { promoteLongs: false })
        check(
          reply.generation === generation && Array.isArray(reply.rows),
          'Shard statistics revision mismatch',
          14,
        )
        return { id, host: reply.host as string, rows: reply.rows as Doc[] }
      }),
    )
    Reflect.set(
      body,
      routedStatistics,
      request.stage
        ? parts.flatMap(({ id, rows }) => rows.map((row) => ({ ...row, shard: id })))
        : mergeStats(
            catalog,
            db,
            coll,
            Object.fromEntries(parts.map(({ id, rows }) => [id, rows[0]])),
          ),
    )
    return parts
  }
  function coordinated<T>(work: () => Promise<T>, scope?: SnapshotTargets, resume?: () => void) {
    return queue.run(async () => {
      check(!closing, 'Router closed', 91)
      if (!storage.enter) return work()
      // A new catalog may reference events on the member being restarted.
      // Include it in the refresh before reconstructing the journal.
      resume?.()
      const changed = await storage.enter(scope)
      try {
        if (changed) {
          complete = undefined
          if (storage.catalog.history) group.journal.publish(storage.catalog.history)
        }
        return await work()
      } finally {
        await storage.leave()
      }
    })
  }
  // Opening an aggregate already owns the router queue. A getMore waits
  // outside it, entering only to pin a committed generation for each read.
  function streamRead<T>(first: boolean, work: () => Promise<T>) {
    return first ? work() : coordinated(work, allShards)
  }
  let streamPreference: ShardReadPreference = { mode: 'primary' }
  group.journal.routing = {
    batches: (batches) => shardBatches(storage.catalog, batches),
    open() {
      const preference = streamPreference
      return {
        page: (after, first) =>
          streamRead(first, () => storage.page(group.journal.current, after, preference)),
        lookup: (entry, first) => streamRead(first, () => storage.lookup(entry, preference)),
      }
    },
  }
  let selected: string[] = [],
    dropDB: string | undefined
  // A transaction compares its original tables by identity. Keep weak handles
  // to the full snapshot while other clients perform targeted reads.
  let complete: Map<string, WeakRef<State>> | undefined
  let readOnly = false
  async function mount(ids: string[], transaction: boolean, preference: ShardReadPreference) {
    if (transaction && complete) {
      const roots: Roots = new Map()
      for (const [db, ref] of complete) {
        const state = ref.deref()
        if (state) roots.set(db, state)
      }
      if (roots.size === complete.size) {
        check(
          names.every((id) => hosts.get(id)!.pid),
          'A transaction participant is unavailable',
          6,
        )
        return roots
      }
    }
    const roots = await storage.mount(ids, undefined, preference)
    if (transaction) complete = new Map([...roots].map(([db, state]) => [db, new WeakRef(state)]))
    return roots
  }
  let rounds = 0,
    running = false,
    ticking = false
  const runBalancerRound = () =>
    coordinated(async () => {
      check(!closing, 'Router closed', 91)
      if (storage.catalog.balancing === false) return 0
      const before = storage.catalog
      running = true
      try {
        const migrations = await balance(storage)
        rounds++
        return migrations
      } finally {
        if (before !== storage.catalog) complete = undefined
        running = false
      }
    })
  let waitingForCopies = 0
  function acknowledge(concern: Doc, participants: string[], limit: number) {
    const { w, wtimeout = 0 } = concern
    const required =
      w === 'majority' ? Math.floor(storage.count / 2) + 1 : Math.trunc(Number(w ?? 1))
    const targets = participants.map((id) => {
      const shard = hosts.get(id)!
      return { shard, revision: shard.revision }
    })
    const error = (code: number, codeName: string, errmsg: string) => ({
      code,
      codeName,
      errmsg,
      errInfo: {
        ...(code === 64 && { wtimeout: true }),
        writeConcern: { ...concern, wtimeout, provenance: 'clientSupplied' },
      },
    })
    return async () => {
      const named = typeof w === 'string' && w !== 'majority'
      const pattern: Pattern | undefined = object(w)
        ? Object.fromEntries(Object.entries(w).map(([key, n]) => [key, Math.trunc(Number(n))]))
        : named
          ? own(storage.catalog.writeConcernModes, w)
          : undefined
      if (named && !pattern)
        return error(79, 'UnknownReplWriteConcern', 'Unknown replica set write concern')
      if (pattern) {
        for (const { shard } of targets) {
          for (const key of Object.keys(pattern))
            if (!shard.members.some((m) => Object.hasOwn(m.tags, key)))
              return error(4, 'NoSuchKey', 'Unknown replica set tag key ' + key)
          if (!matchesTags(shard.members, pattern))
            return error(100, 'UnsatisfiableWriteConcern', 'Not enough distinct tag values')
        }
      }
      if (!pattern && required > storage.count)
        return error(100, 'UnsatisfiableWriteConcern', 'Not enough data-bearing nodes')
      if (!pattern && required <= 1) return
      const start = Date.now()
      // Wait outside the router queue so a returning voter can catch up.
      while (
        targets.some(({ shard, revision }) => {
          const acknowledged = shard.members.filter((m) => m.confirmed >= revision)
          return pattern ? !matchesTags(acknowledged, pattern) : acknowledged.length < required
        })
      ) {
        check(!closing, 'Router closed', 91)
        const elapsed = Date.now() - start
        if (Number(wtimeout) > 0 && elapsed >= Number(wtimeout))
          return error(64, 'WriteConcernFailed', 'waiting for replication timed out')
        if (limit > 0 && elapsed >= limit) throw new MongoError(50, 'Operation exceeded time limit')
        await new Promise((resolve) =>
          setTimeout(resolve, Math.min(20, Number(wtimeout) > 0 ? Number(wtimeout) - elapsed : 20)),
        )
      }
    }
  }
  async function route(cmd: Doc, execute: () => Promise<Doc>) {
    const op = Object.keys(cmd)[0]
    if (['hello', 'ismaster'].includes(op.toLowerCase()))
      return { ...(await execute()), msg: 'isdbgrid' }
    if (storage.enter && (op === 'getMore' || op === 'balancerStatus'))
      await coordinated(async () => {}, catalogOnly)
    // UUID targets are parsed and rejected by the router before shard selection.
    if (local.has(op) || (uuidReads.has(op) && typeof cmd[op] !== 'string')) return execute()
    // The query statistics cache belongs to this router. Pipelines that
    // consult other collections still need a pinned generation.
    const inspect = op === 'explain' ? cmd.explain : cmd
    if (
      inspect?.aggregate === 1 &&
      Array.isArray(inspect.pipeline) &&
      Object.hasOwn(inspect.pipeline[0] ?? {}, '$queryStats') &&
      independentTail(inspect)
    )
      return execute()
    if (
      op === 'setParameter' &&
      (Object.hasOwn(cmd, 'internalQueryStatsRateLimit') ||
        Object.hasOwn(cmd, 'internalQueryStatsCacheSize'))
    ) {
      check(
        Object.keys(cmd).every(
          (k) =>
            k.startsWith('$') ||
            [
              'setParameter',
              'lsid',
              'comment',
              'maxTimeMS',
              'apiVersion',
              'apiStrict',
              'apiDeprecationErrors',
              'internalQueryStatsRateLimit',
              'internalQueryStatsCacheSize',
            ].includes(k),
        ),
        'Command unavailable on the router',
        59,
      )
      return execute()
    }
    if (op === 'balancerStatus') {
      check(cmd.$db === 'admin', 'Cluster commands run against admin', 13)
      check(cmd.autocommit !== false, 'Cluster commands cannot run in a transaction', 263)
      return {
        mode: storage.catalog.balancing === false ? 'off' : 'full',
        inBalancerRound: running,
        numBalancerRounds: rounds,
        term: 1,
      }
    }
    let wait: ReturnType<typeof acknowledge> | undefined
    const timeout = cmd.$readPreference && numeric(cmd.maxTimeMS) ? Number(cmd.maxTimeMS) : 0
    const deadline = Date.now() + timeout
    let dispatched = false
    let samples: Sample[] = []
    const dispatch = () =>
      coordinated(
        async (): Promise<Doc> => {
          check(!closing, 'Router closed', 91)
          storage.guard()
          const catalog = storage.catalog
          if (clusterCommands.has(op)) {
            check(cmd.$db === 'admin', 'Cluster commands run against admin', 13)
            check(cmd.autocommit !== false, 'Cluster commands cannot run in a transaction', 263)
            if (op === 'listShards') return { shards: listShards(catalog) }
            if (op === 'balancerCollectionStatus') return collectionStatus(catalog, cmd[op])
            const next = clone({ ...catalog, history: undefined }) as ShardCatalog
            next.history = catalog.history
            const routing = catalog.collections.find((c) => c._id === cmd[op])
            const participants = new Set(routing?.chunks.map((chunk) => chunk.shard))
            if (op === 'moveChunk' && names.includes(cmd.to)) participants.add(cmd.to)
            const whole = op === 'moveCollection' || op === 'unshardCollection'
            if (whole && !routing && typeof cmd[op] === 'string')
              participants.add(primary(catalog, cmd[op].split('.')[0]))
            if ((op === 'moveRange' || whole) && names.includes(cmd.toShard))
              participants.add(cmd.toShard)
            // Key changes need the donors, the requested recipients and the
            // database primary that records the expanded DDL event. A UUID
            // mismatch can name another collection anywhere in the database.
            const targetedKeyChange =
              cmd.collectionUUID === undefined &&
              (op === 'refineCollectionShardKey' ||
                (op === 'reshardCollection' && Array.isArray(cmd.shardDistribution)))
            if (targetedKeyChange && typeof cmd[op] === 'string') {
              participants.add(primary(catalog, cmd[op].split('.')[0]))
              if (op === 'reshardCollection')
                for (const recipient of cmd.shardDistribution)
                  if (object(recipient) && names.includes(recipient.shard))
                    participants.add(recipient.shard)
            }
            const ids =
              op === 'enableSharding' || placementCommands.has(op)
                ? []
                : whole ||
                    targetedKeyChange ||
                    (routing && ['split', 'mergeChunks', 'moveChunk', 'moveRange'].includes(op))
                  ? names.filter((id) => participants.has(id))
                  : names
            const roots = await storage.mount(ids)
            const changes: Mutation[] = []
            const result = administer(next, roots, cmd, changes)
            if (op === 'reshardCollection' && !changes.length) return result
            if (changes.length) next.history = group.journal.prepare(changes)
            if (ids.length) complete = undefined
            const error = await storage.publish(next, roots, ids)
            if (changes.length) group.journal.publish(next.history!)
            if (error) throw error
            return result
          }
          check(
            !['fsync', 'fsyncUnlock', 'setParameter', 'refreshLogicalSessionCacheNow'].includes(op),
            'Command unavailable on the router',
            59,
          )
          check(!cmd.tailable, 'Tailable scans require a direct shard connection', 72)
          if (op === 'renameCollection')
            check(
              !catalog.collections.some(
                (r) => !r.unsplittable && (r._id === cmd.renameCollection || r._id === cmd.to),
              ),
              'Cannot rename a sharded namespace',
              72,
            )
          if (op === 'createIndexes' && Array.isArray(cmd.indexes)) {
            const routing = catalog.collections.find(
              (r) => r._id === cmd.$db + '.' + cmd.createIndexes,
            )
            if (routing && !routing.unsplittable) {
              const fields = Object.keys(routing.key)
              for (const index of cmd.indexes)
                if (object(index) && object(index.key) && (index.unique || index.prepareUnique))
                  check(
                    fields.every((k, i) => Object.keys(index.key)[i] === k),
                    'Unique index must start with the shard key',
                    67,
                  )
            }
          }
          if (Object.hasOwn(cmd, 'writeConcern')) {
            validateWriteConcern(cmd.writeConcern, true)
            const timeout = cmd.writeConcern.wtimeout
            check(
              timeout === undefined ||
                (numeric(timeout) && Number(timeout) >= 0 && Number(timeout) <= 2147483647),
              'Invalid write concern timeout',
              9,
            )
          }
          const preference = readPreference(cmd)
          if (op === 'validateDBMetadata' && cmd.autocommit !== false) {
            Reflect.set(cmd, routedMetadata, async (options: ValidateDBMetadataOptions) => {
              const result = await readMetadata(options, preference)
              dispatched = true
              return result
            })
            return execute()
          }
          if (
            cmd.autocommit !== false &&
            (op === 'listDatabases' || op === 'dbStats' || op === 'dbstats')
          ) {
            // Dispatch through the normal command parser and authorization
            // checks before asking each pinned voter for a compact summary.
            Reflect.set(cmd, routedStatistics, async () => {
              const result =
                op === 'listDatabases'
                  ? await readDatabases(cmd, preference)
                  : databaseStatsReply(await readDatabaseStats(cmd.$db, cmd, preference))
              dispatched = true
              return result
            })
            return execute()
          }
          selected = targets(catalog, cmd, names)
          if (op === 'analyzeShardKey')
            Reflect.set(
              cmd,
              analysisRouting,
              catalog.collections.some((r) => r._id === cmd[op] && !r.unsplittable),
            )
          dropDB = op === 'dropDatabase' ? cmd.$db : undefined
          const config = cmd.$db === 'config'
          if (config) {
            check(
              [
                'find',
                'count',
                'aggregate',
                'distinct',
                'listCollections',
                'listIndexes',
                'explain',
              ].includes(op),
              'Config catalog is read only',
              20,
            )
            selected = []
          }
          if (
            op === 'aggregate' &&
            cmd.pipeline?.[0]?.$changeStream &&
            !cmd.explain &&
            cmd.autocommit !== false &&
            !config
          ) {
            // Opening a stream requires only namespace validation on each member.
            // Subsequent batches read their event pages directly from the voters.
            await Promise.all(
              names.map((id) =>
                hosts.get(id)!.call(
                  {
                    action: 'watch',
                    db: cmd.$db,
                    coll: typeof cmd.aggregate === 'string' ? cmd.aggregate : undefined,
                    generation: storage.generation(id),
                  },
                  preference,
                ),
              ),
            )
            streamPreference = preference
            dispatched = true
            try {
              return await execute()
            } finally {
              selected = []
            }
          }
          const body = object(cmd.explain) ? cmd.explain : cmd
          if (
            body.aggregate === 1 &&
            Object.hasOwn(body.pipeline?.[0] ?? {}, '$listClusterCatalog')
          )
            Reflect.set(body, catalogRouting, { catalog, config: () => configState(catalog, true) })
          const ownership =
            Object.keys(body)[0] === 'aggregate' &&
            Array.isArray(body.pipeline) &&
            body.pipeline.some(
              (s: unknown) => object(s) && Object.hasOwn(s, '$shardedDataDistribution'),
            )
          if (ownership)
            Reflect.set(body, distributionSource, {
              hosts: Object.fromEntries(
                names.map((id) => [id, hosts.get(id)!.primary()?.host.address ?? id]),
              ),
              read: (ns?: string) => readDistribution(preference, ns),
            })
          const stats =
            !config && cmd.autocommit !== false && cmd.readConcern?.level !== 'snapshot'
              ? statisticsRequest(body)
              : undefined
          const explaining = op === 'explain' || !!body.explain
          const plannerOnly = cmd.verbosity === 'queryPlanner'
          const parts =
            stats &&
            (body.collectionUUID == null || stats.stage) &&
            (await readStatistics(cmd.$db, body, stats, preference, explaining, plannerOnly))
          const metadataOnly =
            body.collectionUUID == null &&
            ((stats && !stats.stage) || ((ownership || stats) && independentTail(body)))
          const query = catalogQuery(cmd) ?? localQuery(catalog, cmd, selected.length === 1)
          const scan =
            op === 'find' &&
            query &&
            'filter' in query &&
            (group.journal.operations.queryStats.enabled || query.skip)
              ? { docsExamined: 0, keysExamined: 0 }
              : undefined
          if (scan) Reflect.set(cmd, shardScan, scan)
          const roots = metadataOnly
            ? new Map<string, State>()
            : config
              ? new Map([['config', configState(catalog, !!query && 'catalog' in query)]])
              : query
                ? await storage.mount(selected, query, preference, scan)
                : await mount(selected, cmd.autocommit === false, preference)
          readOnly = !!metadataOnly || !!query || config
          if (!readOnly) bindChanges(catalog, roots)
          group.mountPartitions(roots)
          try {
            const before = selected.map((id) => hosts.get(id)!.revision)
            dispatched = true
            if (
              ['update', 'findAndModify', 'findandmodify'].includes(op) &&
              enabledAnalyzer(catalog.history?.queryAnalysis, cmd, cmd.$db)
            )
              Reflect.set(cmd, sampledChanges, [])
            const result = await execute()
            if (catalog.history?.queryAnalysis)
              samples = captureSamples(
                catalog.history.queryAnalysis,
                op === 'aggregate' ? { ...cmd, let: cmd.let ?? {} } : cmd,
                cmd.$db,
                roots.get(cmd.$db)?.get(cmd[op]),
                result,
              )
            if (cmd.writeConcern && !result.writeConcernError) {
              const touched = selected.filter((id, i) => hosts.get(id)!.revision !== before[i])
              wait = acknowledge(
                cmd.writeConcern,
                touched.length ? touched : selected,
                Number(cmd.maxTimeMS ?? 0),
              )
            }
            if (explaining && stats?.stage && parts)
              return statisticsPlan(parts, body.pipeline, plannerOnly)
            const plan = result.queryPlanner
            if (plan?.winningPlan && selected.length) {
              const explainShards = async (ids: string[], request: Doc) => {
                const command = serialize({
                  body: cmd.apiStrict ? { ...request, apiStrict: true } : request,
                  verbosity: cmd.verbosity,
                })
                return Promise.all(
                  ids.map(async (shardName) => {
                    const bytes = await hosts.get(shardName)!.call<Uint8Array>(
                      {
                        action: 'explain',
                        db: cmd.$db,
                        generation: storage.generation(shardName),
                        command,
                      },
                      preference,
                    )
                    const local = deserialize(bytes, {
                      promoteLongs: false,
                      preserveDoubles: 'integral',
                    })
                    return { shardName, local }
                  }),
                )
              }
              const innerOp = Object.keys(body)[0]
              if (
                op === 'explain' &&
                ['update', 'delete', 'findAndModify', 'findandmodify'].includes(innerOp)
              ) {
                const entry = catalog.collections.find(
                  (c) => c._id === cmd.$db + '.' + body[innerOp],
                )
                const owners = !entry
                  ? [primary(catalog, cmd.$db)]
                  : entry.buckets
                    ? [entry.chunks[0].shard]
                    : selected
                // Keep the mounted generation pinned through the final shard request.
                return await routedWritePlan(cmd.$db, body, entry, owners, result, explainShards)
              }
              const stage = selected.length === 1 ? 'SINGLE_SHARD' : 'SHARD_MERGE'
              if (
                cmd.explain?.find &&
                catalog.collections.some(
                  (c) => !c.unsplittable && c._id === cmd.$db + '.' + cmd.explain.find,
                )
              ) {
                const parts = await explainShards(selected, cmd.explain)
                plan.winningPlan = {
                  stage,
                  shards: parts.map(({ shardName, local }) => ({
                    shardName,
                    ...local.queryPlanner,
                  })),
                }
                if (result.executionStats) {
                  const stats = result.executionStats
                  stats.executionStages = {
                    stage,
                    nReturned: stats.nReturned,
                    shards: parts.map(({ shardName, local }) => ({
                      shardName,
                      ...local.executionStats,
                    })),
                  }
                  for (const key of ['totalDocsExamined', 'totalKeysExamined'])
                    stats[key] = parts.reduce(
                      (sum, { local }) => sum + Number(local.executionStats?.[key] ?? 0),
                      0,
                    )
                }
              } else
                plan.winningPlan = {
                  stage,
                  inputStage: plan.winningPlan,
                  shards: selected.map((shardName) => ({ shardName })),
                }
            }
            return result
          } finally {
            selected = []
            dropDB = undefined
            group.mountPartitions(new Map())
          }
        },
        !snapshotRead(cmd)
          ? undefined
          : (cmd.$db === 'config' &&
                op !== 'dbStats' &&
                op !== 'dbstats' &&
                op !== 'validateDBMetadata') ||
              clusterCommands.has(op)
            ? catalogOnly
            : (catalog) => targets(catalog, cmd, names),
      )
    let response: Doc
    for (;;) {
      try {
        response = await dispatch()
        break
      } catch (error) {
        // Only retry selection, before any driver command has run. Let a
        // returning voter enter the same queue while the read is waiting.
        if (
          dispatched ||
          !Number.isSafeInteger(timeout) ||
          timeout <= 0 ||
          timeout > 2147483647 ||
          !(error instanceof MongoError) ||
          error.code !== 133 ||
          ![
            'find',
            'distinct',
            'count',
            'aggregate',
            'explain',
            'dbStats',
            'dbstats',
            'listDatabases',
            'validateDBMetadata',
          ].includes(op)
        )
          throw error
        const remaining = deadline - Date.now()
        if (remaining <= 0) throw new MongoError(50, 'Operation exceeded time limit')
        await new Promise((resolve) => setTimeout(resolve, Math.min(20, remaining)))
      }
    }
    // A read may hold an immutable generation. Release that snapshot before
    // adding samples to the latest committed catalog under the writer lock.
    if (samples.length)
      await coordinated(async () => {
        const latest = storage.catalog
        const queryAnalysis = appendSamples(latest.history?.queryAnalysis, samples)
        if (!queryAnalysis) return
        const history = { ...group.journal.prepareCommit([]), queryAnalysis }
        await storage.publish({ ...latest, history }, new Map(), [])
        group.journal.publish(history, new Map())
      }).catch(() => {
        /* Sampling cannot turn a committed user operation into a failure. */
      })
    if (wait) {
      waitingForCopies++
      try {
        const error = await wait()
        if (error) response.writeConcernError = error
      } finally {
        waitingForCopies--
      }
    }
    return response
  }
  try {
    await group.loadStore({
      reserve: undefined,
      async load() {
        return { states: new Map(), history: storage.catalog.history }
      },
      async save(states, history) {
        check(
          !readOnly && selected.length && !states.get('config')?.size,
          'Read-only router snapshot',
          20,
        )
        complete = undefined
        return storage.save(states, history, selected, dropDB)
      },
      close: async () => {},
    })
    const listener = await listen(
      {
        client,
        host,
        port,
        database,
        tls,
        compressors,
        requireApiVersion,
        auth,
        transactions: true,
        retryWrites: false,
      },
      fixtures,
      undefined,
      route,
    )
    const members: ShardServer[] = [...hosts.values()].map((h) => {
      const id = h.id
      function run<T>(work: () => Promise<T>, resume?: () => void, scope?: SnapshotTargets) {
        return coordinated(
          () => {
            check(!closing, 'Router closed', 91)
            check(
              !storage.uncertain,
              'Reopen the router to resolve the interrupted shard decision',
              91,
            )
            return work()
          },
          scope,
          resume,
        )
      }
      const copies: ShardReplicaMember[] = h.members.map((m) =>
        Object.freeze({
          id: m.id,
          tags: m.tags,
          get directory() {
            return m.host.directory
          },
          address: m.host.address,
          get pid() {
            return m.host.pid
          },
          get online() {
            return h.online(m)
          },
          get primary() {
            return h.primary() === m
          },
          get secondary() {
            return h.online(m) && h.primary() !== m
          },
          get reads() {
            return m.reads
          },
          stop: () => run(() => h.stopMember(m.id)),
          restart: () =>
            run(
              () => h.restartMember(m.id),
              () => h.resume(m.id),
            ),
          stats: () =>
            run(
              () => h.stats(m.id),
              undefined,
              () => [id],
            ),
        }),
      )
      return {
        id,
        directory: h.directory,
        members: Object.freeze(copies),
        get primary() {
          const m = h.primary()
          return m && copies[m.id]
        },
        get term() {
          return h.term
        },
        stepDown: () => run(h.stepDown),
        get pid() {
          return h.pid
        },
        stop: () => run(h.pause),
        restart: () =>
          run(
            () => h.open(storage.generation(id)),
            () => h.resume(),
          ),
        stats: () =>
          run(
            () => h.call({ action: 'stats', generation: storage.generation(id) }),
            undefined,
            () => [id],
          ),
      }
    })
    const timer = setInterval(async () => {
      if (closing || ticking || (!storage.enter && storage.catalog.balancing === false)) return
      ticking = true
      try {
        await runBalancerRound()
      } catch (error) {
        if (!closing) onBalancerError?.(error)
      } finally {
        ticking = false
      }
    }, balancerIntervalMS)
    timer.unref()
    let refreshing: Promise<void> | undefined
    const reconnect =
      networkShards &&
      setInterval(
        () => {
          if (closing || refreshing || storage.uncertain) return
          if (storage.enter) {
            if (group.journal.waiters.size || waitingForCopies)
              refreshing = coordinated(async () => {}, waitingForCopies ? undefined : catalogOnly)
                .catch((error) => {
                  if (!closing) onBalancerError?.(error)
                })
                .finally(() => {
                  refreshing = undefined
                })
            return
          }
          const schedule = (work: () => Promise<void>) =>
            queue.run(async () => {
              if (!closing && !storage.uncertain) await work()
            })
          refreshing = Promise.allSettled([...hosts.values()].map((h) => h.refresh(schedule)))
            .then((results) => {
              for (const result of results)
                if (!closing && result.status === 'rejected') onBalancerError?.(result.reason)
            })
            .finally(() => {
              refreshing = undefined
            })
        },
        networkShards.reconnectIntervalMS ?? (storage.enter ? 100 : 1000),
      )
    reconnect?.unref()
    return {
      runBalancerRound,
      listDatabases,
      validateDBMetadata: (options: ValidateDBMetadataOptions) =>
        coordinated(() => readMetadata(metadataOptions(options)), allShards),
      dbStats: (db: string, options: DatabaseStatsOptions = {}) =>
        coordinated(() => readDatabaseStats(db, options), allShards),
      shardedDataDistribution: () => coordinated(() => readDistribution(), allShards),
      uri: listener.uri
        .replace('?directConnection=true&', '?')
        .replace('?directConnection=true', ''),
      port: listener.port,
      shards: members,
      config: storage.config,
      close() {
        clearInterval(timer)
        clearInterval(reconnect)
        return (closing ??= (async () => {
          try {
            await listener.close()
          } finally {
            await queue.pending
            try {
              await client.close()
            } finally {
              await storage.close()
            }
          }
        })())
      },
    }
  } catch (e) {
    try {
      await client.close()
    } finally {
      await storage.close()
    }
    throw e
  }
}
