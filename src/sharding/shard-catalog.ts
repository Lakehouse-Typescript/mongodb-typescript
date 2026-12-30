import { listSamples } from '../query/query-sampling.js'
import type { NetworkIdentity } from './shard-network.js'
import type { Tags, Pattern } from '../replication/peer-membership.js'
import {
  configure,
  initializeZones,
  moveRange,
  setRange,
  setZone,
  splitAt,
  MiB,
  type ZoneRange,
} from './shard-zones.js'
import { Long, UUID } from '../bson/bson.js'
import { createHash } from 'node:crypto'
import { checkDatabaseName } from '../database.js'
import { changeShardKey, validateIndexes } from './shard-keys.js'
import { copyTable, store, table, type State, type Table } from '../indexes/indexes.js'
import { check, compare, equal, object, type Doc } from '../values.js'
import {
  bound,
  extract,
  initialChunks,
  locate,
  placementNamespace,
  validateKey,
  type Routing,
} from './shard-key.js'
import { created, type Mutation, type History } from '../change-streams/changes.js'

export interface ShardCatalog {
  format: 'mdbts-routing-1'
  epoch?: string
  network?: NetworkIdentity
  replicasPerShard?: number
  replicaTags?: Tags[]
  writeConcernModes?: Record<string, Pattern>
  shards: { _id: string; generation: string; ids: string[]; tags?: string[] }[]
  zones?: ZoneRange[]
  balancing?: boolean
  databases: { _id: string; primary: string }[]
  views: string[]
  collections: Routing[]
  history?: History
}
export type Roots = Map<string, State>
export function primary(c: ShardCatalog, db: string) {
  return c.databases.find((d) => d._id === db)?.primary ?? c.shards[0]._id
}
function shard(c: ShardCatalog, id: string) {
  check(
    c.shards.some((s) => s._id === id),
    'Destination shard does not exist',
    70,
  )
  return id
}
function parts(ns: string) {
  check(typeof ns === 'string' && ns.includes('.'), 'Expected database.collection', 73)
  const db = ns.slice(0, ns.indexOf('.')),
    coll = ns.slice(db.length + 1)
  checkDatabaseName(db)
  check(
    coll &&
      !coll.includes('$') &&
      !coll.includes('\0') &&
      !coll.startsWith('system.') &&
      !['admin', 'config', 'local'].includes(db),
    'Invalid sharded namespace',
    73,
  )
  return { db, coll }
}
export function validateRouting(c: ShardCatalog) {
  check(
    c.format === 'mdbts-routing-1' &&
      Array.isArray(c.shards) &&
      c.shards.length &&
      Array.isArray(c.collections) &&
      Array.isArray(c.databases),
    'Invalid shard catalog',
    14,
  )
  check(
    c.balancing === undefined || typeof c.balancing === 'boolean',
    'Invalid balancing setting',
    14,
  )
  check(c.zones === undefined || Array.isArray(c.zones), 'Invalid zones', 14)
  const tags = new Set<string>()
  for (const member of c.shards) {
    if (member.tags === undefined) continue
    check(
      Array.isArray(member.tags) && member.tags.every((tag) => typeof tag === 'string'),
      'Invalid zone assignments',
      14,
    )
    for (const tag of member.tags) tags.add(tag)
  }
  const previous = new Map<string, Doc>()
  for (const zone of c.zones ?? []) {
    parts(zone.ns)
    const high = previous.get(zone.ns)
    check(
      tags.has(zone.tag) &&
        object(zone.min) &&
        object(zone.max) &&
        equal(Object.keys(zone.min), Object.keys(zone.max)) &&
        compare(zone.min, zone.max) < 0 &&
        (!high || compare(high, zone.min) <= 0),
      'Invalid zone range',
      14,
    )
    previous.set(zone.ns, zone.max)
  }
  for (const d of c.databases) shard(c, d.primary)
  const namespaces = new Set<string>()
  for (const r of c.collections) {
    parts(r._id)
    check(!namespaces.has(r._id), 'Duplicate routing namespace', 14)
    namespaces.add(r._id)
    check(
      r.buckets === undefined || (r.buckets === true && r.unsplittable),
      'Invalid bucket placement',
      14,
    )
    if (r.unsplittable !== undefined)
      check(
        r.unsplittable === true && r.chunks.length === 1 && !r.unique && equal(r.key, { _id: 1 }),
        'Invalid tracked collection placement',
        14,
      )
    if (r.emptyCopies !== undefined) {
      check(Array.isArray(r.emptyCopies), 'Invalid empty collection copies', 14)
      const used = new Set(r.chunks.map((chunk) => chunk.shard))
      for (const copy of r.emptyCopies) {
        check(
          object(copy) &&
            c.shards.some((s) => s._id === copy.shard) &&
            !used.has(copy.shard) &&
            Number.isSafeInteger(copy.indexes) &&
            copy.indexes >= 0 &&
            (copy.unstableIndexes === undefined ||
              (Array.isArray(copy.unstableIndexes) &&
                copy.unstableIndexes.length <= copy.indexes &&
                new Set(copy.unstableIndexes).size === copy.unstableIndexes.length &&
                copy.unstableIndexes.every(
                  (name: unknown) => typeof name === 'string' && name.length,
                ))),
          'Invalid empty collection copy',
          14,
        )
        used.add(copy.shard)
      }
    }
    validateKey(r.key, r.unique)
    check(
      r.chunkSize === undefined ||
        (Number.isInteger(r.chunkSize) && r.chunkSize > 0 && r.chunkSize <= 1024),
      'Invalid range size',
      14,
    )
    for (const flag of [r.noBalance, r.enableAutoMerge, r.permitMigrations, r.defragmentCollection])
      check(
        flag === undefined || typeof flag === 'boolean',
        'Invalid collection balancing setting',
        14,
      )
    const [all] = initialChunks(r.key, c.shards[0]._id, [c.shards[0]._id], false)
    let min = all.min
    for (const chunk of r.chunks) {
      shard(c, chunk.shard)
      check(
        chunk.bytes === undefined || (Number.isSafeInteger(chunk.bytes) && chunk.bytes >= 0),
        'Invalid range byte count',
        14,
      )
      check(
        equal(min, chunk.min) && compare(chunk.min, chunk.max) < 0,
        'Chunk ranges must be contiguous',
        14,
      )
      min = chunk.max
    }
    check(equal(min, all.max), 'Incomplete shard ranges', 14)
  }
}
export function listShards(c: ShardCatalog) {
  return c.shards.map(({ _id, tags }) => ({ _id, host: _id, state: 1, ...(tags && { tags }) }))
}
export function configState(c: ShardCatalog, metadataOnly = false): State {
  const routes = metadataOnly ? [] : c.collections
  const state: State = new Map()
  for (const [coll, docs] of Object.entries({
    ...(c.history?.queryAnalysis && {
      queryAnalyzers: c.history.queryAnalysis.analyzers,
      sampledQueries: metadataOnly ? [] : listSamples(c.history.queryAnalysis),
    }),
    shards: listShards(c),
    databases: c.databases,
    tags: c.zones ?? [],
    settings:
      c.balancing === undefined
        ? []
        : [
            { _id: 'balancer', mode: c.balancing ? 'full' : 'off', stopped: !c.balancing },
            { _id: 'automerge', enabled: c.balancing },
          ],
    collections: routes.map((route) => {
      const {
        uuid,
        key,
        unique,
        unsplittable,
        noBalance,
        chunkSize,
        permitMigrations,
        enableAutoMerge,
        defragmentCollection,
      } = route
      return {
        _id: placementNamespace(route),
        uuid,
        key,
        unique,
        ...(unsplittable && { unsplittable }),
        noBalance: !!noBalance,
        ...(chunkSize && { maxChunkSizeBytes: Long.fromNumber(chunkSize * MiB) }),
        ...(permitMigrations === false && { permitMigrations }),
        ...(enableAutoMerge !== undefined && { enableAutoMerge }),
        ...(defragmentCollection && { defragmentCollection }),
      }
    }),
    chunks: routes.flatMap((r) =>
      r.chunks.map(({ _id, min, max, shard, jumbo }) => ({
        _id,
        min,
        max,
        shard,
        uuid: r.uuid,
        ...(jumbo && { jumbo }),
      })),
    ),
  })) {
    const t = table()
    // The virtual collections have stable identities across routers and restarts.
    if (c.history) {
      const id = createHash('sha256')
        .update(c.history.id + '.config.' + coll)
        .digest()
        .subarray(0, 16)
      id[6] = (id[6] & 15) | 0x80
      id[8] = (id[8] & 63) | 0x80
      t.uuid = new UUID(id)
    }
    if (!metadataOnly) for (const doc of docs) store(t, doc)
    state.set(coll, t)
  }
  return state
}
export const placementCommands = new Set([
  'balancerStart',
  'balancerStop',
  'configureCollectionBalancing',
  'setAllowMigrations',
  'addShardToZone',
  'removeShardFromZone',
  'updateZoneKeyRange',
])
export const clusterCommands = new Set([
  ...placementCommands,
  'balancerStatus',
  'balancerCollectionStatus',
  'moveRange',
  'clearJumboFlag',
  'listShards',
  'enableSharding',
  'movePrimary',
  'moveCollection',
  'shardCollection',
  'refineCollectionShardKey',
  'reshardCollection',
  'split',
  'moveChunk',
  'mergeChunks',
  'unshardCollection',
])
export function administer(
  c: ShardCatalog,
  states: Roots,
  cmd: Doc,
  changes: Mutation[] = [],
): Doc {
  const op = Object.keys(cmd)[0],
    ns = cmd[op]
  if (op === 'balancerStart' || op === 'balancerStop') {
    c.balancing = op === 'balancerStart'
    return {}
  }
  if (op === 'addShardToZone' || op === 'removeShardFromZone') {
    setZone(c, cmd)
    return {}
  }
  if (op === 'enableSharding' || op === 'movePrimary') {
    if (op === 'movePrimary') {
      check(Object.hasOwn(cmd, 'to'), 'Missing movePrimary.to', 40414)
      check(
        typeof cmd.to === 'string' && typeof ns === 'string',
        'Expected database and shard names',
        14,
      )
    }
    checkDatabaseName(ns)
    check(!['admin', 'config', 'local'].includes(ns), 'Reserved database', 73)
    const d = c.databases.find((d) => d._id === ns)
    check(d || op !== 'movePrimary', 'Database not found', 26)
    const to = shard(c, op === 'movePrimary' ? cmd.to : (cmd.primaryShard ?? primary(c, ns)))
    if (d) {
      check(op === 'movePrimary' || d.primary === to, 'Database already has another primary', 48)
      d.primary = to
    } else {
      c.databases.push({ _id: ns, primary: to })
    }
    return {}
  }
  const { db, coll } = parts(ns)
  const r = c.collections.find((r) => r._id === ns)
  if (op === 'updateZoneKeyRange') {
    setRange(c, cmd, r?.unsplittable ? undefined : r)
    return {}
  }
  if (op === 'configureCollectionBalancing' || op === 'setAllowMigrations') {
    check(r && !r.unsplittable, 'Expected a sharded collection', 118)
    configure(r, cmd)
    return {}
  }
  const state = states.get(db) ?? new Map<string, Table>()
  const current = state.get(coll)
  if (op === 'refineCollectionShardKey' || op === 'reshardCollection') {
    state.set(coll, changeShardKey(c, r, state, cmd, db, coll, changes))
    return {}
  }
  if (op === 'moveCollection' || op === 'unshardCollection') {
    const move = op === 'moveCollection'
    check(!move || Object.hasOwn(cmd, 'toShard'), 'Missing destination shard', 40414)
    if (Object.hasOwn(cmd, 'toShard'))
      check(typeof cmd.toShard === 'string', 'Expected a shard name', 14)
    check(
      current && !current.options.viewOn && (move ? !r || r.unsplittable : r),
      'Expected an eligible collection',
      26,
    )
    const owner = r?.chunks[0].shard ?? primary(c, db)
    // MongoDB registers the source before looking up a requested destination.
    // A missing shard therefore leaves a tracked collection on its original owner.
    const missing = move && !r && !c.shards.some((s) => s._id === cmd.toShard)
    const to = missing ? owner : shard(c, cmd.toShard ?? owner)
    if (r?.unsplittable) {
      if (owner === to) return {}
      check(move, 'Use moveCollection to change an unsharded collection owner', 118)
    }
    // A physical move creates a new collection identity. Tracking an
    // existing collection on its current shard preserves that identity.
    const t = copyTable(current)
    if (!move || owner !== to) t.uuid = new UUID()
    state.set(coll, t)
    if (r) c.collections.splice(c.collections.indexOf(r), 1)
    c.zones = c.zones?.filter((z) => z.ns !== ns)
    const key = { _id: 1 }
    c.collections.push({
      _id: ns,
      uuid: t.uuid,
      key,
      unique: false,
      unsplittable: true,
      ...(t.series && { buckets: true }),
      chunks: initialChunks(key, to, [to], false),
    })
    if (missing)
      return {
        ok: 0,
        code: 70,
        codeName: 'ShardNotFound',
        errmsg: 'Shard ' + cmd.toShard + ' not found',
      }
    return {}
  }
  if (op === 'shardCollection') {
    const unique = cmd.unique ?? false
    check(typeof unique === 'boolean', 'Expected boolean unique', 14)
    validateKey(cmd.key, unique)
    if (r && !r.unsplittable) {
      check(
        equal(r.key, cmd.key) && unique === r.unique,
        'Collection already has another shard key',
        23,
      )
      return { collectionsharded: ns }
    }
    check(!cmd.collation || cmd.collation.locale === 'simple', 'Expected simple collation', 72)
    check(!cmd.timeseries, 'Time series sharding is unavailable', 72)
    const t = current ? copyTable(current) : table()
    const chunks = initialChunks(
      cmd.key,
      r?.chunks[0].shard ?? primary(c, db),
      c.shards.map((s) => s._id),
      !t.docs.size,
      cmd.numInitialChunks,
    )
    const entry = { _id: ns, key: cmd.key, unique, uuid: t.uuid, chunks }
    validateIndexes(t, entry, 'empty')
    initializeZones(c, entry, !t.docs.size)
    state.set(coll, t)
    states.set(db, state)
    if (r) c.collections.splice(c.collections.indexOf(r), 1)
    c.collections.push(entry)
    const namespace = { db, coll, collectionUUID: t.uuid }
    if (!current) changes.push({ db, ...created(coll, t) })
    for (const [name, index] of t.indexes) {
      if (name === '_id_' || index.spec.clustered || current?.indexes.has(name)) continue
      changes.push({
        ...namespace,
        operationType: 'createIndexes',
        operationDescription: { indexes: [{ v: 2, ...index.spec }] },
      })
    }
    changes.push({
      ...namespace,
      operationType: 'shardCollection',
      operationDescription: {
        shardKey: cmd.key,
        unique,
        presplitHashedZones: cmd.presplitHashedZones ?? false,
        capped: false,
      },
    })
    return { collectionsharded: ns }
  }
  check(r && !r.unsplittable && current, 'Expected collection ' + ns + ' to be sharded', 118)
  if (op === 'clearJumboFlag') {
    check((cmd.find !== undefined) !== (cmd.bounds !== undefined), 'Specify find or bounds', 72)
    let chunk
    if (cmd.find !== undefined) chunk = locate(r, bound(r.key, cmd.find, true))
    else {
      check(Array.isArray(cmd.bounds) && cmd.bounds.length === 2, 'Expected two bounds')
      chunk = r.chunks.find((x) => equal(x.min, cmd.bounds[0]) && equal(x.max, cmd.bounds[1]))
      check(chunk, 'No chunk with the specified bounds', 51261)
    }
    delete chunk.jumbo
    return {}
  }
  if (op === 'moveRange') {
    moveRange(c, r, cmd)
    return {}
  }
  check(
    [cmd.middle, cmd.find, cmd.bounds].filter((v) => v !== undefined).length === 1,
    'Specify one chunk selector',
  )
  let chunk: Routing['chunks'][number]
  if (cmd.bounds !== undefined) {
    check(Array.isArray(cmd.bounds) && cmd.bounds.length === 2, 'Expected two bounds')
    const [lo, hi] = cmd.bounds.map((b: Doc) => bound(r.key, b))
    chunk = locate(r, lo)
    check(equal(chunk.min, lo), 'Expected exact lower chunk boundary')
    if (op === 'mergeChunks') {
      const start = r.chunks.indexOf(chunk),
        end = r.chunks.findIndex((x) => equal(x.max, hi))
      check(
        end > start && r.chunks.slice(start, end + 1).every((x) => x.shard === chunk.shard),
        'Expected adjacent chunks on one shard',
      )
      chunk.max = hi
      r.chunks.splice(start + 1, end - start)
      return {}
    }
    check(equal(chunk.max, hi), 'Expected exact upper chunk boundary')
  } else {
    check(
      op !== 'mergeChunks' && (op === 'split' || cmd.middle === undefined),
      'Invalid chunk selector',
    )
    chunk = locate(r, bound(r.key, cmd.middle ?? cmd.find, cmd.middle === undefined))
  }
  if (op === 'moveChunk') {
    check(r.permitMigrations !== false || chunk.shard === cmd.to, 'Migrations are blocked', 117)
    chunk.shard = shard(c, cmd.to)
    chunk.changedAt = new Date()
    return { millis: 0 }
  }
  let middle = cmd.middle
  if (middle === undefined) {
    const values = Array.from(current.docs.values(), (row) => extract(r.key, row))
      .filter((k) => locate(r, k) === chunk)
      .sort((a, b) => compare(a, b))
    middle = values[Math.floor(values.length / 2)]
  }
  check(
    object(middle) && compare(chunk.min, middle) < 0 && compare(middle, chunk.max) < 0,
    'Split point must be inside the chunk',
  )
  splitAt(r, middle)
  return {}
}
