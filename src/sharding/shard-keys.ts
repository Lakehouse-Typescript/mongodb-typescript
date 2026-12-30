import { randomInput, sampleRows } from '../aggregation/sample.js'
import { expectUUID } from '../catalog/collection-uuid.js'
import { expandedCollation, type Collation } from '../query/options.js'
import { Long, MaxKey, MinKey, ObjectId, UUID } from '../bson/bson.js'
import { addIndex, copyTable, type State, type Table } from '../indexes/indexes.js'
import { check, compare, equal, numeric, object, type Doc } from '../values.js'
import { extract, initialChunks, validateKey, type Routing, type Chunk } from './shard-key.js'
import { ranges, zoneFor, type ZoneRange } from './shard-zones.js'
import type { ShardCatalog } from './shard-catalog.js'
import type { Mutation } from '../change-streams/changes.js'

export function validateIndexes(t: Table, r: Routing, mode?: 'empty' | 'refine' | 'reshard') {
  check(!t.options.capped && !t.options.viewOn && !t.series, 'Expected a regular collection', 72)
  check(
    !t.options.collation || t.options.collation.locale === 'simple',
    'Sharding requires simple collation',
    72,
  )
  const fields = Object.keys(r.key)
  let found = false
  for (const index of t.indexes.values()) {
    const spec = index.spec
    const prefix = equal(Object.keys(spec.key).slice(0, fields.length), fields)
    if ((spec.unique || spec.prepareUnique) && spec.name !== '_id_' && !spec.clustered)
      check(prefix, 'Unique index must start with the shard key', 72)
    if (
      prefix &&
      fields.every((k, i) => spec.key[k] === r.key[k] && !index.multiKeyPaths[i].length) &&
      (mode !== 'refine' || index.multiKeyPaths.every((path) => !path.length)) &&
      !spec.sparse &&
      !spec.partialFilterExpression &&
      (!spec.collation || spec.collation.locale === 'simple') &&
      (!r.unique || (spec.unique && fields.length === Object.keys(spec.key).length))
    )
      found = true
  }
  if (!found && (mode === 'reshard' || (mode === 'empty' && !t.docs.size)))
    addIndex(t, r.key, r.unique ? { unique: true } : {})
  else check(found, 'Expected an index that starts with the shard key', 72)
}

function refine(c: ShardCatalog, r: Routing, table: Table, key: Doc) {
  const prefix = Object.entries(r.key)
  check(
    equal(Object.entries(key).slice(0, prefix.length), prefix),
    'New key must extend the current shard key',
    72,
  )
  if (equal(key, r.key)) return
  r.key = key
  validateIndexes(table, r, 'refine')
  const suffix = Object.keys(key).slice(prefix.length)
  function extend(point: Doc) {
    // Internal split points include every suffix of the original lower
    // bound. Only the global upper bound ends with MaxKey.
    const high = Object.values(point).every((v) => v instanceof MaxKey)
    return {
      ...point,
      ...Object.fromEntries(suffix.map((k) => [k, high ? new MaxKey() : new MinKey()])),
    }
  }
  for (const chunk of r.chunks) {
    chunk.min = extend(chunk.min)
    chunk.max = extend(chunk.max)
    delete chunk.jumbo
  }
  for (const zone of ranges(c, r._id)) {
    zone.min = extend(zone.min)
    zone.max = extend(zone.max)
  }
}

const fields = new Set([
  'reshardCollection',
  'key',
  'unique',
  'forceRedistribution',
  'numInitialChunks',
  'zones',
  'shardDistribution',
  'collation',
  'collectionUUID',
  'lsid',
  'txnNumber',
  'comment',
  'maxTimeMS',
  'readConcern',
  'writeConcern',
  'apiVersion',
  'apiStrict',
  'apiDeprecationErrors',
  'clientOperationKey',
  'databaseVersion',
  'shardVersion',
])

function validateOptions(cmd: Doc) {
  for (const k of Object.keys(cmd))
    check(k.startsWith('$') || fields.has(k), 'Unknown reshardCollection field ' + k, 40415)
  for (const k of ['unique', 'forceRedistribution'])
    if (Object.hasOwn(cmd, k)) check(typeof cmd[k] === 'boolean', 'Expected boolean ' + k, 14)
  for (const k of ['zones', 'shardDistribution'])
    if (Object.hasOwn(cmd, k)) check(Array.isArray(cmd[k]), 'Expected array ' + k, 14)
  if (Object.hasOwn(cmd, 'numInitialChunks'))
    check(numeric(cmd.numInitialChunks), 'Expected number of chunks', 14)
  if (Object.hasOwn(cmd, 'collation')) {
    check(object(cmd.collation), 'Expected collation document', 14)
    check(Object.hasOwn(cmd.collation, 'locale'), 'Missing collation locale', 40414)
    expandedCollation(cmd.collation as Collation)
    check(cmd.collation.locale === 'simple', 'Resharding requires simple collation')
  }
  check(!cmd.unique, 'The unique field must be false')
}

function zoneRanges(ns: string, key: Doc, input: Doc[]): ZoneRange[] {
  const zones = input
    .map((z) => {
      check(object(z), 'Expected zone document', 14)
      for (const k of ['zone', 'min', 'max'])
        check(Object.hasOwn(z, k), 'Missing zone field ' + k, 40414)
      check(
        typeof z.zone === 'string' && object(z.min) && object(z.max),
        'Expected a zone name and bounds',
        14,
      )
      for (const point of [z.min, z.max])
        check(
          equal(Object.keys(point), Object.keys(key)),
          'Expected zone bound to match shard key',
          16634,
        )
      check(compare(z.min, z.max) < 0, 'Invalid zone range')
      return { _id: new ObjectId(), ns, tag: z.zone, min: z.min, max: z.max }
    })
    .sort((a, b) => compare(a.min, b.min))
  for (let i = 1; i < zones.length; i++)
    check(compare(zones[i - 1].max, zones[i].min) <= 0, 'Zone ranges must not overlap')
  return zones
}

function distribution(c: ShardCatalog, key: Doc, input: Doc[] | undefined, all: Chunk) {
  if (!input) return { shards: c.shards.map((s) => s._id) }
  check(input.length, 'Expected at least one shard', 72)
  const shards = new Set<string>()
  const chunks: Chunk[] = []
  for (const item of input) {
    check(object(item), 'Expected shard distribution document', 14)
    for (const k of Object.keys(item))
      check(['shard', 'min', 'max'].includes(k), 'Unexpected shard distribution field ' + k, 40415)
    check(Object.hasOwn(item, 'shard'), 'Missing shard', 40414)
    const { shard, min, max } = item
    check(typeof shard === 'string', 'Expected shard name', 14)
    check(
      c.shards.some((s) => s._id === shard),
      'Unknown recipient shard',
      70,
    )
    shards.add(shard)
    check((min === undefined) === (max === undefined), 'Specify both range bounds', 72)
    if (min === undefined) continue
    for (const point of [min, max]) {
      check(object(point), 'Expected range document', 14)
      check(equal(Object.keys(point), Object.keys(key)), 'Range must match new shard key', 72)
    }
    check(compare(min, max) < 0, 'Invalid shard distribution range', 72)
    chunks.push({ _id: new ObjectId(), min, max, shard })
  }
  if (!chunks.length) {
    check(shards.size === input.length, 'Duplicate recipient shard', 72)
    return { shards: [...shards] }
  }
  check(chunks.length === input.length, 'Expected bounds on every range', 72)
  const ordered = chunks.every((chunk, i) => !i || compare(chunks[i - 1].min, chunk.min) < 0)
  chunks.sort((a, b) => compare(a.min, b.min))
  let previous = all.min
  for (const chunk of chunks) {
    check(equal(chunk.min, previous), 'Shard ranges must be contiguous from the global minimum', 72)
    previous = chunk.max
  }
  check(equal(previous, all.max), 'Shard ranges must end at the global maximum', 72)
  check(ordered, 'Ranges must be supplied in ascending order', 9)
  return { shards: [...shards], chunks }
}

// Match the ten-row sampling interval without materializing every key
// on large collections. The random cursor reads only the chosen ranks.
export const samplesPerChunk = 10
export function sampleKeys(table: Table, key: Doc, count: number) {
  const size = Math.min(table.docs.size, count * samplesPerChunk)
  const spec = { size }
  const rows =
    randomInput(table, [{ $sample: spec }], size, false)?.rows ??
    sampleRows(Array.from(table.docs.values()), spec, {}, [], size)
  return rows.map((row) => extract(key, row)).sort((a, b) => compare(a, b))
}

function sampledChunks(
  c: ShardCatalog,
  table: Table,
  key: Doc,
  all: Chunk,
  shards: string[],
  zones: ZoneRange[],
  count: number,
) {
  check(count >= 0, 'Sample size must be nonnegative', 28747)
  check(count > 0, 'numInitialChunks must be positive', 4952602)
  const edges = [all.min, all.max, ...zones.flatMap((z) => [z.min, z.max])].sort((a, b) =>
    compare(a, b),
  )
  const points = edges.filter((p, i) => !i || !equal(p, edges[i - 1]))
  if (points.length <= count) {
    const values = sampleKeys(table, key, count)
    const needed = count + 1 - points.length
    const extra: Doc[] = []
    let j = 0
    for (let i = 0; i < values.length && extra.length < needed; i += samplesPerChunk) {
      const point = values[Math.min(values.length, i + samplesPerChunk) - 1]
      while (j < points.length && compare(points[j], point) < 0) j++
      if (j < points.length && !equal(points[j], point) && !equal(extra.at(-1), point))
        extra.push(point)
    }
    check(
      extra.length >= needed,
      'Insufficient shard key cardinality for ' + count + ' chunks',
      4952606,
    )
    for (const point of extra) points.push(point)
    points.sort((a, b) => compare(a, b))
  }
  const loads = new Map(shards.map((id) => [id, 0]))
  const chunks: Chunk[] = []
  for (let i = 1; i < points.length; i++) {
    const chunk = { _id: new ObjectId(), min: points[i - 1], max: points[i], shard: '' }
    const zone = zoneFor(chunk, zones)
    const choices = zone
      ? shards.filter((id) => c.shards.find((s) => s._id === id)?.tags?.includes(zone.tag))
      : shards
    check(choices.length, 'No recipient shard satisfies the zone', 405)
    chunk.shard = choices.reduce((a, b) => (loads.get(a)! <= loads.get(b)! ? a : b))
    loads.set(chunk.shard, loads.get(chunk.shard)! + 1)
    chunks.push(chunk)
  }
  return chunks
}

export function changeShardKey(
  c: ShardCatalog,
  r: Routing | undefined,
  state: State,
  cmd: Doc,
  db: string,
  coll: string,
  changes: Mutation[],
) {
  const refining = Object.keys(cmd)[0] === 'refineCollectionShardKey'
  check(Object.hasOwn(cmd, 'key'), 'Missing shard key', 40414)
  const key = cmd.key
  check(object(key), 'Expected shard key document', 14)
  if (!refining) validateOptions(cmd)
  else if (Object.hasOwn(cmd, 'enforceUniquenessCheck'))
    check(
      typeof cmd.enforceUniquenessCheck === 'boolean',
      'Expected boolean enforceUniquenessCheck',
      14,
    )
  validateKey(key, false)
  if (Object.hasOwn(cmd, 'collectionUUID')) {
    check(cmd.collectionUUID instanceof UUID, 'Expected collection UUID', 14)
    expectUUID(state, { db, coll }, cmd.collectionUUID)
  }
  const current = state.get(coll)
  check(
    current && !current.options.viewOn && (refining ? !current.series : r),
    'Expected a tracked collection',
    26,
  )
  check(r && !r.unsplittable, 'Expected a sharded collection', 118)
  const oldShardKey = r.key
  const namespace = { db, coll, collectionUUID: r.uuid }
  if (refining) {
    refine(c, r, current, key)
    changes.push({
      ...namespace,
      operationType: 'refineCollectionShardKey',
      operationDescription: { shardKey: key, oldShardKey },
    })
    return current
  }

  check(
    cmd.zones !== undefined || !ranges(c, r._id).length,
    'Must specify zones for an already zoned collection',
  )
  const [all] = initialChunks(key, c.shards[0]._id, [c.shards[0]._id], false)
  const unchanged = equal(key, oldShardKey) && !cmd.forceRedistribution
  const plan = distribution(
    c,
    key,
    unchanged && !cmd.shardDistribution?.length ? undefined : cmd.shardDistribution,
    all,
  )
  if (unchanged) return current
  const zones = zoneRanges(r._id, key, cmd.zones ?? [])
  const count = Math.trunc(Number(cmd.numInitialChunks ?? 90))
  const next = copyTable(current)
  r.chunks = plan.chunks ?? sampledChunks(c, current, key, all, plan.shards, zones, count)
  for (const zone of zones)
    check(
      c.shards.some((s) => s.tags?.includes(zone.tag)),
      'No shard assigned to zone',
      405,
    )
  c.zones = [...(c.zones ?? []).filter((z) => z.ns !== r._id), ...zones]
  r.key = key
  r.unique = false
  r.uuid = next.uuid = new UUID()
  validateIndexes(next, r, 'reshard')
  changes.push({
    ...namespace,
    operationType: 'reshardCollection',
    operationDescription: {
      reshardUUID: r.uuid,
      shardKey: key,
      oldShardKey,
      unique: false,
      ...(cmd.numInitialChunks !== undefined && { numInitialChunks: Long.fromNumber(count) }),
      ...(zones.length && { zones: zones.map(({ min, max, tag }) => ({ min, max, zone: tag })) }),
    },
  })
  return next
}
