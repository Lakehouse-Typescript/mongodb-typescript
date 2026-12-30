import { secondaryCount } from '../../catalog/clustered.js'
import { cacheStats } from '../../query/planning/plan-cache.js'
import { expandedCollation } from '../../query/options.js'
import { decimalInteger } from '../../expressions/convert-numeric.js'
import type { Access } from '../../database.js'
import { calculateObjectSize, Decimal128, Long } from '../../bson/bson.js'
import type { CappedLimit } from '../../catalog/capped.js'
import type { Index, State, Table } from '../../indexes/indexes.js'
import { Metrics, now } from '../../metrics.js'
import { metadataPath } from '../../timeseries/timeseries.js'
import { check, numeric, object, type Doc } from '../../values.js'

// A server may mount an embedded database under another name.
export const statisticsHost = Symbol('statisticsHost')
export const routedStatistics = Symbol('routedStatistics')
export const mountedDatabase = Symbol('mountedDatabase')
export interface StatsContext {
  db: string
  host: string
  transaction: boolean
  explain: boolean
}
export function statsContext(access: Access, options: object = {}, explain = false): StatsContext {
  return {
    db: Reflect.get(options, mountedDatabase) ?? access.databaseName(),
    host: Reflect.get(options, statisticsHost) ?? 'embedded',
    transaction: access.inTransaction(),
    explain,
  }
}
export interface DatabaseStatsOptions {
  scale?: CappedLimit
  freeStorage?: boolean
}

// Keep the exact integer until the report is built. Shards divide by a
// double, while mongos takes the low 32 bits of the original signed long.
export function statisticsScale(value?: CappedLimit, routed = false) {
  if (value == null) return 1n
  check(numeric(value), 'Expected a numeric scale', routed ? 4390201 : 14)
  const code = routed ? 4390200 : 2
  const n = Number(value)
  const max = Long.MAX_VALUE.toBigInt()
  let factor: bigint
  if (value instanceof Long) factor = value.toBigInt()
  else if (n === Infinity) return max
  else if (value instanceof Decimal128) factor = decimalInteger(value, 'nearest', code)
  else {
    check(n >= 1, 'Invalid scale', code)
    factor = BigInt(Math.trunc(n))
  }
  check(factor >= 1n, 'Invalid scale', code)
  return factor > max ? max : factor
}

export function scaleFactor(value?: CappedLimit, kind: 'collection' | 'router' = 'collection') {
  return Math.min(Number(statisticsScale(value, kind === 'router')), 0x7fffffff)
}

export function listedIndex(
  { spec, geo }: Index,
  expiration?: import('../../catalog/ttl.js').Expiration,
) {
  if (spec.clustered) {
    const { key, name } = spec
    const collation = spec.collation && expandedCollation(spec.collation)
    const listed: typeof spec = {
      key,
      name,
      unique: true,
      ...(collation && { collation }),
      ...(expiration !== undefined && { expireAfterSeconds: Number(expiration) }),
      clustered: true,
    }
    return listed
  }
  const listed = { ...spec }
  if (spec.collation) {
    const collation = expandedCollation(spec.collation)
    if (collation) listed.collation = collation
    else delete listed.collation
  }
  if (spec.name === '_id_') delete listed.unique
  if (geo?.measurement) listed['2dsphereIndexVersion'] = 3
  return listed
}

// Measure a BSON tuple and its 64-bit record locator for each posting.
// Cache the result on this snapshot until an index key changes.
function postingSize(tuple: any[]) {
  // The one-letter field and enclosing BSON document add exactly eight bytes.
  return calculateObjectSize({ k: tuple })
}
function indexBytes(index: Index) {
  if (index.byteSize !== undefined) return index.byteSize
  let bytes = 0
  for (const [, ids] of index.buckets) for (const [, tuple] of ids) bytes += postingSize(tuple)
  return (index.byteSize = bytes)
}

export function dataBytes(t: Table) {
  if (!t.series) return t.dataSize
  let size = 0
  for (const bucket of t.series.pack(t.options.timeseries!, t.docs))
    size += calculateObjectSize(bucket)
  return size
}

function count(t: Table) {
  return t.series?.buckets.size ?? t.docs.size
}

function collectionCounts(
  t: Table | undefined,
  ns: string,
  n: number,
  bytes: number,
): {
  count?: number
  avgObjSize?: number
  timeseries?: {
    bucketsNs: string
    bucketCount: number
    avgBucketSize?: number
    numActiveBuckets: number
  }
} {
  if (!t?.series) return { count: n, ...(n && { avgObjSize: Math.floor(bytes / n) }) }
  return {
    timeseries: {
      bucketsNs: ns.includes('.system.buckets.') ? ns : ns.replace('.', '.system.buckets.'),
      bucketCount: n,
      ...(n && { avgBucketSize: Math.floor(bytes / n) }),
      numActiveBuckets: t.series.activeCount,
    },
  }
}

export function collectionStats(t: Table | undefined, ns: string, scale?: CappedLimit) {
  const factor = scaleFactor(scale)
  check(!t?.options.viewOn, 'Cannot get storage statistics for a view', 166)
  const scaled = (size: number) => {
    const n = Math.floor(size / factor)
    return n > 0x7fffffff ? Long.fromNumber(n) : n
  }
  const n = t ? count(t) : 0
  const bytes = t ? dataBytes(t) : 0
  const sizes = Array.from(
    [...(t?.indexes.values() ?? [])].filter((i) => !i.spec.clustered),
    (index) => [index.spec.name, indexBytes(index)] as const,
  )
  const indexSize = sizes.reduce((sum, [, size]) => sum + size, 0)
  return {
    ns,
    size: scaled(bytes),
    ...collectionCounts(t, ns, n, bytes),
    numOrphanDocs: 0,
    storageSize: scaled(bytes),
    ...(t && { freeStorageSize: 0, capped: !!t.options.capped, indexBuilds: [] as string[] }),
    ...(t?.options.capped && { max: t.options.max ?? 0, maxSize: scaled(Number(t.options.size)) }),
    nindexes: t?.indexes.size ?? 0,
    totalIndexSize: scaled(indexSize),
    indexSizes: Object.fromEntries(sizes.map(([name, size]) => [name, scaled(size)])),
    totalSize: scaled(bytes + indexSize),
    scaleFactor: factor,
  }
}

export function databaseStats(state: State, db: string, options: DatabaseStatsOptions) {
  const factor = Number(statisticsScale(options.scale))
  const free = options.freeStorage
  check(
    free == null || typeof free === 'boolean' || numeric(free),
    'Expected a boolean freeStorage option',
    14,
  )
  let objects = 0,
    collections = 0,
    views = 0,
    indexes = 0,
    dataSize = 0,
    indexSize = 0
  for (const t of state.values()) {
    if (t.options.viewOn || t.series) views++
    if (t.options.viewOn) continue
    collections++
    objects += count(t)
    dataSize += dataBytes(t)
    indexes += secondaryCount(t)
    for (const index of t.indexes.values())
      if (!index.spec.clustered) indexSize += indexBytes(index)
  }
  return {
    db,
    collections: Long.fromNumber(collections),
    views: Long.fromNumber(views),
    objects: Long.fromNumber(objects),
    avgObjSize: objects ? dataSize / objects : 0,
    dataSize: dataSize / factor,
    storageSize: dataSize / factor,
    indexes: Long.fromNumber(indexes),
    indexSize: indexSize / factor,
    totalSize: (dataSize + indexSize) / factor,
    scaleFactor: Long.fromNumber(factor),
    ...(Number(free)
      ? { freeStorageSize: 0, indexFreeStorageSize: 0, totalFreeStorageSize: 0 }
      : {}),
  }
}

export function bucketSpec(index: Index) {
  const spec = listedIndex(index)
  const { metaField: meta, timeField } = index.series!
  let original = false
  const key: Doc = {}
  for (const [path, order] of Object.entries(spec.key)) {
    if (metadataPath(path, meta)) key['meta' + path.slice(meta!.length)] = order
    else {
      if (path !== timeField) original = true
      if (order === '2dsphere') key['data.' + path] = '2dsphere_bucket'
      else
        for (const side of order === -1 ? ['max', 'min'] : ['min', 'max'])
          key['control.' + side + '.' + path] = order
    }
  }
  return { ...spec, key, ...(original && { originalSpec: { ...index.spec, v: 2 as const } }) }
}

function validateOptions(options: Doc) {
  check(object(options), 'Expected $collStats options', 5447000)
  for (const [name, value] of Object.entries(options)) {
    check(
      ['storageStats', 'latencyStats', 'count', 'queryExecStats'].includes(name),
      'Unknown $collStats option ' + name,
      40415,
    )
    if (value == null) continue
    check(object(value), 'Expected an object for ' + name, 14)
    if (name === 'count' || name === 'queryExecStats')
      check(!Object.keys(value).length, 'Expected an empty object', 31170)
    if (name === 'storageStats') scaleFactor(value.scale)
    for (const [key, flag] of Object.entries(value)) {
      if (name === 'latencyStats') check(key === 'histograms', 'Unknown latencyStats option', 40415)
      if (name === 'latencyStats' || ['verbose', 'waitForLock', 'numericOnly'].includes(key))
        check(typeof flag === 'boolean', 'Expected a boolean ' + key, 14)
    }
  }
}

export function statsRows(
  state: State,
  name: string | undefined,
  stage: Doc,
  { db, host, transaction, explain }: StatsContext,
  checking = false,
): Doc[] {
  check(name, 'Statistics require a collection', 73)
  check(!transaction, 'Statistics are unavailable in a transaction', 263)
  const buckets = 'system.buckets.'
  const physical = name.startsWith(buckets)
  let t = state.get(name)
  if (!t && physical) {
    const source = state.get(name.slice(buckets.length))
    if (source?.series) t = source
  }
  if (Object.hasOwn(stage, '$planCacheStats')) {
    const arg = stage.$planCacheStats
    check(
      object(arg) && Object.keys(arg).every((k) => k === 'allHosts'),
      'Invalid $planCacheStats options',
      9,
    )
    check(
      !Object.hasOwn(arg, 'allHosts') || typeof arg.allHosts === 'boolean',
      'Expected a boolean allHosts',
      13111,
    )
    check(!arg.allHosts, 'allHosts requires a sharded cluster', 4503200)
    let depth = 0
    while (t?.options.viewOn) {
      check(++depth <= 20, 'View depth exceeded', 166)
      check(!t.options.pipeline?.length, '$planCacheStats must be first', 40602)
      t = state.get(t.options.viewOn)
    }
    if (checking) return []
    check(t, 'Collection does not exist', 50933)
    return cacheStats(t, host)
  }
  if (Object.hasOwn(stage, '$indexStats')) {
    const arg = stage.$indexStats
    check(object(arg) && !Object.keys(arg).length, 'Expected an empty $indexStats object', 28803)
    let depth = 0
    while (t?.options.viewOn) {
      check(++depth <= 20, 'Cyclic view or view depth exceeded', 166)
      check(!t.options.pipeline?.length, '$indexStats must be the first stage', 40602)
      t = state.get(t.options.viewOn)
    }
    if (!t || checking) return []
    const table = t
    return [...t.indexes.values()]
      .filter((i) => !i.spec.clustered)
      .map((index) => {
        const spec = physical && table.series ? bucketSpec(index) : listedIndex(index)
        return {
          name: spec.name,
          key: spec.key,
          host,
          accesses: { ops: Long.fromBigInt(index.usage.ops), since: index.usage.since },
          spec: { v: 2, ...spec },
        }
      })
  }
  const options = stage.$collStats
  validateOptions(options)
  if (checking) return []
  const ns = db + '.' + (t?.series && !physical ? buckets : '') + name
  const row: Doc = { ns, host, localTime: new Date() }
  if (options.latencyStats) {
    row.latencyStats = (t?.metrics ?? new Metrics()).latency(!!options.latencyStats.histograms)
  }
  if (options.count || options.storageStats || options.queryExecStats) {
    check(t, 'Collection not found', 26)
    check(!t.options.viewOn, 'Cannot get statistics for a view', 166)
    // Each requested section acquires a separate collection read in MongoDB.
    if (options.storageStats) {
      const start = now()
      const { ns: _, ...storage } = collectionStats(t, ns, options.storageStats.scale)
      row.storageStats = storage
      if (!explain) t.metrics.reads.record(start)
    }
    if (options.count) {
      const start = now()
      row.count = count(t)
      if (!explain) t.metrics.reads.record(start)
    }
    if (options.queryExecStats) {
      const start = now()
      row.queryExecStats = {
        collectionScans: {
          total: Long.fromBigInt(t.metrics.scans + t.metrics.tails + t.metrics.joinScans),
          nonTailable: Long.fromBigInt(t.metrics.scans),
        },
      }
      if (!explain) t.metrics.reads.record(start)
    }
  }
  return [row]
}
