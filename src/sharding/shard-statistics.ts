import { scaleFactor } from '../aggregation/window/statistics.js'
import { unionStage } from '../query/explain.js'
import { Long } from '../bson/bson.js'
import { primary, type ShardCatalog } from './shard-catalog.js'
import { placementNamespace } from './shard-key.js'
import { object, type Doc } from '../values.js'

export function statisticsRequest(command: Doc) {
  const op = Object.keys(command)[0]
  const name = command[op]
  if (typeof name !== 'string') return
  if (op === 'collStats' || op === 'collstats')
    return { name, scale: command.scale === false ? 1 : scaleFactor(command.scale, 'router') }
  if (op !== 'aggregate' || !Array.isArray(command.pipeline)) return
  const stage = command.pipeline[0]
  if (
    object(stage) &&
    Object.keys(stage).length === 1 &&
    ('$collStats' in stage || '$indexStats' in stage)
  )
    return { name, stage }
}
export function statsOwners(c: ShardCatalog, db: string, name: string) {
  const ns = db + '.' + name
  const route = c.collections.find((r) => r._id === ns || placementNamespace(r) === ns)
  const ids = route ? [...new Set(route.chunks.map((chunk) => chunk.shard))] : [primary(c, db)]
  return { ids, route }
}

export function statisticsPlan(
  parts: { id: string; host: string; rows: Doc[] }[],
  pipeline: Doc[],
  plannerOnly: boolean,
) {
  const [first, ...tail] = pipeline
  const split = parts.length > 1
  const options = first.$collStats
  const source = options
    ? {
        $collStats: {
          ...options,
          ...(options.storageStats && {
            storageStats: {
              verbose: false,
              waitForLock: true,
              numericOnly: false,
              ...options.storageStats,
            },
          }),
        },
      }
    : first
  const shardsPart = [source]
  const mergerPart: Doc[] = [{ $mergeCursors: {} }]
  for (const step of tail) {
    const local =
      !split ||
      (mergerPart.length === 1 &&
        ['$match', '$sort', '$project', '$set', '$addFields', '$unset'].includes(
          Object.keys(step)[0],
        ))
    ;(local ? shardsPart : mergerPart).push(unionStage(step))
  }
  return {
    ...(split && { mergeType: 'mongos' }),
    splitPipeline: split ? { shardsPart, mergerPart } : null,
    shards: Object.fromEntries(
      parts.map(({ id, host, rows }) => [
        id,
        {
          host,
          explainVersion: '1',
          stages: plannerOnly
            ? shardsPart
            : [{ ...source, nReturned: Long.fromNumber(rows.length) }, ...shardsPart.slice(1)],
        },
      ]),
    ),
  }
}

export function mergeStats(c: ShardCatalog, db: string, name: string, shards: Record<string, Doc>) {
  const { route } = statsOwners(c, db, name)
  const sharded = !!route && !route.unsplittable
  const rows = Object.values(shards)
  const first = rows[0]
  const sum = (field: string) => rows.reduce((n, r) => n + Number(r[field] ?? 0), 0)
  const count = sum('count')
  // Each owner applies scale and truncates its average before the router
  // combines the results. A collection-wide division loses that distinction.
  const weighted = rows.reduce((n, r) => n + (r.avgObjSize ?? 0) * (r.count ?? 0), 0)
  const indexes = new Map<string, number>()
  for (const row of rows)
    for (const [key, size] of Object.entries(row.indexSizes))
      indexes.set(key, (indexes.get(key) ?? 0) + Number(size))
  return {
    sharded,
    ...(!sharded && { primary: primary(c, db) }),
    ...(first.capped !== undefined && { capped: first.capped }),
    ...(first.timeseries
      ? {
          timeseries: {
            bucketsNs: first.timeseries.bucketsNs,
            bucketCount: first.timeseries.bucketCount,
            avgBucketSize: first.timeseries.avgBucketSize ?? 0,
          },
        }
      : { count }),
    indexDetails: {},
    ns: db + '.' + name,
    size: sum('size'),
    storageSize: sum('storageSize'),
    totalIndexSize: sum('totalIndexSize'),
    totalSize: sum('totalSize'),
    indexSizes: Object.fromEntries(indexes),
    avgObjSize: count ? weighted / count : 0,
    maxSize: Long.fromNumber(Number(first.maxSize ?? 0)),
    nindexes: first.nindexes,
    scaleFactor: first.scaleFactor,
    nchunks: route?.chunks.length ?? 1,
    shards,
  }
}
