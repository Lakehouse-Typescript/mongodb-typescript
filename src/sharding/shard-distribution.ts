import type { Routing } from './shard-key.js'
import { check, object, type Doc } from '../values.js'

export interface ShardOwnership {
  shardName: string
  numOrphanedDocs: number
  numOwnedDocuments: number
  ownedSizeBytes: number
  orphanedSizeBytes: number
}
export interface ShardedDataDistribution {
  ns: string
  shards: ShardOwnership[]
}

export const distributionSource = Symbol('distributionSource')
export interface DistributionSource {
  hosts: Record<string, string>
  read(namespace?: string): Promise<ShardedDataDistribution[]>
}

export function exactNamespace(match: unknown) {
  if (!object(match)) return
  const ns = object(match.ns) ? match.ns.$eq : match.ns
  return typeof ns === 'string' ? ns : undefined
}
export function distributionStage(
  stages: Doc[],
  collection: string | undefined,
  db: string,
  routing?: DistributionSource,
) {
  const op = '$shardedDataDistribution'
  const at = stages.findIndex((s) => object(s) && Object.hasOwn(s, op))
  if (at === -1) return
  const spec = stages[at][op]
  check(Object.keys(stages[at]).length === 1, 'Expected one pipeline stage', 40323)
  check(object(spec) && !Object.keys(spec).length, op + ' requires an empty object', 6789100)
  check(routing, op + ' requires a sharded cluster', 6789101)
  check(
    !collection && db === 'admin',
    op + ' requires a collectionless aggregation on admin',
    6789102,
  )
  check(!at || stages[0]?.$documents, 'Expected a collectionless source', 73)
  check(
    !at && !stages.slice(1).some((s) => object(s) && Object.hasOwn(s, op)),
    op + ' must come first',
    40602,
  )
  return routing
}

export interface ShardTotals {
  ns: string
  count: number
  bytes: number
}
export function distribution(
  routes: Routing[],
  reports: Map<string, ShardTotals[]>,
): ShardedDataDistribution[] {
  const totals = new Map(
    Array.from(reports, ([id, rows]) => [id, new Map(rows.map((row) => [row.ns, row]))]),
  )
  const result: ShardedDataDistribution[] = []
  for (const route of routes) {
    if (route.unsplittable) continue
    const ns = route._id
    const owners = new Set(route.chunks.map((c) => c.shard))
    const shards = Array.from(owners, (shardName) => {
      const row = totals.get(shardName)?.get(ns)
      check(row, 'Missing owner statistics for ' + ns, 14)
      // The server multiplies the integral per-shard average by the owned
      // count. Atomic chunk publication leaves no rows on a former owner.
      const average = row.count ? Math.floor(row.bytes / row.count) : 0
      return {
        shardName,
        numOrphanedDocs: 0,
        numOwnedDocuments: row.count,
        ownedSizeBytes: average * row.count,
        orphanedSizeBytes: 0,
      }
    })
    result.push({ ns, shards })
  }
  return result
}

export function distributionPlan(routing: DistributionSource, tail: Doc[]) {
  const fallback = (field: string, value: number | null = 0) => ({
    $ifNull: ['$storageStats.' + field, { $const: value }],
  })
  function ownership(count: string, average: string) {
    return {
      $let: {
        vars: { nOwnedDocs: { $subtract: [count, '$numOrphanDocs'] } },
        in: {
          shardName: '$shard',
          numOrphanedDocs: '$numOrphanDocs',
          numOwnedDocuments: '$$nOwnedDocs',
          ownedSizeBytes: { $multiply: [average, '$$nOwnedDocs'] },
          orphanedSizeBytes: { $multiply: [average, '$numOrphanDocs'] },
        },
      },
    }
  }
  const match = tail[0]?.$match
  const pushed = match && Object.keys(match).length === 1 && Object.hasOwn(match, 'ns')
  const shardsPart = [
    {
      $_internalAllCollectionStats: {
        stats: { storageStats: { verbose: false, waitForLock: true, numericOnly: false } },
        ...(pushed && { match }),
      },
    },
    {
      $project: {
        _id: true,
        ns: true,
        shard: true,
        storageStats: { numOrphanDocs: true },
        count: fallback('count'),
        avgObjSize: fallback('avgObjSize'),
        numOrphanDocs: fallback('numOrphanDocs'),
        timeseries: fallback('timeseries', null),
      },
    },
    {
      $group: {
        _id: '$ns',
        shards: {
          $push: {
            $cond: [
              { $eq: ['$timeseries', { $const: null }] },
              ownership('$count', '$avgObjSize'),
              ownership('$timeseries.bucketCount', '$timeseries.avgBucketSize'),
            ],
          },
        },
      },
    },
  ]
  const mergerPart = [
    { $mergeCursors: {} },
    { $group: { _id: '$$ROOT._id', shards: { $push: '$$ROOT.shards' }, $doingMerge: true } },
    {
      $lookup: {
        from: { db: 'config', coll: 'collections' },
        as: 'matchingShardedCollection',
        localField: '_id',
        foreignField: '_id',
      },
    },
    {
      $match: {
        $and: [
          { matchingShardedCollection: { $not: { $eq: [] } } },
          { 'matchingShardedCollection.unsplittable': { $not: { $eq: true } } },
        ],
      },
    },
    {
      $lookup: {
        from: { db: 'config', coll: 'chunks' },
        as: 'matchingShards',
        localField: 'matchingShardedCollection.uuid',
        foreignField: 'uuid',
        let: {},
        pipeline: [
          { $project: { shard: 1 } },
          { $group: { _id: null, shards: { $addToSet: '$shard' } } },
        ],
      },
    },
    {
      $project: {
        ns: '$_id',
        shards: {
          $filter: {
            input: '$shards',
            as: 'shard',
            cond: {
              $or: [
                { $in: ['$$shard.shardName', { $first: ['$matchingShards.shards'] }] },
                { $ne: ['$$shard.numOrphanedDocs', { $const: 0 }] },
              ],
            },
          },
        },
        _id: false,
      },
    },
    ...tail.slice(pushed ? 1 : 0),
  ]
  return {
    mergeType: 'specificShard',
    splitPipeline: { shardsPart, mergerPart },
    shards: Object.fromEntries(
      Object.entries(routing.hosts).map(([id, host]) => [
        id,
        { host, explainVersion: '1', stages: shardsPart },
      ]),
    ),
  }
}
