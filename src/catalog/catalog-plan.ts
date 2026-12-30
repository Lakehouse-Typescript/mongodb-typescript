import type { ListClusterCatalogOptions } from '../cluster/cluster-catalog.js'
import type { Doc } from '../values.js'

// The engine uses the routing map directly. Explain exposes the corresponding
// logical joins and the pipeline limit counts each of these expanded stages.
export function catalogPlan(options: ListClusterCatalogOptions): Doc[] {
  const tracked = { $ne: ['$trackedCollectionInfo', { $const: [] }] }
  const field = (name: string) => '$firstTrackedCollectionInfo.' + name
  const sharded = (value: unknown) => ({ $cond: ['$sharded', value, '$$REMOVE'] })
  const fallback = (value: unknown, defaultValue: unknown) => ({
    $ifNull: [value, { $const: defaultValue }],
  })
  const steps: Doc[] = [
    { $_internalListCollections: {} },
    {
      $lookup: {
        from: { db: 'config', coll: 'collections' },
        as: 'trackedCollectionInfo',
        localField: 'ns',
        foreignField: '_id',
      },
    },
    { $addFields: { firstTrackedCollectionInfo: { $first: ['$trackedCollectionInfo'] } } },
    {
      $addFields: {
        sharded: { $and: [tracked, { $ne: [field('unsplittable'), { $const: true }] }] },
        tracked,
      },
    },
    { $addFields: { shardKey: sharded(field('key')) } },
  ]
  if (options.shards)
    steps.push(
      {
        $lookup: {
          from: { db: 'config', coll: 'chunks' },
          as: 'matchingShards',
          localField: 'info.uuid',
          foreignField: 'uuid',
          let: {},
          pipeline: [{ $group: { _id: null, shards: { $addToSet: '$shard' } } }],
        },
      },
      {
        $addFields: {
          shards: {
            $cond: [
              '$tracked',
              { $first: ['$matchingShards.shards'] },
              { $concatArrays: [['$primary']] },
            ],
          },
        },
      },
    )
  if (options.balancingConfiguration) {
    const enableBalancing = { $not: [fallback(field('noBalance'), false)] }
    const allowMigrations = fallback(field('permitMigrations'), true)
    steps.push({
      $addFields: {
        balancingEnabled: sharded({ $and: [enableBalancing, allowMigrations] }),
        balancingEnabledReason: sharded({ enableBalancing, allowMigrations }),
        autoMergingEnabled: sharded({ $ne: [field('enableAutoMerge'), { $const: false }] }),
        chunkSize: sharded(
          fallback({ $divide: [field('maxChunkSizeBytes'), { $const: 1048576 }] }, null),
        ),
      },
    })
  }
  if (!options.tracked) steps.push({ $project: { tracked: false, _id: true } })
  steps.push({
    $project: {
      trackedCollectionInfo: false,
      firstTrackedCollectionInfo: false,
      matchingShards: false,
      primary: false,
      _id: true,
    },
  })
  return steps
}
