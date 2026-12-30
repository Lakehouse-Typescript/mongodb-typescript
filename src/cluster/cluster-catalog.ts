import { placementNamespace } from '../sharding/shard-key.js'
import { listCollections, type CollectionInfo } from '../catalog/catalog.js'
import type { State } from '../indexes/indexes.js'
import type { ShardCatalog } from '../sharding/shard-catalog.js'
import { check, object, type Doc } from '../values.js'

export interface ListClusterCatalogOptions {
  tracked?: boolean
  shards?: boolean
  balancingConfiguration?: boolean
}
export interface ClusterCatalogEntry extends Omit<CollectionInfo, 'name'> {
  ns: string
  db: string
  sharded: boolean
  tracked?: boolean
  shardKey?: Doc
  shards?: (string | null)[]
  balancingEnabled?: boolean
  balancingEnabledReason?: { enableBalancing: boolean; allowMigrations: boolean }
  autoMergingEnabled?: boolean
  chunkSize?: number
}

export const catalogRoots = Symbol('catalogRoots')
export const catalogRouting = Symbol('catalogRouting')
export type CatalogRoots = Map<string, State>
export interface CatalogRouting {
  catalog: ShardCatalog
  config: () => State
}

export function catalogSource(
  stages: Doc[],
  source?: string,
): ListClusterCatalogOptions | undefined {
  const at = stages.findIndex((s) => object(s) && Object.hasOwn(s, '$listClusterCatalog'))
  if (at < 0) return
  check(!source, '$listClusterCatalog requires a database pipeline', 9621301)
  check(!at || stages[0]?.$documents, 'Expected a collectionless source', 73)
  check(
    !at && !stages.slice(1).some((s) => object(s) && Object.hasOwn(s, '$listClusterCatalog')),
    '$listClusterCatalog must come first',
    40602,
  )
  check(Object.keys(stages[0]).length === 1, 'Expected one pipeline stage', 40323)
  const spec = stages[0].$listClusterCatalog
  check(object(spec), '$listClusterCatalog requires an options document', 9621302)
  for (const [key, value] of Object.entries(spec)) {
    check(
      ['tracked', 'shards', 'balancingConfiguration'].includes(key),
      'Unknown $listClusterCatalog option ' + key,
      40415,
    )
    check(typeof value === 'boolean', 'Expected boolean ' + key, 14)
  }
  return spec
}

// Collection metadata and placement come from the same committed router view.
// Resolve chunk owners once per namespace, even for collections with many ranges.
export function clusterCatalog(
  roots: CatalogRoots,
  options: ListClusterCatalogOptions,
  routing?: CatalogRouting,
): ClusterCatalogEntry[] {
  const rows: ClusterCatalogEntry[] = []
  const primaries = new Map(routing?.catalog.databases.map((d) => [d._id, d.primary]))
  const routes = new Map(routing?.catalog.collections.map((r) => [placementNamespace(r), r]))
  for (const [db, state] of roots) {
    const primary =
      primaries.get(db) ??
      (db === 'config' || db === 'admin' ? 'config' : routing?.catalog.shards[0]._id)
    for (const entry of listCollections(state, {}, {}).rows as CollectionInfo[]) {
      const { name, ...metadata } = entry
      const ns = db + '.' + name
      const route = routes.get(ns)
      const row: ClusterCatalogEntry = {
        ns,
        db,
        ...metadata,
        sharded: !!route && !route.unsplittable,
      }
      if (options.tracked) row.tracked = !!route
      if (route && row.sharded) row.shardKey = route.key
      if (options.shards)
        row.shards = route
          ? [...new Set(route.chunks.map((c) => c.shard))]
          : [routing ? (primary ?? null) : null]
      if (route && row.sharded && options.balancingConfiguration) {
        const enableBalancing = !route.noBalance
        const allowMigrations = route.permitMigrations !== false
        row.balancingEnabled = enableBalancing && allowMigrations
        row.balancingEnabledReason = { enableBalancing, allowMigrations }
        row.autoMergingEnabled = route.enableAutoMerge !== false
        row.chunkSize = route.chunkSize ?? 128
      }
      rows.push(row)
    }
  }
  return rows
}
