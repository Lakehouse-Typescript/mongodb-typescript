import { unstableIndex } from '../commands/api-index.js'
import type { Routing } from './shard-key.js'
import { filesystemUsage } from '../storage/file.js'
import { Double, Long } from '../bson/bson.js'
import {
  listDatabases,
  type ListDatabasesOptions,
  type ListDatabasesResult,
  type DatabaseNamesResult,
} from '../catalog/catalog.js'
import {
  databaseStats,
  statisticsScale,
  type DatabaseStatsOptions,
} from '../aggregation/window/statistics.js'
import { primary, type Roots, type ShardCatalog } from './shard-catalog.js'
import { compare, equal, type Doc } from '../values.js'

export interface ShardedListDatabasesResult extends ListDatabasesResult {
  databases: (ListDatabasesResult['databases'][number] & { shards: Record<string, Long> })[]
}
export type ShardDatabaseStats = ReturnType<typeof databaseStats> & {
  fsUsedSize: number
  fsTotalSize: number
  ok: 1
}
type Count = 'collections' | 'views' | 'objects' | 'indexes' | 'scaleFactor'
export type ShardedDatabaseStats = Omit<ShardDatabaseStats, Count> &
  Record<Count, number> & {
    raw: Record<string, ShardDatabaseStats>
  }

// Moving the final chunk leaves an empty collection and its then-current
// indexes on the donor. They count towards dbStats until the collection is
// dropped or the shard reacquires a range. They never participate in routing.
export function recordEmptyCopies(before: ShardCatalog, next: ShardCatalog, roots: Roots) {
  const previous = new Map(before.collections.map((r) => [r._id, r]))
  for (const route of next.collections) {
    const dot = route._id.indexOf('.')
    const db = route._id.slice(0, dot)
    const table = roots.get(db)?.get(route._id.slice(dot + 1))
    if (!table) continue
    const prior = previous.get(route._id)
    const owners = new Set(route.chunks.map((chunk) => chunk.shard))
    const copies = new Map<string, NonNullable<Routing['emptyCopies']>[number]>()
    const same = prior && equal(prior.uuid, route.uuid)
    if (same)
      for (const copy of prior.emptyCopies ?? [])
        if (!owners.has(copy.shard)) copies.set(copy.shard, copy)
    // A shard that just lost its last range keeps the index definitions from
    // that generation. Later index changes apply only to current owners.
    const previousOwners = same
      ? new Set(prior.chunks.map((chunk) => chunk.shard))
      : [primary(next, db)]
    for (const shard of previousOwners) {
      if (owners.has(shard)) continue
      const unstableIndexes = [...table.indexes.values()]
        .filter((i) => unstableIndex(i.spec))
        .map((i) => i.spec.name)
      copies.set(shard, {
        shard,
        indexes: table.indexes.size,
        ...(unstableIndexes.length && { unstableIndexes }),
      })
    }
    if (copies.size) route.emptyCopies = [...copies.values()]
    else delete route.emptyCopies
  }
}

export function emptyCopies(c: ShardCatalog, db?: string) {
  const result = new Map<string, Map<string, { collections: number; indexes: number }>>()
  for (const route of c.collections) {
    if (!route.emptyCopies) continue
    const name = route._id.slice(0, route._id.indexOf('.'))
    if (db !== undefined && name !== db) continue
    for (const { shard, indexes } of route.emptyCopies) {
      let byDb = result.get(shard)
      if (!byDb) result.set(shard, (byDb = new Map()))
      const entry = byDb.get(name) ?? { collections: 0, indexes: 0 }
      entry.collections++
      entry.indexes += indexes
      byDb.set(name, entry)
    }
  }
  return result
}

export async function shardDatabaseStats(
  roots: Roots,
  directory: string,
  db: string,
  options: DatabaseStatsOptions,
  copies?: { collections: number; indexes: number },
): Promise<ShardDatabaseStats> {
  const state = roots.get(db)
  const row = databaseStats(state ?? new Map(), db, options)
  if (copies) {
    row.collections = Long.fromNumber(row.collections.toNumber() + copies.collections)
    row.indexes = Long.fromNumber(row.indexes.toNumber() + copies.indexes)
  }
  const usage =
    state?.size || copies
      ? await filesystemUsage(directory, Math.abs(row.scaleFactor.toNumber()))
      : { fsUsedSize: 0, fsTotalSize: 0 }
  return { ...row, ...usage, ok: 1 }
}

export function mergeDatabaseStats(
  db: string,
  raw: Record<string, ShardDatabaseStats>,
  scale: DatabaseStatsOptions['scale'],
): ShardedDatabaseStats {
  const parts = Object.values(raw)
  const sum = (field: keyof ShardDatabaseStats) =>
    parts.reduce((n, row) => n + Number(row[field] ?? 0), 0)
  const objects = sum('objects')
  const bytes = parts.reduce((n, row) => n + row.avgObjSize * row.objects.toNumber(), 0)
  return {
    raw,
    db,
    collections: sum('collections'),
    views: sum('views'),
    objects,
    avgObjSize: objects ? bytes / objects : 0,
    dataSize: sum('dataSize'),
    storageSize: sum('storageSize'),
    indexes: sum('indexes'),
    indexSize: sum('indexSize'),
    totalSize: sum('totalSize'),
    scaleFactor: Number(BigInt.asIntN(32, statisticsScale(scale))),
    ...('freeStorageSize' in parts[0] && {
      freeStorageSize: sum('freeStorageSize'),
      indexFreeStorageSize: sum('indexFreeStorageSize'),
      totalFreeStorageSize: sum('totalFreeStorageSize'),
    }),
    fsUsedSize: sum('fsUsedSize'),
    fsTotalSize: sum('fsTotalSize'),
    ok: 1,
  }
}

export function databaseStatsReply(stats: ShardedDatabaseStats) {
  // mongos narrows the merged counters. Each shard retains its 64-bit counters.
  function encode(row: Doc) {
    return Object.fromEntries(
      Object.entries(row).map(([key, value]) => [
        key,
        typeof value === 'number' && (key.endsWith('Size') || key === 'ok')
          ? new Double(value)
          : value,
      ]),
    )
  }
  const { raw, ...total } = stats
  return {
    raw: Object.fromEntries(Object.entries(raw).map(([id, row]) => [id, encode(row)])),
    ...encode(total),
  }
}

export function shardDatabaseList(roots: Roots, options: ListDatabasesOptions, empty: string[]) {
  const entries = Array.from(roots)
  const include = new Set(empty)
  for (const name of include) if (!roots.has(name)) entries.push([name, new Map()])
  return listDatabases(entries, options, include)
}

// MongoDB evaluates the filter at each member before summing sizes and
// adding the shards map. Only members whose local entry matched contribute.
export function mergeDatabaseLists(
  parts: [string, DatabaseNamesResult | ListDatabasesResult][],
  namesOnly: boolean,
): DatabaseNamesResult | ShardedListDatabasesResult {
  const names = new Map<string, Map<string, Long>>()
  for (const [id, result] of parts) {
    for (const row of result.databases) {
      if (row.name === 'local') continue
      let shards = names.get(row.name)
      if (!shards) names.set(row.name, (shards = new Map()))
      if ('sizeOnDisk' in row) shards.set(id, row.sizeOnDisk as Long)
    }
  }
  const sorted = Array.from(names.keys()).sort(compare)
  if (namesOnly) return { databases: sorted.map((name) => ({ name })), ok: 1 }
  let total = 0n
  const databases = sorted.map((name) => {
    const byShard = names.get(name)!
    let size = 0n
    for (const n of byShard.values()) size += n.toBigInt()
    total += size
    return { name, sizeOnDisk: new Long(size), empty: false, shards: Object.fromEntries(byShard) }
  })
  return { databases, totalSize: new Long(total), totalSizeMb: new Long(total / 1048576n), ok: 1 }
}
