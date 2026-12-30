import { calculateObjectSize } from '../bson/bson.js'
import type { ShardCatalog, Roots } from './shard-catalog.js'
import { extract, locate, type Chunk, type Routing } from './shard-key.js'
import {
  alignRanges,
  eligible,
  MiB,
  ranges,
  splitAt,
  zoneFor,
  type ZoneRange,
} from './shard-zones.js'
import { check, clone, compare, equal, type Doc } from '../values.js'
import type { openShards } from './shard-storage.js'

type Storage = Awaited<ReturnType<typeof openShards>>
const size = (r: Routing) => (r.chunkSize ?? 128) * MiB
const weight = (x: Chunk) => x.bytes ?? 0
const historyWindowMS = 300_000

function crossesBoundary(chunk: Chunk, z: ZoneRange) {
  return compare(z.min, chunk.min) > 0 || compare(z.max, chunk.max) < 0
}
function placement(c: ShardCatalog, r: Routing, zones: ZoneRange[]) {
  const groups = new Map<string | undefined, { chunks: Chunk[]; totals: Map<string, number> }>()
  for (const chunk of r.chunks) {
    const zone = zoneFor(chunk, zones)
    let group = groups.get(zone?.tag)
    if (!group) {
      group = { chunks: [], totals: new Map(eligible(c, zone).map((id) => [id, 0])) }
      groups.set(zone?.tag, group)
    }
    if (zone && (crossesBoundary(chunk, zone) || !group.totals.has(chunk.shard))) {
      const to = [...group.totals.keys()].sort((a, b) => total(r, a) - total(r, b))[0]
      return {
        reason: 'zoneViolation',
        align: crossesBoundary(chunk, zone),
        to,
        chunks: [chunk],
        difference: Infinity,
      } as const
    }
    group.chunks.push(chunk)
    group.totals.set(chunk.shard, group.totals.get(chunk.shard)! + weight(chunk))
  }
  for (const { chunks, totals } of groups.values()) {
    const ordered = [...totals].sort((a, b) => a[1] - b[1])
    const [to, low] = ordered[0],
      [from, high] = ordered.at(-1)!
    if (high - low >= 3 * size(r)) {
      const donors = chunks
        .filter((x) => x.shard === from && weight(x) > 0)
        .sort((a, b) => weight(b) - weight(a))
      return { reason: 'chunksImbalance', to, chunks: donors, difference: high - low } as const
    }
  }
}
function total(r: Routing, id: string) {
  return r.chunks.reduce((sum, c) => sum + (c.shard === id ? weight(c) : 0), 0)
}
export function collectionStatus(c: ShardCatalog, ns: string) {
  const r = c.collections.find((r) => r._id === ns)
  check(r && !r.unsplittable, 'Collection unsharded or undefined', 118)
  const reason = r.defragmentCollection
    ? 'defragmentingChunks'
    : placement(c, r, ranges(c, ns))?.reason
  return {
    chunkSize: r.chunkSize ?? 128,
    balancerCompliant: !reason,
    ...(reason && { firstComplianceViolation: reason }),
    ...(r.defragmentCollection && { details: { currentPhase: 'none' } }),
  }
}

// A shard key value is indivisible. Pick a contiguous prefix or suffix so
// repeated keys stay together even when a single value exceeds the range size.
function subrange(r: Routing, chunk: Chunk, roots: Roots, difference: number) {
  const dot = r._id.indexOf('.')
  const t = roots.get(r._id.slice(0, dot))?.get(r._id.slice(dot + 1))
  check(t, 'Missing source collection', 14)
  const rows: { value: Doc; bytes: number }[] = []
  for (const row of t.docs.values()) {
    const value = extract(r.key, row)
    if (locate(r, value) === chunk) rows.push({ value, bytes: calculateObjectSize(row) })
  }
  rows.sort((a, b) => compare(a.value, b.value))
  let before = 0,
    best = Infinity,
    point: Doc | undefined,
    suffix = false
  for (let i = 1; i < rows.length; i++) {
    before += rows[i - 1].bytes
    if (equal(rows[i - 1].value, rows[i].value)) continue
    for (const tail of [false, true]) {
      const bytes = tail ? weight(chunk) - before : before
      if (bytes <= 0 || bytes >= difference || bytes > 2 * size(r)) continue
      const cost = Math.abs(size(r) - bytes)
      if (cost < best) {
        best = cost
        point = rows[i].value
        suffix = tail
      }
    }
  }
  if (!point) return
  splitAt(r, point)
  return suffix ? locate(r, point) : chunk
}

function merge(r: Routing, zones: ZoneRange[], before: number) {
  const merged: Chunk[] = []
  for (const chunk of r.chunks) {
    const previous = merged.at(-1)
    if (
      previous &&
      previous.shard === chunk.shard &&
      !previous.jumbo &&
      !chunk.jumbo &&
      Number(previous.changedAt) <= before &&
      Number(chunk.changedAt) <= before &&
      zoneFor(previous, zones) === zoneFor(chunk, zones) &&
      weight(previous) + weight(chunk) <= size(r)
    ) {
      previous.max = chunk.max
      previous.bytes = weight(previous) + weight(chunk)
    } else merged.push(chunk)
  }
  const changed = merged.length !== r.chunks.length
  if (changed) r.chunks = merged
  return changed
}

export async function balance(storage: Storage) {
  const catalog = storage.catalog
  if (catalog.balancing === false) return 0
  const used = new Set<string>()
  let migrations = 0
  const before = Date.now() - historyWindowMS
  for (const entry of catalog.collections) {
    if (entry.unsplittable || entry.noBalance || entry.permitMigrations === false) continue
    const zones = ranges(catalog, entry._id)
    const plan = placement(catalog, entry, zones)
    const align = plan?.reason === 'zoneViolation' && plan.align
    const partial = entry.chunks.some((chunk) => chunk.bytes === undefined)
    const auto =
      entry.enableAutoMerge !== false &&
      entry.chunks.length > 1 &&
      entry.chunks.some((x) => Number(x.changedAt) <= before)
    if (!plan && !entry.defragmentCollection && !auto && !partial) continue
    const current = storage.catalog
    const next = clone({ ...current, history: undefined }) as ShardCatalog
    next.history = current.history
    const r = next.collections.find((x) => x._id === entry._id)!
    // An unavailable third owner need not participate in a two-shard move.
    const owners = new Set(
      plan && !align && !partial ? [plan.chunks[0].shard] : r.chunks.map((x) => x.shard),
    )
    let changed = partial
    let roots: Roots | undefined
    if (align) changed = alignRanges(r, zones) || changed
    else if (plan && !partial) {
      if (used.has(plan.to) || used.has(plan.chunks[0].shard)) continue
      owners.add(plan.to)
      if ([...owners].some((id) => !storage.hosts.get(id)?.pid)) continue
      for (const source of plan.chunks) {
        if (source.jumbo && plan.reason === 'chunksImbalance') continue
        const chunk = locate(r, source.min)
        let moving: Chunk | undefined = chunk
        if (plan.reason === 'chunksImbalance' && weight(chunk) > size(r)) {
          roots ??= await storage.mount([...owners])
          moving = subrange(r, chunk, roots, plan.difference)
          if (!moving && weight(chunk) < plan.difference && weight(chunk) <= 2 * size(r))
            moving = chunk
          if (!moving) {
            chunk.jumbo = true
            changed = true
            continue
          }
        }
        used.add(moving.shard)
        used.add(plan.to)
        moving.shard = plan.to
        moving.changedAt = new Date()
        changed = true
        migrations++
        break
      }
    } else if (!partial && (auto || r.defragmentCollection)) {
      changed = merge(r, zones, r.defragmentCollection ? Infinity : before)
      if (r.defragmentCollection) {
        delete r.defragmentCollection
        changed = true
      }
    }
    if (!changed || [...owners].some((id) => !storage.hosts.get(id)?.pid)) continue
    const ids = [...owners]
    roots ??= await storage.mount(ids)
    const error = await storage.publish(next, roots, ids)
    if (error) throw error
  }
  return migrations
}
