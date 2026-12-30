import { type Entry, type History, type Mutation } from '../change-streams/changes.js'
import { primary, type Roots, type ShardCatalog } from './shard-catalog.js'
import { bound, fieldValue, locate } from './shard-key.js'
import { transactionIdentity } from '../write/transaction-state.js'
import { check, own, put, type Doc } from '../values.js'

// Capture the untransformed shard key while the old row and its placement
// are still available. A later migration must leave historical keys intact.
export function bindChanges(c: ShardCatalog, roots: Roots) {
  for (const r of c.collections) {
    if (r.unsplittable) continue
    const dot = r._id.indexOf('.')
    const table = roots.get(r._id.slice(0, dot))?.get(r._id.slice(dot + 1))
    if (!table) continue
    table.routeChange = (row) => {
      const fields = Object.keys(r.key).map((k) => [k, fieldValue(row, k)])
      const shard = locate(r, bound(r.key, Object.fromEntries(fields), true)).shard
      const documentKey = Object.fromEntries(fields.filter(([, v]) => v !== undefined)) as Doc & {
        _id: any
      }
      put(documentKey, '_id', row._id)
      return { shard, documentKey }
    }
  }
}

export function lookupTargets(c: ShardCatalog, e: Entry) {
  const r = c.collections.find((r) => r._id === e.db + '.' + e.coll)
  if (!r) return [primary(c, e.db!)]
  if (r.unsplittable) return [r.chunks[0].shard]
  const fields = Object.keys(r.key)
  // An update can predate sharding or omit a key field.
  if (!fields.every((k) => Object.hasOwn(e.documentKey!, k)))
    return [...new Set(r.chunks.map((x) => x.shard))]
  const key = Object.fromEntries(fields.map((k) => [k, own(e.documentKey, k)]))
  return [locate(r, bound(r.key, key, true)).shard]
}

export function shardBatches(c: ShardCatalog, batches: Mutation[][]) {
  const result: Mutation[][] = []
  for (const batch of batches) {
    // Each participant commits a transaction's operations in statement order.
    const participants = new Map<string, Mutation[]>()
    function emit(event: Mutation) {
      const tracked =
        !event.shard && event.coll
          ? c.collections.find((r) => r.unsplittable && r._id === event.db + '.' + event.coll)
          : undefined
      const shard = event.shard ?? tracked?.chunks[0].shard ?? primary(c, event.db!)
      const row = { ...event, shard }
      if (!batch[0].lsid) result.push([row])
      else {
        let group = participants.get(shard)
        if (!group) participants.set(shard, (group = []))
        group.push(row)
      }
    }
    for (const change of batch) {
      if (!change.relocation) {
        emit(change)
        continue
      }
      const { db, coll, collectionUUID, documentKey, shard, before, relocation, lsid, txnNumber } =
        change
      const common = {
        db,
        coll,
        collectionUUID,
        ...(lsid ? { lsid, txnNumber } : transactionIdentity()),
      }
      emit({ ...common, operationType: 'delete', shard, documentKey, before })
      emit({ ...common, operationType: 'insert', ...relocation })
    }
    result.push(...participants.values())
  }
  return result
}

export interface Positioned {
  position: number
  entry: Entry
}
type Saved = History & { retained?: number }
export function partitionHistory(history?: History) {
  const pages = new Map<string, Positioned[]>()
  if (!history) return { pages }
  const entries: Entry[] = []
  let position = history.position - history.entries.length
  for (const entry of history.entries) {
    position++
    // Earlier catalogs kept the entire history inline. Keep that prefix
    // until the normal retention window expires it.
    if (!entry.shard) {
      entries.push(entry)
      continue
    }
    let page = pages.get(entry.shard)
    if (!page) pages.set(entry.shard, (page = []))
    page.push({ position, entry })
  }
  const saved: Saved = { ...history, retained: history.entries.length, entries }
  return { saved, pages }
}

export async function mergeHistory(
  h: Saved,
  after: number,
  until: number,
  read: (after: number, until: number) => Promise<Positioned[][]>,
) {
  const floor = h.position - (h.retained ?? h.entries.length)
  check(after >= floor, 'Change stream history lost', 286)
  const rows: Positioned[] = []
  for (let i = after - floor; i < h.entries.length && floor + i < until; i++) {
    const entry = h.entries[i]
    if (!entry.shard) rows.push({ position: floor + i + 1, entry })
  }
  for (const group of await read(after, until)) for (const row of group) rows.push(row)
  rows.sort((a, b) => a.position - b.position)
  check(
    rows.length === until - after && rows.every((r, i) => r.position === after + i + 1),
    'Incomplete shard change history',
    14,
  )
  return rows.map((row) => row.entry)
}

export async function recoverHistory(
  h: Saved,
  read: Parameters<typeof mergeHistory>[3],
): Promise<History> {
  const { retained, ...base } = h
  if (retained === undefined) return base
  check(
    Number.isSafeInteger(retained) && retained >= base.entries.length && retained <= base.position,
    'Invalid shard history length',
    14,
  )
  const entries = await mergeHistory(h, h.position - retained, h.position, read)
  check(entries.reduce((n, e) => n + e.bytes, 0) === base.bytes, 'Invalid shard history size', 14)
  return { ...base, entries }
}
