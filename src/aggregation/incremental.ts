import { replaceRetry, type RetryRecord } from '../write/retry-writes.js'
import type { History } from '../change-streams/changes.js'
import type { State, Table } from '../indexes/indexes.js'
import {
  snapshot,
  readSnapshot,
  restore,
  storedWildcardMetadata,
  type PartStorage,
  type Publication,
} from '../storage/storage.js'
import { check, type Doc } from '../values.js'

export interface IncrementalOptions {
  checkpointInterval?: number
}
export const manifestFormat = 'mdbts-incremental-1'
export const segmentFormat = 'mdbts-segment-1'
const partName = /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/
export function interval(value: IncrementalOptions | boolean | undefined) {
  if (value === undefined || typeof value === 'boolean') return
  check(
    value !== null &&
      typeof value === 'object' &&
      !Array.isArray(value) &&
      Object.keys(value).every((key) => key === 'checkpointInterval'),
    'Expected incremental storage settings',
  )
  const n = value.checkpointInterval
  if (n === undefined) return
  check(
    Number.isSafeInteger(n) && n >= 1 && n <= 4096,
    'Expected a checkpoint interval from 1 to 4096 commits',
  )
  return n
}
type Roots = Map<string, State>
export interface Image {
  states: Roots
  history: History
}
export interface Revision extends Image {
  scope: string
  parts: string[]
  interval: number
}
type RecordKey = number | string

function tableEdit(name: string, t: Table, prior?: [string, Table]) {
  if (prior?.[1] === t) return { name, from: prior[0] }
  const removed: RecordKey[] = [],
    records: [RecordKey, Doc][] = []
  function visit(key: RecordKey, value?: Doc) {
    if (value === undefined) removed.push(key)
    else records.push([key, value])
  }
  if (t.series) t.series.changes(prior?.[1].series, t.options.timeseries!, t.docs, visit)
  else t.docs.changes(prior?.[1].docs, visit)
  return {
    name,
    from: prior?.[0],
    removed,
    records,
    meta: {
      options: t.options,
      uuid: t.uuid,
      nextId: t.nextId,
      indexes: Array.from(t.indexes.values(), (i) => i.spec),
      multiKeyPaths: Array.from(t.indexes.values(), (i) => i.multiKeyPaths),
      wildcardMetadata: storedWildcardMetadata(t),
    },
  }
}

// Each changed database carries its table order. A rename references the
// old name by UUID, so the rows can be reused even when replacing a target.
function edits(states: Roots, base?: Roots) {
  const changes = []
  for (const [db, state] of states) {
    const previous = base?.get(db)
    if (previous === state || (!state.size && !previous?.size)) continue
    const identities = new Map(
      Array.from(previous ?? [], (entry) => [entry[1].uuid, entry] as const),
    )
    const tables = Array.from(state, ([name, t]) => tableEdit(name, t, identities.get(t.uuid)))
    changes.push({ db, tables })
  }
  if (base)
    for (const [db, state] of base)
      if (state.size && !states.has(db)) changes.push({ db, tables: [] })
  return changes
}

// Repeated models in a client bulk write extend the same transaction number.
// Save only the suffix added by this commit, with a checked resume offset.
function retryDelta(row: RetryRecord, prior?: RetryRecord[]) {
  const prev = prior?.find((r) => r.session === row.session)
  const offset = prev?.statements.length
  if (
    !prev ||
    !offset ||
    !row.txn.equals(prev.txn) ||
    row.statements[offset - 1] !== prev.statements[offset - 1]
  )
    return row
  return { ...row, offset, statements: row.statements.slice(offset) }
}
function appendRetry(last: RetryRecord[] | undefined, delta: RetryRecord & { offset?: number }) {
  const { offset, ...row } = delta
  if (offset != null) {
    const prev = last?.find((r) => r.session === row.session)
    valid(prev && prev.txn.equals(row.txn) && prev.statements.length === offset)
    row.statements = prev.statements.concat(row.statements)
  }
  return replaceRetry(last, row)
}
export async function prepare(image: Image, client: boolean, limit: number, last?: Revision) {
  const { publication, revision } = await prepareSegment(image, client, limit, last)
  const { scope, parts, interval } = revision
  const data = await snapshot({ format: manifestFormat, client, scope, parts, interval })
  return { data, publication, revision }
}
export async function prepareSegment(
  image: Image,
  client: boolean,
  limit: number,
  last?: Revision,
  previousImage?: Doc,
) {
  const base = last && last.parts.length < limit ? last : undefined
  const scope = last?.scope ?? crypto.randomUUID()
  const id = crypto.randomUUID()
  const parts = [...(base?.parts ?? []), id]
  const { history, states } = image
  const appended = history.position - (base?.history.position ?? 0)
  const entries = history.entries.slice(Math.max(0, history.entries.length - appended))
  const { querySettings, queryAnalysis, retries, ...meta } = history
  // A publication replaces at most one session record. Carry full retry
  // history only on checkpoints, alongside the complete catalog.
  const retry = base
    ? retries === base.history.retries
      ? {}
      : { retry: retryDelta(retries!.at(-1)!, base.history.retries) }
    : { retries }
  const settings = querySettings === base?.history.querySettings ? {} : { querySettings }
  const analysis = queryAnalysis === base?.history.queryAnalysis ? {} : { queryAnalysis }
  const bytes = await snapshot({
    format: segmentFormat,
    client,
    id,
    parent: base?.parts.at(-1),
    previousImage,
    changes: edits(states, base?.states),
    history: {
      ...meta,
      ...retry,
      ...settings,
      ...analysis,
      length: history.entries.length,
      entries,
    },
  })
  const publication: Publication = {
    scope,
    part: { id, bytes },
    obsolete: base ? [] : (last?.parts ?? []),
    retained: parts,
  }
  return { publication, revision: { states, history, scope, parts, interval: limit } }
}

type SavedTable = { meta: Doc; rows: Map<RecordKey, Doc> }
export type Catalog = Map<string, Map<string, SavedTable>>
function valid(ok: unknown): asserts ok {
  check(ok, 'Invalid incremental database', 14)
}

export function apply(catalog: Catalog, changes: Doc[], client: boolean) {
  valid(Array.isArray(changes))
  const changed = new Set<string>()
  for (const change of changes) {
    valid(
      typeof change?.db === 'string' &&
        (client ? change.db.length > 0 : change.db === '') &&
        !changed.has(change.db) &&
        Array.isArray(change.tables),
    )
    changed.add(change.db)
    const prev = catalog.get(change.db)
    const next = new Map<string, SavedTable>()
    const used = new Set<string>()
    for (const edit of change.tables) {
      valid(typeof edit?.name === 'string' && !next.has(edit.name))
      const before = prev?.get(edit.from)
      if (edit.from !== undefined) {
        valid(before && !used.has(edit.from))
        used.add(edit.from)
      }
      if (!edit.meta) {
        valid(before)
        next.set(edit.name, before)
        continue
      }
      const rows = before?.rows ?? new Map<RecordKey, Doc>()
      const series = !!edit.meta.options?.timeseries
      valid(Array.isArray(edit.removed) && Array.isArray(edit.records))
      for (const key of edit.removed) valid(rows.delete(series ? key : Number(key)))
      for (const entry of edit.records) {
        valid(Array.isArray(entry) && entry.length === 2)
        const key = series ? entry[0] : Number(entry[0])
        valid(
          series
            ? typeof key === 'string' && key === entry[1]?._id?.toHexString?.()
            : Number.isSafeInteger(key) && key > 0,
        )
        rows.set(key, entry[1])
      }
      next.set(edit.name, { meta: edit.meta, rows })
    }
    if (next.size) catalog.set(change.db, next)
    else catalog.delete(change.db)
  }
}
export function append(last: History | undefined, h: Doc): History {
  valid(
    typeof h?.id === 'string' &&
      Number.isSafeInteger(h.position) &&
      Number.isSafeInteger(h.length) &&
      Array.isArray(h.entries) &&
      h.position >= h.length &&
      h.length >= h.entries.length &&
      Number.isSafeInteger(h.bytes) &&
      h.bytes >= 0,
  )
  const retain = h.length - h.entries.length
  valid(
    retain <= (last?.entries.length ?? 0) &&
      (!last ||
        (last.id === h.id &&
          last.position <= h.position &&
          h.entries.length === Math.min(h.length, h.position - last.position))),
  )
  const entries = retain ? last!.entries.slice(-retain).concat(h.entries) : h.entries
  return {
    id: h.id,
    position: h.position,
    entries,
    bytes: h.bytes,
    expiredThrough: h.expiredThrough,
    operationTime: h.operationTime,
    retries: h.retry ? appendRetry(last?.retries, h.retry) : (h.retries ?? last?.retries),
    querySettings: h.querySettings ?? last?.querySettings,
    queryAnalysis: h.queryAnalysis ?? last?.queryAnalysis,
  }
}
export function manifest(file: Doc, client: boolean) {
  check(
    file.client === client,
    client
      ? 'Open a single database snapshot with MongoDB.open()'
      : 'Open a client snapshot with EmbeddedClient.open()',
    14,
  )
  const { parts, scope, interval: limit } = file
  valid(
    typeof scope === 'string' &&
      partName.test(scope) &&
      Number.isSafeInteger(limit) &&
      limit >= 1 &&
      limit <= 4096 &&
      Array.isArray(parts) &&
      parts.length > 0 &&
      parts.length <= limit &&
      new Set(parts).size === parts.length &&
      parts.every((id) => typeof id === 'string' && partName.test(id)),
  )
  return { scope: scope as string, parts: parts as string[], interval: limit as number }
}
export async function replay(
  file: Doc,
  adapter: Pick<PartStorage, 'loadPart'>,
  client: boolean,
): Promise<Revision> {
  const { parts, scope, interval: limit } = manifest(file, client)
  const catalog: Catalog = new Map()
  let history: History | undefined, parent: string | undefined
  for (const id of parts) {
    const data = await adapter.loadPart(id, scope)
    check(data instanceof Uint8Array, 'Database segment is missing', 14)
    const part = await readSnapshot(data)
    valid(
      part.format === segmentFormat &&
        part.id === id &&
        part.client === client &&
        part.parent === parent,
    )
    apply(catalog, part.changes, client)
    history = append(history, part.history)
    parent = id
  }
  valid(history)
  return { states: materialize(catalog), history, scope, parts, interval: limit }
}
export function materialize(catalog: Catalog) {
  // Rebuild each index once, after all row and bucket edits have been replayed.
  const states: Roots = new Map()
  for (const [db, items] of catalog) {
    const tables = []
    for (const [name, { meta, rows }] of items) {
      if (meta.options?.timeseries) {
        const keys = [...rows.keys()].sort()
        tables.push({ ...meta, name, buckets: keys.map((k) => rows.get(k)) })
      } else {
        const recordIds = Array.from(rows.keys(), Number).sort((a, b) => a - b)
        tables.push({ ...meta, name, recordIds, rows: recordIds.map((k) => rows.get(k)) })
      }
    }
    states.set(db, restore(tables))
  }
  return states
}
