import {
  append,
  apply,
  materialize,
  segmentFormat,
  type Catalog,
  type Revision,
} from '../aggregation/incremental.js'
import { copyTable, erase, store, type State, type Table } from '../indexes/indexes.js'
import { unpack } from '../timeseries/timeseries.js'
import { identical } from '../write/update-diff.js'
import { check, type Doc } from '../values.js'

function valid(condition: unknown): asserts condition {
  check(condition, 'Invalid replica delta', 14)
}

// DDL and prepared unique indexes need the same rebuild order as a cold
// replay. Restrict that work to the affected table, even in a large client.
function rebuild(db: string, edit: Doc, old?: Table) {
  const catalog: Catalog = new Map()
  if (old) {
    const rows = new Map<number | string, Doc>()
    if (old.series)
      old.series.changes(undefined, old.options.timeseries!, old.docs, (key, v) =>
        rows.set(key, v!),
      )
    else for (const [key, v] of old.docs) rows.set(key, v)
    catalog.set(db, new Map([[edit.from, { meta: {}, rows }]]))
  }
  apply(catalog, [{ db, tables: [edit] }], true)
  return materialize(catalog).get(db)!.get(edit.name)!
}

function patch(db: string, edit: Doc, old?: Table) {
  const { meta, records, removed } = edit
  if (!meta) {
    valid(old)
    return old
  }
  valid(Array.isArray(records) && Array.isArray(removed))
  if (old) valid(identical(old.uuid, meta.uuid))
  if (
    !old ||
    !identical(old.options, meta.options) ||
    !identical(
      Array.from(old.indexes.values(), (i) => i.spec),
      meta.indexes,
    ) ||
    Array.from(old.indexes.values()).some((i) => i.spec.prepareUnique)
  )
    return rebuild(db, edit, old)

  const target = copyTable(old)
  // All outgoing keys must leave before any final keys enter. Two records
  // can exchange unique keys within a single committed transaction.
  const edited = new Set<string | number>()
  function remove(key: string | number, required: boolean) {
    valid(!edited.has(key))
    edited.add(key)
    if (target.series) {
      valid(typeof key === 'string')
      const bucket = target.series.buckets.get(key)
      if (required) valid(bucket)
      if (bucket) for (const id of bucket.records) erase(target, target.docs.get(id)!)
    } else {
      valid(typeof key === 'number' && Number.isSafeInteger(key) && key > 0)
      const row = target.docs.get(key)
      if (required) valid(row)
      if (row) erase(target, row)
    }
  }
  for (const key of removed) remove(key, true)
  for (const pair of records) {
    valid(Array.isArray(pair) && pair.length === 2)
    remove(pair[0], false)
  }
  for (const [key, value] of records) {
    if (target.series) {
      valid(value?._id?.toHexString?.() === key)
      for (const row of unpack(value, target.options.timeseries!))
        store(target, row, { bypass: true, insertMode: 'restore', restoredBucket: value })
    } else {
      valid(Number.isSafeInteger(meta.nextId) && key < meta.nextId)
      target.nextId = key
      store(target, value, { bypass: true, insertMode: 'restore' })
    }
  }
  if (!target.series) {
    valid(Number.isSafeInteger(meta.nextId) && meta.nextId >= 1)
    target.nextId = meta.nextId
  }
  // A batch can add and then remove a multikey path. Its metadata still
  // survives in the source index although the final rows omit the array.
  let i = 0
  for (const index of target.indexes.values()) {
    const paths = meta.multiKeyPaths[i++]
    valid(Array.isArray(paths) && paths.length === index.pattern.paths.length)
    index.multiKeyPaths = paths
    index.wildcardMetadata = meta.wildcardMetadata?.[index.spec.name]
  }
  return target
}
export function advance(last: Revision, part: Doc, interval: number): Revision {
  valid(
    part.format === segmentFormat &&
      part.client === true &&
      part.parent === last.parts.at(-1) &&
      Array.isArray(part.changes),
  )
  const states = new Map(last.states)
  const touched = new Set<string>()
  for (const { db, tables } of part.changes) {
    valid(
      typeof db === 'string' &&
        db.length &&
        db !== 'local' &&
        !touched.has(db) &&
        Array.isArray(tables),
    )
    touched.add(db)
    const before = states.get(db)
    const after: State = new Map()
    const used = new Set<string>()
    for (const edit of tables) {
      valid(typeof edit?.name === 'string' && edit.name.length && !after.has(edit.name))
      const old = before?.get(edit.from)
      if (edit.from !== undefined) {
        valid(old && !used.has(edit.from))
        used.add(edit.from)
      }
      after.set(edit.name, patch(db, edit, old))
    }
    if (after.size) states.set(db, after)
    else states.delete(db)
  }
  return {
    states,
    history: append(last.history, part.history),
    scope: last.scope,
    interval,
    parts: [...last.parts, part.id],
  }
}
