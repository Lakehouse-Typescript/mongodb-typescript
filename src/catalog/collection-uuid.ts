import { Binary, UUID } from '../bson/bson.js'
import type { State } from '../indexes/indexes.js'
import { check, equal, MongoError } from '../values.js'

export interface CollectionIdentity {
  collectionUUID?: UUID
}

export function parseCollectionUUID(value: unknown) {
  if (value == null) return
  check(value instanceof Binary && value.sub_type === 4, 'Expected a BSON UUID', 14)
  check(value.buffer.byteLength === 16, 'Invalid collection UUID', 207)
  return value instanceof UUID ? value : new UUID(value.buffer)
}

export class CollectionUUIDMismatch extends MongoError {
  constructor(
    db: string,
    expectedCollection: string,
    collectionUUID: UUID,
    actualCollection: string | null,
    readonly timeSeries: boolean,
  ) {
    super(361, 'Collection UUID does not match that specified', {
      codeName: 'CollectionUUIDMismatch',
      db,
      collectionUUID,
      expectedCollection,
      actualCollection,
    })
  }
}

export const uuidReads = new Set(['find', 'count', 'distinct', 'listIndexes'])
export const readByUUID = Symbol('readByUUID')
export const authorizeUUID = Symbol('authorizeUUID')
export type ReadTarget = string | { id: UUID; lastName?: string; resolved?: (name: string) => void }

export function uuidTarget(value: UUID, resolved?: (name: string) => void): ReadTarget {
  const id = parseCollectionUUID(value)
  check(id, 'Expected a BSON UUID', 14)
  return { id: new UUID(id.buffer), resolved }
}

function findName(state: State, id: UUID) {
  for (const [name, t] of state) {
    if (!t.options.viewOn && equal(t.uuid, id)) return t.series ? 'system.buckets.' + name : name
  }
  return null
}

function matches(state: State, name: string, id: UUID) {
  const table = state.get(name)
  if (table && !table.options.viewOn && !table.series && equal(table.uuid, id)) return true
  const bucket = 'system.buckets.'
  if (!name.startsWith(bucket)) return false
  const source = state.get(name.slice(bucket.length))
  return !!source?.series && equal(source.uuid, id)
}

export function resolveReadName(state: State, target: ReadTarget) {
  if (typeof target === 'string') return target
  // Reuse the last name only after checking its identity in this read's snapshot.
  let name = target.lastName
  if (!name || !matches(state, name, target.id)) {
    const current = findName(state, target.id)
    if (current === null) throw new MongoError(26, 'Unable to resolve ' + target.id)
    name = target.lastName = current
  }
  target.resolved?.(name)
  return name
}

// Compare against the exact catalog generation used by the operation. Only
// physical collections have UUIDs, including the bucket behind a time series.
export function expectUUID(
  state: State,
  { db, coll }: { db: string; coll: string },
  expected: UUID | undefined,
) {
  if (expected == null) return
  const id = parseCollectionUUID(expected)!
  if (!matches(state, coll, id))
    throw new CollectionUUIDMismatch(db, coll, id, findName(state, id), !!state.get(coll)?.series)
}
