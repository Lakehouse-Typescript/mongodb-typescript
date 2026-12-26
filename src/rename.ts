import { naturalRows } from './clustered.js'
import { Binary, UUID, calculateObjectSize } from './bson.js'
import { created, type Mutation } from './changes.js'
import { addIndex, store, table, type State, type Table } from './indexes.js'
import { expandedCollation } from './options.js'
import { byteLength } from './utf8.js'
import { listedIndex } from './statistics.js'
import { check, equal, MongoError } from './values.js'

export interface RenameOptions {
  dropTarget?: boolean | UUID
  collectionUUID?: UUID
  stayTemp?: boolean
  comment?: unknown
}
interface Namespace {
  db: string
  coll: string
}
export interface RenameRequest {
  from: Namespace
  to: Namespace
  dropTarget: boolean | UUID
  collectionUUID?: UUID
}
export const renameLocal = Symbol('renameLocal')
function namespace(value: string): Namespace {
  check(value != null, 'Missing collection namespace', 40414)
  check(typeof value === 'string', 'Expected a collection namespace', 14)
  const dot = value.indexOf('.')
  const db = value.slice(0, dot),
    coll = value.slice(dot + 1)
  check(
    dot > 0 &&
      coll.length > 0 &&
      !coll.startsWith('.') &&
      !value.includes('\0') &&
      !/[\/ "$]/.test(db) &&
      byteLength(db) <= 63,
    'Invalid collection namespace',
    73,
  )
  check(
    !coll.includes('$') && !coll.startsWith('system.') && byteLength(value) <= 255,
    'Collection cannot be renamed',
    20,
  )
  return { db, coll }
}
function uuid(value: unknown) {
  check(value instanceof Binary, 'Expected collection UUID', 14)
  check(value.sub_type === 4 && value.buffer.byteLength === 16, 'Invalid collection UUID', 207)
  return new UUID(value.buffer)
}
export function parseRename(
  source: string,
  target: string,
  options: RenameOptions = {},
): RenameRequest {
  const from = namespace(source),
    to = namespace(target)
  check(source !== target, 'Cannot rename a collection to itself', 20)
  check(
    options.stayTemp == null || typeof options.stayTemp === 'boolean',
    'Expected boolean stayTemp',
    14,
  )
  const collectionUUID = options.collectionUUID == null ? undefined : uuid(options.collectionUUID)
  let dropTarget = options.dropTarget
  if (dropTarget === undefined) dropTarget = false
  if (typeof dropTarget !== 'boolean') dropTarget = uuid(dropTarget)
  if (from.db !== to.db) {
    check(
      !collectionUUID && typeof dropTarget === 'boolean',
      'UUID preconditions require one database',
      72,
    )
    check(
      from.db !== 'local' && to.db !== 'local',
      'Cannot move collections across the local database boundary',
      20,
    )
  }
  return { from, to, dropTarget, collectionUUID }
}

export function expectUUID(state: State, { db, coll }: Namespace, expected: UUID) {
  const matches = (t: Table) => !t.options.viewOn && !t.series && equal(t.uuid, expected)
  const actual = state.get(coll)
  if (actual && matches(actual)) return
  let actualCollection: string | null = null
  for (const [name, t] of state)
    if (matches(t)) {
      actualCollection = name
      break
    }
  throw new MongoError(361, 'Collection UUID does not match that specified', {
    codeName: 'CollectionUUIDMismatch',
    db,
    collectionUUID: expected,
    expectedCollection: coll,
    actualCollection,
  })
}
function resolve(
  sourceState: State,
  targetState: State,
  { from, to, collectionUUID, dropTarget }: RenameRequest,
) {
  if (collectionUUID) expectUUID(sourceState, from, collectionUUID)
  const source = sourceState.get(from.coll)
  check(source, 'Source collection does not exist', 26)
  check(!source.series && !source.options.viewOn, 'Cannot rename a view', 166)
  if (dropTarget instanceof UUID) expectUUID(targetState, to, dropTarget)
  const target = targetState.get(to.coll)
  check(
    !target || (dropTarget && !target.series && !target.options.viewOn),
    'Destination namespace already exists',
    48,
  )
  return { source, target }
}

function renameEvents(
  db: string | undefined,
  coll: string,
  to: string,
  source: Table,
  target?: Table,
): Mutation[] {
  return [
    {
      db,
      coll,
      operationType: 'rename',
      to,
      collectionUUID: source.uuid,
      operationDescription: target ? { dropTarget: target.uuid } : {},
    },
    { db, coll, operationType: 'invalidate' },
    { db, coll: to, operationType: 'invalidate' },
  ]
}
export function renameWithin(state: State, request: RenameRequest, changes: Mutation[]) {
  const { source, target } = resolve(state, state, request)
  const { from, to } = request
  state.delete(from.coll)
  state.set(to.coll, source)
  // The database assigns the event namespace when it publishes. A mounted
  // single database can have a different public name on each server.
  changes.push(...renameEvents(undefined, from.coll, to.coll, source, target))
}

function temporaryName(state: State, destination: string) {
  let name: string
  do {
    name = 'tmp' + crypto.randomUUID().slice(0, 5) + '.renameCollection'
  } while (name === destination || state.has(name))
  return name
}
const batchDocuments = 500
const batchBytes = 4 * 1024 * 1024

// The destination gets a fresh collection identity, record IDs, indexes and
// usage counters. Each copied batch shares an operation time. The caller
// publishes the complete event sequence together with both database roots.
export function moveCollection(sourceState: State, targetState: State, request: RenameRequest) {
  const { source, target } = resolve(sourceState, targetState, request)
  const { from, to } = request
  const db = to.db,
    coll = temporaryName(targetState, to.coll)
  const copy = table(source.options, 'restore')
  const collectionUUID = copy.uuid
  const create = created(coll, copy)
  const collation = copy.options.collation && expandedCollation(copy.options.collation)
  const description = create.operationDescription!
  if (collation) {
    description.collation = collation
    if (description.idIndex) description.idIndex.collation = collation
  } else delete description.collation
  if (description.changeStreamPreAndPostImages?.enabled === false)
    delete description.changeStreamPreAndPostImages
  const batches: Mutation[][] = [[{ ...create, db }]]
  try {
    for (const original of source.indexes.values()) {
      const { spec } = original
      if (spec.name === '_id_' || spec.clustered) continue
      addIndex(copy, spec.key, spec, true)
      const index = { v: 2, ...listedIndex(original) }
      batches.push([
        {
          db,
          coll,
          collectionUUID,
          operationType: 'createIndexes',
          operationDescription: { indexes: [index] },
        },
      ])
    }
    // Capped inserts each receive a separate operation time.
    const limit = copy.options.capped ? 1 : batchDocuments
    let batch: Mutation[] = [],
      bytes = 0
    for (const row of naturalRows(source)) {
      const size = calculateObjectSize(row)
      if (batch.length && (batch.length >= limit || bytes + size > batchBytes)) {
        batches.push(batch)
        batch = []
        bytes = 0
      }
      const fullDocument = store(copy, row, { bypass: true, insertMode: 'restore' })
      batch.push({
        db,
        coll,
        collectionUUID,
        operationType: 'insert',
        fullDocument,
        documentKey: { _id: fullDocument._id },
      })
      bytes += size
    }
    if (batch.length) batches.push(batch)
  } catch (error) {
    if (!(error instanceof MongoError)) throw error
    // A failed insert discards its batch. Earlier temporary operations and
    // cleanup are observable, while the original namespaces stay untouched.
    batches.push([
      { db, coll, collectionUUID, operationType: 'drop' },
      { db, coll, operationType: 'invalidate' },
    ])
    return { batches, error }
  }
  batches.push(renameEvents(db, coll, to.coll, copy, target), [
    { db: from.db, coll: from.coll, collectionUUID: source.uuid, operationType: 'drop' },
    { db: from.db, coll: from.coll, operationType: 'invalidate' },
  ])
  targetState.set(to.coll, copy)
  sourceState.delete(from.coll)
  return { batches }
}
