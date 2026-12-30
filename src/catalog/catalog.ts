import { commandTimeout } from '../expressions/convert-numeric.js'
import { Long, type UUID } from '../bson/bson.js'
import { check, clone, equal, compare, numeric, object, type Doc } from '../values.js'
import { expandedCollation } from '../query/options.js'
import type { Mutation } from '../change-streams/changes.js'
import {
  table,
  copyTable,
  findById,
  store,
  erase,
  type State,
  type CreateOptions,
  type Table,
} from '../indexes/indexes.js'
import { compile } from '../query/query.js'
import { databaseStats } from '../aggregation/window/statistics.js'

export interface ListDatabasesOptions {
  filter?: Doc
  nameOnly?: boolean
  authorizedDatabases?: boolean
  comment?: unknown
}
export interface ListDatabasesResult {
  databases: { name: string; sizeOnDisk: Long; empty: boolean }[]
  totalSize: Long
  totalSizeMb: Long
  ok: 1
}
export interface DatabaseNamesResult {
  databases: { name: string }[]
  ok: 1
}
export interface ListCollectionsOptions {
  nameOnly?: boolean
  authorizedCollections?: boolean
  batchSize?: number
  comment?: unknown
}
export interface CollectionName {
  name: string
  type: 'collection' | 'view' | 'timeseries'
}
export interface CollectionInfo extends CollectionName {
  options: Omit<CreateOptions, 'clusteredIndex'> & {
    clusteredIndex?: boolean | CreateOptions['clusteredIndex']
  }
  info: { readOnly: boolean; uuid?: UUID }
  idIndex?: Doc
}

const common = new Set([
  'lsid',
  'maxTimeMS',
  'comment',
  'readConcern',
  'writeConcern',
  'apiVersion',
  'apiStrict',
  'apiDeprecationErrors',
  'clientOperationKey',
  '$db',
  '$readPreference',
  '$clusterTime',
])
function boolean(value: unknown, name: string, allowNumeric = false) {
  if (value == null) return false
  if (allowNumeric && numeric(value)) return compare(value, 0) !== 0
  check(typeof value === 'boolean', 'Expected boolean ' + name, 14)
  return value
}
export function catalogCommand(cmd: Doc, databases: boolean) {
  const allowed = databases
    ? ['filter', 'nameOnly', 'authorizedDatabases']
    : ['filter', 'nameOnly', 'cursor', 'includePendingDrops', 'authorizedCollections']
  validateCommandOptions(cmd, allowed, false)
  if (databases) return
  boolean(cmd.includePendingDrops, 'includePendingDrops', true)
  if (cmd.cursor != null) {
    check(object(cmd.cursor), 'Expected cursor document', 14)
    for (const key of Object.keys(cmd.cursor))
      check(key === 'batchSize', 'Unknown cursor option ' + key, 40415)
  }
  return catalogBatchSize(cmd.cursor?.batchSize)
}
export function validateCommandOptions(
  cmd: Doc,
  allowed: string[],
  write: boolean,
  transaction = false,
) {
  for (const key of Object.keys(cmd).slice(1))
    check(common.has(key) || allowed.includes(key), 'Unknown command option ' + key, 40415)
  if (!write)
    check(!Object.hasOwn(cmd, 'writeConcern'), 'Catalog reads do not accept writeConcern', 72)
  if (cmd.readConcern != null) {
    check(object(cmd.readConcern), 'Expected readConcern document', 14)
    for (const key of Object.keys(cmd.readConcern))
      check(
        ['level', 'afterClusterTime', 'atClusterTime', 'afterOpTime', 'provenance'].includes(key),
        'Unknown readConcern field',
        40415,
      )
    const level = cmd.readConcern.level
    if (level != null) {
      check(typeof level === 'string', 'Expected read concern level', 14)
      check(
        ['local', 'available', 'majority', 'linearizable', 'snapshot'].includes(level),
        'Unknown read concern',
      )
      check(transaction || level === 'local', 'Command requires local read concern', 72)
    }
  }
  if (Object.hasOwn(cmd, 'maxTimeMS')) commandTimeout(cmd.maxTimeMS)
  if (cmd.apiVersion != null) {
    check(typeof cmd.apiVersion === 'string', 'Expected an API version string', 14)
    check(cmd.apiVersion === '1', 'Unsupported API version', 322)
  }
  for (const key of ['apiStrict', 'apiDeprecationErrors'])
    if (cmd[key] != null) {
      boolean(cmd[key], key)
      check(cmd.apiVersion != null, 'API version is required', 4886600)
    }
}
function catalogBatchSize(value: unknown) {
  if (value == null) return Number.MAX_SAFE_INTEGER
  check(numeric(value), 'Expected a numeric batch size', 14)
  const size = Math.trunc(Number(value))
  check(size >= 0 && Number.isFinite(size), 'Invalid batch size')
  return Math.min(size, Number.MAX_SAFE_INTEGER)
}
function predicate(filter?: Doc) {
  check(filter == null || object(filter), 'Expected a catalog filter document', 14)
  return compile(filter ?? {})
}

export function listDatabases(
  entries: [string, State][],
  options: ListDatabasesOptions = {},
  empty?: ReadonlySet<string>,
): ListDatabasesResult | DatabaseNamesResult {
  const nameOnly = boolean(options.nameOnly, 'nameOnly', true)
  boolean(options.authorizedDatabases, 'authorizedDatabases')
  const matches = predicate(options.filter)
  const ordered = entries
    .filter(([name, state]) => state.size || empty?.has(name))
    .sort(([a], [b]) => compare(a, b))
  if (nameOnly) return { databases: ordered.map(([name]) => ({ name })).filter(matches), ok: 1 }
  // A predicate on the name alone can exclude a database before any
  // index or time-series bucket needs to be measured.
  const matchName =
    options.filter != null &&
    Object.keys(options.filter).length === 1 &&
    Object.hasOwn(options.filter, 'name')
  let bytes = 0n
  const databases: ListDatabasesResult['databases'] = []
  for (const [name, state] of ordered) {
    if (matchName && !matches({ name })) continue
    const sizeOnDisk = Long.fromNumber(databaseStats(state, name, {}).totalSize)
    // The catalog contains an entry as soon as a collection exists, even
    // when its logical byte count is zero.
    const row = { name, sizeOnDisk, empty: false }
    if (!matchName && !matches(row)) continue
    databases.push(row)
    bytes += sizeOnDisk.toBigInt()
  }
  return {
    databases,
    totalSize: new Long(bytes),
    totalSizeMb: new Long(bytes / (1024n * 1024n)),
    ok: 1,
  }
}

function bucketOptions(options: CreateOptions) {
  const time = options.timeseries!.timeField
  const bound = {
    bsonType: 'object',
    required: [time],
    properties: { [time]: { bsonType: 'date' } },
  }
  const control = {
    bsonType: 'object',
    required: ['version', 'min', 'max'],
    properties: {
      version: { bsonType: 'number' },
      min: bound,
      max: bound,
      closed: { bsonType: 'bool' },
      count: { bsonType: 'number', minimum: 1 },
    },
    additionalProperties: false,
  }
  const validator = {
    $jsonSchema: {
      bsonType: 'object',
      required: ['_id', 'control', 'data'],
      properties: {
        _id: { bsonType: 'objectId' },
        control,
        data: { bsonType: 'object' },
        meta: {},
      },
      additionalProperties: false,
    },
  }
  return { validator, clusteredIndex: true, ...options }
}
export function listCollections(state: State, filter: Doc, options: ListCollectionsOptions) {
  const nameOnly = boolean(options.nameOnly, 'nameOnly')
  boolean(options.authorizedCollections, 'authorizedCollections')
  catalogBatchSize(options.batchSize)
  const matches = predicate(filter)
  const rows: CollectionName[] = []
  let examined = 0
  function add(name: string, type: CollectionName['type'], table: Table, bucket = false) {
    examined++
    const row: CollectionName = { name, type }
    if (!nameOnly) {
      const opts = { ...table.options }
      if (opts.changeStreamPreAndPostImages?.enabled === false)
        delete opts.changeStreamPreAndPostImages
      if (opts.collation) {
        const collation = expandedCollation(opts.collation)
        if (collation) opts.collation = collation
        else delete opts.collation
      }
      if (type === 'view') opts.pipeline ??= []
      const info: CollectionInfo['info'] = { readOnly: type === 'view' }
      if (type === 'collection') info.uuid = table.uuid
      const full: CollectionInfo = { ...row, options: bucket ? bucketOptions(opts) : opts, info }
      if (type === 'collection' && !bucket && !opts.clusteredIndex) {
        full.idIndex = {
          v: 2,
          key: { _id: 1 },
          name: '_id_',
          ...(opts.collation && { collation: opts.collation }),
        }
      }
      if (matches(full)) rows.push(full)
    } else if (matches(row)) rows.push(row)
  }
  for (const [name, t] of state)
    add(name, t.series ? 'timeseries' : t.options.viewOn ? 'view' : 'collection', t)
  for (const [name, t] of state) if (t.series) add('system.buckets.' + name, 'collection', t, true)
  return {
    rows,
    plan: { stage: 'COLLSCAN' as const, totalDocsExamined: examined, nReturned: rows.length },
  }
}

function definition(db: string, name: string, t: Table) {
  const { timeseries, viewOn, pipeline, collation } = t.options
  const common = { _id: db + '.' + name }
  const locale = collation && expandedCollation(collation)
  if (timeseries) {
    const { timeField, metaField, bucketMaxSpanSeconds } = timeseries
    return {
      ...common,
      viewOn: 'system.buckets.' + name,
      pipeline: [{ $_internalUnpackBucket: { timeField, metaField, bucketMaxSpanSeconds } }],
      collation: locale,
    }
  }
  return { ...common, viewOn, pipeline: pipeline ?? [], collation: locale }
}

// Single-database snapshots may be mounted under a different database name.
// Older snapshots store the definitions on the views alone.
export function restoreViews(state: State, db: string) {
  let catalog = state.get('system.views')
  if (catalog) {
    // Only rebind rows that match the stored view definition. Older files
    // could also contain user-supplied rows at this namespace.
    for (const row of [...catalog.docs.values()]) {
      if (typeof row._id !== 'string' || row._id.startsWith(db + '.')) continue
      const dot = row._id.indexOf('.')
      if (dot <= 0) continue
      const name = row._id.slice(dot + 1),
        t = state.get(name)
      if (
        (t?.series || t?.options.viewOn) &&
        equal(row, clone(definition(row._id.slice(0, dot), name, t)))
      )
        erase(catalog, row)
    }
  }
  for (const [name, t] of state) {
    if (!t.series && !t.options.viewOn) continue
    catalog ??= table()
    if (!findById(catalog, db + '.' + name)) store(catalog, definition(db, name, t))
  }
  if (catalog) state.set('system.views', catalog)
}

// The catalog is part of the same state fork as the view. Internal definition
// changes have no independent events on a database or client watch.
export function updateViews(state: State, db: string, changes: Mutation[]) {
  if (!state.size) return
  let catalog: Table | undefined
  for (const { operationType, coll, nsType } of changes) {
    if (
      !coll ||
      (operationType !== 'create' && operationType !== 'modify' && operationType !== 'drop')
    )
      continue
    const t = state.get(coll)
    if (nsType !== 'view' && nsType !== 'timeseries' && !t?.series) continue
    if (!catalog) {
      const current = state.get('system.views')
      catalog = current ? copyTable(current) : table()
      state.set('system.views', catalog)
    }
    const previous = findById(catalog, db + '.' + coll)
    if (t?.series || t?.options.viewOn) store(catalog, definition(db, coll, t), { previous })
    else if (previous) erase(catalog, previous)
  }
}
