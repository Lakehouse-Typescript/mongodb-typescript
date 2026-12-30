import { calculateObjectSize } from '../bson/bson.js'
import { debugShape, queryHash } from './query-shape.js'
import { findProjector, idEquality, validateFind } from './find-options.js'
import { variables } from './options.js'
import { compile } from './query.js'
import { textFilter } from '../indexes/text-query.js'
import { checkPipeline, recognizedStage } from '../aggregation/pipeline-limits.js'
import { check, object, clone, equal, type Doc, type IndexKey } from '../values.js'
import type { Access } from '../database.js'
import type { Plan, State, Table } from '../indexes/indexes.js'
import { mountedDatabase } from '../aggregation/window/statistics.js'

export interface QueryIndexHints {
  ns: { db: string; coll: string }
  allowedIndexes: (string | IndexKey)[]
}
export interface QuerySettings {
  indexHints?: QueryIndexHints | QueryIndexHints[]
  queryFramework?: 'classic' | 'sbe'
  reject?: boolean
  comment?: unknown
}
export type RepresentativeQuery = Doc & { $db: string } & (
    | { find: string; filter?: Doc }
    | { distinct: string; key: string; query?: Doc }
    | { aggregate: string | 1; pipeline: Doc[] }
  )
export type SettingsTarget = RepresentativeQuery | string
export interface QueryConfiguration {
  queryShapeHash: string
  settings: QuerySettings & { indexHints?: QueryIndexHints[] }
  representativeQuery?: RepresentativeQuery
  debugQueryShape?: Doc
}
export const queryPolicy = Symbol('queryPolicy')
export interface Policy {
  queryShapeHash: string
  querySettings?: QueryConfiguration['settings']
  allowedIndexes?: QueryIndexHints['allowedIndexes']
}

const common = [
  '$db',
  'comment',
  'maxTimeMS',
  'readConcern',
  'collation',
  'hint',
  'let',
  'lsid',
  'apiVersion',
  'apiStrict',
  'apiDeprecationErrors',
  '$readPreference',
  '$clusterTime',
]
const fields: Record<string, string[]> = {
  find: [
    'filter',
    'projection',
    'sort',
    'skip',
    'limit',
    'batchSize',
    'singleBatch',
    'max',
    'min',
    'returnKey',
    'showRecordId',
    'tailable',
    'awaitData',
    'mirrored',
    'oplogReplay',
    'allowDiskUse',
    'noCursorTimeout',
    'allowPartialResults',
    'maxTimeMS',
    'readOnce',
    'term',
    'resumeAfter',
    'requestResumeToken',
  ],
  aggregate: [
    'pipeline',
    'cursor',
    'allowDiskUse',
    'bypassDocumentValidation',
    'explain',
    'writeConcern',
    'exchange',
    'needsMerge',
  ],
  distinct: ['key', 'query'],
}
const administrative = new Set([
  '$querySettings',
  '$queryStats',
  '$currentOp',
  '$planCacheStats',
  '$indexStats',
  '$collStats',
  '$listLocalSessions',
  '$listSessions',
  '$listSearchIndexes',
  '$listCatalog',
  '$listSampledQueries',
  '$operationMetrics',
])
function exempt(cmd?: Doc) {
  return !!cmd?.aggregate && administrative.has(Object.keys(cmd.pipeline?.[0] ?? {})[0])
}
function express(cmd: Doc) {
  const f = cmd.filter
  return (
    cmd.find !== undefined &&
    !cmd.hint &&
    !cmd.skip &&
    !cmd.min &&
    !cmd.max &&
    !cmd.showRecordId &&
    !cmd.tailable &&
    object(f) &&
    idEquality(f) &&
    !object(f._id)
  )
}
function validateExample(cmd: Doc, removing: boolean, clock?: Doc) {
  const op = Object.keys(cmd)[0]
  check(Object.hasOwn(fields, op), 'Expected a find, distinct or aggregate query', 7746402)
  check(cmd.$db != null, 'Missing $db in representative query', 40414)
  check(typeof cmd.$db === 'string', 'Expected a database name', 14)
  for (const k of Object.keys(cmd).slice(1))
    check(common.includes(k) || fields[op].includes(k), 'Unknown command field ' + k, 40415)
  const name = cmd[op]
  check(
    typeof name === 'string' || (op === 'aggregate' && name === 1),
    'Expected collection name',
    14,
  )
  check(
    name && cmd.$db.length && !/[.\0/ "$]/.test(cmd.$db) && !String(name).includes('\0'),
    'Invalid namespace',
    73,
  )
  const vars = variables(cmd, undefined, clock)
  if (op === 'aggregate') {
    check(cmd.pipeline != null, 'Missing pipeline', 40414)
    check(Array.isArray(cmd.pipeline), 'Expected a pipeline array', 14)
    checkPipeline(cmd.pipeline, vars)
    for (const stage of cmd.pipeline) {
      check(
        object(stage) && Object.keys(stage).length === 1,
        'Expected one stage per document',
        40323,
      )
      const k = Object.keys(stage)[0]
      check(recognizedStage(k), 'Unrecognized pipeline stage ' + k, 40324)
      if (k === '$match')
        compile(stage.$match, vars, textFilter(stage.$match) ? () => true : undefined)
    }
  } else {
    const filter = (op === 'find' ? cmd.filter : cmd.query) ?? {}
    check(object(filter), 'Expected a filter document', 14)
    compile(filter, vars, textFilter(filter) ? () => true : undefined)
    if (op === 'find') {
      validateFind(cmd)
      if (cmd.projection) findProjector(cmd, filter, vars)
      if (cmd.sort)
        for (const v of Object.values(cmd.sort))
          check(v === 1 || v === -1 || object(v), 'Invalid sort direction', 15975)
    } else {
      check(cmd.key != null, 'Missing distinct key', 40414)
      check(typeof cmd.key === 'string', 'Expected a string key', 14)
    }
  }
  if (removing) return
  check(
    !['local', 'config', 'admin'].includes(cmd.$db),
    'Query settings require a user database',
    8584900,
  )
  check(!String(name).startsWith('system.'), 'Query settings require a user collection', 8584901)
  check(!express(cmd), 'The _id fast path bypasses query settings', 7746606)
}
export async function identify(target: SettingsTarget, removing = false, clock?: Doc) {
  if (typeof target === 'string') {
    check(/^[a-f0-9]+$/i.test(target) && !(target.length % 2), 'Hash must be a hex string')
    check(target.length === 64, 'Expected a 32-byte hash', 16)
    return { queryShapeHash: target.toUpperCase() }
  }
  check(object(target), 'Expected a query or a hash', 14)
  const representativeQuery = clone(target)
  validateExample(representativeQuery, removing, clock)
  return { queryShapeHash: await queryHash(representativeQuery), representativeQuery }
}
function indexHints(value: any): QueryIndexHints[] {
  check(object(value) || Array.isArray(value), 'Expected index hints array or object', 9)
  const result: QueryIndexHints[] = []
  for (const h of Array.isArray(value) ? value : [value]) {
    check(object(h), 'Expected an index hint document', 10065)
    const { ns, allowedIndexes } = h
    check(allowedIndexes != null && ns != null, 'Index hints require ns and allowedIndexes', 40414)
    check(object(ns) && Array.isArray(allowedIndexes), 'Invalid index hint types', 14)
    check(ns.db != null, 'Missing ns.db', 8727500)
    check(ns.coll != null, 'Missing ns.coll', 8727501)
    check(
      typeof ns.db === 'string' && typeof ns.coll === 'string',
      'Index namespace requires strings',
      14,
    )
    check(
      Object.keys(ns).every((k) => k === 'db' || k === 'coll'),
      'Unknown index hint field',
      40415,
    )
    if (!allowedIndexes.length) continue
    check(
      !result.some((r) => r.ns.db === ns.db && r.ns.coll === ns.coll),
      'Duplicate namespace in index hints',
      7746608,
    )
    for (const hint of allowedIndexes) {
      if (typeof hint === 'string') continue
      check(object(hint), 'Expected a key pattern or name', 9)
      const keys = Object.keys(hint)
      check(keys.length, 'Empty index key pattern', 9646000)
      if (Object.hasOwn(hint, '$natural'))
        check(keys.length === 1 && [1, -1].includes(hint.$natural), 'Invalid natural scan', 9)
      else
        check(
          keys.every(
            (k) =>
              k.length &&
              (typeof hint[k] === 'number'
                ? hint[k] !== 0
                : ['hashed', 'text', '2d', '2dsphere', 'wildcard'].includes(hint[k])),
          ),
          'Invalid index key pattern',
          9646001,
        )
    }
    result.push({ ns: { db: ns.db, coll: ns.coll }, allowedIndexes })
  }
  return result
}
export function parseSettings(input: QuerySettings) {
  check(input != null, 'Missing query settings', 40414)
  check(object(input), 'Expected a settings document', 14)
  const settings: QueryConfiguration['settings'] = {}
  if (input.indexHints != null) settings.indexHints = indexHints(input.indexHints)
  if (input.queryFramework != null) {
    check(typeof input.queryFramework === 'string', 'Expected a query framework string', 14)
    check(['sbe', 'classic'].includes(input.queryFramework), 'Expected classic or sbe')
    settings.queryFramework = input.queryFramework
  }
  if (input.reject != null) {
    check(typeof input.reject === 'boolean', 'Expected a boolean reject flag', 14)
    settings.reject = input.reject
  }
  if (Object.hasOwn(input, 'comment')) settings.comment = input.comment
  check(Object.keys(settings).length, 'Expected query settings', 8727502)
  return clone(settings)
}
export function revise(
  current: readonly QueryConfiguration[],
  target: Awaited<ReturnType<typeof identify>>,
  patch?: ReturnType<typeof parseSettings>,
) {
  const old = current.find((row) => row.queryShapeHash === target.queryShapeHash)
  const rows = current.filter((row) => row !== old)
  if (!patch) return { rows }
  const settings = { ...old?.settings, ...patch }
  if (!settings.indexHints?.length) delete settings.indexHints
  if (!settings.reject) delete settings.reject
  check(
    settings.indexHints || settings.queryFramework || settings.reject,
    'Settings must include a nondefault value',
    7746604,
  )
  const record: QueryConfiguration = { ...old, ...target, settings }
  check(
    !settings.reject || !exempt(record.representativeQuery),
    'Administrative stages are exempt from rejection',
    8705200,
  )
  rows.push(record)
  check(
    calculateObjectSize({ settings: rows }) < 16 * 1024 * 1024,
    'Query settings exceed 16 MiB',
    2,
  )
  return { rows, record }
}
export function listed(rows: readonly QueryConfiguration[], options: Doc) {
  check(object(options), '$querySettings expects a document', 7746800)
  check(
    Object.keys(options).every((k) => k === 'showDebugQueryShape'),
    'Unknown $querySettings option',
    40415,
  )
  check(
    options.showDebugQueryShape == null || typeof options.showDebugQueryShape === 'boolean',
    'Expected a boolean showDebugQueryShape',
    14,
  )
  return rows.map((row) => {
    const copy = clone(row)
    if (options.showDebugQueryShape && copy.representativeQuery)
      copy.debugQueryShape = debugShape(copy.representativeQuery)
    return copy
  })
}
// Each publication replaces the immutable settings array. Readers on older
// snapshots keep their own index until the snapshot is released.
const catalogs = new WeakMap<readonly QueryConfiguration[], Map<string, QueryConfiguration>>()
function lookup(rows: readonly QueryConfiguration[], hash: string) {
  if (!rows.length) return
  let catalog = catalogs.get(rows)
  if (!catalog) {
    catalog = new Map(rows.map((row) => [row.queryShapeHash, row]))
    catalogs.set(rows, catalog)
  }
  return catalog.get(hash)
}

export async function resolvePolicy(
  access: Access,
  options: Doc,
  command: Doc,
  explain: boolean,
): Promise<Policy | undefined> {
  const rows = access.querySettings()
  if (!rows.length && !explain) return
  const db = Reflect.get(options, mountedDatabase) ?? access.databaseName()
  const cmd = { ...command, ...options, $db: db }
  if (express(cmd) || ['admin', 'local', 'config'].includes(db)) return
  const queryShapeHash = await queryHash(cmd)
  const querySettings = lookup(rows, queryShapeHash)?.settings
  check(
    explain || !querySettings?.reject || exempt(cmd),
    'Query rejected by admin query settings',
    411,
  )
  if (!querySettings) return explain ? { queryShapeHash } : undefined
  const coll = command[Object.keys(command)[0]]
  const allowedIndexes = querySettings.indexHints?.find(
    (h) => h.ns.db === db && h.ns.coll === coll,
  )?.allowedIndexes
  return { queryShapeHash, querySettings, allowedIndexes }
}
export function describePolicy(plan: Plan, policy?: Policy) {
  if (!policy) return
  plan.queryShapeHash = policy.queryShapeHash
  if (policy.querySettings) plan.querySettings = clone(policy.querySettings)
}

export function withPolicy<T extends object>(options: T, policy?: Policy): T {
  return policy ? { ...options, [queryPolicy]: policy } : options
}
export function policyOf(options: object): Policy | undefined {
  return Reflect.get(options, queryPolicy)
}

export function restrictedTable(table: Table, patterns: QueryIndexHints['allowedIndexes']) {
  const indexes = new Map(
    [...table.indexes].filter(
      ([name, index]) =>
        !index.spec.hidden &&
        patterns.some((k) => (typeof k === 'string' ? k === name : equal(k, index.spec.key))),
    ),
  )
  return { ...table, indexes }
}
// A lookup plans its foreign read independently. Preserve the original table
// and all index identities for catalog access, statistics and live cursors.
export function lookupState(state: State, stages: Doc[], db: string, policy?: Policy) {
  let filtered: State | undefined
  for (const { ns, allowedIndexes } of policy?.querySettings?.indexHints ?? []) {
    if (ns.db !== db) continue
    const table = state.get(ns.coll)
    if (!table) continue
    const spec = stages.find((s) => s?.$lookup?.from === ns.coll)?.$lookup
    if (!spec) continue
    const candidate = restrictedTable(table, allowedIndexes)
    const natural = allowedIndexes.some((k) => object(k) && Object.hasOwn(k, '$natural'))
    const usable = [...candidate.indexes.values()].some(
      (i) => !spec.foreignField || i.pattern.paths[0] === spec.foreignField,
    )
    if (!usable && !natural) {
      if (policy?.querySettings?.queryFramework === 'sbe')
        policy = { ...policy, allowedIndexes: undefined }
      continue
    }
    filtered ??= new Map(state)
    filtered.set(ns.coll, candidate)
  }
  return { foreign: filtered ?? state, policy }
}
