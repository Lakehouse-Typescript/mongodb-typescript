import { primaryName } from '../catalog/clustered.js'
import { aggregationPath } from '../aggregation/aggregation-path.js'
import type { Timestamp } from '../bson/bson.js'
import type { ModifyOptions } from '../catalog/collection.js'
import type { ModifyPlan } from '../query/explain.js'
import { idEquality } from '../query/find-options.js'
import { scanRows } from '../query/find-scan.js'
import { select, type Table } from '../indexes/indexes.js'
import { sorted, sortKeys, sortRows } from '../indexes/keys.js'
import { recordPlan } from '../metrics.js'
import {
  variables,
  cmp,
  collationKey,
  timestampSource,
  fillEmptyTimestamps,
} from '../query/options.js'
import { projector } from '../query/projection.js'
import { compile } from '../query/query.js'
import { seriesUpdate } from '../timeseries/timeseries.js'
import { changesDocument, type ModifierLog } from './update-diff.js'
import { seed, updater, validateUpsertQuery } from './update.js'
import {
  check,
  clone,
  equal,
  MongoError,
  numeric,
  object,
  put,
  type Doc,
  type Sort,
} from '../values.js'
import { textMetadata, geoMetadata, metadataProvider, type MetadataProvider } from '../metadata.js'

export type WriteClock = { NOW: Date; CLUSTER_TIME?: Timestamp; USER_ROLES?: Doc[] }
export const modifyRequest = Symbol('modifyRequest')
export type WriteMode = 'one' | 'many' | 'image'
export interface WriteRequest {
  retryable: boolean
  clock?: WriteClock
  constants?: Doc
  upsertSupplied?: boolean
}

export function directWrite(t: Table, filter: Doc, options: ModifyOptions) {
  return idEquality(filter) && !Object.hasOwn(filter._id ?? {}, '$eq') && !options.hint && !t.series
}

// Each pipeline statement can override command variables with literal values.
// A supplied insert document applies only when the query has no matches.
export function prepareUpdate(
  t: Table | undefined,
  filter: Doc,
  update: Doc | Doc[],
  options: ModifyOptions,
  vars: Doc,
  many: boolean,
  replace: boolean,
): ReturnType<typeof updater> {
  check(!many || !replace, 'Multi-update requires operators or a pipeline', 9)
  if (options.upsert) validateUpsertQuery(filter)
  if (t?.options.timeseries)
    seriesUpdate(t.options.timeseries, filter, update, many, options.upsert)
  const request = options[modifyRequest]
  const constants = request?.constants
  if (request?.upsertSupplied)
    check(
      options.upsert && object(constants?.new),
      'Supplied upsert requires an insert document',
      9,
    )
  if (constants) {
    check(Array.isArray(update), 'Constants require a pipeline update', 51198)
    for (const [name, value] of Object.entries(constants)) {
      check(
        /^[a-zA-Z\u0080-\uffff][a-zA-Z0-9_\u0080-\uffff]*$/.test(name),
        'Invalid constant name',
        9,
      )
      check(
        ![
          'ROOT',
          'REMOVE',
          'NOW',
          'CLUSTER_TIME',
          'USER_ROLES',
          'SEARCH_META',
          'IS_MR',
          'JS_SCOPE',
        ].includes(name),
        'Cannot redefine a system variable',
        17275,
      )
      put(vars, name, value)
    }
  }
  const apply = updater(update, filter, options.arrayFilters, replace, vars)
  if (replace && !options.bypassEmptyTsReplacement)
    return (row, upsert) => fillEmptyTimestamps(apply(row, upsert), timestampSource(vars))
  if (!request?.upsertSupplied) return apply
  // A supplied insert uses a separate replacement, even for a pipeline with bypass enabled.
  const insert = updater(constants!.new, filter, [], true, vars)
  return (row, upsert, log) =>
    upsert ? fillEmptyTimestamps(insert(row, true), timestampSource(vars)) : apply(row, false, log)
}

export function modifySort(
  t: Table | undefined,
  filter: Doc,
  options: ModifyOptions,
  vars: Doc,
): Sort | undefined {
  const { sort, projection } = options
  if (sort == null) return
  // A direct _id write can skip parsing the sort. Projected images and
  // queries with a different collation still go through query planning.
  if (
    t &&
    directWrite(t, filter, options) &&
    !Object.keys(projection ?? {}).length &&
    t.indexes.get(primaryName(t))?.collation === collationKey(vars)
  )
    return
  check(object(sort), 'Expected sort document', 14)
  if (!Object.keys(sort).length) return
  return Object.fromEntries(
    Object.entries(sort).map(([name, v]) => {
      if (name === '$natural') {
        check(
          Object.keys(sort).length === 1 && numeric(v) && Math.abs(Number(v)) === 1,
          'Invalid $natural sort',
        )
        return [name, Number(v) as 1 | -1]
      }
      aggregationPath(name, vars)
      if (object(v)) {
        check(
          Object.keys(v).length === 1 && Object.hasOwn(v, '$meta'),
          'Expected a metadata sort',
          17312,
        )
        check(v.$meta === 'textScore', 'Invalid metadata sort', 31138)
        return [name, v]
      }
      check(numeric(v), 'Expected numeric sort direction', 15974)
      const dir = Math.trunc(Number(v))
      check(dir === 1 || dir === -1, 'Expected sort direction 1 or -1', 15975)
      return [name, dir]
    }),
  )
}

// The first matching record in index order can differ from a collection
// scan winner when several documents share the requested key.
function selectWrite(
  t: Table,
  filter: Doc,
  options: ModifyOptions,
  vars: Doc,
  many: boolean,
  incremental: boolean,
) {
  const { sort, hint } = options
  if (sort && Object.values(sort).some(object) && !Reflect.has(vars, textMetadata))
    Reflect.set(vars, textMetadata, new WeakMap())
  return select(
    t,
    filter,
    options,
    vars,
    !many || sort ? { sort, hint, limit: many ? 0 : 1 } : undefined,
    incremental,
    incremental ? 'explain' : 'execute',
  )
}

export function writeTargets(
  t: Table,
  filter: Doc,
  options: ModifyOptions,
  vars: Doc,
  many: boolean,
) {
  const { sort } = options
  const input = selectWrite(t, filter, options, vars, many, false)
  recordPlan(t, input.plan)
  let rows = input.rows
  if (sort && !input.ordered)
    rows = sorted(rows, sort, (a, b) => cmp(a, b, vars), vars, many ? Infinity : 1)
  return { plan: input.plan, rows: many ? rows : rows.slice(0, 1) }
}

export function modifyProjection(options: ModifyOptions, filter: Doc, vars: Doc) {
  if (!options.projection) return clone
  const read: MetadataProvider = (kind) => {
    check(kind !== 'sortKey', 'Sort key metadata is unavailable in findAndModify')
    return () => (kind === 'recordId' ? null : undefined)
  }
  // Score projections can also be parsed without a text or geo predicate.
  const scope = {
    [textMetadata]: new WeakMap(),
    [geoMetadata]: new WeakMap(),
    ...vars,
    [metadataProvider]: read,
  }
  // A returned image uses the command's supplied roles. Update pipelines
  // can also read the current connection's roles.
  if (!options[modifyRequest]?.clock?.USER_ROLES) Reflect.deleteProperty(scope, 'USER_ROLES')
  return projector(
    options.projection,
    scope,
    options.returnDocument === 'after' ? 'after' : true,
    filter,
    true,
  )
}

// findAndModify requests a document image. Ordinary writes return only counters.
// Resume the read scan one row at a time so a runtime error preserves partial work.
export function planModification(
  t: Table | undefined,
  clock: WriteClock,
  filter: Doc,
  update: Doc | Doc[] | undefined,
  options: ModifyOptions,
  mode: WriteMode,
  execute: boolean,
): ModifyPlan {
  check(object(filter), 'Expected filter document')
  check(!t?.options.viewOn, 'Cannot write to a view', 166)
  const many = mode === 'many'
  const image = mode === 'image'
  const remove = update === undefined
  const replace = object(update) && !Object.keys(update)[0]?.startsWith('$')
  const direct = t && directWrite(t, filter, options)
  const vars = variables(options, t?.options.collation, clock, 'write')
  const sort = modifySort(t, filter, options, vars)
  const projection =
    image && options.projection && Object.keys(options.projection).length
      ? options.projection
      : undefined
  const apply = remove ? undefined : prepareUpdate(t, filter, update, options, vars, many, replace)
  const result: ModifyPlan = {
    remove,
    many,
    image,
    after: options.returnDocument === 'after',
    sort,
    projection,
    plan: { stage: 'EOF', nReturned: 0, totalDocsExamined: 0, totalKeysExamined: 0 },
    matched: 0,
    modified: 0,
    upserted: 0,
    returned: 0,
  }
  if (!t) {
    compile(filter, vars)
    return result
  }
  const input = selectWrite(
    t,
    filter,
    { ...options, sort: direct ? undefined : sort },
    vars,
    many,
    true,
  )
  const { plan, scan } = input
  result.plan = plan
  plan.nReturned = 0
  if (direct && plan.indexName === '_id_') {
    if (options.upsert || projection) plan.stage = 'IDHACK'
    else result.express = true
  }
  const project = modifyProjection(options, filter, vars)
  if (!execute) return result
  function simulate(before?: Doc) {
    let after: Doc | undefined
    if (apply) {
      const base = before ?? seed(filter, replace, vars)
      const log: ModifierLog | undefined =
        result.express && !replace && !Array.isArray(update) ? [] : undefined
      after = apply(base, !before, log)
      if (Object.hasOwn(base, '_id')) {
        if (!Object.hasOwn(after, '_id')) after = { _id: base._id, ...after }
        check(equal(base._id, after._id), 'The _id field is immutable', 66)
      }
      // The classic UPDATE stage counts attempted changes, even identical images.
      if (!before) result.upserted++
      else if (!result.express || changesDocument(before, after, log)) result.modified++
    }
    if (before) result.matched++
    const value = result.after ? after : before
    if (image && value) {
      if (projection) project(value)
      result.returned++
    }
  }
  try {
    let rows: Iterable<Doc> = scan ? scanRows(scan) : input.rows
    if (sort && !direct && !input.ordered) {
      const sorter = sortKeys(sort, (a, b) => cmp(a, b, vars), vars)
      const page = sortRows(rows, sorter, many ? Infinity : 1, vars, plan)
      plan.blockingSort = { pattern: sort, input: page.input, ...(!many && { limit: 1 }) }
      rows = page.rows
    }
    for (const row of rows) {
      plan.nReturned++
      simulate(row)
      if (!many) break
    }
    if (!result.matched && options.upsert && apply) simulate()
  } catch (error) {
    if (!(error instanceof MongoError)) throw error
    result.error = error
  }
  return result
}
