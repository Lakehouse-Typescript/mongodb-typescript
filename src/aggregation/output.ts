import { storageDepth } from '../bson/bson-depth.js'
import { checkPipeline } from './pipeline-limits.js'
import { timeSeries, type TimeSeriesOptions } from '../timeseries/timeseries.js'
import { maxDocumentSize, checkInternalSize } from '../limits.js'
import { aggregationPath } from './aggregation-path.js'
import { variable } from '../expressions/array-expressions.js'
import { calculateObjectSize, ObjectId, type Timestamp } from '../bson/bson.js'
import { created, type Mutation } from '../change-streams/changes.js'
import { expression, validateExpression } from '../expressions/expressions.js'
import {
  addIndex,
  copyTable,
  select,
  store,
  table,
  type State,
  type Table,
} from '../indexes/indexes.js'
import { collationKey, variables } from '../query/options.js'
import { knownStage, transform } from '../transform.js'
import { comparePaths, type ModifierLog } from '../write/update-diff.js'
import { seed, updater } from '../write/update.js'
import { check, clone, equal, MongoError, object, own, put, type Doc } from '../values.js'

interface Output {
  timeseries?: TimeSeriesOptions
  db: string
  coll: string
  merge?: {
    explicit: boolean
    keys: Map<string, string[]>
    matched: 'replace' | 'merge' | 'keepExisting' | 'fail' | Doc[]
    unmatched: 'insert' | 'discard' | 'fail'
    bindings?: Doc
  }
}

function mode<T extends string>(value: string, allowed: readonly T[]): asserts value is T {
  check((allowed as readonly string[]).includes(value), 'Invalid merge mode')
}

function fields(spec: Doc, allowed: string[]) {
  for (const k of Object.keys(spec)) check(allowed.includes(k), 'Unknown option ' + k, 40415)
}

function namespace(value: any, current: string, merge: boolean): Output {
  let db = current
  let coll: string
  if (typeof value === 'string') coll = value
  else {
    check(object(value), 'Expected an output namespace', merge ? 51178 : 16990)
    fields(value, merge ? ['db', 'coll'] : ['db', 'coll', 'timeseries'])
    for (const v of [value.db, value.coll])
      check(v == null || typeof v === 'string', 'Expected string', 14)
    if (merge) {
      check(value.coll, 'Expected a collection name', 5786801)
      db = value.db || current
    } else {
      check(value.db != null && value.coll != null, 'Expected db and coll', 40414)
      db = value.db
    }
    coll = value.coll
  }
  check(
    db && !/[." \0/\\$]/.test(db) && new TextEncoder().encode(db).length <= 63,
    'Invalid database name',
    73,
  )
  check(coll && !coll.startsWith('.') && !coll.includes('\0'), 'Invalid collection name', 73)
  check(!coll.startsWith('system.'), 'Cannot write to a system collection', merge ? 31319 : 17385)
  check(
    !['admin', 'local', 'config'].includes(db),
    'Cannot write to an internal database',
    merge ? 31320 : 31321,
  )
  if (!merge) check(!coll.includes('$'), 'Invalid $out collection', 20)
  return {
    db,
    coll,
    timeseries:
      !merge && object(value) && value.timeseries != null
        ? timeSeries(value.timeseries, undefined, 'output')
        : undefined,
  }
}

function mergeOutput(spec: any, current: string, clock: Doc): Output {
  const shorthand = typeof spec === 'string'
  if (shorthand) spec = { into: spec }
  check(object(spec), 'Expected $merge options', 14)
  fields(spec, ['into', 'on', 'whenMatched', 'whenNotMatched', 'let'])
  check(Object.hasOwn(spec, 'into'), 'Expected into', 40414)
  check(shorthand || spec.into !== '', 'Expected nonempty into', 5786800)
  const output = namespace(spec.into, current, true)
  const { on = '_id', whenMatched: matched = 'merge' } = spec
  const unmatched = spec.whenNotMatched ?? 'insert'
  const names = typeof on === 'string' ? [on] : on
  check(Array.isArray(names), 'Expected a merge key or array', 51186)
  check(names.length, 'Expected a nonempty merge key', 51187)
  const keys = new Map<string, string[]>()
  for (const name of names) {
    check(typeof name === 'string', 'Expected a field name', 51134)
    check(!keys.has(name), 'Duplicate merge field', 31465)
    keys.set(name, aggregationPath(name, clock))
  }
  if (Array.isArray(matched)) {
    for (const stage of matched) {
      check(object(stage), 'Expected a pipeline stage', 14)
      const ops = Object.keys(stage)
      check(ops.length === 1, 'Expected one pipeline stage', 40323)
      check(knownStage(ops[0]), 'Unknown stage ' + ops[0], 40324)
    }
  } else {
    check(typeof matched === 'string', 'Expected a whenMatched mode or pipeline', 51191)
    mode(matched, ['merge', 'replace', 'keepExisting', 'fail'])
  }
  check(typeof unmatched === 'string', 'Expected a whenNotMatched mode', 14)
  mode(unmatched, ['insert', 'discard', 'fail'])
  check(spec.let == null || object(spec.let), 'Expected let bindings', 14)
  check(
    unmatched === 'insert' || (matched !== 'keepExisting' && matched !== 'fail'),
    'Unsupported merge mode combination',
    51181,
  )
  output.merge = {
    keys,
    explicit: spec.on !== undefined,
    matched,
    unmatched,
    bindings: spec.let ?? undefined,
  }
  return output
}

export function parseOutput(stages: Doc[], current: string, clock: Doc) {
  for (const [i, stage] of stages.entries()) {
    if (!object(stage) || (!Object.hasOwn(stage, '$out') && !Object.hasOwn(stage, '$merge')))
      continue
    check(Object.keys(stage).length === 1, 'Expected one pipeline stage', 40323)
    check(i === stages.length - 1, 'Output stage must be last', 40601)
    return Object.hasOwn(stage, '$out')
      ? namespace(stage.$out, current, false)
      : mergeOutput(stage.$merge, current, clock)
  }
}

type Writer = (rows: Iterable<Doc>, changes: Mutation[]) => MongoError | undefined

// Prepare a whole batch before dispatch. A malformed key cancels the pending
// batch, while a write error leaves other operations in that batch eligible.
function batches<T>(
  rows: Iterable<Doc>,
  prepare: (row: Doc) => [T, number],
  apply: (op: T) => void,
) {
  let batch: T[] = []
  let bytes = 0
  function flush() {
    let error: MongoError | undefined
    for (const op of batch) {
      try {
        apply(op)
      } catch (e) {
        if (!(e instanceof MongoError)) throw e
        if (!error || error.code === 13113) error = e
      }
    }
    return error
  }
  try {
    for (const row of rows) {
      const [op, size] = prepare(row)
      if (batch.length && (batch.length >= 100000 || bytes + size > maxDocumentSize)) {
        const error = flush()
        if (error) return error
        batch = []
        bytes = 0
      }
      batch.push(op)
      bytes += size
    }
    return flush()
  } catch (e) {
    if (!(e instanceof MongoError)) throw e
    return e
  }
}

function replaceCollection(
  state: State,
  coll: string,
  previous: Table | undefined,
  bypass: boolean,
  maxDepth: number,
  reserveTimestamp?: () => Timestamp,
  timeseries?: TimeSeriesOptions,
): Writer {
  if (timeseries && previous) {
    check(previous.options.timeseries, 'Expected a time-series destination', 7268700)
    check(equal(timeseries, previous.options.timeseries), 'Time-series options must match', 7406103)
  }
  check(!previous?.options.capped, 'Cannot use $out with a capped collection', 17152)
  check(!previous?.options.viewOn, 'Cannot replace a view', 166)
  return (rows, changes) => {
    const target = table(previous?.options ?? { timeseries }, 'output')
    const firstChange = changes.length
    const temp = 'tmp.agg_out.' + crypto.randomUUID()
    const create = created(temp, target)
    create.operationDescription = { temp: true, ...create.operationDescription }
    changes.push(create)
    const indexes: Doc[] = []
    for (const { spec } of previous?.indexes.values() ?? []) {
      if (spec.name === '_id_' || spec.clustered) continue
      addIndex(target, spec.key, spec, true)
      indexes.push({ v: 2, ...spec })
    }
    if (indexes.length)
      changes.push({
        coll: temp,
        collectionUUID: target.uuid,
        operationType: 'createIndexes',
        operationDescription: { indexes },
      })
    if (!target.series)
      target.record = (m) => changes.push({ ...m, coll: temp, collectionUUID: target.uuid })
    const error = batches<Doc>(
      rows,
      (row) => {
        const bytes = calculateObjectSize(row)
        checkInternalSize(bytes)
        return [row, bytes]
      },
      (row) => store(target, row, { bypass, maxDepth, reserveTimestamp }),
    )
    delete target.record
    if (target.series) {
      changes.length = firstChange
      if (!error) {
        state.set(coll, target)
        changes.push(previous ? { operationType: 'rename', internal: true } : created(coll, target))
      }
      return error
    }
    if (error) {
      changes.push(
        { coll: temp, operationType: 'drop', collectionUUID: target.uuid },
        { coll: temp, operationType: 'invalidate' },
      )
      return error
    }
    state.set(coll, target)
    changes.push(
      {
        coll: temp,
        operationType: 'rename',
        to: coll,
        collectionUUID: target.uuid,
        operationDescription: previous ? { dropTarget: previous.uuid } : {},
      },
      { coll: temp, operationType: 'invalidate' },
      { coll, operationType: 'invalidate' },
    )
  }
}

type Merge = NonNullable<Output['merge']>
interface Operation {
  entryBytes: number
  row: Doc
  query: Doc
  bindings: Doc
}

function prepareMerge(spec: Merge, vars: Doc) {
  const { keys, matched, unmatched, bindings } = spec
  check(!bindings || Array.isArray(matched), 'let requires a whenMatched pipeline', 51199)
  const definitions = { ...bindings }
  if (Array.isArray(matched)) {
    check(
      !Object.hasOwn(definitions, 'new') || definitions.new === '$$ROOT',
      'new must reference $$ROOT',
      51273,
    )
    if (!bindings || unmatched === 'insert') definitions.new = '$$ROOT'
  }
  const entries = Object.entries(definitions)
  for (const [name, value] of entries) {
    variable(name)
    validateExpression(value, vars)
  }
  // Local writes count the update modification and its per-document constants.
  // Pipeline arrays reserve a type byte, five index digits and a terminator
  // per entry, plus the same allowance for the pipeline itself.
  const arrayEntry = 7
  const pipelineBytes = Array.isArray(matched)
    ? matched.reduce((bytes, stage) => bytes + calculateObjectSize(stage) + arrayEntry, arrayEntry)
    : undefined
  const modifier =
    matched === 'merge' ? '$set' : matched === 'keepExisting' ? '$setOnInsert' : undefined
  const wrapperBytes = modifier ? calculateObjectSize({ [modifier]: null }) : 0
  // The full update entry has a separate internal BSON limit. A null
  // placeholder includes the field's type and name, with zero payload bytes.
  const upsert = unmatched === 'insert'
  const base = calculateObjectSize({
    q: null,
    u: Array.isArray(matched) ? matched : null,
    multi: false,
    upsert,
    upsertSupplied: upsert ? Array.isArray(matched) : undefined,
    c: entries.length ? null : undefined,
  })
  return (row: Doc): [Operation, number] => {
    if (keys.has('_id') && !Object.hasOwn(row, '_id')) row = { ...row, _id: new ObjectId() }
    const query: Doc = {}
    for (const [name, parts] of keys) {
      let value: any = row
      for (const part of parts) value = object(value) ? own(value, part) : undefined
      check(value != null, 'Missing or null merge field ' + name, 51132)
      check(!Array.isArray(value), 'Array merge field ' + name, 51185)
      put(query, name, value)
    }
    const resolved: Doc = {}
    for (const [name, value] of entries) {
      const v = expression(value, row, vars)
      if (v !== undefined) put(resolved, name, v)
    }
    const modification = pipelineBytes ?? wrapperBytes + calculateObjectSize(row)
    const constants = entries.length ? calculateObjectSize(resolved) : 0
    const queryBytes = calculateObjectSize(query)
    checkInternalSize(queryBytes)
    checkInternalSize(constants)
    if (pipelineBytes === undefined) checkInternalSize(modification)
    const entryBytes =
      base + queryBytes + constants + (pipelineBytes === undefined ? modification : 0)
    return [{ row, query, bindings: resolved, entryBytes }, modification + constants]
  }
}

function mergeIndex(target: Table, keys: Merge['keys'], vars: Doc) {
  return [...target.indexes.values()].find(
    (i) =>
      !i.text &&
      !i.geo &&
      i.spec.unique &&
      !i.spec.partialFilterExpression &&
      i.collation === collationKey(vars) &&
      i.pattern.paths.length === keys.size &&
      i.pattern.paths.every((k) => keys.has(k)),
  )
}

function applyMerge(
  target: Table,
  spec: Merge,
  vars: Doc,
  bypass: boolean,
  reserveTimestamp?: () => Timestamp,
) {
  const maxDepth = storageDepth(vars)
  const { keys, matched, unmatched } = spec
  const local = variables({}, target.options.collation, vars)
  const index = mergeIndex(target, keys, local)
  function filter(query: Doc) {
    return Object.fromEntries(Object.entries(query).map(([k, v]) => [k, { $eq: v }]))
  }
  function find(query: Doc) {
    if (!index) return select(target, filter(query), {}, local, { limit: 1 }).rows[0]
    const values = index.pattern.paths.map((k) => query[k])
    const entry = index.buckets.get(values)?.[Symbol.iterator]().next().value
    return entry && target.docs.get(entry[0])
  }
  // The update runs in the destination's collation, with command-level variables.
  const outer = { ...Object.fromEntries(Object.entries(vars)), ...local }
  let checkedPipeline = false
  return ({ row, query, bindings, entryBytes }: Operation) => {
    if (!checkedPipeline && Array.isArray(matched)) {
      checkPipeline(matched, local)
      checkedPipeline = true
    }
    if (matched === 'fail') {
      store(target, row, { bypass, maxDepth, reserveTimestamp })
      return
    }
    checkInternalSize(entryBytes)
    const steps = Array.isArray(matched)
      ? matched.map((stage) => transform(stage, { ...outer, ...bindings }, true))
      : undefined
    const existing = find(query)
    if (!existing) {
      check(unmatched !== 'fail', 'Missing match for $merge', 13113)
      if (unmatched === 'discard') return
    }
    if (matched === 'keepExisting' && existing) return
    if (steps) {
      const result = existing ? steps.reduce((doc, step) => step(doc), clone(existing)) : row
      store(target, result, {
        maxDepth,
        previous: existing,
        bypass,
        update: 'pipeline',
        reserveTimestamp: existing ? undefined : reserveTimestamp,
        insertMode: 'upsert',
      })
      return
    }
    const names = Object.keys(row)
    if (existing) check(!names.some((k) => k.startsWith('$')), 'Invalid dollar-prefixed field', 52)
    if (matched === 'replace') {
      store(target, row, {
        maxDepth,
        previous: existing,
        bypass,
        insertMode: 'upsert',
        reserveTimestamp,
      })
      return
    }
    const ordered = Object.fromEntries(names.sort(comparePaths).map((k) => [k, row[k]]))
    const update = { $set: ordered }
    const base = existing ?? seed(filter(query))
    const log: ModifierLog = []
    const dotted = names.some((k) => k.includes('.'))
    const result = dotted
      ? updater(update, filter(query), [], false, local)(base, !existing, log)
      : { ...base, ...ordered }
    if (existing && !dotted)
      for (const path of names) log.push({ op: '$set', path, arg: row[path] })
    store(target, result, {
      maxDepth,
      previous: existing,
      bypass,
      update: log,
      insertMode: 'upsert',
    })
  }
}

export function outputWriter(
  output: Output,
  state: State,
  vars: Doc,
  bypass = false,
  reserveTimestamp?: () => Timestamp,
): Writer {
  const { coll, merge } = output
  const previous = state.get(coll)
  if (!merge)
    return replaceCollection(
      state,
      coll,
      previous,
      bypass,
      storageDepth(vars),
      reserveTimestamp,
      output.timeseries,
    )
  if (merge.explicit) {
    const { keys } = merge
    const indexed =
      previous && !previous.series
        ? mergeIndex(previous, keys, vars)
        : keys.size === 1 && keys.has('_id')
    check(indexed, 'Expected unique index for $merge', 51183)
  }
  const prepare = prepareMerge(merge, vars)
  return (rows, changes) => {
    const target = previous ? copyTable(previous) : table()
    target.record = (m) => changes.push({ ...m, coll, collectionUUID: target.uuid })
    const apply = applyMerge(target, merge, vars, bypass, reserveTimestamp)
    const error = batches(rows, prepare, (operation) => {
      check(!previous?.series && !previous?.options.viewOn, 'Cannot write to a view', 166)
      check(!coll.includes('$'), 'Invalid destination collection name', 73)
      apply(operation)
    })
    delete target.record
    if (changes.length) {
      if (!previous) changes.unshift(created(coll, target))
      state.set(coll, target)
    }
    return error
  }
}
