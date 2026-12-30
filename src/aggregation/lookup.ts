import { calculateObjectSize } from '../bson/bson.js'
import { documentBytes, memoryLimits } from './aggregation-memory.js'
import { viewPipeline } from '../catalog/view-plan.js'
import { isRegex } from '../query/patterns.js'
import type { Plan } from '../indexes/indexes.js'
import { unionTrace } from './union.js'
import { now } from '../metrics.js'
import type { LookupStats } from './join-read.js'
import { carryMetadata, planTextScore } from '../metadata.js'
import { checkTraversal, aggregationPath, joinKeys, writePath } from './aggregation-path.js'
import { variable } from '../expressions/array-expressions.js'
import { expression, validateExpression } from '../expressions/expressions.js'
import { equalityJoin } from './equality-join.js'
import {
  optimizeSorts,
  pipeline,
  sortLimit,
  sourceStage,
  type Lookup,
  type ForeignView,
} from './pipeline.js'
import { check, object, put, type Doc } from '../values.js'

export function documentSource(arg: any, vars: Doc, checking = false): Doc[] {
  check(!object(arg) || Object.keys(arg).length, 'Empty $documents expression', 51270)
  validateExpression(arg, vars)
  if (checking) return []
  const docs = expression(arg, {}, vars)
  check(Array.isArray(docs), 'Expected an array for $documents', 5858203)
  check(docs.every(object), 'Expected objects in $documents', 40228)
  return docs.slice()
}

function source(name: unknown, stages: unknown, union: boolean) {
  check(Array.isArray(stages) && stages.every(object), 'Expected an array of pipeline stages', 14)
  if (name === undefined) {
    check(
      stages.length && Object.hasOwn(stages[0], '$documents'),
      'Expected a collection or leading $documents',
      9,
    )
  } else {
    if (!union && object(name)) {
      for (const [key, v] of Object.entries(name)) {
        check(key === 'coll' || key === 'db', 'Unknown namespace field', 40415)
        check(typeof v === 'string', 'Expected a namespace string', 14)
      }
    }
    check(typeof name === 'string', 'Expected collection name', union ? 14 : 9)
    check(
      name.length && !name.startsWith('.') && !name.includes('\0'),
      'Invalid collection name',
      73,
    )
  }
  for (const [i, stage] of stages.entries()) {
    check(Object.keys(stage).length === 1, 'Expected one pipeline stage', 40323)
    if (Object.hasOwn(stage, '$documents')) {
      check(!i, '$documents must come first', 40602)
      check(name === undefined, '$documents requires a collectionless pipeline', 73)
    }
    check(
      !Object.hasOwn(stage, '$out') && !Object.hasOwn(stage, '$merge'),
      'Writes are not allowed in a join pipeline',
      union ? 31441 : 51047,
    )
  }
  const initial = sourceStage(stages, true)
  return {
    name,
    initial,
    steps: name === undefined || initial ? stages.slice(1) : stages,
    input: stages[0]?.$documents,
  }
}

export function unionWith(
  spec: any,
  lookup: Lookup,
  vars: Doc,
  depth: number,
  checking: boolean,
  available: number,
): { rows: Doc[]; plan?: Plan } {
  const options = typeof spec === 'string' ? { coll: spec } : spec
  check(object(options), 'Expected a collection or $unionWith options', 9)
  for (const k of Object.keys(options))
    check(k === 'coll' || k === 'pipeline', 'Unknown $unionWith option', 40415)
  const { name, steps, input, initial } = source(
    options.coll,
    options.pipeline === undefined ? [] : options.pipeline,
    true,
  )
  const scope = { ...vars }
  if (name !== undefined) lookup.checkForeign?.(name, options.pipeline ?? [], vars, depth, false)
  checking ||= !available
  if (!checking && !initial && name !== undefined) {
    const result = lookup.union?.(name, steps, scope, depth, available)
    if (result) return result
  }
  const rows =
    name === undefined
      ? documentSource(input, scope, checking)
      : lookup(name, checking, initial, scope)
  if (initial?.$match) planTextScore(scope, steps)
  if (name === undefined && lookup.stats && !checking) {
    const plan: Plan = { stage: 'EOF', nReturned: rows.length, totalDocsExamined: 0 }
    const trace = unionTrace(plan, [], steps, 0, rows.length)
    plan.unionStats!.inline = { input, ...(lookup.plannerOnly && { constant: rows }) }
    const result = pipeline(
      lookup.plannerOnly ? [] : rows,
      steps,
      lookup,
      scope,
      depth,
      false,
      trace,
    )
    plan.nReturned = result.length
    return { rows: result.length > available ? result.slice(0, available) : result, plan }
  }
  return {
    rows: pipeline(rows, steps, lookup, scope, depth, checking, undefined, false, available),
  }
}

function random(v: any): boolean {
  if (Array.isArray(v)) return v.some(random)
  return (
    object(v) &&
    (Object.hasOwn(v, '$rand') ||
      Object.hasOwn(v, '$sample') ||
      Object.hasOwn(v, '$sampleRate') ||
      Object.values(v).some(random))
  )
}

function correlated(value: any, names: Set<string>): boolean {
  if (typeof value === 'string')
    return value.startsWith('$$') && names.has(value.slice(2).split('.')[0])
  if (Array.isArray(value)) return value.some((v) => correlated(v, names))
  return object(value) && Object.values(value).some((v) => correlated(v, names))
}

// A local equality is part of each foreign query. For a pipeline lookup,
// optimize the combined stages first: a predicate that moves before a view
// projection can change which prefix is independent of the outer row.
function planViewJoin(
  view: ForeignView,
  steps: Doc[],
  local: boolean,
  names: Set<string>,
  depth: number,
) {
  const stages = local ? [] : viewPipeline([...view.stages, ...steps])
  const dynamic =
    local || names.has('CURRENT')
      ? 0
      : stages.findIndex((stage) => random(stage) || correlated(stage, names))
  const prefix = dynamic > 0 ? stages.slice(0, dynamic) : stages
  return {
    read(filter: Doc, scope: Doc, stats?: LookupStats) {
      const active = local ? viewPipeline([...view.stages, { $match: filter }, ...steps]) : prefix
      return { rows: view.read(active, scope, depth, stats), remaining: [] }
    },
    filter: {} as Doc,
    reuse: dynamic !== 0,
    tail: dynamic > 0 ? stages.slice(dynamic) : [],
  }
}

// Coalesce consecutive matches before choosing a reusable prefix. A later
// correlated predicate can then tighten the very first index seek.
function planJoin(lookup: Lookup, name: string, steps: Doc[], local: boolean, names: Set<string>) {
  if (!lookup.reader || !object(steps[0]?.$match)) return
  const optimized = optimizeSorts(steps)
  let n = 1
  while (object(optimized[n]?.$match)) n++
  const filter =
    n === 1 ? optimized[0].$match : { $and: optimized.slice(0, n).map((step) => step.$match) }
  const stages = n === 1 ? optimized : [{ $match: filter }, ...optimized.slice(n)]
  const dynamic =
    local || names.has('CURRENT')
      ? 0
      : stages.findIndex((stage) => random(stage) || correlated(stage, names))
  const prefix = dynamic > 0 ? stages.slice(0, dynamic) : stages
  const read = lookup.reader(name, prefix)
  if (read)
    return { read, filter, reuse: dynamic !== 0, tail: dynamic > 0 ? stages.slice(dynamic) : [] }
}

export function lookupStage(
  rows: Doc[],
  spec: any,
  lookup: Lookup,
  vars: Doc,
  depth: number,
  unwound = false,
): Doc[] {
  check(object(spec), 'Expected $lookup options', 9)
  for (const [k, v] of Object.entries(spec)) {
    if (k === 'pipeline' || k === 'from') continue
    if (k === 'let') check(object(v), 'Expected $lookup variables', 9)
    else
      check(
        ['as', 'localField', 'foreignField'].includes(k) && typeof v === 'string',
        'Invalid $lookup argument ' + k,
        9,
      )
  }
  const { name, steps, input, initial } = source(
    spec.from,
    spec.pipeline === undefined ? [] : spec.pipeline,
    false,
  )
  check(spec.as, 'Missing $lookup output path', 9)
  const output = aggregationPath(spec.as, vars)
  const maxBytes = memoryLimits(vars).lookupBytes
  const sizes = new WeakMap<Doc, number>()
  let previous: Doc[] | undefined
  const attach = (row: Doc, results: Doc[]) => {
    checkTraversal(output, vars)
    if (!unwound && results !== previous) {
      let used = 0
      for (const result of results) {
        let size = sizes.get(result)
        if (size === undefined) {
          size = equality ? 9 + calculateObjectSize(result) : documentBytes(result)
          sizes.set(result, size)
        }
        // The classic executor checks the previous total as it pulls each
        // new document. The slot-based join checks the complete growing array.
        if (!equality)
          check(used <= maxBytes, 'Joined documents exceed the $lookup memory limit', 4568)
        used += size
        if (equality) check(used < 100 * 1024 * 1024, 'Exceeded memory limit for joined array', 146)
      }
      previous = results
    }
    return carryMetadata(vars, row, writePath(row, output, results))
  }
  check(!!spec.localField === !!spec.foreignField, 'Expected both join fields', 9)
  check(spec.pipeline || (spec.localField && !spec.let), 'Expected a $lookup pipeline', 9)
  const local = spec.localField && aggregationPath(spec.localField, vars)
  if (local) aggregationPath(spec.foreignField, vars)
  const bindings = Object.entries(spec.let ?? {})
  for (const [key, value] of bindings) {
    variable(key)
    validateExpression(value, vars)
  }
  const equality = local && lookup.equality?.prepare(spec, local, vars, rows.length)
  if (equality) return rows.map((row) => attach(row, equality(row)))
  // In the classic pipeline the equality clause itself is the initial
  // foreign match, even when the user supplied only a projection or a limit.
  const search =
    local &&
    !object(steps[0]?.$match) &&
    (lookup.equality || (name !== undefined && lookup.indexed?.(name, spec.foreignField)))
      ? [{ $match: {} }, ...steps]
      : steps
  const names = new Set(bindings.map(([key]) => key))
  const view =
    !initial && name !== undefined
      ? lookup.foreignView?.(
          name,
          vars,
          steps.some((step) => Object.hasOwn(step, '$sample')),
        )
      : undefined
  // Equality lookups add a foreign match when the first outer row arrives.
  // Count it before the foreign planner merges or moves predicates.
  if (name !== undefined)
    lookup.checkForeign?.(
      name,
      spec.pipeline ?? [],
      vars,
      depth,
      !!(rows.length && !lookup.plannerOnly && local),
    )
  const planned = view
    ? planViewJoin(view, steps, !!local, names, depth)
    : !initial && name !== undefined
      ? planJoin(lookup, name, search, !!local, names)
      : undefined
  const stats: LookupStats | undefined =
    planned && lookup.stats
      ? {
          totalDocsExamined: 0,
          totalKeysExamined: 0,
          collectionScans: 0,
          indexesUsed: [],
          nReturned: rows.length,
          executionTimeMillisEstimate: 0,
        }
      : undefined
  if (stats) lookup.stats!.set(spec, stats)
  if (!rows.length || (view && lookup.plannerOnly)) {
    const scope = { ...vars, ...spec.let }
    if (name === undefined) documentSource(input, scope, true)
    else lookup(name, true, initial, scope)
    pipeline([], steps, lookup, scope, depth, true)
    return rows
  }
  if (planned) {
    const { read, reuse, tail } = planned
    const requested = sortLimit(tail, -1)
    const start = stats ? now() : 0
    let cached: Doc[] | undefined
    const joined = rows.map((row) => {
      const scope = { ...vars }
      for (const [key, value] of bindings) put(scope, key, expression(value, row, vars))
      let result = cached
      if (!result) {
        let filter = planned.filter
        let points
        if (local) {
          const keys: any[] = []
          joinKeys(row, local, (v) => keys.push(v))
          if (!keys.length) keys.push(null)
          if (!Object.keys(filter).length) points = { field: spec.foreignField, keys }
          const clauses = keys.map((key) => ({ [spec.foreignField]: { $eq: key } }))
          const join =
            clauses.length === 1
              ? clauses[0]
              : view && !keys.some(isRegex)
                ? { [spec.foreignField]: { $in: keys } }
                : { $or: clauses }
          filter = Object.keys(filter).length ? { $and: [join, filter] } : join
        }
        const { rows: candidates, remaining } = read(filter, scope, stats, points)
        result = pipeline(candidates, remaining, lookup, scope, depth)
        // A downstream limit can stop at the last row without asking for EOF.
        // Only a fully consumed foreign prefix is reusable on the next row.
        if (reuse && result.length < requested) cached = result
      }
      return attach(
        row,
        tail.length ? pipeline(result.slice(0, requested), tail, lookup, scope, depth) : result,
      )
    })
    if (stats) {
      stats.indexesUsed.sort()
      stats.executionTimeMillisEstimate = Math.max(0, Math.floor(now() - start))
    }
    return joined
  }
  if (initial && (initial.$match || Object.hasOwn(initial, '$geoNear'))) {
    let cached: Doc[] | undefined
    return rows.map((row) => {
      if (cached) return attach(row, cached)
      const scope = { ...vars }
      for (const [key, value] of bindings) put(scope, key, expression(value, row, vars))
      const docs = lookup(name!, false, initial, scope)
      if (initial.$match) planTextScore(scope, steps)
      const candidates = local ? equalityJoin(docs, local, spec.foreignField, vars)(row) : docs
      const result = pipeline(candidates, steps, lookup, scope, depth)
      if (!local && !bindings.length && !random(steps)) cached = result
      return attach(row, result)
    })
  }
  const constant = !bindings.length && !random(input)
  const foreign =
    name !== undefined
      ? lookup(name, false, initial)
      : constant
        ? documentSource(input, vars)
        : undefined
  const join = local && foreign ? equalityJoin(foreign, local, spec.foreignField, vars) : undefined
  const cacheable = !local && constant && !random(steps)
  let cached: Doc[] | undefined
  return rows.map((row) => {
    if (cached) return attach(row, cached)
    const scope = bindings.length ? { ...vars } : vars
    for (const [key, value] of bindings) put(scope, key, expression(value, row, vars))
    const docs = foreign ?? documentSource(input, scope)
    const candidates = local
      ? (join ?? equalityJoin(docs, local, spec.foreignField, vars))(row)
      : docs.slice()
    const matches = pipeline(candidates, steps, lookup, scope, depth)
    if (cacheable) cached = matches
    return attach(row, matches)
  })
}
