import { checkPipelineDepth } from './pipeline-limits.js'
import { rowSortBytes, sortBudget } from '../query/planning/sort-budget.js'
import { facetSizer, memoryLimits } from './aggregation-memory.js'
import { orderUnions, unionDemand } from './union.js'
import type { Plan } from '../indexes/indexes.js'
import type { joinReader, LookupStats, GraphStats } from './join-read.js'
import { splitStage, validateSplit } from '../change-streams/split-event.js'
import { redactor } from './redact.js'
import { textFilter } from '../indexes/text-query.js'
import { carryMetadata, geoMetadata, textMetadata, randomMetadata } from '../metadata.js'
import { unpackBuckets } from '../timeseries/unpack-buckets.js'
import { aggregationPath } from './aggregation-path.js'
import { orderSamples, sampleRows } from './sample.js'
import { integer } from '../expressions/convert-numeric.js'
import { lookupStage, unionWith } from './lookup.js'
import { unwind, unwinder } from './unwind.js'
import { densify } from './densify.js'
import { graphLookup } from './graph.js'
import { bucket, bucketAuto } from '../timeseries/buckets.js'
import { group } from './group.js'
import { fill, setWindowFields, windowSort } from './window/window.js'
import { sortPage } from '../query/planning/sorter.js'
import { sorted, sortKeys } from '../indexes/keys.js'
import { cmp } from '../query/options.js'
import { transform } from '../transform.js'
import { compile } from '../query/query.js'
import { check, fail, object, type Doc } from '../values.js'
export interface ForeignView {
  stages: Doc[]
  read(steps: Doc[], scope: Doc, depth: number, stats?: LookupStats): Doc[]
}

export interface Lookup {
  (name: string, checking?: boolean, stage?: Doc, scope?: Doc): Doc[]
  plannerOnly?: boolean
  checkForeign?: (name: string, steps: Doc[], vars: Doc, depth: number, match: boolean) => void
  union?: (
    name: string,
    steps: Doc[],
    vars: Doc,
    depth: number,
    available: number,
  ) => { rows: Doc[]; plan: Plan } | undefined
  foreignView?: (name: string, vars: Doc, sampled?: boolean) => ForeignView | undefined
  indexed?: (name: string, field: string) => boolean
  reader?: (name: string, steps: Doc[], graph?: Doc) => ReturnType<typeof joinReader>
  equality?: ReturnType<typeof import('./equality-join.js').equalityPlanner>
  stats?: Map<Doc, LookupStats>
  graphs?: Map<Doc, GraphStats>
}
export function sourceStage(stages: Doc[], nested = false) {
  let first: Doc | undefined
  for (const [i, stage] of stages.entries()) {
    if (object(stage) && Object.hasOwn(stage, '$changeStream')) {
      check(!i, '$changeStream must come first', 40602)
      check(!nested, '$changeStream cannot run inside a view or subpipeline', 167)
    }
    if (object(stage?.$match) && textFilter(stage.$match)) {
      check(!i, 'A text match must be first in the pipeline', 17313)
      check(Object.keys(stage).length === 1, 'Expected one pipeline stage', 40323)
      if (nested) first = stage
      continue
    }
    if (
      !object(stage) ||
      !(
        Object.hasOwn(stage, '$planCacheStats') ||
        Object.hasOwn(stage, '$indexStats') ||
        Object.hasOwn(stage, '$collStats') ||
        Object.hasOwn(stage, '$geoNear')
      )
    )
      continue
    check(Object.keys(stage).length === 1, 'Expected one pipeline stage', 40323)
    if (Object.hasOwn(stage, '$geoNear')) check(!i, '$geoNear must be first', 40603)
    else check(i === 0, 'Statistics must be the first stage', 40602)
    first = stage
  }
  return first
}

export function countField(name: any) {
  check(typeof name === 'string', 'Expected a $count field', 40156)
  check(name.length, 'Empty $count field', 40157)
  check(name !== '_id', 'Duplicate group identifier', 15948)
  check(!name.startsWith('$'), 'Invalid $count field', 40158)
  check(!name.includes('\0'), 'Null in $count field', 40159)
  check(!name.includes('.'), 'Dotted $count field', 40160)
}
export function checkSize(op: string, arg: any) {
  const code = op === '$limit' ? 5107201 : 5107200
  const n = integer(arg, code)
  check(n >= 0n, 'Expected nonnegative ' + op, code)
  check(op !== '$limit' || n > 0n, 'Expected positive limit', 15958)
  return Number(n)
}
function allowedInFacet(stage: Doc): boolean {
  if (Object.hasOwn(stage, splitStage)) validateSplit(stage[splitStage])
  if (
    [
      '$out',
      '$merge',
      '$facet',
      '$documents',
      '$changeStream',
      '$changeStreamSplitLargeEvent',
      '$geoNear',
      '$currentOp',
      '$shardedDataDistribution',
      '$queryStats',
      '$listSampledQueries',
      '$querySettings',
      '$listClusterCatalog',
      '$planCacheStats',
      '$indexStats',
      '$collStats',
    ].some((k) => Object.hasOwn(stage, k))
  )
    return false
  const sub = stage.$lookup?.pipeline ?? stage.$unionWith?.pipeline
  return !Array.isArray(sub) || sub.every((item) => !object(item) || allowedInFacet(item))
}

function rowTransform(stage: Doc, vars: Doc) {
  const apply = transform(stage, vars)
  return Reflect.has(vars, geoMetadata) ||
    Reflect.has(vars, textMetadata) ||
    Reflect.has(vars, randomMetadata)
    ? (row: Doc) => carryMetadata(vars, row, apply(row))
    : apply
}

function matchStage(arg: any, vars: Doc) {
  check(object(arg), 'Expected a match filter document', 15959)
  check(!textFilter(arg), 'Text metadata is unavailable in this branch', 40218)
  if (!Reflect.has(vars, textMetadata)) return compile(arg, vars)
  const scope = { ...vars }
  Reflect.deleteProperty(scope, textMetadata)
  return compile(arg, scope)
}

const rowStages = new Set([
  '$project',
  '$addFields',
  '$set',
  '$unset',
  '$replaceWith',
  '$replaceRoot',
])
// Projections preserve cardinality. Limits beyond offsets bound the number
// of candidates a preceding blocking sort needs to retain.
export function sortLimit(stages: Doc[], at: number) {
  let skip = 0,
    count = Infinity
  for (let i = at + 1; i < stages.length; i++) {
    const stage = stages[i]
    if (!object(stage) || Object.keys(stage).length !== 1) break
    const [op, arg] = Object.entries(stage)[0]
    if (op === '$skip') skip += checkSize(op, arg)
    else if (op === '$limit') count = Math.min(count, skip + checkSize(op, arg))
    else if (!rowStages.has(op)) break
  }
  return count
}

// Match first, then retain only the final adjacent sort. Keep metadata sorts
// intact because their validation depends on the source.
export function optimizeSorts(stages: Doc[]) {
  stages = orderSamples(stages)
  if (!stages.some((step) => object(step?.$sort))) return stages
  const result: Doc[] = []
  for (const step of stages) {
    const prev = result.at(-1)
    if (
      object(prev?.$sort) &&
      Object.keys(prev).length === 1 &&
      object(step) &&
      Object.keys(step).length === 1 &&
      Object.values(prev.$sort).every((v) => v === 1 || v === -1) &&
      !Object.hasOwn(prev.$sort, '$natural')
    ) {
      if (object(step.$match) && !textFilter(step.$match)) {
        result[result.length - 1] = step
        result.push(prev)
        continue
      }
      if (object(step.$sort) || windowSort(step.$setWindowFields)) {
        sortKeys(prev.$sort)
        result.pop()
      }
    }
    result.push(step)
  }
  // Apply offsets before evaluating row expressions or fetching an indexed
  // page. Keep all original stage objects and their relative order per group.
  for (let i = 0; i < result.length; i++) {
    if (!object(result[i]?.$sort)) continue
    let end = i + 1
    const transforms: Doc[] = []
    let next = end
    for (; end < result.length; end++) {
      const step = result[end]
      if (!object(step) || Object.keys(step).length !== 1) break
      const op = Object.keys(step)[0]
      if (rowStages.has(op)) transforms.push(step)
      else if (op === '$skip' || op === '$limit') result[next++] = step
      else break
    }
    for (const step of transforms) result[next++] = step
    i = end - 1
  }
  return result
}

// Keep generated documents lazy through row-wise operations. A small preview
// can stop immediately, and counts only keep the running total in memory.
function consumeGenerated(input: Iterable<Doc>, stages: Doc[], at: number, vars: Doc) {
  const steps: ((row: Doc) => Doc | undefined)[] = []
  let done = false
  let countAs: string | undefined
  while (at + 1 < stages.length) {
    const stage = stages[at + 1]
    if (!object(stage) || Object.keys(stage).length !== 1) break
    const [op, arg] = Object.entries(stage)[0]
    if (op === '$skip' || op === '$limit') {
      let left = checkSize(op, arg)
      steps.push(
        op === '$skip'
          ? (row) => (left-- > 0 ? undefined : row)
          : (row) => {
              if (--left === 0) done = true
              return row
            },
      )
    } else if (op === '$match') {
      const match = matchStage(arg, vars)
      steps.push((row) => (match(row) ? row : undefined))
    } else if (op === '$redact') {
      steps.push(redactor(arg, vars))
    } else if (rowStages.has(op)) {
      steps.push(rowTransform(stage, vars))
    } else if (op === '$count') {
      countField(arg)
      countAs = arg
      at++
      break
    } else break
    at++
  }
  function* generate() {
    let count = 0
    for (let row of input) {
      let keep = true
      for (const step of steps) {
        const next = step(row)
        if (!next) {
          keep = false
          break
        }
        row = next
      }
      if (keep) {
        if (countAs) count++
        else yield row
      }
      if (done) break
    }
    if (countAs && count) yield { [countAs]: count }
  }
  return { rows: generate(), at }
}

// Feed the writer one document at a time through the final row-wise stages.
// A late expression error leaves batches already dispatched intact.
export function outputRows(
  rows: Doc[],
  stages: Doc[],
  lookup: Lookup,
  vars: Doc,
  presortedWindow = false,
): Iterable<Doc> {
  let start = stages.length
  while (start) {
    const stage = stages[start - 1]
    if (!object(stage) || Object.keys(stage).length !== 1) break
    const op = Object.keys(stage)[0]
    if (!rowStages.has(op) && !['$skip', '$limit', '$match', '$redact'].includes(op)) break
    start--
  }
  const last = stages[start - 1]
  const generated =
    object(last) && Object.keys(last).length === 1 && Object.hasOwn(last, '$densify')
  const before = stages.slice(0, generated ? start - 1 : start)
  if (last?.$sort || last?.$sortByCount) {
    const limit = sortLimit(stages, start - 1)
    if (Number.isFinite(limit)) before.push({ $limit: limit })
  }
  const prefix = pipeline(rows, before, lookup, vars, 0, false, undefined, presortedWindow)
  const input = generated ? densify(prefix, last.$densify, vars) : prefix
  return start === stages.length ? input : consumeGenerated(input, stages, start - 1, vars).rows
}

export function pipeline(
  rows: Doc[],
  stages: Doc[],
  lookup: Lookup,
  vars: Doc = { NOW: new Date() },
  depth = 0,
  checking = false,
  trace?: (stage: number, rows: number, branch?: Plan, sortStats?: Plan['sortStats']) => void,
  presortedWindow = false,
  available = Infinity,
  view?: import('./union.js').UnionStats | true,
): Doc[] {
  checkPipelineDepth(depth)
  check(Array.isArray(stages), 'Expected pipeline array')
  const unions = stages.some((s) => s?.$unionWith !== undefined)
  if (!trace) stages = unions && depth ? orderUnions(stages) : optimizeSorts(stages)
  const bounded = Number.isFinite(available) || unions
  for (let at = 0; at < stages.length; at++) {
    const stage = stages[at]
    check(object(stage) && Object.keys(stage).length === 1, 'Expected one pipeline stage', 40323)
    const [op, arg] = Object.entries(stage)[0]
    let branch: Plan | undefined
    const sortTarget: Pick<Plan, 'sortStats'> | undefined = trace && op === '$sort' ? {} : undefined
    // A view can stop pulling from the underlying cursor as soon as its
    // first residual match or unwind has supplied the requested page.
    if (view && !at && (op === '$match' || op === '$unwind')) {
      const limit = sortLimit(stages, at)
      if (Number.isFinite(limit)) {
        const accept = op === '$match' ? matchStage(arg, vars) : undefined
        const expand = op === '$unwind' ? unwinder(arg, vars) : undefined
        const result: Doc[] = []
        let consumed = 0
        for (const row of rows) {
          consumed++
          if (expand) expand(row, result, limit)
          else if (accept!(row)) result.push(row)
          if (result.length >= limit) break
        }
        if (view !== true) view.nReturned = consumed
        rows = result
        trace?.(at, rows.length)
        continue
      }
    }
    if (bounded && rowStages.has(op)) {
      const needed = unionDemand(stages, at + 1, available)
      if (rows.length > needed) rows = rows.slice(0, needed)
    }
    switch (op) {
      case '$match':
        rows = rows.filter(matchStage(arg, vars))
        break
      case '$sort': {
        const limit = sortLimit(stages, at)
        // The single _id sort compares a computed identifier as one BSON
        // value, including arrays produced by a projection or group.
        if (object(arg) && Object.keys(arg).length === 1 && (arg._id === 1 || arg._id === -1))
          rows = sortPage(
            [rows],
            (a, b) => arg._id * cmp(a._id ?? null, b._id ?? null, vars),
            limit,
            sortBudget<Doc>(vars, (row) => rowSortBytes(row, [row._id]), sortTarget),
          )
        else rows = sorted(rows, arg, (a, b) => cmp(a, b, vars), vars, limit, sortTarget)
        break
      }
      case '$limit':
      case '$skip': {
        const size = checkSize(op, arg)
        rows = op === '$skip' ? rows.slice(size) : rows.slice(0, size)
        break
      }
      case '$sample':
        rows = sampleRows(
          rows,
          arg,
          vars,
          stages.slice(at + 1),
          Math.min(
            available === Infinity ? Infinity : unionDemand(stages, at + 1, available),
            sortLimit(stages, at),
          ),
        )
        break
      case '$_internalUnpackBucket':
        rows = unpackBuckets(rows, arg, vars)
        break
      case '$redact':
      case '$densify': {
        if (trace && op === '$redact') {
          const apply = redactor(arg, vars)
          const result: Doc[] = []
          for (const row of rows) {
            const next = apply(row)
            if (next) result.push(next)
          }
          rows = result
          break
        }
        const output =
          op === '$redact'
            ? consumeGenerated(rows, stages, at - 1, vars)
            : consumeGenerated(densify(rows, arg, vars), stages, at, vars)
        rows = Array.from(output.rows)
        at = output.at
        break
      }
      case '$count':
        countField(arg)
        rows = rows.length ? [{ [arg]: rows.length }] : []
        break
      case '$fill':
        rows = fill(rows, arg, vars)
        break
      case '$setWindowFields':
        rows = setWindowFields(rows, arg, vars, !at && presortedWindow)
        break
      case '$bucket':
        rows = bucket(rows, arg, vars)
        break
      case '$bucketAuto':
        rows = bucketAuto(rows, arg, vars)
        break
      case '$group':
        rows = group(rows, arg, vars)
        break
      case '$sortByCount':
        rows = sorted(
          group(rows, { _id: arg, count: { $sum: 1 } }, vars),
          { count: -1 },
          undefined,
          vars,
          sortLimit(stages, at),
        )
        break
      case '$unwind':
        rows = unwind(rows, arg, vars)
        break
      case '$facet': {
        check(object(arg) && Object.keys(arg).length, 'Expected nonempty $facet', 40169)
        const limit = memoryLimits(vars).facetBytes
        let bytes = 0
        const facets = Object.entries(arg).map(([name, sub]) => {
          check(name.length, 'Empty facet name', 15998)
          check(!name.includes('.'), 'Dotted facet name', 16412)
          aggregationPath(name, vars)
          check(Array.isArray(sub), 'Expected a facet pipeline', 40170)
          check(sub.every(object), 'Expected documents in facet pipeline', 40171)
          check(sub.every(allowedInFacet), 'Invalid stage in $facet', 40600)
          const results = pipeline(rows.slice(), sub, lookup, { ...vars }, depth, checking)
          const size = facetSizer(sub)
          for (const row of results) {
            bytes += size(row)
            check(
              bytes <= limit,
              'Document constructed by $facet exceeds the memory limit',
              4031700,
            )
          }
          return [name, results]
        })
        rows = checking ? [] : [Object.fromEntries(facets)]
        break
      }
      case '$currentOp':
        fail(at ? 40602 : 73, '$currentOp requires a collectionless aggregation on admin')
      case '$listClusterCatalog':
        fail(9621301, '$listClusterCatalog requires a database pipeline')
      case '$shardedDataDistribution':
        fail(at ? 40602 : 6789102, '$shardedDataDistribution requires an admin database pipeline')
      case '$queryStats':
        fail(at ? 40602 : 73, '$queryStats requires an admin database pipeline')
      case '$listSampledQueries':
        fail(at ? 40602 : 73, '$listSampledQueries requires a collectionless aggregation on admin')
      case '$querySettings':
        fail(73, '$querySettings requires a collectionless pipeline')
      case '$listSessions':
      case '$listLocalSessions':
        fail(73, 'Session listing requires a dedicated namespace')
      case '$documents':
        fail(at ? 40602 : 73, '$documents requires a collectionless pipeline')
      case '$unionWith': {
        const needed = unionDemand(stages, at + 1, available)
        if (rows.length > needed) rows = rows.slice(0, needed)
        const input = unionWith(arg, lookup, vars, depth + 1, checking, needed - rows.length)
        branch = input.plan
        if (input.rows.length) rows = rows.concat(input.rows)
        break
      }
      case '$graphLookup': {
        const next = stages[at + 1]
        const options = next?.$unwind
        const expand =
          object(next) &&
          Object.keys(next).length === 1 &&
          options &&
          (options.path ?? options) === '$' + arg?.as
        rows = graphLookup(
          rows,
          arg,
          checking ? (name) => lookup(name, true) : lookup,
          vars,
          expand ? options : undefined,
          expand ? sortLimit(stages, at + 1) : Infinity,
          depth + 1,
        )
        if (expand) {
          trace?.(at, rows.length)
          at++
        }
        break
      }
      case '$lookup':
        rows = lookupStage(
          rows,
          arg,
          lookup,
          vars,
          depth + 1,
          !!arg?.as && (stages[at + 1]?.$unwind?.path ?? stages[at + 1]?.$unwind) === '$' + arg.as,
        )
        break
      default:
        rows = rows.map(rowTransform(stage, vars))
    }
    trace?.(at, rows.length, branch, sortTarget?.sortStats)
  }
  return rows.length > available ? rows.slice(0, available) : rows
}
