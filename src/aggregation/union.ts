import { expressionFields } from '../query/planning/covered.js'
import { countInput } from '../commands/count-plan.js'
import { unionWith } from './lookup.js'
import type { QueryOptions } from '../query/options.js'
import { independent } from './equality-join.js'
import type { Plan, Table } from '../indexes/indexes.js'
import { now } from '../metrics.js'
import { checkSize, countField, optimizeSorts, type Lookup } from './pipeline.js'
import { textFilter } from '../indexes/text-query.js'
import { object, type Doc } from '../values.js'

const transforms = new Set([
  '$project',
  '$set',
  '$addFields',
  '$unset',
  '$replaceWith',
  '$replaceRoot',
])
function operator(stage: Doc) {
  if (object(stage) && Object.keys(stage).length === 1) return Object.keys(stage)[0]
}
function branch(step: Doc) {
  if (operator(step) !== '$unionWith') return
  const spec = step.$unionWith
  if (typeof spec === 'string') return { coll: spec }
  if (object(spec) && (spec.pipeline === undefined || Array.isArray(spec.pipeline))) return spec
}

function unchanged(step: Doc, filter: Doc) {
  const op = operator(step)
  if (!op || !transforms.has(op)) return false
  const arg = step[op]
  const fields = new Set<string>()
  if (op === '$unset') {
    for (const path of Array.isArray(arg) ? arg : [arg]) {
      if (typeof path !== 'string') return false
      fields.add(path.split('.')[0])
    }
  } else if ((op === '$set' || op === '$addFields') && object(arg)) {
    for (const path of Object.keys(arg)) fields.add(path.split('.')[0])
  } else if (op === '$project' && object(arg)) {
    if (Object.values(arg).every((v) => v === 0 || v === false)) {
      for (const path of Object.keys(arg)) fields.add(path.split('.')[0])
    } else {
      return Object.keys(filter).every((path) => {
        const name = path.split('.')[0]
        return (
          !path.startsWith('$') &&
          (arg[name] === true ||
            arg[name] === 1 ||
            (name === '_id' &&
              !Object.hasOwn(arg, name) &&
              !Object.keys(arg).some((k) => k.startsWith('_id.'))))
        )
      })
    }
  } else return false
  return Object.entries(filter).every((entry) => independent(entry, fields))
}

// A direct field copy preserves the value used by a match. Keep computed
// values and dotted source paths in place since they can reshape arrays.
export function beforeTransform(step: Doc, filter: Doc): Doc | undefined {
  if (unchanged(step, filter)) return filter
  const op = operator(step)
  if (op !== '$set' && op !== '$addFields' && op !== '$project') return
  const fields = step[op]
  if (!object(fields)) return
  const original = (key: string) => {
    if (unchanged(step, { [key]: true })) return key
    const [root, ...suffix] = key.split('.')
    const path = fields[root]
    if (key.startsWith('$') || typeof path !== 'string') return
    const alias = /^\$(?:\$CURRENT\.)?([^.$][^.]*)$/.exec(path)
    if (alias) return [alias[1], ...suffix].join('.')
  }
  const renamed = new Map<string, any>()
  for (const [key, value] of Object.entries(filter)) {
    if (key === '$expr') {
      const refs = new Set<string>()
      if (!expressionFields(value, refs)) return
      const paths = new Map<string, string>()
      for (const ref of refs) {
        const path = original(ref)
        if (!path) return
        paths.set(ref, path)
      }
      function rewrite(expr: any): any {
        if (typeof expr === 'string') {
          const match = /^(\$\$(?:ROOT|CURRENT)\.|\$(?!\$))(.+)$/.exec(expr)
          return match && paths.has(match[2]) ? match[1] + paths.get(match[2]) : expr
        }
        if (Array.isArray(expr)) return expr.map(rewrite)
        if (!object(expr) || Object.hasOwn(expr, '$literal') || Object.hasOwn(expr, '$const'))
          return expr
        return Object.fromEntries(Object.entries(expr).map(([k, v]) => [k, rewrite(v)]))
      }
      renamed.set(key, rewrite(value))
    } else if (['$and', '$or', '$nor'].includes(key) && Array.isArray(value)) {
      const clauses = value.map((v) => object(v) && beforeTransform(step, v))
      if (!clauses.every(Boolean)) return
      renamed.set(key, clauses)
    } else {
      const target = original(key)
      if (!target || renamed.has(target)) return
      renamed.set(target, value)
    }
  }
  return Object.fromEntries(renamed)
}

// A match or a single-document transformation distributes over concatenation.
// Keep it after each branch's own stages, especially any local sort or limit.
export function orderUnions(stages: Doc[]) {
  const result: Doc[] = []
  for (const step of stages) {
    const op = operator(step)
    if (op === '$skip' && step.$skip === 0) continue
    let moving = step
    let filter =
      op === '$match' && object(step.$match) && !textFilter(step.$match) ? step.$match : undefined
    let at = result.length
    if (filter || (op && transforms.has(op))) {
      while (at) {
        const previous = result[at - 1]
        const spec = branch(previous)
        if (spec) {
          result[at - 1] = { $unionWith: { ...spec, pipeline: [...(spec.pipeline ?? []), moving] } }
        } else {
          if (!filter) break
          const prior = beforeTransform(previous, filter)
          if (!prior) break
          if (prior !== filter) moving = { $match: prior }
          filter = prior
        }
        at--
      }
    }
    result.splice(at, 0, moving)
  }
  const ordered = optimizeSorts(result)
  let n = 0
  while (
    operator(ordered[n]) === '$match' &&
    object(ordered[n].$match) &&
    !textFilter(ordered[n].$match)
  )
    n++
  if (n > 1) ordered.splice(0, n, { $match: { $and: ordered.slice(0, n).map((s) => s.$match) } })
  return ordered
}

// Only cardinality-preserving stages and further concatenations may be
// crossed. A sort, filter or group needs to see its entire input.
export function unionDemand(steps: Doc[], from: number, available = Infinity) {
  let skip = 0
  let limit = Infinity
  for (let i = from; i < steps.length; i++) {
    const op = operator(steps[i])
    if (op === '$skip') skip += checkSize(op, steps[i][op])
    else if (op === '$limit') limit = Math.min(limit, skip + checkSize(op, steps[i][op]))
    else if (!op || (op !== '$unionWith' && !transforms.has(op))) return limit
  }
  return Math.min(limit, skip + available)
}

export interface UnionStats {
  collection?: string
  inline?: { input: any; constant?: Doc[] }
  executorReturned: number
  cursor: Doc[]
  nReturned: number
  stages: {
    step: Doc
    nReturned: number
    executionTimeMillisEstimate: number
    plan?: Plan
    sortStats?: Plan['sortStats']
  }[]
}

export function unionTrace(
  plan: Plan,
  cursor: Doc[],
  remaining: Doc[],
  absorbed: number,
  rows: number,
  collection?: string,
) {
  const start = now()
  let executorReturned = plan.nReturned
  for (const step of cursor.slice(cursor.length - absorbed)) {
    if (step.$skip) executorReturned = Math.max(0, executorReturned - Number(step.$skip))
    if (step.$limit) executorReturned = Math.min(executorReturned, Number(step.$limit))
  }
  const stats: UnionStats = {
    cursor,
    ...(collection && { collection }),
    executorReturned,
    nReturned: rows,
    stages: [],
  }
  const field = plan.countGroup?.field
  if (field)
    stats.stages.push({
      step: { $project: { [field]: true, _id: false } },
      nReturned: rows,
      executionTimeMillisEstimate: 0,
    })
  if (plan.sample?.counted !== undefined) {
    stats.cursor = cursor.slice(0, -2)
    stats.nReturned = executorReturned
    stats.stages.push(
      { step: cursor.at(-2)!, nReturned: plan.sample.counted, executionTimeMillisEstimate: 0 },
      { step: cursor.at(-1)!, nReturned: rows, executionTimeMillisEstimate: 0 },
    )
  }
  if (plan.sample?.randomCursor) {
    stats.cursor = []
    stats.stages.push({
      step: { $sampleFromRandomCursor: { size: plan.sample.size } },
      nReturned: rows,
      executionTimeMillisEstimate: 0,
    })
  }
  if (plan.view) plan.view.pipeline = stats
  else if (plan.sample && !collection) plan.sample.pipeline = stats
  else plan.unionStats = stats
  return (at: number, nReturned: number, branch?: Plan, sortStats?: Plan['sortStats']) => {
    if (at < absorbed) stats.nReturned = nReturned
    else
      stats.stages.push({
        step: remaining[at],
        nReturned,
        executionTimeMillisEstimate: Math.max(0, Math.floor(now() - start)),
        ...(branch && { plan: branch }),
        ...(sortStats && { sortStats }),
      })
  }
}

// Carry a scalar across the concatenations, including any final offset or
// limit. No placeholder documents are needed for the leading count scan.
export function countUnions(
  table: Table | undefined,
  steps: Doc[],
  settings: QueryOptions,
  vars: Doc,
  lookup: Lookup,
  explain: boolean,
) {
  const first = operator(steps[0]) === '$match' && object(steps[0].$match) ? 1 : 0
  let at = first
  while (operator(steps[at]) === '$unionWith') at++
  if (at === first) return
  const end = at
  while (operator(steps[at]) === '$skip' || operator(steps[at]) === '$limit') at++
  if (operator(steps[at]) !== '$count' || at + 1 !== steps.length) return
  const field = steps[at].$count
  countField(field)
  const plan = countInput(table, first ? steps[0].$match : {}, settings, vars, false, explain)
  const demand = unionDemand(steps, end)
  let size = lookup.plannerOnly ? 0 : Math.min(plan.nReturned, demand)
  const trace = explain
    ? unionTrace(plan, steps.slice(0, first), steps.slice(first), 0, size)
    : undefined
  for (let i = first; i < end; i++) {
    const input = unionWith(steps[i].$unionWith, lookup, vars, 1, false, demand - size)
    size += input.rows.length
    trace?.(i - first, size, input.plan)
  }
  for (let i = end; i < at; i++) {
    const op = operator(steps[i])!
    const value = checkSize(op, steps[i][op])
    size = op === '$limit' ? Math.min(size, value) : Math.max(0, size - value)
    trace?.(i - first, size)
  }
  const rows = size ? [{ [field]: size }] : []
  trace?.(at - first, rows.length)
  return { rows, plan, consumed: steps.length }
}
