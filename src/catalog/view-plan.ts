import { strictPipeline } from '../commands/api-pipeline.js'
import { strictApi, planningTable } from '../commands/api-index.js'
import { checkPipeline } from '../aggregation/pipeline-limits.js'
import { chooseIndex, resolveHint, type Table, type State } from '../indexes/indexes.js'
import { countPrefix } from '../commands/count-plan.js'
import type { QueryOptions } from '../query/options.js'
import { expressionFields } from '../query/planning/covered.js'
import { independent } from '../aggregation/equality-join.js'
import type { FindOptions } from '../query/cursor.js'
import { collationKey, variables } from '../query/options.js'
import { beforeTransform, orderUnions } from '../aggregation/union.js'
import { check, equal, object, type Doc } from '../values.js'

export function resolveView(state: State, name: string, vars: Doc) {
  const seen = new Set<string>()
  let table = state.get(name)
  const layers: Doc[][] = []
  while (table?.options.viewOn) {
    check(!seen.has(name) && seen.size < 20, 'Cyclic view or view depth exceeded', 166)
    seen.add(name)
    check(
      collationKey(vars) === collationKey(variables({ collation: table.options.collation })),
      'View collation does not match the operation',
      167,
    )
    if (Reflect.has(vars, strictApi)) strictPipeline(table.options.pipeline)
    layers.push(table.options.pipeline ?? [])
    name = table.options.viewOn
    table = state.get(name)
  }
  const stages = layers.reverse().flat()
  if (stages.length) checkPipeline(stages, vars)
  return { name, table, stages, depth: seen.size }
}

// A find on a view becomes an aggregation. Use aggregation projection rules
// and keep the client's page after the view's own pipeline.
export function findStages(filter: Doc, options: FindOptions) {
  const { sort, projection, skip = 0, limit = 0 } = options
  check(
    Number.isSafeInteger(skip) && skip >= 0 && Number.isSafeInteger(limit),
    'Invalid skip or limit',
  )
  const stages: Doc[] = []
  if (Object.keys(filter).length) stages.push({ $match: filter })
  if (sort && Object.keys(sort).length && !Object.hasOwn(sort, '$natural'))
    stages.push({ $sort: sort })
  if (skip) stages.push({ $skip: skip })
  if (limit) stages.push({ $limit: Math.abs(limit) })
  if (projection && Object.keys(projection).length) stages.push({ $project: projection })
  return stages
}

const rowSteps = new Set([
  '$project',
  '$set',
  '$unset',
  '$addFields',
  '$replaceRoot',
  '$replaceWith',
])
function op(stage: Doc) {
  if (object(stage) && Object.keys(stage).length === 1) return Object.keys(stage)[0]
}

// Normalize a sequence of offsets and bounds to one half-open page. An
// exhausted page keeps its original stages since $limit: 0 is invalid.
function pages(steps: Doc[]) {
  const result: Doc[] = []
  for (let i = 0; i < steps.length;) {
    let start = i,
      skip = 0,
      end = Infinity
    while (i < steps.length) {
      const key = op(steps[i])
      if (key !== '$skip' && key !== '$limit') break
      const value = steps[i][key]
      if (
        !Number.isSafeInteger(value) ||
        value < 0 ||
        (!value && key === '$limit') ||
        !Number.isSafeInteger(skip + value)
      )
        break
      if (key === '$skip') skip += value
      else end = Math.min(end, skip + value)
      i++
    }
    if (start === i) result.push(steps[i++])
    else if (skip >= end) result.push(...steps.slice(start, i))
    else {
      if (skip) result.push({ $skip: skip })
      if (end < Infinity) result.push({ $limit: end - skip })
    }
  }
  return result
}

// A group on a single field preserves that field as _id. Predicates on
// accumulators stay after grouping, as does an existence check: a missing
// source key still creates a group with a null identifier.
function groupFilter(group: Doc, filter: Doc) {
  if (typeof group?._id !== 'string' || !/^\$[^.$][^.]*$/.test(group._id)) return
  const key = { $project: { _id: group._id } }
  const before: Doc[] = [],
    after: Doc[] = []
  function safe(v: any): boolean {
    if (Array.isArray(v)) return v.every(safe)
    if (!object(v)) return true
    if (Object.hasOwn(v, '$exists') || Object.hasOwn(v, '$rand') || Object.hasOwn(v, '$sampleRate'))
      return false
    return Object.values(v).every(safe)
  }
  function split(arg: Doc) {
    for (const [field, test] of Object.entries(arg)) {
      if (field === '$and' && Array.isArray(test) && test.length && test.every(object)) {
        test.forEach(split)
        continue
      }
      const term = { [field]: test }
      const moved = safe(term) && beforeTransform(key, term)
      if (moved) before.push(moved)
      else after.push(term)
    }
  }
  split(filter)
  const combine = (parts: Doc[]) => (parts.length === 1 ? parts[0] : { $and: parts })
  if (before.length)
    return { before: combine(before), after: after.length ? combine(after) : undefined }
}

export function viewPipeline(steps: Doc[]) {
  const result: Doc[] = []
  for (const step of orderUnions(steps)) {
    const key = op(step)
    if (key === '$match' && object(step.$match) && !Object.keys(step.$match).length) continue
    let at = result.length
    if (key === '$skip' || key === '$limit') {
      while (at && rowSteps.has(op(result[at - 1]) ?? '')) at--
    } else if ((key === '$match' || key === '$sort') && object(step[key])) {
      while (at && op(result[at - 1]) === '$unwind') {
        const arg = result[at - 1].$unwind
        const path = arg?.path ?? arg
        if (typeof path !== 'string') break
        const outputs = new Set([path.slice(1).split('.')[0]])
        if (typeof arg.includeArrayIndex === 'string')
          outputs.add(arg.includeArrayIndex.split('.')[0])
        if (!Object.entries(step[key]).every((entry) => independent(entry, outputs))) break
        at--
      }
    }
    if (key === '$match' && object(step.$match)) {
      let group = at - 1
      while (group >= 0 && op(result[group]) === '$match') group--
      const split = op(result[group]) === '$group' && groupFilter(result[group].$group, step.$match)
      if (split) {
        if (split.after) result.splice(at, 0, { $match: split.after })
        result.splice(group, 0, { $match: split.before })
        continue
      }
    }
    result.splice(at, 0, step)
  }
  const ordered = pages(orderUnions(result))
  // An exact duplicate predicate is common when a caller repeats a view
  // condition. Preserve one interval for count and covered scans.
  const and = ordered[0]?.$match?.$and
  if (
    Array.isArray(and) &&
    and.length > 1 &&
    Object.keys(ordered[0].$match).length === 1 &&
    and.every(
      (v) => object(v) && Object.keys(v).every((k) => !k.startsWith('$')) && equal(v, and[0]),
    )
  )
    ordered[0] = { $match: and[0] }
  return ordered
}

// Infer the fields needed by the residual stages when a late inclusion
// projection or count bounds the input. Only prune whole top-level fields.
export function viewDependencies(steps: Doc[], at: number, distinct?: string) {
  if (distinct) steps = [...steps, { $project: { _id: 0, [distinct.split('.')[0]]: 1 } }]
  const fields = new Set<string>()
  const generated = new Set<string>()
  function filter(arg: Doc): boolean {
    for (const [key, v] of Object.entries(arg)) {
      if (!key.startsWith('$')) fields.add(key)
      else if (key === '$expr') {
        if (!expressionFields(v, fields)) return false
      } else if (
        !['$and', '$or', '$nor'].includes(key) ||
        !Array.isArray(v) ||
        !v.every((o) => object(o) && filter(o))
      )
        return false
    }
    return true
  }
  for (let i = at; i < steps.length; i++) {
    const step = steps[i]
    const key = op(step)
    if (!key) return
    const arg = step[key]
    if (key === '$skip' || key === '$limit' || key === '$sample') continue
    if (key === '$match' && object(arg)) {
      if (!filter(arg)) return
    } else if (key === '$sort' && object(arg)) {
      for (const k of Object.keys(arg)) fields.add(k)
    } else if (key === '$unwind') {
      const path = arg?.path ?? arg
      if (typeof path !== 'string') return
      fields.add(path.slice(1))
    } else if (key === '$addFields' || key === '$set') {
      if (!object(arg) || !expressionFields(arg, fields)) return
      for (const field of Object.keys(arg)) {
        if (field.includes('.')) return
        if (!fields.has(field)) generated.add(field)
      }
    } else if (key === '$project' || key === '$count' || key === '$group') {
      if (key === '$group' && !expressionFields(arg, fields)) return
      if (key === '$project') {
        if (!object(arg) || !Object.values(arg).some((v) => v === 1 || v === true)) return
        for (const [k, v] of Object.entries(arg)) {
          if (v === 1 || v === true) fields.add(k)
          else if (k !== '_id' || (v !== 0 && v !== false)) return
        }
        if (!Object.hasOwn(arg, '_id')) fields.add('_id')
      }
      for (const field of generated) fields.delete(field)
      if (!fields.size || [...fields].some((k) => !k || k.includes('.') || k.startsWith('$')))
        return
      const projection = Object.fromEntries([...fields].sort().map((k) => [k, 1]))
      if (!fields.has('_id')) projection._id = 0
      return projection
    } else return
  }
}

// A count over an indexed page only needs its cardinality.
// The count executor can use the same interval without fetching its rows.
export function viewCount(
  table: Table | undefined,
  steps: Doc[],
  settings: QueryOptions,
  vars: Doc,
  explain = false,
) {
  const direct = countPrefix(table, steps, settings, vars, explain)
  if (direct || !table) return direct
  const at = op(steps[0]) === '$match' ? 1 : 0
  if (op(steps[at]) !== '$sort' || !object(steps[at].$sort)) return
  let end = at + 1
  while (['$skip', '$limit'].includes(op(steps[end]) ?? '')) end++
  if (!['$count', '$group'].includes(op(steps[end]) ?? '')) return
  const sort = steps[at].$sort
  if (!Object.keys(sort).length || !Object.values(sort).every((v) => v === 1 || v === -1)) return
  table = planningTable(table, vars)
  const { natural, forced } = resolveHint(table, settings.hint)
  if (natural !== undefined) return
  const filter = at ? steps[0].$match : {}
  if (!object(filter)) return
  const scan = chooseIndex(table, filter, forced, vars, { sort })
  if (!scan?.direction) return
  const count = countPrefix(
    table,
    steps.toSpliced(at, 1),
    { ...settings, hint: scan.index.spec.name },
    vars,
    explain,
  )
  if (count) count.consumed++
  return count
}
