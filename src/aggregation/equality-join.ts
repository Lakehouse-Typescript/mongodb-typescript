import { naturalRows } from '../catalog/clustered.js'
import { expressionFields } from '../query/planning/covered.js'
import { joinKeys } from './aggregation-path.js'
import { scanKeys } from '../query/find-scan.js'
import {
  describeScan,
  hashFor,
  type Index,
  type Plan,
  type State,
  type Table,
} from '../indexes/indexes.js'
import { cmp, collationKey } from '../query/options.js'
import { TreeMap } from '../storage/tree.js'
import { arrayIndex, compare, family, key, object, values, type Doc } from '../values.js'

export type JoinStrategy =
  'IndexedLoopJoin' | 'HashJoin' | 'NestedLoopJoin' | 'NonExistentForeignCollection'

function chooseForeignIndex(table: Table, field: string, vars: Doc, portable = false) {
  const collation = collationKey(vars)
  let best: Index | undefined
  for (const index of table.indexes.values()) {
    const { spec, pattern } = index
    if (
      spec.hidden ||
      spec.sparse ||
      spec.partialFilterExpression ||
      index.geo ||
      index.text ||
      index.wildcard ||
      (!portable && index.collation !== collation) ||
      pattern.paths[0] !== field
    )
      continue
    if (
      !best ||
      pattern.paths.length < best.pattern.paths.length ||
      (pattern.paths.length === best.pattern.paths.length && compare(spec.key, best.spec.key) < 0)
    )
      best = index
  }
  return best
}

function foreignKeys(doc: Doc, target: string, add: (value: any) => void) {
  const fixed = new Set<any[]>()
  for (const v of values(doc, target, fixed)) {
    add(v === undefined ? null : v)
    if (Array.isArray(v) && !fixed.has(v)) v.forEach(add)
  }
}

// Positions preserve input order and distinguish identical rows produced by views.
// Locale-aware comparisons use the collation's equivalence classes.
export function equalityJoin(foreign: Doc[], local: string[], target: string, vars: Doc) {
  const simple = collationKey(vars) === 'simple'
  const scalars = new Map<string, number[]>()
  const complex = new TreeMap<any, number[]>((a, b) => cmp(a, b, vars))
  const postings = (v: any, create = false) => {
    const kind = simple ? family(v) : undefined
    const scalar = kind === 'number' || kind === 'string' || kind === 'bool' || kind === 'null'
    const map = scalar ? scalars : complex
    const k = kind === 'string' ? 's' + String(v) : scalar ? key(v) : v
    let list = map.get(k)
    if (!list && create) {
      list = []
      map.set(k, list)
    }
    return list
  }
  for (const [i, doc] of foreign.entries()) {
    foreignKeys(doc, target, (v) => {
      const positions = postings(v, true)!
      if (positions.at(-1) !== i) positions.push(i)
    })
  }
  return (row: Doc) => {
    const hits = new Set<number[]>()
    let found = false
    const match = (v: any) => {
      found = true
      const positions = postings(v)
      if (positions) hits.add(positions)
    }
    joinKeys(row, local, match)
    if (!found) match(null)
    if (!hits.size) return []
    if (hits.size === 1)
      return hits
        .values()
        .next()
        .value!.map((i) => foreign[i])
    const unique = new Set<number>()
    for (const positions of hits) for (const i of positions) unique.add(i)
    return [...unique].sort((a, b) => a - b).map((i) => foreign[i])
  }
}

// An array can match the entire stored array or one array-valued element.
// The former contributes a key for its first element, or undefined when empty.
function probeKeys(index: Index, inputs: any[], keys: TreeMap<any, boolean>) {
  const prefixes: any[][] = []
  const add = (v: any) => prefixes.push([index.pattern.hashed === 0 ? hashFor(index, v) : v])
  for (const v of inputs) {
    if (Array.isArray(v) && !keys.get(v[0])) add(v[0])
    add(v)
  }
  return prefixes
}

function lookupKeys(inputs: any[], vars: Doc) {
  const keys = new TreeMap<any, boolean>((a, b) => cmp(a, b, vars))
  const unique = inputs.filter((v) => {
    if (keys.get(v)) return false
    keys.set(v, true)
    return true
  })
  return { keys, unique }
}

function accepts(doc: Doc, target: string, keys: TreeMap<any, boolean>) {
  let accepted = false
  foreignKeys(doc, target, (v) => {
    if (keys.get(v)) accepted = true
  })
  return accepted
}

// A classic lookup merges its point intervals in index order. Unlike a
// sequence of independent seeks, it can read a boundary key between them.
export function classicPoints(
  table: Table,
  field: string,
  inputs: any[],
  vars: Doc,
  limit: number,
) {
  // Collation only affects strings and containers that can hold strings.
  const portable = inputs.every((v) => !['string', 'object', 'array'].includes(family(v)))
  const index = chooseForeignIndex(table, field, vars, portable)
  if (!index) return
  const { keys, unique } = lookupKeys(inputs, vars)
  const order = (a: any[], b: any[]) =>
    index.pattern.compareValues(a[0], b[0]) * index.pattern.directions[0]
  const sorted = probeKeys(index, unique, keys).sort(order)
  const prefixes = sorted.filter((v, i) => !i || order(v, sorted[i - 1]))
  const scan = { index, bounds: { prefixes }, direction: 1 }
  const plan = describeScan(scan)
  const rows: Doc[] = []
  for (const [id] of scanKeys(scan, plan)) {
    plan.totalDocsExamined++
    const doc = table.docs.get(id)!
    if (accepts(doc, field, keys)) rows.push(doc)
    if (limit && rows.length === limit) break
  }
  plan.nReturned = rows.length
  return { plan, rows, ordered: false }
}

function loopJoin(
  table: Table,
  index: Index | undefined,
  local: string[],
  target: string,
  vars: Doc,
  plan: Plan,
) {
  return (row: Doc) => {
    const inputs: any[] = []
    joinKeys(row, local, (v) => inputs.push(v))
    if (!inputs.length) inputs.push(null)
    const { keys, unique } = lookupKeys(inputs, vars)
    const hits: Doc[] = []
    const consider = (doc: Doc) => {
      plan.totalDocsExamined++
      if (accepts(doc, target, keys)) hits.push(doc)
    }
    if (!index) {
      for (const doc of naturalRows(table)) consider(doc)
    } else {
      const prefixes = probeKeys(index, unique, keys)
      const scan = { index, bounds: { prefixes }, direction: 1 }
      const usage: Plan = {
        stage: 'IXSCAN',
        totalDocsExamined: 0,
        totalKeysExamined: 0,
        keysReturned: 0,
        nReturned: 0,
      }
      // Deduplicate record ids before fetching, including across multiple
      // probes into a compound multikey index. Recheck hash collisions.
      for (const [id] of scanKeys(scan, usage, true, undefined, new Set()))
        consider(table.docs.get(id)!)
      plan.totalKeysExamined! += usage.totalKeysExamined!
    }
    return hits
  }
}

function simpleJoin(spec: Doc, state?: State) {
  if (
    !object(spec) ||
    typeof spec.from !== 'string' ||
    typeof spec.as !== 'string' ||
    spec.pipeline !== undefined ||
    typeof spec.localField !== 'string' ||
    typeof spec.foreignField !== 'string' ||
    spec.localField.split('.').some(arrayIndex) ||
    spec.foreignField.split('.').some(arrayIndex)
  )
    return false
  const table = state?.get(spec.from)
  return !table?.options.viewOn && !table?.series && !spec.from.startsWith('system.buckets.')
}

// Keep an entire disjunction together. A conjunction may split into an
// outer predicate and one that needs the attached array.
export function independent([path, arg]: [string, any], outputs: Set<string>): boolean {
  const safe = (field: string) => !outputs.has(field.split('.')[0])
  if (!path.startsWith('$')) return safe(path)
  if (path === '$expr') {
    const fields = new Set<string>()
    return expressionFields(arg, fields) && [...fields].every(safe)
  }
  if (['$and', '$or', '$nor'].includes(path) && Array.isArray(arg))
    return arg.every(
      (clause) =>
        object(clause) && Object.entries(clause).every((entry) => independent(entry, outputs)),
    )
  return false
}

function splitMatch(filter: Doc, outputs: Set<string>) {
  const before: Doc[] = [],
    after: Doc[] = []
  function split(clause: Doc) {
    for (const [field, test] of Object.entries(clause)) {
      if (field === '$and' && Array.isArray(test) && test.length && test.every(object)) {
        test.forEach(split)
        continue
      }
      const target = independent([field, test], outputs) ? before : after
      target.push({ [field]: test })
    }
  }
  split(filter)
  const combine = (items: Doc[]) => (items.length > 1 ? { $and: items } : items[0])
  return { before: combine(before), after: combine(after) }
}

// Pagination and independent sorts can run before a cardinality-preserving join.
export function orderJoins(steps: Doc[], state?: State) {
  if (!steps.some((s) => s?.$lookup || s?.$graphLookup)) return steps
  const outputPath = (step: Doc) => {
    if (simpleJoin(step?.$lookup, state)) return step.$lookup.as
    if (typeof step?.$graphLookup?.as === 'string') return step.$graphLookup.as
  }
  const result: Doc[] = []
  for (const step of steps) {
    let i = result.length
    if (object(step?.$match) && Object.keys(step).length === 1 && outputPath(result[i - 1])) {
      const outputs = new Set<string>()
      while (i && outputPath(result[i - 1])) outputs.add(outputPath(result[--i]).split('.')[0])
      const { before, after } = splitMatch(step.$match, outputs)
      if (before) {
        result.splice(i, 0, { $match: before })
        if (after) result.push({ $match: after })
      } else result.push(step)
      continue
    }
    if (
      object(step) &&
      Object.keys(step).length === 1 &&
      (Object.hasOwn(step, '$skip') || Object.hasOwn(step, '$limit') || object(step.$sort))
    ) {
      while (i && outputPath(result[i - 1])) {
        const output = outputPath(result[i - 1])
        if (
          step.$sort &&
          Object.entries(step.$sort).some(
            ([name, d]) =>
              (d !== 1 && d !== -1) ||
              name === '$natural' ||
              name.split('.')[0] === output.split('.')[0],
          )
        )
          break
        i--
      }
    }
    result.splice(i, 0, step)
  }
  return result
}

export function eligibleJoins(state: State, steps: Doc[]) {
  const eligible = new Set<Doc>()
  for (const [i, step] of steps.entries()) {
    if (!object(step)) break
    if (
      !eligible.size &&
      ['$match', '$sort', '$skip', '$limit', '$project', '$addFields', '$set', '$unset'].includes(
        Object.keys(step)[0],
      )
    )
      continue
    const spec = step.$lookup
    if (!simpleJoin(spec, state)) break
    const unwind = steps[i + 1]?.$unwind
    if ((unwind?.path ?? unwind) === '$' + spec.as) break
    eligible.add(spec)
  }
  return eligible
}

export function equalityPlanner(
  state: State,
  steps: Doc[],
  db: string,
  disk: boolean,
  explain: boolean,
) {
  const eligible = eligibleJoins(state, steps)
  const plans: Plan[] = []
  const prepare = (spec: Doc, local: string[], vars: Doc, count: number) => {
    if (!eligible.has(spec)) return
    const { from, localField, foreignField, as: asField } = spec
    const table = state.get(from)
    const index = table && chooseForeignIndex(table, foreignField, vars)
    const strategy: JoinStrategy = !table
      ? 'NonExistentForeignCollection'
      : index
        ? 'IndexedLoopJoin'
        : disk && table.docs.size <= 10000 && table.dataSize <= 100 * 1024 * 1024
          ? 'HashJoin'
          : 'NestedLoopJoin'
    const plan: Plan = {
      stage: 'EQ_LOOKUP',
      strategy,
      foreignCollection: db + '.' + from,
      localField,
      foreignField,
      asField,
      ...(index && { indexName: index.spec.name, indexKeyPattern: index.spec.key }),
      totalDocsExamined: 0,
      totalKeysExamined: 0,
      nReturned: count,
    }
    plans.push(plan)
    if (!table) return () => []
    if (!explain) {
      if (index) index.usage.ops++
      else table.metrics.joinScans++
    }
    if (strategy === 'HashJoin') {
      plan.totalDocsExamined = table.docs.size
      return equalityJoin([...naturalRows(table)], local, foreignField, vars)
    }
    return loopJoin(table, index, local, foreignField, vars, plan)
  }
  return { prepare, plans, eligible }
}
