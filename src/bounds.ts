import type { ExpressionBounds } from './expression-bounds.js'
import { patternParts } from './patterns.js'
import { BSONRegExp } from './bson.js'
import { cmp } from './options.js'
import { condition, isRegex } from './query.js'
import { compare, equal, object, own, arrayIndex, family, type Doc, type Sort } from './values.js'
import { tupleOrder, type KeyPattern } from './keys.js'

interface Term {
  clause: any
  scopes: Map<string, number>
}
type Terms = Map<string, Term[]>
export function queryTerms(filter: Doc): Terms {
  const terms: Terms = new Map()
  let serial = 0
  function field(path: string, clause: any, scopes: Map<string, number>) {
    const group = terms.get(path) ?? []
    group.push({ clause, scopes })
    terms.set(path, group)
    // A second array at the same path stays intact in a single multikey key.
    if (scopes.has(path) || !object(clause) || !object(own(clause, '$elemMatch'))) return
    const nested = new Map(scopes).set(path, ++serial)
    const inner = clause.$elemMatch
    if (
      Object.keys(inner).some(
        (k) => k.startsWith('$') && !['$and', '$or', '$nor', '$expr'].includes(k),
      )
    )
      field(path, inner, nested)
    else walk(inner, path + '.', nested)
  }
  function walk(doc: Doc, prefix: string, scopes: Map<string, number>) {
    for (const [k, v] of Object.entries(doc)) {
      if (k === '$and') for (const sub of v) walk(sub, prefix, scopes)
      else if (!k.startsWith('$')) field(prefix + k, v, scopes)
    }
  }
  walk(filter, '', new Map())
  return terms
}

// Normalize only logical clauses. A disjunction inside $elemMatch belongs to one
// array element, so expanding it at the document level would change the query.
function groupsFor(filter: Doc): Doc[][] | undefined {
  if (!Object.hasOwn(filter, '$or') && !Object.hasOwn(filter, '$and')) return
  const limit = 64
  function expand(doc: Doc): Doc[][] | undefined {
    const terms = Object.entries(doc).filter(([k]) => k !== '$and' && k !== '$or')
    let result: Doc[][] = [terms.length ? [Object.fromEntries(terms)] : []]
    for (const [op, clauses] of Object.entries(doc)) {
      if (op !== '$and' && op !== '$or') continue
      if (op === '$or' && clauses.length > limit) return
      const any: Doc[][] = []
      for (const part of clauses) {
        const branches = expand(part)
        if (!branches) return
        if (op === '$and') {
          if (result.length * branches.length > limit) return
          result = result.flatMap((r) => branches.map((b) => r.concat(b)))
        } else {
          if (any.length + branches.length > limit) return
          any.push(...branches)
        }
      }
      if (op === '$or') {
        if (result.length * any.length > limit) return
        result = result.flatMap((r) => any.map((b) => r.concat(b)))
      }
    }
    return result
  }
  const groups = expand(filter)
  if (!groups || groups.length < 2) return
  return groups
}

function conjunction($and: Doc[]) {
  return $and.length === 1 ? $and[0] : $and.length ? { $and } : {}
}

export function alternatives(filter: Doc) {
  return groupsFor(filter)?.map(conjunction)
}

// A predicate shared by all branches can be checked once after deduplication.
// Expansion retains references to the original conjuncts, so this also works
// when the common terms were written in an explicit $and.
export function orderedAlternatives(filter: Doc) {
  const groups = groupsFor(filter)
  if (!groups) return
  const common = groups[0].filter((term) => groups.every((g) => g.includes(term)))
  const branches: Doc[] = []
  const points = new Map<string, any[]>()
  for (const group of groups) {
    const terms = group.filter((term) => !common.includes(term))
    if (terms.some((term) => Object.keys(term).some((k) => k.startsWith('$') && k !== '$comment')))
      return
    const branch = conjunction(terms)
    const [field] = Object.keys(branch)
    if (field && !field.startsWith('$') && Object.keys(branch).length === 1) {
      const clause = operators(branch[field])
      const list = Object.keys(clause).length === 1 ? bound(clause) : undefined
      if (list && 'points' in list) {
        const values = points.get(field) ?? []
        for (const v of list.points) values.push(v)
        points.set(field, values)
        continue
      }
    }
    branches.push(branch)
  }
  for (const [field, values] of points) {
    if (values.length)
      branches.push({ [field]: values.length === 1 ? { $eq: values[0] } : { $in: values } })
  }
  // Compound clauses precede single-field clauses. Within a group, traverse
  // paths in canonical order so reversing the query does not change ties.
  const order = (doc: Doc) => {
    const keys = Object.keys(doc).sort()
    return (
      (keys.length > 1 || keys[0] === '$and' ? '0' : '1') +
      keys
        .map((k) => {
          const op = Object.keys(operators(doc[k]))[0]
          return k + '\0' + ['$lt', '$lte', '$eq', '$gt', '$gte', '$in'].indexOf(op)
        })
        .join('|')
    )
  }
  branches.sort((a, b) => (order(a) < order(b) ? -1 : order(a) > order(b) ? 1 : 0))
  if (branches.length) return { common: common.length ? conjunction(common) : undefined, branches }
}

function operators(clause: any): Doc {
  return object(clause) && Object.keys(clause).some((k) => k.startsWith('$'))
    ? clause
    : { $eq: clause }
}
function proves(clause: any, op: string, arg: any, vars: Doc): boolean {
  if (op === '$exists') {
    const predicate = condition(clause, vars)
    return !predicate([undefined]) && !predicate([])
  }
  const actual = operators(clause)
  if (Object.hasOwn(actual, op) && equal(actual[op], arg) && !isRegex(clause)) return true
  const narrowed = bound(clause)
  if (!narrowed) return false
  if ('points' in narrowed) {
    // Numeric equality crosses BSON number types. An equality to 1, for
    // example, cannot establish that the source value was an int32.
    if (op === '$type') return false
    const test = condition({ [op]: arg }, vars)
    return narrowed.points.every((v) => test([v]) && (v !== null || test([undefined])))
  }
  if (!['$gt', '$gte', '$lt', '$lte'].includes(op)) return false
  const lower = op[1] === 'g'
  const point = lower ? narrowed.lower : narrowed.upper
  if (!point || family(point.value) !== family(arg)) return false
  const delta = cmp(point.value, arg, vars) * (lower ? 1 : -1)
  return delta > 0 || (delta === 0 && (!point.inclusive || op.length === 4))
}

// Each operator may have a separate witness on an array. Prove every part
// of the partial filter before allowing the index to exclude documents.
export function implies(terms: Terms, filter: Doc, vars: Doc): boolean {
  return Object.entries(filter).every(([k, required]) => {
    if (k === '$and') return required.every((sub: Doc) => implies(terms, sub, vars))
    if (k === '$or') return required.some((sub: Doc) => implies(terms, sub, vars))
    if (k.startsWith('$')) return false
    return Object.entries(operators(required)).every(([op, arg]) =>
      terms.get(k)?.some(({ clause, scopes }) => !scopes.size && proves(clause, op, arg, vars)),
    )
  })
}

interface Endpoint {
  value: any
  inclusive: boolean
}
interface Range {
  typeSample?: any
  unbracketed?: boolean
  lower?: Endpoint
  upper?: Endpoint
}
interface Points {
  points: any[]
}
function bound(clause: any): Points | Range | undefined {
  const scalar = (v: any) => v !== undefined && !Array.isArray(v) && !isRegex(v)
  if (!object(clause) || !Object.keys(clause).some((k) => k.startsWith('$')))
    return scalar(clause) ? { points: [clause] } : undefined
  if (scalar(own(clause, '$eq'))) return { points: [clause.$eq] }
  if (Array.isArray(own(clause, '$in')) && clause.$in.every(scalar)) return { points: clause.$in }
  const range: Range = {}
  for (const op of ['$gt', '$gte', '$lt', '$lte']) {
    const value = own(clause, op)
    if (!scalar(value)) continue
    const endpoint = { value, inclusive: op.length === 4 }
    if (op[1] === 'g') range.lower ??= endpoint
    else range.upper ??= endpoint
  }
  if (range.lower || range.upper) return range
}

export interface Bounds {
  emptyAfter?: any[][]
  manual?: (tuple: any[]) => number
  suffix?: { pattern: KeyPattern; bounds: Bounds }
  prefixes: any[][]
  range?: Range
  intervals?: Range[]
  residual?: boolean
  overflowPrefix?: any[]
}

// These intervals narrow the scan only. They never serve as proof that a
// partial index contains all matching records.
function additionalBounds(
  clause: any,
  pattern: KeyPattern,
  column: number,
  multikey: boolean,
): Range[] | undefined {
  const op = operators(clause)
  const kind = op.$type
  if (
    kind === 'number' ||
    ['long', 'int', 'double', 'decimal'].includes(kind) ||
    [1, 16, 18, 19].includes(kind) ||
    op.$mod
  )
    return [{ typeSample: 0 }]
  if (kind === 'string' || kind === 2) return [{ typeSample: '' }]
  if (kind === 'null' || kind === 10 || op.$exists === false) return [{ typeSample: null }]
  if (op.$exists === true) return [{}]
  if (isRegex(clause) || Object.hasOwn(op, '$regex')) {
    const intervals = [{ typeSample: '' }, { typeSample: new BSONRegExp('') }]
    return pattern.directions[column] === 1 ? intervals : intervals.reverse()
  }
  const omitted = Object.hasOwn(op, '$ne')
    ? [op.$ne]
    : object(op.$not) && Object.keys(op.$not).length === 1 && Object.hasOwn(op.$not, '$eq')
      ? [op.$not.$eq]
      : op.$nin
  if (
    !Array.isArray(omitted) ||
    !omitted.length ||
    omitted.length > 1024 ||
    omitted.some(
      (v) => v === undefined || Array.isArray(v) || isRegex(v) || (multikey && v === null),
    )
  )
    return
  const values = omitted.slice().sort(pattern.compareValues)
  const intervals: Range[] = []
  let lower: Endpoint | undefined
  for (const value of values) {
    if (lower && !pattern.compareValues(lower.value, value)) continue
    const edge = { value, inclusive: false }
    intervals.push({ lower, upper: edge, unbracketed: true })
    lower = edge
  }
  intervals.push({ lower, unbracketed: true })
  return pattern.directions[column] === 1 ? intervals : intervals.reverse()
}

export function indexBounds(
  pattern: KeyPattern,
  paths: string[][],
  terms: Terms,
  sparse: boolean,
  forced: boolean,
  rangeSize: (locate: (tuple: any[]) => number) => number,
  hash: (value: any) => any,
  simpleCollation: boolean,
  expressions?: ExpressionBounds,
): Bounds | undefined {
  let prefixes: any[][] = [[]]
  const used = new Map<string, number | undefined>()
  for (const [i, path] of pattern.paths.entries()) {
    if (i === pattern.wildcard && pattern.wide && pattern.routes) {
      const intervals: Range[] = pattern.routes.flatMap((name) => [
        { lower: { value: name, inclusive: true }, upper: { value: name, inclusive: true } },
        {
          lower: { value: name + '.', inclusive: true },
          upper: { value: name + '/', inclusive: false },
        },
      ])
      intervals.sort((a, b) => compare(a.lower!.value, b.lower!.value))
      return { prefixes, intervals, range: intervals[0] }
    }
    let chosen: Points | Range | undefined
    let selected: Term | undefined
    let intervals: Range[] | undefined
    for (const term of terms.get(path) ?? []) {
      // An explicit position stores the selected array as one value, including its nesting.
      if (term.scopes.has(path) && arrayIndex(pattern.parts[i].at(-1)!)) continue
      // Without a shared $elemMatch each predicate may refer to a different array element.
      if (
        paths[i].some(
          (p) => used.has(p) && (!term.scopes.has(p) || term.scopes.get(p) !== used.get(p)),
        )
      )
        continue
      const intersect = paths[i].every((p) => term.scopes.has(p))
      let result = bound(term.clause)
      if (!result && pattern.wildcard !== undefined && i === pattern.wildcard + 1) {
        const op = operators(term.clause)
        if (op.$type === 'null' || op.$type === 10) result = { points: [null] }
        const values = op.$in ?? [op.$eq]
        // An empty array generates undefined as a field and [] as a nested element.
        if (
          values.some((v: any) => Array.isArray(v) && !v.length) &&
          values.every((v: any) => !isRegex(v) && (!Array.isArray(v) || !v.length))
        )
          result = { points: [undefined, ...values] }
        if (simpleCollation) {
          const ranges = prefixRanges(term.clause)
          if (ranges) intervals = pattern.directions[i] === 1 ? ranges : ranges.reverse()
        }
      }
      if (i === pattern.hashed) {
        if (term.scopes.size) continue
        if (!result || !('points' in result)) {
          if (own(term.clause, '$exists') === false) result = { points: [null] }
          else {
            if (own(term.clause, '$exists') === true) intervals = [{}]
            continue
          }
        }
      }
      if (!intersect && result && !('points' in result) && result.lower && result.upper) {
        // Separate array elements may satisfy the two bounds. Scan whichever
        // side has fewer distinct keys, then check the full document.
        const width = (range: Range) =>
          prefixes.reduce((sum, prefix) => sum + rangeSize(position(pattern, prefix, range)), 0)
        const low = { lower: result.lower },
          high = { upper: result.upper }
        result = width(high) < width(low) ? high : low
      }
      if (!result) {
        if (
          !term.scopes.size &&
          !pattern.parts[i].some(arrayIndex) &&
          (!sparse ||
            forced ||
            (!condition(term.clause)([undefined]) && !condition(term.clause)([])))
        )
          intervals ??= additionalBounds(term.clause, pattern, i, !!paths[i].length)
        continue
      }
      if (!forced && (sparse || pattern.parts[i].some(arrayIndex))) {
        const mayMatchMissing =
          'points' in result
            ? result.points.includes(null)
            : result.lower?.value === null ||
              result.upper?.value === null ||
              condition(term.clause)([undefined])
        if (mayMatchMissing) continue
      }
      chosen = result
      selected = term
      if ('points' in result) break
    }
    // An array index stores individual elements. Expression paths retain the
    // whole array, so only a scalar index component can constrain the scan.
    const ranges = expressions?.get(path)
    if (!chosen && !intervals && ranges && !paths[i].length && !pattern.parts[i].some(arrayIndex)) {
      if (!ranges.length) return { prefixes: [], emptyAfter: prefixes }
      if (
        ranges.every(
          ({ lower, upper }) =>
            lower.inclusive && upper.inclusive && !pattern.compareValues(lower.value, upper.value),
        )
      )
        chosen = { points: ranges.map((r) => r.lower.value) }
      else if (i !== pattern.hashed)
        intervals = pattern.directions[i] === 1 ? ranges : ranges.slice().reverse()
    }
    if (!chosen) {
      if (intervals && intervals.length * prefixes.length <= 1024)
        return {
          prefixes,
          range: intervals[0],
          intervals: intervals.length > 1 ? intervals : undefined,
        }
      break
    }
    if (!('points' in chosen)) return { prefixes, range: chosen }
    let { points } = chosen
    if (i === pattern.hashed) points = points.map(hash)
    if (!points.length) return { prefixes: [] }
    if (points.length * prefixes.length > 1024) {
      const sorted = points.slice().sort(pattern.compareValues)
      points = sorted.filter((v, j) => !j || pattern.compareValues(v, sorted[j - 1]))
      // Keep one representative prefix for the planner's expansion limit
      // check. The scan uses the wider bounds and tests the remaining keys.
      if (points.length * prefixes.length > 1024)
        return { prefixes, overflowPrefix: [...prefixes[0], points[0]] }
    }
    for (const p of paths[i]) used.set(p, selected?.scopes.get(p))
    prefixes = prefixes.flatMap((prefix) => points.map((point) => [...prefix, point]))
    if (prefixes.length > 1) {
      const order = tupleOrder(pattern)
      prefixes.sort(order)
      prefixes = prefixes.filter((prefix, i) => i === 0 || order(prefix, prefixes[i - 1]) !== 0)
    }
  }
  const width = prefixes[0]?.length
  if (width || forced) {
    const residual =
      !!width &&
      ((!!pattern.wide && !pattern.routes) ||
        pattern.paths.slice(width + 1).some((path) => terms.has(path)))
    return { prefixes, residual }
  }
}

// A range before the wildcard splits the leaf bounds into one ordered
// interval per distinct leading key. Seek to the next interval on demand.
export function* compoundRanges<K>(
  pattern: KeyPattern,
  bounds: Bounds,
  prefix: any[],
  reverse: boolean,
  range: (locate: (tuple: any[]) => number, reverse: boolean) => Iterable<[any[], K]>,
  gap: () => void,
): Generator<K> {
  const column = pattern.wildcard!
  const suffix = bounds.suffix!
  const inside = position(pattern, prefix, bounds.range)
  const intervals = suffix.bounds.prefixes.flatMap((p) =>
    (suffix.bounds.intervals ?? [suffix.bounds.range]).map((r) => position(suffix.pattern, p, r)),
  )
  if (!intervals.length) return
  if (reverse) intervals.reverse()
  const sign = reverse ? -1 : 1
  const ascending = sign * pattern.directions[column - 1] === 1
  const begin = ascending ? bounds.range?.lower : bounds.range?.upper
  const end = ascending ? bounds.range?.upper : bounds.range?.lower
  const compare = pattern.compareValues
  // Start at the full compound lower bound when the leading endpoint is included.
  let start = (tuple: any[]) => {
    if (inside(tuple) * sign < 0) return -sign
    if (
      begin?.inclusive &&
      !compare(tuple[column - 1], begin.value) &&
      !inside(tuple) &&
      intervals[0](tuple.slice(column)) * sign < 0
    )
      return -sign
    return 0
  }
  for (;;) {
    let seek = false
    for (const [key, bucket] of range(start, reverse)) {
      if (inside(key)) {
        gap()
        return
      }
      const tail = key.slice(column)
      let lo = 0,
        hi = intervals.length
      while (lo < hi) {
        const mid = (lo + hi) >>> 1
        if (intervals[mid](tail) * sign > 0) lo = mid + 1
        else hi = mid
      }
      const next = intervals[lo]
      if (next && next(tail) === 0) {
        yield bucket
        continue
      }
      gap()
      if (!next && end?.inclusive && !compare(key[column - 1], end.value)) return
      // Exhausted values advance past the path. An exhausted path advances
      // past the entire leading key, including any ordinary suffix fields.
      const pastPath = !next && pattern.routes!.includes(key[column])
      const group = position(pattern, key.slice(0, column + Number(pastPath)))
      start = (tuple) => {
        const delta = group(tuple) * sign
        if (delta > 0) return 0
        if (delta < 0 || !next || next(tuple.slice(column)) * sign < 0) return -sign
        return 0
      }
      seek = true
      break
    }
    if (!seek) return
  }
}

export function position(pattern: KeyPattern, prefix: any[], range?: Range) {
  const n = prefix.length
  // Query comparisons are type-bracketed, even in a one-sided interval.
  // MinKey and MaxKey are the two cross-type endpoints.
  const endpoint = range?.unbracketed
    ? undefined
    : range?.typeSample !== undefined
      ? { value: range.typeSample }
      : [range?.lower, range?.upper].find(
          (p) => p && !['minKey', 'maxKey'].includes(family(p.value)),
        )
  const bracket = endpoint && family(endpoint.value)
  const compareField = pattern.wildcard === n ? compare : pattern.compareValues
  return (tuple: any[]) => {
    for (let i = 0; i < n; i++) {
      const c = (pattern.wildcard === i ? compare : pattern.compareValues)(tuple[i], prefix[i])
      if (c) return c * pattern.directions[i]
    }
    if (endpoint && family(tuple[n]) !== bracket)
      return compareField(tuple[n], endpoint.value) * pattern.directions[n]
    if (range?.lower) {
      const c = compareField(tuple[n], range.lower.value)
      if (c < 0 || (c === 0 && !range.lower.inclusive)) return -pattern.directions[n]
    }
    if (range?.upper) {
      const c = compareField(tuple[n], range.upper.value)
      if (c > 0 || (c === 0 && !range.upper.inclusive)) return pattern.directions[n]
    }
    return 0
  }
}

// A constrained array key may describe a different element than the one chosen for sorting.
export function scanDirection(pattern: KeyPattern, paths: string[][], bounds: Bounds, sort?: Sort) {
  if (!sort || pattern.wide || (pattern.routes?.length ?? 0) > 1) return 0
  const requested = Object.entries(sort)
  if (!requested.length) return 0
  const equalFields = bounds.prefixes[0]?.length ?? 0
  const constrained = equalFields + (bounds.range ? 1 : 0)
  for (let i = 0; i < constrained; i++) {
    if (
      paths[i].some((p) =>
        requested.some(([k]) => k === p || k.startsWith(p + '.') || p.startsWith(k + '.')),
      )
    )
      return 0
  }
  let direction = 0,
    at = 0
  for (let i = 0; i < pattern.paths.length && at < requested.length; i++) {
    const [key, dir] = requested[at]
    if (key === pattern.paths[i] && i === pattern.hashed) return 0
    if (dir !== 1 && dir !== -1) return 0
    const single =
      i < equalFields &&
      bounds.prefixes.every((prefix) => !pattern.compareValues(prefix[i], bounds.prefixes[0][i]))
    if (key !== pattern.paths[i]) {
      if (single) continue
      return 0
    }
    if (!single) {
      const d = dir * pattern.directions[i]
      if (direction && direction !== d) return 0
      direction = d
    }
    at++
  }
  return at === requested.length ? direction || 1 : 0
}

// A case-sensitive literal prefix has exact string bounds. BSON regex
// values equal to the query are a second, disjoint point interval.
export function prefixRanges(clause: any): Range[] | undefined {
  const re = isRegex(clause) ? clause : own(clause, '$regex')
  if (!isRegex(re) && typeof re !== 'string') return
  const { pattern, options } = patternParts(re)
  if (options || own(clause, '$options')) return
  const match = /^\^([a-zA-Z0-9 _-]+)(?:\.\*)?$/.exec(pattern)
  if (!match) return
  const prefix = match[1]
  const end = prefix.slice(0, -1) + String.fromCharCode(prefix.charCodeAt(prefix.length - 1) + 1)
  const literal = { value: new BSONRegExp(pattern), inclusive: true }
  return [
    { lower: { value: prefix, inclusive: true }, upper: { value: end, inclusive: false } },
    { lower: literal, upper: literal },
  ]
}

// A distinct scan can jump to the next permissible interval at any
// component, including a field after the distinct key.
export interface DistinctInterval {
  locate(value: any): number
  start(value: any): number
  endsAt(value: any): boolean
}
export function distinctIntervals(pattern: KeyPattern, terms: Terms) {
  return pattern.paths.map((path, i): DistinctInterval[] => {
    const dir = pattern.directions[i]
    const order = (a: any, b: any) =>
      (i === pattern.wildcard ? compare : pattern.compareValues)(a, b) * dir
    let clause = terms.get(path)?.[0]?.clause
    const not = own(clause, '$not')
    if (object(not) && Object.keys(not).length === 1) {
      if (Object.hasOwn(not, '$eq')) clause = { $ne: not.$eq }
      if (Object.hasOwn(not, '$in')) clause = { $nin: not.$in }
    }
    const selected = clause === undefined ? undefined : bound(clause)
    if (selected && 'points' in selected) {
      return selected.points
        .slice()
        .sort(order)
        .map((point) => {
          const locate = (value: any) => order(value, point)
          return { locate, start: locate, endsAt: (v) => !locate(v) }
        })
    }
    const regex = prefixRanges(clause)
    const ranges = selected
      ? [selected]
      : regex
        ? dir === 1
          ? regex
          : regex.reverse()
        : (additionalBounds(clause, pattern, i, false) ?? [{}])
    return ranges.map((range) => {
      const check = position({ ...pattern, wildcard: undefined, directions: [dir] }, [], range)
      const edge = dir === 1 ? range.lower : range.upper
      const end = dir === 1 ? range.upper : range.lower
      return {
        locate: (v) => check([v]),
        endsAt: (v) => !!end?.inclusive && !order(v, end.value),
        start(v) {
          if (!edge) return check([v]) < 0 ? -1 : 1
          const c = order(v, edge.value)
          return c || (edge.inclusive ? 0 : -1)
        },
      }
    })
  })
}
