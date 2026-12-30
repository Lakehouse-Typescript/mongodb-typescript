import { classicBytes, memoryLimits } from '../aggregation/aggregation-memory.js'
import { ExpressionArray } from './expression-array.js'
import { int32, searchBound } from './convert-numeric.js'
import { constantOperand, expression, truth } from './expressions.js'
import { cmp, collationKey } from '../query/options.js'
import { TreeMap } from '../storage/tree.js'
import { check, object, put, type Doc } from '../values.js'

const unary = new Set([
  '$allElementsTrue',
  '$anyElementTrue',
  '$isArray',
  '$size',
  '$first',
  '$last',
  '$arrayToObject',
  '$objectToArray',
  '$reverseArray',
])
const binary = new Set(['$in', '$arrayElemAt', '$setIsSubset', '$setDifference'])
const variadic = new Set(['$concatArrays', '$setUnion', '$setIntersection', '$setEquals'])
const structured = new Set(['$map', '$filter', '$reduce', '$zip', '$let'])
export function isArrayExpression(op: string) {
  return (
    unary.has(op) ||
    binary.has(op) ||
    variadic.has(op) ||
    structured.has(op) ||
    op === '$indexOfArray' ||
    op === '$slice' ||
    op === '$range'
  )
}

export function variable(name: any) {
  check(
    typeof name === 'string' &&
      (name === 'CURRENT' || /^[a-z\u0080-\uffff][a-zA-Z0-9_\u0080-\uffff]*$/.test(name)),
    'Invalid variable name',
    9,
  )
}

function validateOptions(op: string, arg: any) {
  if (op === '$zip') {
    check(object(arg), 'Expected object for $zip', 34460)
    for (const [key, value] of Object.entries(arg)) {
      if (key === 'inputs') check(Array.isArray(value), 'Expected inputs array', 34461)
      else if (key === 'defaults') check(Array.isArray(value), 'Expected defaults array', 34462)
      else if (key === 'useLongestLength')
        check(typeof value === 'boolean', 'Expected boolean for useLongestLength', 34463)
      else check(false, 'Unknown $zip option', 34464)
    }
    check(arg.inputs?.length, 'Expected at least one input for $zip', 34465)
    if (arg.defaults?.length) {
      check(arg.useLongestLength, 'Defaults require useLongestLength', 34466)
      check(arg.defaults.length === arg.inputs.length, 'Expected one default per input', 34467)
    }
    return
  }
  const code = op === '$let' ? 16874 : op === '$map' ? 16878 : op === '$filter' ? 28646 : 40075
  const required =
    op === '$let'
      ? ['vars', 'in']
      : op === '$reduce'
        ? ['input', 'initialValue', 'in']
        : ['input', op === '$filter' ? 'cond' : 'in']
  check(object(arg), 'Expected object for ' + op, code)
  for (const key of Object.keys(arg)) {
    if (key === 'as' && (op === '$map' || op === '$filter')) continue
    if (key === 'limit' && op === '$filter') continue
    check(required.includes(key), 'Unknown option for ' + op, code + 1)
  }
  for (const [i, key] of required.entries()) {
    const offset = i === 1 && (op === '$map' || op === '$filter') ? 4 : i + 2
    check(Object.hasOwn(arg, key), 'Missing ' + key + ' in ' + op, code + offset)
  }
  if (op === '$let') {
    check(object(arg.vars) || Array.isArray(arg.vars), 'Expected variables object', 10065)
    Object.keys(arg.vars).forEach(variable)
  } else if (Object.hasOwn(arg, 'as')) variable(arg.as)
}

export function arrayArguments(op: string, arg: any) {
  if (structured.has(op)) {
    validateOptions(op, arg)
    return []
  }
  const list: any[] = Array.isArray(arg) ? arg : [arg]
  if (unary.has(op) || binary.has(op))
    check(list.length === (unary.has(op) ? 1 : 2), 'Invalid argument count for ' + op, 16020)
  else if (op === '$setEquals') check(list.length >= 2, 'Expected at least two arrays', 17045)
  else if (!variadic.has(op))
    check(
      list.length >= 2 && list.length <= (op === '$indexOfArray' ? 4 : 3),
      'Invalid argument count for ' + op,
      28667,
    )
  return list
}

export function rangePlan(args: any[], vars: Doc) {
  const start = int32(args[0], 34443),
    end = int32(args[1], 34445)
  const step = args.length === 3 ? int32(args[2], 34447) : 1
  check(step !== 0, 'Expected a nonzero step', 34449)
  const span = (end - start) / step
  // MongoDB estimates one extra slot, plus the vector header, before allocating.
  check(
    24 + Math.max(0, Math.trunc(span) + 1) * 16 < memoryLimits(vars).rangeBytes,
    'Exceeded memory limit for $range',
    146,
  )
  return { start, step, length: Math.ceil(span) }
}

function arrayToObject(items: any[]) {
  const out: Doc = {}
  const pairs = Array.isArray(items[0])
  check(!items.length || pairs || object(items[0]), 'Expected key/value entries', 40398)
  for (const item of items) {
    let key, value
    if (pairs) {
      check(Array.isArray(item), 'Expected array pair', 40396)
      check(item.length === 2, 'Expected two items per pair', 40397)
      ;[key, value] = item
      check(typeof key === 'string', 'Expected a string key', 40395)
    } else {
      check(object(item), 'Expected key/value document', 40391)
      check(Object.keys(item).length === 2, 'Expected two fields', 40392)
      check(Object.hasOwn(item, 'k') && Object.hasOwn(item, 'v'), 'Expected k and v', 40393)
      key = item.k
      value = item.v
      check(typeof key === 'string', 'Expected a string key', 40394)
    }
    check(!key.includes('\0'), 'Invalid field name', pairs ? 4940400 : 4940401)
    put(out, key, value)
  }
  return out
}

type Evaluate = (input: any) => any
function zip(arg: Doc, ev: Evaluate) {
  const columns: any[][] = []
  let shortest = Infinity,
    longest = 0
  for (const input of arg.inputs) {
    const column = ev(input)
    if (column == null) return null
    check(Array.isArray(column), 'Expected an array in $zip', 34468)
    columns.push(column)
    shortest = Math.min(shortest, column.length)
    longest = Math.max(longest, column.length)
  }
  const defaults = shortest !== longest ? arg.defaults?.map(ev) : undefined
  const missing = defaults?.includes(undefined)
  return Array.from({ length: arg.useLongestLength ? longest : shortest }, (_, i) => {
    const row = missing ? new ExpressionArray() : []
    for (let j = 0; j < columns.length; j++) {
      const column = columns[j]
      row.push(i < column.length ? column[i] : defaults?.length ? defaults[j] : null)
    }
    return row
  })
}

function scoped(op: string, arg: Doc, doc: Doc, vars: Doc, ev: Evaluate): any {
  if (op === '$let') {
    const scope = { ...vars }
    for (const [name, value] of Object.entries(arg.vars)) put(scope, name, ev(value))
    return expression(arg.in, doc, scope)
  }
  const items = ev(arg.input)
  if (items == null) return null
  check(
    Array.isArray(items),
    'Expected array for ' + op,
    op === '$reduce' ? 40080 : op === '$map' ? 16883 : 28651,
  )
  const scope = { ...vars }
  const budget = memoryLimits(vars).mapReduceBytes
  if (op === '$reduce') {
    scope.value = ev(arg.initialValue)
    for (const item of items) {
      scope.this = item
      scope.value = expression(arg.in, doc, scope)
      check(classicBytes(scope.value) <= budget, 'Exceeded memory limit for $reduce', 146)
    }
    return scope.value
  }
  if (!items.length) return []
  const name = arg.as ?? 'this'
  const rawLimit = ev(arg.limit)
  const limit = rawLimit == null ? items.length : int32(rawLimit, 327391, 327391)
  check(limit > 0, 'Expected a positive $filter limit', 327392)
  const out: any[] = []
  let used = 0
  for (const item of items) {
    scope[name] = item
    if (op === '$map') {
      const value = expression(arg.in, doc, scope) ?? null
      used += classicBytes(value)
      check(used <= budget, 'Exceeded memory limit for $map', 146)
      out.push(value)
    } else if (truth(expression(arg.cond, doc, scope))) {
      out.push(item)
      if (out.length === limit) break
    }
  }
  return out
}

function sets(op: string, list: any[], ev: Evaluate, vars: Doc) {
  const create = (items: any[] = []) => {
    const tree = new TreeMap<any, true>((a, b) => cmp(a, b, vars))
    for (const item of items) if (!tree.get(item)) tree.set(item, true)
    return tree
  }
  if (op === '$setDifference' || op === '$setIsSubset') {
    const subset = op === '$setIsSubset'
    const precheck = subset && !constantOperand(list[0]) && constantOperand(list[1])
    const fixed = precheck ? ev(list[1]) : undefined
    if (precheck) check(Array.isArray(fixed), 'Expected array on right', 17311)
    const left = ev(list[0]),
      right = precheck ? fixed : ev(list[1])
    if (!subset && (left == null || right == null)) return null
    check(Array.isArray(left), 'Expected array on left', subset ? 17046 : 17048)
    check(Array.isArray(right), 'Expected array on right', subset ? 17042 : 17049)
    const seen = create(right)
    if (subset) return left.every((v) => seen.get(v))
    const out = []
    for (const v of left)
      if (!seen.get(v)) {
        seen.set(v, true)
        out.push(v)
      }
    return out
  }
  const equals = op === '$setEquals',
    union = op === '$setUnion'
  function combine(inputs: Iterable<any>): any {
    let result = create()
    let first = true
    for (const items of inputs) {
      if (!equals && items == null) return null
      check(Array.isArray(items), 'Expected array in ' + op, equals ? 17044 : union ? 17043 : 17047)
      if (union) {
        for (const item of items) if (!result.get(item)) result.set(item, true)
      } else if (first) result = create(items)
      else {
        let next = create(items)
        if (equals) {
          if (result.size !== next.size) return false
          for (const [item] of next) if (!result.get(item)) return false
        } else {
          // The smaller set supplies the surviving BSON values on a collation tie.
          if (next.size < result.size) [result, next] = [next, result]
          for (const [item] of result) if (!next.get(item)) result.delete(item)
        }
      }
      first = false
    }
    return equals ? true : Array.from(result, ([item]) => item)
  }
  // The optimizer folds constants together. With a collation, $setUnion keeps
  // the first spelling in input order, so only adjacent constants can combine.
  const orderedUnion = union && collationKey(vars) !== 'simple'
  const pending: any[] = []
  const inputs: (() => any)[] = []
  let baseline: any[] | undefined
  function fold() {
    if (!pending.length) return
    const value = pending.length === 1 ? pending[0] : combine(pending)
    inputs.push(() => value)
    pending.length = 0
  }
  for (const arg of list) {
    if (constantOperand(arg)) {
      const value = ev(arg)
      if (equals) {
        check(Array.isArray(value), 'Expected constant array in $setEquals', 5887502)
        // Compare against the first constant before reading the remaining operands.
        if (!baseline) baseline = value
        else inputs.push(() => value)
      } else pending.push(value)
    } else {
      if (orderedUnion) fold()
      inputs.push(() => ev(arg))
    }
  }
  if (!inputs.length) return combine(pending)
  fold()
  function* evaluated() {
    if (baseline) yield baseline
    for (const evaluate of inputs) yield evaluate()
  }
  return combine(evaluated())
}

export function arrayExpression(op: string, arg: any, doc: Doc, vars: Doc): any {
  const ev: Evaluate = (v) => expression(v, doc, vars)
  const list = arrayArguments(op, arg)
  if (op === '$zip') return zip(arg, ev)
  if (structured.has(op)) return scoped(op, arg, doc, vars, ev)
  if (op.startsWith('$set')) return sets(op, list, ev, vars)
  if (op === '$concatArrays') {
    const out = []
    for (const input of list) {
      const value = ev(input)
      if (value == null) return null
      check(Array.isArray(value), 'Expected arrays for $concatArrays', 28664)
      for (const item of value) out.push(item)
    }
    return out
  }
  if (op === '$range') {
    const { start, step, length } = rangePlan(list.map(ev), vars)
    return Array.from({ length }, (_, i) => start + i * step)
  }
  const a = ev(list[0])
  if (op === '$isArray') return Array.isArray(a)
  if (op === '$in') {
    const values = ev(list[1])
    check(Array.isArray(values), 'Expected an array for $in', 40081)
    return values.some((item) => cmp(item, a, vars) === 0)
  }
  if (op === '$size') {
    check(Array.isArray(a), 'Expected an array for $size', 17124)
    return a.length
  }
  if (op === '$allElementsTrue' || op === '$anyElementTrue') {
    const all = op === '$allElementsTrue'
    check(Array.isArray(a), 'Expected an array for ' + op, all ? 17040 : 17041)
    return all ? a.every(truth) : a.some(truth)
  }
  if (op === '$arrayElemAt' || op === '$slice') {
    const b = ev(list[1])
    if (a == null || b == null) return null
    if (op === '$arrayElemAt') {
      check(Array.isArray(a), 'Expected array for $arrayElemAt', 28689)
      return a.at(int32(b, 28690))
    }
    check(Array.isArray(a), 'Expected array in $slice', 28724)
    const start = int32(b, 28725)
    if (list.length === 2) return start < 0 ? a.slice(start) : a.slice(0, start)
    const length = ev(list[2])
    if (length == null) return null
    const size = int32(length, 28727)
    check(size > 0, 'Expected positive length in $slice', 28729)
    const offset = start < 0 ? Math.max(0, a.length + start) : start
    return a.slice(offset, offset + size)
  }
  if (a == null) return null
  switch (op) {
    case '$objectToArray':
      check(object(a), 'Expected an object', 40390)
      return Object.entries(a).map(([k, v]) => ({ k, v }))
    case '$arrayToObject':
      check(Array.isArray(a), 'Expected key/value pairs', 40386)
      return arrayToObject(a)
    case '$reverseArray':
      check(Array.isArray(a), 'Expected an array for $reverseArray', 34435)
      return a.slice().reverse()
    case '$first':
    case '$last':
      check(Array.isArray(a), 'Expected an array for ' + op, 28689)
      return a.at(op === '$first' ? 0 : -1)
    case '$indexOfArray': {
      check(
        Array.isArray(a),
        'Expected an array for $indexOfArray',
        constantOperand(list[0]) && !list.every(constantOperand) ? 50809 : 40090,
      )
      const search = ev(list[1])
      const start = list.length >= 3 ? searchBound(ev(list[2])) : 0
      const end = list.length >= 4 ? Math.min(searchBound(ev(list[3])), a.length) : a.length
      for (let i = start; i < end; i++) if (cmp(a[i], search, vars) === 0) return i
      return -1
    }
  }
}
