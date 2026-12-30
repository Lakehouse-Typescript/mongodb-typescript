import { documentMetadata, readMetadata } from '../metadata.js'
import { hashedIndexKey } from '../indexes/hashed-key.js'
import { byteLength } from '../bson/utf8.js'
import { isMathExpression, mathArguments, mathExpression } from './math-expressions.js'
import { aggregationPath, aggregationField } from '../aggregation/aggregation-path.js'
import { regexArguments, regexExpression, regexExpressions } from './regex-expressions.js'
import { isStringExpression, stringArguments, stringExpression } from './string-expressions.js'
import { bitExpression } from './bitwise.js'
import {
  rangePlan,
  arrayArguments,
  arrayExpression,
  isArrayExpression,
} from './array-expressions.js'
import { fieldArguments, fieldExpression } from './field-expressions.js'
import { sortArray } from './sort-array.js'
import { series, validateSeries, seriesSize, reducer } from '../aggregation/reducers.js'
import { dateMillis } from '../bson/bson-date.js'
import { conversion, isConversion } from './convert.js'
import { dateExpression, isDateExpression, shiftMillis } from './dates.js'
import { discrete } from '../aggregation/window/percentiles.js'
import { arithmetic } from './arithmetic.js'
import { cmp } from '../query/options.js'
import { Binary, calculateObjectSize, Long } from '../bson/bson.js'
import { check, equal, fail, field, numeric, object, own, type, type Doc } from '../values.js'

const unary = new Set(['$binarySize', '$bsonSize', '$type', '$isNumber', '$bitNot', '$not'])
const binary = new Set([
  '$gt',
  '$lt',
  '$gte',
  '$lte',
  '$eq',
  '$ne',
  '$cmp',
  '$divide',
  '$subtract',
  '$mod',
])
const variadic = new Set([
  '$or',
  '$and',
  '$add',
  '$multiply',
  '$mergeObjects',
  '$min',
  '$max',
  '$sum',
  '$avg',
  '$stdDevPop',
  '$stdDevSamp',
  '$bitAnd',
  '$bitOr',
  '$bitXor',
])
const fields = new Set(['$getField', '$setField', '$unsetField'])

function validateSwitch(arg: any, vars: Doc, optimize: boolean) {
  check(object(arg), 'Expected an object for $switch', 40060)
  for (const k of Object.keys(arg))
    check(k === 'branches' || k === 'default', 'Unknown $switch option', 40067)
  if (Object.hasOwn(arg, 'branches'))
    check(Array.isArray(arg.branches), 'Expected branches array', 40061)
  check(arg.branches?.length, 'Expected at least one branch', 40068)
  let reachable = true,
    possible = false
  for (const branch of arg.branches) {
    check(object(branch), 'Expected branch object', 40062)
    for (const k of Object.keys(branch))
      check(k === 'case' || k === 'then', 'Unknown branch option', 40063)
    check(Object.hasOwn(branch, 'case'), 'Missing branch case', 40064)
    check(Object.hasOwn(branch, 'then'), 'Missing branch result', 40065)
    validateExpression(branch.case, vars, { optimize: optimize && reachable })
    // Every branch must parse, including branches dropped during optimization.
    const fixed = optimize && reachable && constantOperand(branch.case)
    const selected = fixed && truth(expression(branch.case, {}, vars))
    const mayRun = reachable && (!fixed || selected)
    validateExpression(branch.then, vars, { optimize: optimize && mayRun })
    possible ||= mayRun
    if (selected) reachable = false
  }
  if (Object.hasOwn(arg, 'default')) validateExpression(arg.default, vars, { optimize })
  else check(possible, 'No matching constant branch', 40069)
}

// This marker follows the lexical scopes introduced by $let, $map and $filter.
// A command binding may use a locally rebound CURRENT but has no input document.
export const commandLet = Symbol('command let')
export const groupMatch = Symbol('group match')

// MongoDB's slot-based group input compares a missing operand by existence.
// The classic find executor places MinKey before missing instead.
function compareOperands(a: any, b: any, vars: Doc) {
  if ((a === undefined || b === undefined) && Reflect.has(vars, groupMatch))
    return Number(a !== undefined) - Number(b !== undefined)
  return cmp(a, b, vars)
}
function requireInput(vars: Doc) {
  check(!Reflect.has(vars, commandLet), 'Command let expressions cannot read input fields', 4890500)
}

const systemNames = new Set(['NOW', 'CLUSTER_TIME', 'USER_ROLES'])

// Parse the expression shape even when no documents reach the stage.
export function validateExpression(
  value: any,
  vars: Doc,
  { projection = false, optimize = false } = {},
): void {
  const visit = (v: any) => validateExpression(v, vars, { optimize })
  check(value !== '$', 'Expected a field path after $', 16872)
  if (typeof value === 'string' && value.startsWith('$$')) {
    const name = value.slice(2).split('.')[0]
    check(
      /^[a-zA-Z\u0080-\uffff][a-zA-Z0-9_\u0080-\uffff]*$/.test(name),
      'Invalid variable name',
      9,
    )
    if (name === 'ROOT' || (name === 'CURRENT' && !Object.hasOwn(vars, name))) requireInput(vars)
    if (name === 'SEARCH_META')
      check(Object.hasOwn(vars, name), 'Search metadata requires a preceding search stage', 6347902)
    check(
      ['ROOT', 'CURRENT', 'REMOVE'].includes(name) ||
        systemNames.has(name) ||
        Object.hasOwn(vars, name),
      'Undefined variable ' + name,
      17276,
    )
    aggregationPath(value.slice(2), vars)
    return
  }
  if (typeof value === 'string' && value.startsWith('$')) {
    aggregationPath(value.slice(1), vars, 1)
    if (!Object.hasOwn(vars, 'CURRENT')) requireInput(vars)
  }
  if (Array.isArray(value)) return value.forEach(visit)
  if (!object(value)) return
  const op = Object.keys(value)[0]
  if (!op?.startsWith('$')) {
    for (const [name, child] of Object.entries(value)) {
      aggregationField(name)
      visit(child)
    }
    return
  }
  if (projection) check(Object.keys(value).length === 1, 'Invalid projection field', 16410)
  check(Object.keys(value).length === 1, 'Expected one expression operator', 15983)
  if (op === '$literal' || op === '$const') return
  const arg = value[op]
  if (op === '$meta') {
    if (documentMetadata(arg)) requireInput(vars)
    readMetadata(vars, arg)
    return
  }
  const count = Array.isArray(arg) ? arg.length : 1
  if (isMathExpression(op)) mathArguments(op, arg)
  else if (isArrayExpression(op)) arrayArguments(op, arg)
  else if (regexExpressions.has(op)) regexArguments(op, arg, (v) => expression(v, {}, vars))
  else if (isStringExpression(op)) stringArguments(op, arg)
  else if (unary.has(op) || binary.has(op))
    check(count === (unary.has(op) ? 1 : 2), 'Invalid argument count for ' + op, 16020)
  else if (fields.has(op)) {
    if (object(arg) && typeof arg.field === 'string') visit(arg.field)
    const spec = fieldArguments(op, arg)
    if (op === '$getField' && spec !== arg) visit(spec.input)
  } else if (!variadic.has(op) && !series.has(op) && !isDateExpression(op) && !isConversion(op)) {
    switch (op) {
      case '$cond': {
        if (object(arg)) {
          const names = ['if', 'then', 'else']
          for (const k of Object.keys(arg)) check(names.includes(k), 'Unknown $cond option', 17083)
          for (const [i, k] of names.entries())
            check(Object.hasOwn(arg, k), 'Missing $cond ' + k, 17080 + i)
        } else check(count === 3, 'Expected three $cond arguments', 16020)
        break
      }
      case '$switch':
        return validateSwitch(arg, vars, optimize)
      case '$ifNull':
        check(count >= 2, 'Expected at least two arguments for $ifNull', 1257300)
        break
      case '$toHashedIndexKey':
      case '$rand':
      case '$sortArray':
      case '$median':
      case '$percentile':
        break
      default:
        fail(projection ? 31325 : 168, 'Unknown expression ' + op)
    }
  }
  switch (op) {
    case '$rand':
      check(object(arg) || Array.isArray(arg), 'Expected an object for $rand', 10065)
      check(!Object.keys(arg).length, '$rand takes no arguments', 3040501)
      return
    case '$sortArray':
      return visit(arg?.input)
    case '$let':
      Object.values(arg.vars).forEach(visit)
      return validateExpression(arg.in, { ...vars, ...arg.vars }, { optimize })
    case '$map':
    case '$filter':
      visit(arg.input)
      visit(arg.limit)
      return validateExpression(
        op === '$map' ? arg.in : arg.cond,
        {
          ...vars,
          [arg.as ?? 'this']: true,
        },
        { optimize },
      )
    case '$reduce':
      visit(arg.input)
      visit(arg.initialValue)
      return validateExpression(arg.in, { ...vars, this: true, value: true }, { optimize })
    default:
      visit(arg)
      if (optimize && op === '$range' && Array.isArray(arg) && constantOperand(arg))
        rangePlan(
          arg.map((item) => expression(item, {}, vars)),
          vars,
        )
      // Aggregations evaluate constant operands during planning. Pipeline writes
      // evaluate them on demand after selecting a matching document.
      if (
        optimize &&
        (op === '$mergeObjects' || nullable.has(op) || isMathExpression(op)) &&
        constantOperand(arg)
      )
        expression(value, {}, vars)
  }
}

export function constantOperand(value: any): boolean {
  if (typeof value === 'string') return !value.startsWith('$')
  if (Array.isArray(value)) return value.every(constantOperand)
  if (!object(value) || Object.hasOwn(value, '$literal') || Object.hasOwn(value, '$const'))
    return true
  return (
    !Object.hasOwn(value, '$rand') &&
    !Object.hasOwn(value, '$meta') &&
    Object.values(value).every(constantOperand)
  )
}

export const truth = (x: any) => x != null && x !== false && (!numeric(x) || !equal(x, 0))
export function expression(input: any, doc: Doc, vars: Doc = {}): any {
  const ev = (arg: any): any => expression(arg, doc, vars)
  check(input !== '$', 'Expected a field path after $', 16872)
  if (typeof input === 'string' && input.startsWith('$$')) {
    const [name, ...parts] = input.slice(2).split('.')
    if (systemNames.has(name))
      check(Object.hasOwn(vars, name), 'Unavailable system variable ' + name, 51144)
    const value =
      name === 'ROOT' || (name === 'CURRENT' && !Object.hasOwn(vars, name))
        ? doc
        : name === 'REMOVE'
          ? undefined
          : own(vars, name)
    check(
      name === 'REMOVE' || value !== undefined || Object.hasOwn(vars, name),
      'Undefined variable ' + name,
      17276,
    )
    return parts.length ? field(value, parts.join('.')) : value
  }
  if (typeof input === 'string' && input.startsWith('$'))
    return field(Object.hasOwn(vars, 'CURRENT') ? vars.CURRENT : doc, input.slice(1))
  if (Array.isArray(input)) return input.map((v) => ev(v) ?? null)
  if (!object(input)) return input
  const op = Object.keys(input)[0]
  if (!op?.startsWith('$'))
    return Object.fromEntries(
      Object.entries(input)
        .map(([k, v]) => [k, ev(v)])
        .filter(([, v]) => v !== undefined),
    )
  check(Object.keys(input).length === 1, 'Expected a single expression operator')
  const arg = input[op]
  if (op === '$meta') return readMetadata(vars, arg)(doc)
  if (op === '$toHashedIndexKey') return hashedIndexKey(ev(arg))
  if (isMathExpression(op)) return mathExpression(op, arg, ev)
  if (regexExpressions.has(op)) return regexExpression(op, arg, ev)
  if (isStringExpression(op)) return stringExpression(op, arg, ev)
  if (isArrayExpression(op)) return arrayExpression(op, arg, doc, vars)
  if (fields.has(op)) return fieldExpression(op, arg, ev)
  if (isConversion(op)) return conversion(op, arg, ev)
  if (isDateExpression(op)) return dateExpression(op, arg, ev)
  const list = Array.isArray(arg) ? arg : [arg]
  if (unary.has(op)) check(list.length === 1, 'Expected one operand for ' + op, 16020)
  switch (op) {
    case '$bitNot':
    case '$bitAnd':
    case '$bitOr':
    case '$bitXor':
      return bitExpression(op, list, ev)
    case '$sortArray':
      return sortArray(arg, ev, vars)
    case '$median':
    case '$percentile': {
      const p = probabilities(op, arg, vars)
      const value = ev(arg.input)
      return discrete(op, Array.isArray(value) ? value : [value], p)
    }
    case '$rand':
      return Math.random()
    case '$literal':
    case '$const':
      return arg
    case '$cond':
      return Array.isArray(arg)
        ? ev(truth(ev(arg[0])) ? arg[1] : arg[2])
        : ev(truth(ev(arg.if)) ? arg.then : arg.else)
    case '$ifNull':
      for (const a of list.slice(0, -1)) {
        const x = ev(a)
        if (x != null) return x
      }
      return ev(list.at(-1))
    case '$switch':
      for (const branch of arg.branches) if (truth(ev(branch.case))) return ev(branch.then)
      check(Object.hasOwn(arg, 'default'), 'Missing default for $switch', 40066)
      return ev(arg.default)
    case '$and':
      return list.every((x) => truth(ev(x)))
    case '$or':
      return list.some((x) => truth(ev(x)))
  }
  if (series.has(op)) {
    const source = validateSeries(op, arg)
    const size = seriesSize(ev(arg.n))
    const items = ev(source)
    check(Array.isArray(items), 'Input must be an array', 5788200)
    return accumulate(op, items, vars, size)
  }
  const args = list.map(ev)
  const [a, b] = args
  switch (op) {
    case '$eq':
      return compareOperands(a, b, vars) === 0
    case '$ne':
      return compareOperands(a, b, vars) !== 0
    case '$gt':
      return compareOperands(a, b, vars) > 0
    case '$lt':
      return compareOperands(a, b, vars) < 0
    case '$gte':
      return compareOperands(a, b, vars) >= 0
    case '$lte':
      return compareOperands(a, b, vars) <= 0
    case '$cmp':
      return Math.sign(compareOperands(a, b, vars))
    case '$not':
      return !truth(a)
    case '$binarySize':
      if (a == null) return null
      if (typeof a === 'string') return byteLength(a)
      if (a instanceof Uint8Array) return a.byteLength
      check(a instanceof Binary, 'Expected a string or binary data', 51276)
      return a.length() + (a.sub_type === 2 ? 4 : 0)
    case '$bsonSize':
      if (a == null) return null
      check(object(a), 'Expected a document for $bsonSize', 31393)
      return calculateObjectSize(a)
    case '$isNumber':
      return numeric(a)
    case '$type':
      return type(a)
    case '$mergeObjects':
    case '$stdDevPop':
    case '$stdDevSamp':
    case '$sum':
    case '$avg':
    case '$max':
    case '$min':
      return accumulate(op, Array.isArray(a) && args.length === 1 ? a : args, vars)
  }
  if (args.some((x) => x == null) && nullable.has(op)) return null
  switch (op) {
    case '$add':
      return args.reduce((x, y) => {
        if (x instanceof Date) {
          check(!(y instanceof Date), 'Only one date allowed in $add', 16612)
          return shiftMillis(x, y)
        }
        if (y instanceof Date) return shiftMillis(y, x)
        return arithmetic('$add', x, y)
      }, 0)
    case '$subtract':
      if (a instanceof Date)
        return b instanceof Date ? new Long(dateMillis(a) - dateMillis(b)) : shiftMillis(a, b, true)
      return arithmetic(op, a, b)
    case '$multiply':
      return args.reduce((x, y) => arithmetic('$multiply', x, y), 1)
    case '$divide':
    case '$mod':
      return arithmetic(op, a, b)
    default:
      fail(168, 'Unknown expression ' + op)
  }
}
const nullable = new Set('$add $subtract $multiply $divide $mod'.split(' '))
function accumulate(op: string, items: any[], vars: Doc, n = 1) {
  const state = reducer(op, vars, n, undefined, [], 40400)
  for (const item of items) state.add(item)
  return state.result()
}
export function constant(value: any, vars: Doc) {
  function validate(x: any) {
    if (typeof x === 'string' && x.startsWith('$')) {
      check(
        x.startsWith('$$') && Object.hasOwn(vars, x.slice(2).split('.')[0]),
        'Expected a constant expression',
        9,
      )
    } else if (Array.isArray(x)) x.forEach(validate)
    else if (object(x) && !Object.hasOwn(x, '$literal') && !Object.hasOwn(x, '$const')) {
      check(!Object.hasOwn(x, '$rand'), 'Expected a constant expression', 9)
      Object.values(x).forEach(validate)
    }
  }
  validate(value)
  return expression(value, {}, vars)
}

export function probabilities(op: string, arg: Doc, vars: Doc) {
  const median = op === '$median'
  check(object(arg), 'Expected percentile specification', median ? 7436100 : 7429703)
  check(
    Object.keys(arg).every((k) => k === 'input' || k === 'method' || (!median && k === 'p')),
    'Unknown percentile option',
    40415,
  )
  check(
    Object.hasOwn(arg, 'method') &&
      Object.hasOwn(arg, 'input') &&
      (median || Object.hasOwn(arg, 'p')),
    'Missing percentile option',
    40414,
  )
  check(arg.method === 'approximate', 'Expected approximate method')
  const p = median ? [0.5] : constant(arg.p, vars)
  check(Array.isArray(p) && p.length, 'Expected nonempty probability array', 7750301)
  return p.map((v) => {
    check(numeric(v), 'Expected numeric probability', 7750302)
    check(Number(v) >= 0 && Number(v) <= 1, 'Invalid probability', 7750303)
    return Number(v)
  })
}
