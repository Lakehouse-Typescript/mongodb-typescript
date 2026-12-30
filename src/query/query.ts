import { storageDepth } from '../bson/bson-depth.js'
import { TreeMap } from '../storage/tree.js'
import { region, stored } from '../indexes/geometry.js'
import { bitPredicate } from '../expressions/bitwise.js'
import {
  moduloPredicate,
  nonnegativeIndex,
  typePredicate,
} from '../expressions/numeric-predicates.js'
import { schema } from '../catalog/schema.js'
import { cmp } from './options.js'
import { isRegex, regexPredicate } from './patterns.js'
export { isRegex } from './patterns.js'
import { validateExpression, expression, truth } from '../expressions/expressions.js'
import { check, fail, family, numeric, object, pathParts, values, type Doc } from '../values.js'

type Predicate = (v: any[], fixed?: Set<any[]>) => boolean
function literal(arg: any, vars: Doc): (v: any) => boolean {
  if (isRegex(arg)) return regexPredicate(arg)
  return (v) => cmp(v, arg, vars) === 0 || (v === undefined && arg === null)
}
function some(fn: (v: any) => boolean): Predicate {
  return (xs, fixed) => xs.some((v) => fn(v) || (Array.isArray(v) && !fixed?.has(v) && v.some(fn)))
}
// $all accepts literal values and regular expressions, or a list of
// $elemMatch documents. MongoDB checks the first field of each document.
const pathOperators = new Set([
  '$eq',
  '$ne',
  '$gt',
  '$gte',
  '$lt',
  '$lte',
  '$in',
  '$nin',
  '$all',
  '$size',
  '$exists',
  '$type',
  '$mod',
  '$regex',
  '$options',
  '$elemMatch',
  '$near',
  '$nearSphere',
  '$geoNear',
  '$geoWithin',
  '$within',
  '$geoIntersects',
  '$bitsAllSet',
  '$bitsAnySet',
  '$bitsAllClear',
  '$bitsAnyClear',
  '$_internalExprEq',
  '$_internalExprGt',
  '$_internalExprGte',
  '$_internalExprLt',
  '$_internalExprLte',
])
export function allClauses(arg: any): any[] {
  check(Array.isArray(arg), '$all needs an array', 2)
  const elements = object(arg[0]) && Object.keys(arg[0])[0] === '$elemMatch'
  return arg.map((v) => {
    const first = object(v) ? Object.keys(v)[0] : undefined
    if (elements) {
      check(first === '$elemMatch', '$all/$elemMatch has to be consistent', 2)
      return { $elemMatch: v.$elemMatch }
    }
    check(!first || !pathOperators.has(first), 'no $ expressions in $all', 2)
    return isRegex(v) ? v : { $eq: v }
  })
}

export function valueElement(arg: Doc) {
  const first = Object.keys(arg)[0]
  return (
    first?.startsWith('$') &&
    ![
      '$and',
      '$or',
      '$nor',
      '$expr',
      '$where',
      '$text',
      '$jsonSchema',
      '$comment',
      '$sampleRate',
    ].includes(first)
  )
}
// A literal $pull value compares with the whole element. A path operator
// applies standard query traversal, while a document query only sees objects.
export function pullPredicate(arg: any, vars: Doc) {
  if (isRegex(arg) || (object(arg) && pathOperators.has(Object.keys(arg)[0]))) {
    const match = condition(arg, vars, true)
    return (value: any) => match([value])
  }
  if (object(arg)) {
    const match = compile(arg, vars, undefined, false, 'pull')
    return (value: any) => object(value) && match(value)
  }
  return (value: any) => cmp(value, arg, vars) === 0
}

export function element(arg: any, vars: Doc = {}, restricted = false): (v: any) => boolean {
  check(object(arg), '$elemMatch needs an Object', 2)
  if (valueElement(arg)) {
    const test = condition(arg, vars, restricted)
    return (x) => test([x], Array.isArray(x) ? new Set([x]) : undefined)
  }
  const match = compile(arg, vars, undefined, false, restricted ? 'restrictedElement' : 'element')
  // In object form an embedded BSON array exposes its numbered fields.
  return (x) => (Array.isArray(x) ? match({ ...x }) : object(x) && match(x))
}
export function condition(query: any, vars: Doc = {}, restricted = false): Predicate {
  if (!object(query) || !Object.keys(query).some((k) => k.startsWith('$')))
    return some(literal(query, vars))
  const tests = Object.entries(query).map(([op, arg]): Predicate => {
    switch (op) {
      case '$geoWithin':
      case '$within':
      case '$geoIntersects': {
        const area = region(op, arg)
        return (xs) => xs.some((v) => stored(v, area.spherical).some(area.matches))
      }
      case '$near':
      case '$nearSphere':
      case '$geoNear':
        fail(5626500, 'Near predicates require a find query or $geoNear stage')
      case '$eq':
        return some((v) => cmp(v, arg, vars) === 0 || (v === undefined && arg === null))
      case '$ne': {
        const eq = some(literal(arg, vars))
        return (xs, fixed) => !eq(xs, fixed)
      }
      case '$gt':
      case '$gte':
      case '$lt':
      case '$lte':
        return some((v) => {
          if (v === undefined && arg === null) v = null
          if (family(v) !== family(arg) && !['minKey', 'maxKey'].includes(family(arg))) return false
          const c = cmp(v, arg, vars)
          return op === '$gt' ? c > 0 : op === '$gte' ? c >= 0 : op === '$lt' ? c < 0 : c <= 0
        })
      case '$in':
      case '$nin': {
        check(Array.isArray(arg), op + ' requires an array')
        // Large graph frontiers and membership lists should take logarithmic
        // work per candidate, including mixed BSON numbers and collated keys.
        if (arg.length > 16) {
          const keys = new TreeMap<any, boolean>((a, b) => cmp(a, b, vars))
          const patterns = arg.filter(isRegex).map((x) => literal(x, vars))
          for (const x of arg) if (!isRegex(x)) keys.set(x, true)
          const test = some(
            (v) =>
              !!keys.get(v) ||
              (v === undefined && !!keys.get(null)) ||
              patterns.some((fn) => fn(v)),
          )
          return (xs, fixed) => test(xs, fixed) === (op === '$in')
        }
        const choices = arg.map((x) => literal(x, vars))
        const test = some((x) => choices.some((fn) => fn(x)))
        return (xs, fixed) => test(xs, fixed) === (op === '$in')
      }
      case '$exists':
        return (xs) => xs.some((v) => v !== undefined) === !!arg
      case '$type':
        return some(typePredicate(arg))
      case '$regex':
        return some(regexPredicate(arg, query))
      case '$options':
        check('$regex' in query, '$options requires $regex')
        return () => true
      case '$not': {
        check(isRegex(arg) || (object(arg) && Object.keys(arg).length), 'Invalid $not')
        const test = condition(arg, vars, restricted)
        return (xs, fixed) => !test(xs, fixed)
      }
      case '$size': {
        const size = nonnegativeIndex(arg)
        return (xs) => xs.some((v) => Array.isArray(v) && v.length === size)
      }
      case '$mod':
        return some(moduloPredicate(arg))
      case '$bitsAllSet':
      case '$bitsAllClear':
      case '$bitsAnySet':
      case '$bitsAnyClear':
        return some(bitPredicate(op, arg))
      case '$elemMatch': {
        const test = element(arg, vars, restricted)
        return (xs) => xs.some((v) => Array.isArray(v) && v.some(test))
      }
      case '$all': {
        const clauses = allClauses(arg).map((x) => condition(x, vars, restricted))
        return (xs, fixed) => clauses.length > 0 && clauses.every((fn) => fn(xs, fixed))
      }
      default:
        fail(2, 'Unknown query operator ' + op)
    }
  })
  return (xs, fixed) => tests.every((fn) => fn(xs, fixed))
}
export function compile(
  filter: Doc = {},
  vars: Doc = {},
  text?: (doc: Doc) => boolean,
  optimize = false,
  context?: 'element' | 'arrayFilter' | 'pull' | 'restrictedElement',
): (doc: Doc) => boolean {
  check(object(filter), 'Filter must be a document')
  const restricted = context !== undefined && context !== 'element'
  const inElement = context === 'element' || context === 'restrictedElement'
  const clauses = Object.entries(filter).map(([path, arg]): ((d: Doc) => boolean) => {
    if (restricted && (path === '$jsonSchema' || (path === '$expr' && !inElement)))
      fail(224, path + ' is not allowed in this context')
    if (
      (context && ['$expr', '$where', '$text'].includes(path)) ||
      (inElement && path === '$sampleRate')
    )
      fail(2, path + ' can only be applied to the top-level document')
    switch (path) {
      case '$text':
        check(text, 'Text search must use a text index')
        return text
      case '$jsonSchema':
        return schema(arg)
      case '$sampleRate':
        check(
          numeric(arg) && Number(arg) >= 0 && Number(arg) <= 1,
          'Expected a sample rate between 0 and 1',
        )
        return () => Math.random() < Number(arg)
      case '$comment':
        return () => true
      case '$expr':
        validateExpression(arg, vars, { optimize })
        return (d) => truth(expression(arg, d, vars))
      case '$and':
      case '$or':
      case '$nor': {
        check(Array.isArray(arg) && arg.length > 0, path + ' requires a non-empty array')
        const group = arg.map((x) => compile(x, vars, text, optimize, context))
        return (d) =>
          path === '$and'
            ? group.every((fn) => fn(d))
            : group.some((fn) => fn(d)) === (path === '$or')
      }
      default: {
        check(!path.startsWith('$'), 'Unknown top level operator ' + path)
        const parts = context ? path.split('.') : pathParts(path)
        check(parts.length <= storageDepth(vars), 'FieldPath is too long', 5729100)
        const fn = condition(arg, vars, restricted)
        if (!/\.\d+(?:\.|$)/.test(path)) return (d) => fn(values(d, parts))
        return (d) => {
          const fixed = new Set<any[]>()
          return fn(values(d, parts, fixed), fixed)
        }
      }
    }
  })
  return (doc) => clauses.every((fn) => fn(doc))
}
