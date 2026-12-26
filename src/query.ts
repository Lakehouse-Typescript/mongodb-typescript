import { storageDepth } from './bson-depth.js'
import { TreeMap } from './tree.js'
import { region, stored } from './geometry.js'
import { bitPredicate } from './bitwise.js'
import { moduloPredicate, nonnegativeIndex, typePredicate } from './numeric-predicates.js'
import { schema } from './schema.js'
import { cmp } from './options.js'
import { isRegex, regexPredicate } from './patterns.js'
export { isRegex } from './patterns.js'
import { validateExpression, expression, truth } from './expressions.js'
import { check, fail, family, numeric, object, pathParts, values, type Doc } from './values.js'

type Predicate = (v: any[], fixed?: Set<any[]>) => boolean
function literal(arg: any, vars: Doc): (v: any) => boolean {
  if (isRegex(arg)) return regexPredicate(arg)
  return (v) => cmp(v, arg, vars) === 0 || (v === undefined && arg === null)
}
function some(fn: (v: any) => boolean): Predicate {
  return (xs, fixed) => xs.some((v) => fn(v) || (Array.isArray(v) && !fixed?.has(v) && v.some(fn)))
}
export function element(arg: any, vars: Doc = {}): (v: any) => boolean {
  check(object(arg), 'Expected object in $elemMatch')
  if (
    Object.keys(arg).some((k) => k.startsWith('$') && !['$and', '$or', '$nor', '$expr'].includes(k))
  ) {
    const test = condition(arg, vars)
    return (x) => test([x], Array.isArray(x) ? new Set([x]) : undefined)
  }
  const match = compile(arg, vars)
  return (x) => object(x) && match(x)
}
export function condition(query: any, vars: Doc = {}): Predicate {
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
        const test = condition(arg, vars)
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
        const test = element(arg, vars)
        return (xs) => xs.some((v) => Array.isArray(v) && v.some(test))
      }
      case '$all': {
        check(Array.isArray(arg), 'Invalid $all')
        const clauses = arg.map((x) => condition(x, vars))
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
): (doc: Doc) => boolean {
  check(object(filter), 'Filter must be a document')
  const clauses = Object.entries(filter).map(([path, arg]): ((d: Doc) => boolean) => {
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
        const group = arg.map((x) => compile(x, vars, text, optimize))
        return (d) =>
          path === '$and'
            ? group.every((fn) => fn(d))
            : group.some((fn) => fn(d)) === (path === '$or')
      }
      default: {
        check(!path.startsWith('$'), 'Unknown top level operator ' + path)
        check(pathParts(path).length <= storageDepth(vars), 'FieldPath is too long', 5729100)
        const fn = condition(arg, vars)
        if (!/\.\d+(?:\.|$)/.test(path)) return (d) => fn(values(d, path))
        return (d) => {
          const fixed = new Set<any[]>()
          return fn(values(d, path, fixed), fixed)
        }
      }
    }
  })
  return (doc) => clauses.every((fn) => fn(doc))
}
