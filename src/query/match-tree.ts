import { cmp } from './options.js'
import { TreeMap } from '../storage/tree.js'
import { BSONRegExp } from '../bson/bson.js'
import { allClauses, valueElement } from './query.js'
import { expressionComparison } from '../expressions/expression-bounds.js'
import { isRegex, patternParts } from './patterns.js'
import { object, type Doc } from '../values.js'

const operators = new Map(
  Object.entries({
    $and: 'an',
    $or: 'or',
    $elemMatch: 'eo',
    $elemValue: 'ev',
    $size: 'sz',
    $eq: 'eq',
    $lte: 'le',
    $lt: 'lt',
    $gt: 'gt',
    $gte: 'ge',
    $regex: 're',
    $mod: 'mo',
    $exists: 'ex',
    $in: 'in',
    $bitsAllSet: 'ls',
    $bitsAllClear: 'lc',
    $bitsAnySet: 'ys',
    $bitsAnyClear: 'yc',
    $not: 'nt',
    $nor: 'nr',
    $type: 'ty',
    $geoWithin: 'go',
    $where: 'wh',
    $expr: 'xp',
    $alwaysFalse: 'af',
    $alwaysTrue: 'at',
    $near: 'gn',
    $text: 'te',
  }),
)
const order = [...operators.values(), 'eeq', 'egt', 'ege', 'elt', 'ele']
export interface Node {
  elemMatch?: Doc
  options?: string
  op: string
  path: string
  value?: any
  children?: Node[]
  flags?: string
}
// Equal operators and paths are ordered by their subexpressions. Literal
// values do not break ties, so repeated comparisons keep their input order.
function compareNodes(a: Node, b: Node): number {
  const orderByType = order.indexOf(a.op) - order.indexOf(b.op)
  if (orderByType) return orderByType
  if (a.path !== b.path) return a.path < b.path ? -1 : 1
  const left = a.children ?? [],
    right = b.children ?? []
  for (let i = 0; i < Math.min(left.length, right.length); ++i) {
    const cmp = compareNodes(left[i], right[i])
    if (cmp) return cmp
  }
  return left.length - right.length
}
function join(op: string, children: Node[], path = ''): Node {
  if (op === 'an' || op === 'or') {
    // Flattened branches follow direct children. The order is observable
    // when multiple comparisons have the same operator and path.
    const nested: Node[] = []
    children = children
      .filter((child) => {
        if (child.op !== op || !child.children) return true
        for (const term of child.children) nested.push(term)
        return false
      })
      .concat(nested)
    if (children.length === 1) return children[0]
    if (
      op === 'or' &&
      children.length &&
      children.every(
        (c) =>
          c.path === children[0].path && (c.op === 're' || (c.op === 'eq' && !isRegex(c.value))),
      )
    )
      return predicate(
        children[0].path,
        '$in',
        children.map((c) => {
          if (c.op !== 're') return c.value
          const { pattern, options } = patternParts(c.value)
          return new BSONRegExp(pattern, c.options ?? options)
        }),
      )
  }
  return { op, path, children: children.sort(compareNodes) }
}
function predicate(path: string, op: string, value: any, options?: string): Node {
  if (op === '$ne' || op === '$nin' || (op === '$exists' && !value))
    return join('nt', [
      predicate(
        path,
        op === '$ne' ? '$eq' : op === '$nin' ? '$in' : '$exists',
        op === '$exists' ? true : value,
      ),
    ])
  if (op === '$not') return join('nt', [condition(path, value)])
  if (op === '$elemMatch' && object(value)) {
    const leaf = valueElement(value)
    const inner = leaf ? condition('', value) : expression(value)
    return {
      ...join(leaf ? 'ev' : 'eo', leaf && inner.op === 'an' ? inner.children! : [inner], path),
      elemMatch: value,
    }
  }
  if ((op === '$all' || op === '$in') && Array.isArray(value) && !value.length)
    return { op: 'af', path: '' }
  if (op === '$all' && Array.isArray(value))
    return join(
      'an',
      allClauses(value).map((v) => condition(path, v)),
    )
  if (op === '$in' && Array.isArray(value) && value.length === 1)
    return predicate(path, isRegex(value[0]) ? '$regex' : '$eq', value[0])
  const regex =
    op === '$regex' ? [value] : op === '$in' && Array.isArray(value) ? value.filter(isRegex) : []
  const flags = options ?? regex.map((v) => (isRegex(v) ? patternParts(v).options : '')).join('')
  const letters = [...new Set([...String(flags)].filter((v) => 'imsx'.includes(v)))].sort().join('')
  return {
    op: operators.get(op) ?? op,
    path,
    value,
    options,
    flags: (op === '$in' && regex.length ? '_re' : '') + (letters ? '/' + letters + '/' : ''),
  }
}
function condition(path: string, value: any): Node {
  if (!object(value) || !Object.keys(value)[0]?.startsWith('$'))
    return predicate(path, isRegex(value) ? '$regex' : '$eq', value)
  return join(
    'an',
    Object.entries(value)
      .filter(([op]) => op !== '$options')
      .map(([op, arg]) => predicate(path, op, arg, value.$options)),
  )
}
function rewrittenExpression(v: unknown, vars: Doc): Node | undefined {
  if (!object(v)) return
  const [op, args] = Object.entries(v)[0] ?? []
  if ((op === '$and' || op === '$or') && Array.isArray(args)) {
    const children = args.map((arg) => rewrittenExpression(arg, vars)).filter((n): n is Node => !!n)
    if (!children.length || (op === '$or' && children.length !== args.length)) return
    return join(operators.get(op)!, children)
  }
  const comparison = expressionComparison(op, args, vars)
  if (!comparison) return
  return {
    op: 'e' + operators.get(comparison.operator),
    path: comparison.path,
    value: comparison.value,
  }
}
export function expression(query: Doc, vars: Doc = {}): Node {
  const parts: Node[] = []
  for (const [field, v] of Object.entries(query)) {
    if (field === '$comment') continue
    if (['$and', '$or', '$nor'].includes(field) && Array.isArray(v))
      parts.push(
        join(
          operators.get(field)!,
          v.map((q) => expression(q, vars)),
        ),
      )
    else if (field === '$expr') {
      parts.push(predicate('', field, v))
      const rewrite = rewrittenExpression(v, vars)
      if (rewrite) parts.push(rewrite)
    } else if (field.startsWith('$')) parts.push(predicate('', field, v))
    else parts.push(condition(field, v))
  }
  return join('an', parts)
}
const names = new Map([...operators].map(([name, op]) => [op, name]))

// A required property becomes an existence predicate. Optional property
// checks remain behind a disjunction and contribute no position.
function requiredTerms(schema: unknown): Node[] {
  if (!object(schema)) return []
  const required = Array.isArray(schema.required) ? schema.required : []
  const clauses = Array.isArray(schema.allOf) ? [...schema.allOf] : []
  if (Array.isArray(schema.anyOf) && schema.anyOf.length === 1) clauses.push(...schema.anyOf)
  return [
    ...required
      .filter((name) => typeof name === 'string')
      .map((name) => predicate(name, '$exists', true)),
    ...clauses.flatMap(requiredTerms),
  ]
}

// Negations, disjunctions and internal expression bounds do not record
// element positions. Normalization can turn a disjunction into a single $in.
export function positionalTerms(query: Doc, vars: Doc) {
  const root = expression(query, vars)
  let terms = root.op === 'an' ? root.children! : [root]
  if (terms.some((term) => term.op === '$jsonSchema'))
    terms = terms
      .flatMap((term) => (term.op === '$jsonSchema' ? requiredTerms(term.value) : [term]))
      .sort(compareNodes)
  // Keep the first occurrence of a comparison. A later duplicate must
  // not override a position recorded by an intervening predicate.
  const seen = new TreeMap<Node, boolean>(
    (a, b) =>
      compareNodes(a, b) ||
      cmp(a.elemMatch ?? a.value, b.elemMatch ?? b.value, vars) ||
      cmp(a.options, b.options, vars),
  )
  return terms.flatMap((term, i) => {
    const { path, op, value, options, elemMatch } = term
    if (!path) return []
    if (
      (i && !compareNodes(terms[i - 1], term)) ||
      (terms[i + 1] && !compareNodes(term, terms[i + 1]))
    ) {
      if (seen.get(term)) return []
      seen.set(term, true)
    }
    if (elemMatch) return [{ path, operator: '$elemMatch', value: elemMatch, options }]
    const operator = names.get(op) ?? op
    if (!operator.startsWith('$')) return []
    return [{ path, operator, value, options }]
  })
}
