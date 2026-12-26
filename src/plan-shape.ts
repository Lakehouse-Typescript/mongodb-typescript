import { expressionComparison } from './expression-bounds.js'
import { MaxKey, MinKey } from './bson.js'
import { implies, queryTerms } from './bounds.js'
import { dependencies } from './covered.js'
import type { Table } from './indexes.js'
import { collationKey, expandedCollation, type Collation } from './options.js'
import { isRegex, patternParts } from './patterns.js'
import { planHashes } from './plan-hash.js'
import { object, type Doc, type Sort } from './values.js'

export interface PlanCacheShape {
  query: Doc
  sort?: Sort
  projection?: Doc
  collation?: Collation
}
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
const escapeField = (path: string) => path.replace(/[\[\],|\-\/?:\\]/g, '\\$&')
interface Node {
  op: string
  path: string
  value?: any
  children?: Node[]
  flags?: string
}
function sorted(nodes: Node[]) {
  return nodes.sort(
    (a, b) =>
      order.indexOf(a.op) - order.indexOf(b.op) || (a.path < b.path ? -1 : a.path > b.path ? 1 : 0),
  )
}
function join(op: string, children: Node[], path = ''): Node {
  if (op === 'an' || op === 'or') {
    children = children.flatMap((child) =>
      child.op === op && child.children ? child.children : [child],
    )
    if (children.length === 1) return children[0]
    if (
      op === 'or' &&
      children.length &&
      children.every((c) => c.op === 'eq' && c.path === children[0].path && !isRegex(c.value))
    )
      return predicate(
        children[0].path,
        '$in',
        children.map((c) => c.value),
      )
  }
  return { op, path, children: sorted(children) }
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
    const leaf =
      Object.keys(value)[0]?.startsWith('$') &&
      !['$and', '$or', '$nor'].includes(Object.keys(value)[0])
    const inner = leaf ? condition('', value) : expression(value)
    return join(leaf ? 'ev' : 'eo', leaf && inner.op === 'an' ? inner.children! : [inner], path)
  }
  if ((op === '$all' || op === '$in') && Array.isArray(value) && !value.length)
    return { op: 'af', path: '' }
  if (op === '$all' && Array.isArray(value))
    return join(
      'an',
      value.map((v) => condition(path, v)),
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
function expression(query: Doc, vars: Doc = {}): Node {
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
function encode(node: Node): string {
  const { op, path, value, children, flags } = node
  const child = children?.[0]
  const special =
    op === 'gt' && value instanceof MinKey
      ? 'min'
      : op === 'lt' && value instanceof MaxKey
        ? 'max'
        : op === 'nt' && child && ['eq', 'le', 'ge'].includes(child.op) && child.value === null
          ? 'not_eq_null'
          : ''
  return (
    op +
    escapeField(path) +
    (flags ?? '') +
    special +
    (children?.length ? '[' + children.map(encode).join(',') + ']' : '')
  )
}
function collationString(c?: Collation) {
  if (!c) return ''
  return (
    c.locale +
    Number(c.caseLevel) +
    ['upper', 'lower', 'off'].indexOf(c.caseFirst!) +
    c.strength +
    Number(c.numericOrdering) +
    Number(c.alternate === 'shifted') +
    Number(c.maxVariable === 'space') +
    Number(c.normalization) +
    Number(c.backwards)
  )
}
export function shapeOf(input: PlanCacheShape, strict = false, vars: Doc = {}) {
  const { query, sort = {}, projection = {} } = input
  const collation = input.collation && expandedCollation(input.collation)
  const tree = expression(query, vars)
  const order = Object.entries(sort)
    .filter(([k]) => k !== '$natural')
    .map(([k, v]) => (object(v) ? 't' : Number(v) === 1 ? 'a' : 'd') + escapeField(k))
    .join(',')
  const projected = Array.from(dependencies(projection)?.fields ?? [])
    .sort()
    .map(escapeField)
    .join('-')
  const shape = [
    encode(tree),
    order,
    projected,
    collationString(collation) + (strict ? 't' : 'f') + 'c',
  ].join('|')
  return { shape, tree, spec: { query, sort, projection, ...(collation && { collation }) } }
}
export function indexability(table: Table, shape: ReturnType<typeof shapeOf>, vars: Doc) {
  const { tree, spec } = shape
  const signature = collationKey(vars)
  // Hidden indexes contribute to the cache key even while excluded from trials.
  const indexes = [...table.indexes.values()].sort((a, b) => (a.spec.name < b.spec.name ? -1 : 1))
  let global = ''
  for (const { spec: index } of indexes)
    if (index.partialFilterExpression)
      global += Number(implies(queryTerms(spec.query), index.partialFilterExpression, vars))
  let suffix = global ? '(' + global + ')' : ''
  function visit(node: Node, base: string) {
    const path = [base, node.path].filter(Boolean).join('.')
    if (node.op === 'nt') {
      const child = node.children?.[0]
      const array =
        child?.op === 'in' ? child.value.some(Array.isArray) : Array.isArray(child?.value)
      suffix += array ? '<0>' : '<1>'
    } else if (path && !['an', 'or', 'nr'].includes(node.op)) {
      let bits = ''
      for (const index of indexes) {
        if (!index.pattern.paths.includes(path) && !index.wildcard) continue
        const values = node.op === 'in' && Array.isArray(node.value) ? node.value : [node.value]
        const sparse = index.spec.sparse || index.wildcard
        const compatible = values.every((v: any) => {
          if (sparse && v === null && ['eq', 'in', 'le', 'ge'].includes(node.op)) return false
          if (
            index.wildcard &&
            ((Array.isArray(v) && v.length) || (object(v) && Object.keys(v).length))
          )
            return false
          return (
            signature === index.collation ||
            !['eq', 'gt', 'lt', 'le', 'ge', 'in'].includes(node.op) ||
            !(typeof v === 'string' || object(v) || Array.isArray(v))
          )
        })
        bits += Number(compatible)
      }
      if (bits) suffix += '<' + bits + '>'
    }
    for (const child of node.children ?? []) visit(child, path)
  }
  visit(tree, '')
  return { suffix, hashes: (settings?: bigint) => planHashes(shape.shape, suffix, settings) }
}
