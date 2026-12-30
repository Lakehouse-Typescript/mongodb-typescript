import { expression, type Node } from '../match-tree.js'
import { MaxKey, MinKey } from '../../bson/bson.js'
import { implies, queryTerms } from '../../indexes/bounds.js'
import { dependencies } from './covered.js'
import type { Table } from '../../indexes/indexes.js'
import { collationKey, expandedCollation, type Collation } from '../options.js'
import { planHashes } from './plan-hash.js'
import { object, type Doc, type Sort } from '../../values.js'

export interface PlanCacheShape {
  query: Doc
  sort?: Sort
  projection?: Doc
  collation?: Collation
}
const escapeField = (path: string) => path.replace(/[\[\],|\-\/?:\\]/g, '\\$&')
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
