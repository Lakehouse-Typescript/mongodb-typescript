import { MaxKey, MinKey } from '../bson/bson.js'
import { commandLet, constant, validateExpression } from './expressions.js'
import { cmp } from '../query/options.js'
import { isRegex } from '../query/patterns.js'
import { MongoError, object, own, type Doc } from '../values.js'

interface Edge {
  value: any
  inclusive: boolean
}
interface Interval {
  lower: Edge
  upper: Edge
  unbracketed: true
}
export type ExpressionBounds = Map<string, Interval[]>
const first = { value: new MinKey(), inclusive: true }
const last = { value: new MaxKey(), inclusive: true }
const reversed = { $gt: '$lt', $gte: '$lte', $lt: '$gt', $lte: '$gte', $eq: '$eq' }

function field(arg: unknown) {
  if (typeof arg !== 'string' || !arg.startsWith('$')) return
  if (arg.startsWith('$$ROOT.')) return arg.slice(7)
  if (arg.startsWith('$$CURRENT.')) return arg.slice(10)
  if (!arg.startsWith('$$')) return arg.slice(1)
}

// Canonical query shapes and physical bounds use the same reversal rules.
export function expressionComparison(op: string, args: unknown, vars: Doc) {
  if (
    !Object.hasOwn(reversed, op) ||
    !Array.isArray(args) ||
    args.length !== 2 ||
    Object.hasOwn(vars, 'CURRENT')
  )
    return
  const left = field(args[0]),
    right = field(args[1])
  if (!!left === !!right) return
  const operator = left ? op : own(reversed, op)
  let value: any
  try {
    const operand = args[left ? 1 : 0]
    if (object(operand)) validateExpression(operand, { ...vars, [commandLet]: true })
    value = constant(operand, vars)
  } catch (error) {
    // Let the matcher evaluate row-dependent operands and short-circuit errors.
    if (!(error instanceof MongoError)) throw error
    return
  }
  if (value === undefined || Array.isArray(value) || isRegex(value)) return

  return { path: (left ?? right)!, operator: operator as string, value }
}

// The expression matcher compares across BSON types. Each interval is a
// necessary condition only. The original expression runs after the fetch.
export function expressionBounds(filter: Doc, vars: Doc): ExpressionBounds | undefined {
  if (
    (!Object.hasOwn(filter, '$expr') && !Object.hasOwn(filter, '$and')) ||
    Object.hasOwn(vars, 'CURRENT')
  )
    return
  const compare = (a: Edge, b: Edge) => cmp(a.value, b.value, vars)
  const lowerOrder = (a: Edge, b: Edge) =>
    compare(a, b) || Number(b.inclusive) - Number(a.inclusive)
  const upperOrder = (a: Edge, b: Edge) =>
    compare(a, b) || Number(a.inclusive) - Number(b.inclusive)
  function interval(lower: Edge, upper: Edge): Interval[] {
    const order = compare(lower, upper)
    return order < 0 || (!order && lower.inclusive && upper.inclusive)
      ? [{ lower, upper, unbracketed: true }]
      : []
  }

  function intersect(left: Interval[], right: Interval[]) {
    const out: Interval[] = []
    let i = 0,
      j = 0
    while (i < left.length && j < right.length) {
      const a = left[i],
        b = right[j]
      const end = upperOrder(a.upper, b.upper)
      out.push(
        ...interval(
          lowerOrder(a.lower, b.lower) >= 0 ? a.lower : b.lower,
          end <= 0 ? a.upper : b.upper,
        ),
      )
      if (end <= 0) i++
      if (end >= 0) j++
    }
    return out
  }

  function union(ranges: Interval[]) {
    const out: Interval[] = []
    for (const range of ranges.sort((a, b) => lowerOrder(a.lower, b.lower))) {
      const prev = out.at(-1)
      if (prev) {
        const gap = compare(prev.upper, range.lower)
        if (gap > 0 || (gap === 0 && (prev.upper.inclusive || range.lower.inclusive))) {
          if (upperOrder(prev.upper, range.upper) < 0) prev.upper = range.upper
          continue
        }
      }
      out.push({ ...range })
    }
    return out
  }

  function and(target: ExpressionBounds, extra: ExpressionBounds) {
    for (const [name, ranges] of extra) {
      const prior = target.get(name)
      target.set(name, prior ? intersect(prior, ranges) : ranges)
    }
  }

  function visit(expr: unknown): ExpressionBounds {
    const out: ExpressionBounds = new Map()
    if (!object(expr)) return out
    const [op, args] = Object.entries(expr)[0] ?? []
    if (!Array.isArray(args)) return out
    if (op === '$and') {
      for (const sub of args) and(out, visit(sub))
    } else if (op === '$or' && args.length) {
      // A disjunction can narrow a field only if every branch restricts it.
      const branches = args.map(visit)
      for (const name of branches[0].keys()) {
        if (branches.every((b) => b.has(name)))
          out.set(name, union(branches.flatMap((b) => b.get(name)!)))
      }
    } else if (Object.hasOwn(reversed, op) && args.length === 2) {
      const comparison = expressionComparison(op, args, vars)
      if (!comparison) return out
      const { operator, value, path } = comparison
      const edge = { value, inclusive: operator === '$eq' || operator.endsWith('e') }
      const lower = operator.startsWith('$l') ? first : edge
      // Missing values sort below null in expressions, but share its index key.
      const upper = operator.startsWith('$g')
        ? last
        : operator === '$lt' && value === null
          ? { value, inclusive: true }
          : edge
      out.set(path, interval(lower, upper))
    }
    return out
  }
  function query(doc: Doc): ExpressionBounds {
    const result = visit(own(doc, '$expr'))
    if (Array.isArray(own(doc, '$and'))) for (const sub of doc.$and) and(result, query(sub))
    return result
  }
  const result = query(filter)
  return result.size ? result : undefined
}
