import { accumulatorBudget } from './aggregation-memory.js'
import { arithmetic, decimalResult, double } from '../expressions/arithmetic.js'
import { Decimal128, Long } from '../bson/bson.js'
import { integer } from '../expressions/convert-numeric.js'
import { binaryParts } from '../bson/double-decimal.js'
import { sortKeys } from '../indexes/keys.js'
import { cmp } from '../query/options.js'
import { Percentiles } from './window/percentiles.js'
import { TreeMap } from '../storage/tree.js'
import { check, fail, numeric, object, pathParts, put, type, type Doc } from '../values.js'

export const series = new Set(['$firstN', '$lastN', '$minN', '$maxN'])
export const leaders = new Set(['$top', '$bottom', '$topN', '$bottomN'])
export const percentiles = new Set(['$median', '$percentile'])
export const basic = new Set([
  '$sum',
  '$avg',
  '$count',
  '$min',
  '$max',
  '$stdDevPop',
  '$stdDevSamp',
  '$first',
  '$last',
  '$addToSet',
  '$push',
  '$mergeObjects',
])

export function validateSeries(op: string, arg: any) {
  const leader = leaders.has(op)
  check(
    object(arg),
    'Expected object for ' + op,
    leader ? 5788001 : op === '$firstN' || op === '$lastN' ? 5787801 : 5787900,
  )
  const allowed = leader ? ['output', 'sortBy'] : ['input']
  if (op.endsWith('N')) allowed.push('n')
  check(
    Object.keys(arg).every((k) => allowed.includes(k)),
    'Unknown argument for ' + op,
    leader ? 5788002 : 5787901,
  )
  if (op.endsWith('N')) check(Object.hasOwn(arg, 'n'), 'Missing n', leader ? 5788003 : 5787906)
  check(Object.hasOwn(arg, allowed[0]), 'Missing ' + allowed[0], leader ? 5788004 : 5787907)
  if (leader) check(Object.hasOwn(arg, 'sortBy'), 'Missing sortBy', 5788005)
  return arg[allowed[0]]
}
export function seriesSize(n: any, code?: number) {
  check(numeric(n), 'Expected numeric n', code ?? 5787902)
  const size = integer(n, code ?? 5787903)
  check(size > 0n, 'Expected positive n', code ?? 5787908)
  return Number(size)
}
export function leaderOrder(sort: Doc, vars: Doc) {
  check(object(sort) || Array.isArray(sort), 'Expected sortBy object', 10065)
  const order = Object.fromEntries(
    Object.entries(sort).map(([k, v]) => {
      pathParts(k)
      if (object(v) && v.$meta === 'textScore' && Object.keys(v).length === 1) return [k, v]
      check(!object(v), 'Expected a sort direction', 17312)
      check(numeric(v), 'Expected numeric sort direction', 15974)
      check(Math.abs(Number(v)) === 1, 'Expected ascending or descending sort', 15975)
      return [k, Number(v) as 1 | -1]
    }),
  )
  if (!Object.keys(order).length) return { key: () => [], order: () => 0 }
  return sortKeys(order, (a, b) => cmp(a, b, vars), vars)
}
export interface Reducer {
  add(value: any, row?: Doc, position?: number): void
  result(): any
}
function exactDecimal(n: number) {
  if (!Number.isFinite(n) || !n) return Decimal128.fromString(String(n))
  const { coefficient, exp } = binaryParts(n)
  let digits = n < 0 ? -coefficient : coefficient,
    scale = exp
  while (scale < 0 && digits % 10n === 0n) {
    digits /= 10n
    scale++
  }
  return decimalResult(digits, scale)
}
function total(average: boolean): Reducer {
  let count = 0,
    wide = false,
    floating = false,
    whole = 0n,
    high = 0,
    low = 0
  let decimal: Decimal128 | undefined
  // Retain the rounding residual separately from the running double sum.
  function addDouble(n: number) {
    const x = n + low,
      next = high + x
    const carry = low - (x - n)
    const y = next - x
    low = Number.isFinite(next) ? carry + (high - y + (x - (next - y))) : 0
    high = next
  }
  function addInteger(n: bigint) {
    const head = Number(n)
    addDouble(head)
    const tail = n - BigInt(head)
    if (tail) addDouble(Number(tail))
  }
  return {
    add(v) {
      if (!numeric(v)) return
      count++
      if (v instanceof Decimal128) {
        decimal = arithmetic('$add', decimal ?? 0, v) as Decimal128
      } else if (type(v) === 'double') {
        if (!floating) {
          floating = true
          addInteger(whole)
        }
        addDouble(Number(v))
      } else {
        wide ||= type(v) === 'long'
        const n = v instanceof Long ? v.toBigInt() : BigInt(v)
        if (floating) addInteger(n)
        else whole += n
      }
    },
    result() {
      if (!count) return average ? null : 0
      if (decimal) {
        let sum: any = decimal
        if (floating) {
          const nonDecimal = low
            ? arithmetic('$add', exactDecimal(high), exactDecimal(low))
            : exactDecimal(high)
          sum = arithmetic('$add', sum, nonDecimal)
        } else if (whole) sum = arithmetic('$add', sum, Decimal128.fromString(String(whole)))
        return average ? arithmetic('$divide', sum, count) : sum
      }
      const n = floating ? high : Number(whole)
      if (average) return double(n / count)
      if (floating || BigInt.asIntN(64, whole) !== whole) return double(n)
      return wide || BigInt.asIntN(32, whole) !== whole ? new Long(whole) : n
    },
  }
}
function deviation(sample: boolean): Reducer {
  let count = 0,
    mean = 0,
    m2 = 0
  return {
    add(v) {
      if (!numeric(v)) return
      const x = Number(v),
        difference = x - mean
      mean += difference / ++count
      m2 += difference * (x - mean)
    },
    result() {
      const divisor = count - Number(sample)
      return divisor > 0 ? double(Math.sqrt(m2 / divisor)) : null
    },
  }
}
function ranked(
  op: string,
  n: number,
  vars: Doc,
  sort: ReturnType<typeof leaderOrder> | undefined,
  budget: ReturnType<typeof accumulatorBudget>,
): Reducer {
  const bottom = op.startsWith('$bottom'),
    reverse = bottom || op === '$maxN'
  type Item = { key: any; value: any; i: number }
  const order = (a: Item, b: Item) =>
    (sort ? sort.order(a.key, b.key) : cmp(a.key, b.key, vars)) * (reverse ? -1 : 1)
  const tree = new TreeMap<Item, Item>((a, b) => order(a, b) || a.i - b.i)
  let i = 0
  return {
    add(value, row) {
      if (!sort && value == null) return
      const item = { key: sort ? sort.key(row!) : value, value: value ?? null, i: i++ }
      if (tree.size === n) {
        const worst = tree.at(n - 1)!
        if (order(item, worst) >= 0) return
        budget(worst.value, -1, sort ? worst.key : undefined)
        tree.delete(worst)
      }
      budget(item.value, 1, sort ? item.key : undefined)
      tree.set(item, item)
    },
    result() {
      if (!op.endsWith('N')) return tree.at(0)?.value ?? null
      const items = Array.from(tree, ([item]) => item)
      if (bottom) items.sort((a, b) => order(b, a) || a.i - b.i)
      return items.map((item) => item.value)
    },
  }
}
export function reducer(
  op: string,
  vars: Doc,
  n = 1,
  sort?: ReturnType<typeof leaderOrder>,
  fractions: number[] = [],
  mergeCode = 5911200,
  slots = false,
  raw = false,
): Reducer {
  switch (op) {
    case '$sum':
    case '$avg':
      return total(op === '$avg')
    case '$stdDevPop':
    case '$stdDevSamp':
      return deviation(op === '$stdDevSamp')
    case '$count': {
      let count = 0
      return {
        add() {
          count++
        },
        result: () => count,
      }
    }
    case '$median':
    case '$percentile': {
      const digest = new Percentiles()
      return { add: (v) => digest.add(v), result: () => digest.result(op, fractions) }
    }
    case '$min':
    case '$max':
    case '$first':
    case '$last': {
      let value: any,
        seen = false
      return {
        add(v) {
          if (op === '$first' || op === '$last') {
            if (!seen || op === '$last') value = v
            seen = true
          } else if (
            v != null &&
            (value == null || cmp(v, value, vars) * (op === '$min' ? 1 : -1) < 0)
          )
            value = v
        },
        result: () => value ?? null,
      }
    }
    case '$firstN':
    case '$lastN':
    case '$push': {
      const values: any[] = []
      const budget = accumulatorBudget(op, vars, slots, raw, mergeCode === 8745900)
      let next = 0
      return {
        add(v) {
          if (op === '$push') {
            if (v !== undefined || slots) budget(v)
            if (v !== undefined) values.push(v)
          } else if (values.length < n) {
            budget(v ?? null)
            values.push(v ?? null)
          } else if (op === '$lastN') {
            budget(values[next], -1)
            budget(v ?? null)
            values[next] = v ?? null
            next = (next + 1) % n
          }
        },
        result: () => (next ? values.slice(next).concat(values.slice(0, next)) : values),
      }
    }
    case '$addToSet': {
      const budget = accumulatorBudget(op, vars, slots, raw)
      const found = new TreeMap<any, boolean>((a, b) => cmp(a, b, vars))
      const values: any[] = []
      return {
        add(v) {
          if (v === undefined && slots) budget(v)
          if (v !== undefined && !found.get(v)) {
            budget(v)
            found.set(v, true)
            values.push(v)
          }
        },
        result: () => values,
      }
    }
    case '$mergeObjects': {
      const result: Doc = {}
      // MongoDB 8.0.12 compares each update to the position at which that
      // field first appeared during the sorted $bucketAuto traversal.
      const initial = new Map<string, number>()
      return {
        add(v, _row, position) {
          if (v == null) return
          check(object(v), 'Expected object for $mergeObjects', mergeCode)
          for (const [k, value] of Object.entries(v)) {
            if (position !== undefined) {
              const first = initial.get(k)
              if (first === undefined) initial.set(k, position)
              else if (first >= position) continue
            }
            put(result, k, value)
          }
        },
        result: () => result,
      }
    }
    default:
      if (series.has(op) || leaders.has(op))
        return ranked(op, n, vars, sort, accumulatorBudget(op, vars, slots, raw))
      fail(15952, 'Unknown group operator ' + op)
  }
}
