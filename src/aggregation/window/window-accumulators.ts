import { accumulatorBudget } from '../aggregation-memory.js'
import { arithmetic, double } from '../../expressions/arithmetic.js'
import { sortKeys } from '../../indexes/keys.js'
import { cmp } from '../../query/options.js'
import { TreeMap } from '../../storage/tree.js'
import { check, numeric, type Doc } from '../../values.js'
import type { Frame } from './frames.js'

// Two stacks hold partial aggregates from opposite ends. Each item moves once
// as the frame slides. Expiring an item never needs an inverse (e.g. for min).
function rolling<T>(
  size: number,
  frame: Frame,
  item: (i: number) => T,
  combine: (a: T, b: T) => T,
  finish: (value: T | undefined) => any,
) {
  let left = 0,
    right = 0
  const head: T[] = [],
    tail: T[] = []
  const results: any[] = []
  for (let i = 0; i < size; i++) {
    const [lo, hi] = frame(i)
    if (lo < left || hi < right || lo >= right) {
      left = right = lo
      head.length = tail.length = 0
    }
    while (left < lo) {
      if (!head.length) {
        for (let pos = right - 1; pos >= left; pos--) {
          const next = item(pos)
          head.push(head.length ? combine(next, head.at(-1)!) : next)
        }
        tail.length = 0
      }
      head.pop()
      left++
    }
    while (right < hi) {
      const next = item(right++)
      tail.push(tail.length ? combine(tail.at(-1)!, next) : next)
    }
    const result =
      head.length && tail.length
        ? combine(head.at(-1)!, tail.at(-1)!)
        : head.length
          ? head.at(-1)
          : tail.at(-1)
    results.push(finish(result))
  }
  return results
}

export function measures(op: string, values: any[], frame: Frame, vars: Doc, removable: boolean) {
  if (op === '$min' || op === '$max') {
    const direction = op === '$min' ? 1 : -1
    return rolling(
      values.length,
      frame,
      (i) => values[i],
      (x, y) => (x == null ? y : y == null || cmp(x, y, vars) * direction <= 0 ? x : y),
      (x) => x ?? null,
    )
  }
  if (op === '$sum' || op === '$avg') {
    return rolling(
      values.length,
      frame,
      (i) => (numeric(values[i]) ? { sum: values[i], n: 1 } : { sum: 0, n: 0 }),
      (a, b) => ({ sum: arithmetic('$add', a.sum, b.sum), n: a.n + b.n }),
      (value) =>
        op === '$sum'
          ? (value?.sum ?? 0)
          : value?.n
            ? arithmetic('$divide', value.sum, value.n)
            : null,
    )
  }
  // Parallel central moments avoid loss of precision for a large common offset.
  const sample = op.endsWith('Samp'),
    covariance = op.startsWith('$covariance')
  return rolling(
    values.length,
    frame,
    (i) => {
      const v = values[i]
      const pair = covariance ? v : [v, v]
      if (!Array.isArray(pair) || pair.length !== 2 || !pair.every(numeric))
        return { n: 0, x: 0, y: 0, m: 0 }
      const [x, y] = pair.map(Number)
      return { n: 1, x, y, m: Number.isFinite(x) && Number.isFinite(y) ? 0 : NaN }
    },
    (a, b) => {
      if (!a.n) return b
      if (!b.n) return a
      const n = a.n + b.n,
        dx = b.x - a.x,
        dy = b.y - a.y
      return {
        n,
        x: a.x + (dx * b.n) / n,
        y: a.y + (dy * b.n) / n,
        m: a.m + b.m + (dx * dy * a.n * b.n) / n,
      }
    },
    (v) => {
      if (!v || v.n <= Number(sample) || (!covariance && !Number.isFinite(v.m))) return null
      // With a removable lower bound MongoDB emits an int for a singleton.
      if (removable && !covariance && v.n === 1) return 0
      const variance = v.m / (v.n - Number(sample))
      return double(covariance ? variance : Math.sqrt(Math.max(0, variance)))
    },
  )
}

export function integral(keys: any[], values: any[], frame: Frame, unit?: number) {
  return rolling(
    values.length,
    frame,
    (i) => {
      const key = keys[i],
        y = values[i]
      check(
        (numeric(key) || key instanceof Date) && numeric(y),
        'Expected numeric integral inputs',
        5423900,
      )
      if (unit) check(key instanceof Date, 'Expected date for integral with unit', 5423901)
      else check(numeric(key), 'Expected numeric integral sort key', 5423902)
      return { start: i, end: i, area: 0 as any }
    },
    (a, b) => {
      const dx = unit
        ? +keys[b.start] - +keys[a.end]
        : arithmetic('$subtract', keys[b.start], keys[a.end])
      const height = arithmetic('$add', values[b.start], values[a.end])
      const area = arithmetic('$divide', arithmetic('$multiply', height, dx), 2)
      return {
        start: a.start,
        end: b.end,
        area: arithmetic('$add', arithmetic('$add', a.area, b.area), area),
      }
    },
    (v) => (!v ? null : unit ? arithmetic('$divide', v.area, unit) : v.area),
  )
}

// The window's ordering can differ from the partition's sortBy. Keep original
// positions as tie breakers so equal keys can enter and leave independently.
export function ordered(
  op: string,
  rows: Doc[],
  values: any[],
  frame: Frame,
  vars: Doc,
  n: number,
  sort: Doc,
  percentiles: number[],
  growing: boolean,
) {
  const compare = (a: any, b: any) => cmp(a, b, vars)
  const byKey = op.startsWith('$bottom') || op.startsWith('$top')
  const percentile = op === '$median' || op === '$percentile'
  const sorter = byKey ? sortKeys(sort, compare, vars) : undefined
  const keys = sorter ? rows.map(sorter.key) : values
  const order = sorter ? sorter.order : compare
  const tree = new TreeMap<number, any>((i, j) => order(keys[i], keys[j]) || i - j)
  const counts = new TreeMap<any, number>(compare)
  const setBudget = growing && op === '$addToSet' ? accumulatorBudget(op, vars) : undefined
  const change = (i: number, add: boolean) => {
    const v = values[i]
    if (op === '$addToSet') {
      if (v === undefined) return
      const count = (counts.get(v) ?? 0) + (add ? 1 : -1)
      if (add && count === 1) setBudget?.(v)
      if (count) counts.set(v, count)
      else counts.delete(v)
      return
    }
    if (percentile ? !numeric(v) || Number.isNaN(Number(v)) : !byKey && v == null) return
    if (add) tree.set(i, v ?? null)
    else tree.delete(i)
  }
  const read = () => {
    if (op === '$addToSet') return Array.from(counts, ([value]) => value)
    if (percentile) {
      const result = percentiles.map((p) =>
        tree.size ? double(Number(tree.at(Math.max(0, Math.ceil(p * tree.size) - 1)))) : null,
      )
      return op === '$median' ? result[0] : result
    }
    const reverse = op.startsWith('$bottom') || op === '$maxN'
    if (op === '$top' || op === '$bottom') return tree.at(reverse ? tree.size - 1 : 0) ?? null
    const list: any[] = []
    for (const [, value] of tree.range(() => 0, reverse)) {
      list.push(value)
      if (list.length >= n) break
    }
    return op === '$bottomN' ? list.reverse() : list
  }
  let left = 0,
    right = 0,
    last: any
  return rows.map((_, i) => {
    const [lo, hi] = frame(i)
    if (i && lo === left && hi === right) return last
    while (left < Math.min(lo, right)) change(left++, false)
    while (right > Math.max(hi, left)) change(--right, false)
    if (lo >= right || hi <= left) left = right = lo
    while (left > lo) change(--left, true)
    while (right < hi) change(right++, true)
    return (last = read())
  })
}
