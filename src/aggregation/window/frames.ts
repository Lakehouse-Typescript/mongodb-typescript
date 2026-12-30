import { addDate, fixed, calendar } from '../../expressions/calendar.js'
import { arithmetic } from '../../expressions/arithmetic.js'
import { constant } from '../../expressions/expressions.js'
import { check, compare, numeric, object, type Doc } from '../../values.js'

export function unitSize(unit: unknown) {
  check(
    typeof unit === 'string' && (Object.hasOwn(fixed, unit) || Object.hasOwn(calendar, unit)),
    'Unknown time unit',
    9,
  )
  check(Object.hasOwn(fixed, unit), 'Expected week or smaller time unit', 5490710)
  return fixed[unit]
}
// All boundaries are represented as half-open offsets into the sorted partition.
export type Frame = (i: number) => [number, number]
export function frameFactory(window: Doc, sort: Doc, vars: Doc) {
  check(object(window), 'Expected window object', 9)
  const range = Object.hasOwn(window, 'range')
  const hasUnit = Object.hasOwn(window, 'unit')
  check(
    Object.keys(window).every((k) => (range ? k === 'range' || k === 'unit' : k === 'documents')),
    'Invalid window fields',
    9,
  )
  const unit = window.unit
  if (hasUnit)
    check(
      typeof unit === 'string' && (Object.hasOwn(fixed, unit) || Object.hasOwn(calendar, unit)),
      'Unknown time unit',
      9,
    )
  const spec = range
    ? window.range
    : Object.hasOwn(window, 'documents')
      ? window.documents
      : ['unbounded', 'unbounded']
  check(Array.isArray(spec) && spec.length === 2, 'Expected two window bounds', 9)
  const [lower, upper] = spec.map((v) => {
    const bound = constant(v, vars)
    if (bound === 'current' || bound === 'unbounded') return bound
    check(
      numeric(bound) && ((range && !hasUnit) || Number.isSafeInteger(Number(bound))),
      'Invalid window bound',
      9,
    )
    return bound
  })
  if (lower !== 'unbounded' && upper !== 'unbounded')
    check(
      compare(lower === 'current' ? 0 : lower, upper === 'current' ? 0 : upper) <= 0,
      'Lower bound exceeds upper bound',
      5339900,
    )
  const directions = Object.values(sort)
  if (range) {
    check(directions.length === 1, 'Range windows require one sort key', 5339902)
    check(directions[0] === 1, 'Range windows require ascending order', 8947401)
  } else
    check(
      directions.length || (lower === 'unbounded' && upper === 'unbounded'),
      'Bounded document windows require sortBy',
      5339901,
    )
  return (keys: any[]): Frame => {
    const n = keys.length
    if (range)
      for (const key of keys) {
        if (hasUnit) check(key instanceof Date, 'Expected a date sort field', 5429513)
        else check(numeric(key), 'Expected a numeric sort field', 5429414)
      }
    function boundary(i: number, bound: any, end: boolean) {
      if (bound === 'unbounded') return end ? n : 0
      // "current" is positional even in a range. Numeric zero includes all ties.
      if (bound === 'current') return i + Number(end)
      if (!range) return Math.max(0, Math.min(n, i + Number(bound) + Number(end)))
      const value = hasUnit
        ? addDate(keys[i], Number(bound), unit)
        : arithmetic('$add', keys[i], bound)
      let lo = 0,
        hi = n
      while (lo < hi) {
        const mid = Math.floor((lo + hi) / 2)
        const c = compare(keys[mid], value)
        if (c < 0 || (end && c === 0)) lo = mid + 1
        else hi = mid
      }
      return lo
    }
    return (i) => {
      const start = boundary(i, lower, false)
      // Before 1970, a zero-second offset can precede a positional "current".
      return [start, Math.max(start, boundary(i, upper, true))]
    }
  }
}
