import { slotGroups } from '../aggregation/aggregation-memory.js'
import { sortValues } from '../query/planning/sorter.js'
import { integer } from '../expressions/convert-numeric.js'
import { expression } from '../expressions/expressions.js'
import { rounder } from './granularity.js'
import { collect, dependsOnRow, outputs } from '../aggregation/group.js'
import { cmp } from '../query/options.js'
import { check, family, numeric, object, type Doc } from '../values.js'

function validate(spec: Doc, auto: boolean) {
  check(object(spec), 'Expected bucket specification', auto ? 40240 : 40201)
  const allowed = auto
    ? ['groupBy', 'buckets', 'granularity', 'output']
    : ['groupBy', 'boundaries', 'default', 'output']
  for (const k of Object.keys(spec))
    check(allowed.includes(k), 'Unknown bucket option ' + k, auto ? 40245 : 40197)
  check(
    Object.hasOwn(spec, 'groupBy') && Object.hasOwn(spec, allowed[1]),
    'Missing bucket options',
    auto ? 40246 : 40198,
  )
  const key = spec.groupBy
  check(
    (typeof key === 'string' && key.startsWith('$')) ||
      (object(key) && Object.keys(key)[0]?.startsWith('$')),
    'Expected groupBy expression',
    auto ? 40239 : 40202,
  )
  check(key !== '$', 'Empty field path', 16872)
  if (Object.hasOwn(spec, 'output')) {
    check(object(spec.output), 'Expected bucket output object', auto ? 40244 : 40196)
    if (!auto) check(!Object.hasOwn(spec.output, '_id'), 'Duplicate group key', 15948)
    if (!auto || Object.keys(spec.output).length) return spec.output
  }
  return { count: { $sum: 1 } }
}
export function bucket(rows: Doc[], spec: Doc, vars: Doc) {
  const output = validate(spec, false)
  check(Array.isArray(spec.boundaries), 'Expected boundaries array', 40200)
  const bounds = spec.boundaries.map((v: any) => {
    check(!dependsOnRow(v), 'Expected constant boundary', 40191)
    return expression(v, {}, vars)
  })
  check(bounds.length >= 2, 'Expected at least two boundaries', 40192)
  for (let i = 1; i < bounds.length; i++) {
    check(family(bounds[i - 1]) === family(bounds[i]), 'Expected same boundary type', 40193)
    check(cmp(bounds[i - 1], bounds[i], vars) < 0, 'Expected ascending boundaries', 40194)
  }
  const fallback = Object.hasOwn(spec, 'default')
  let other: any
  if (fallback) {
    check(!dependsOnRow(spec.default), 'Expected constant default', 40195)
    other = expression(spec.default, {}, vars)
    check(
      cmp(other, bounds[0], vars) < 0 || cmp(other, bounds.at(-1), vars) >= 0,
      'Default overlaps boundaries',
      40199,
    )
  }
  return collect(
    rows,
    vars,
    (row) => {
      const value = expression(spec.groupBy, row, vars)
      let lo = 0,
        hi = bounds.length
      while (lo < hi) {
        const mid = Math.floor((lo + hi) / 2)
        if (cmp(bounds[mid], value, vars) <= 0) lo = mid + 1
        else hi = mid
      }
      if (lo > 0 && lo < bounds.length) return bounds[lo - 1]
      check(fallback, 'No matching bucket and no default', 7158303)
      return other
    },
    outputs(
      output,
      vars,
      false,
      Reflect.get(vars, slotGroups)?.has(spec),
      Reflect.get(vars, slotGroups)?.get(spec),
    ),
    true,
  )
}

export function bucketAuto(rows: Doc[], spec: Doc, vars: Doc) {
  const output = validate(spec, true)
  check(numeric(spec.buckets), 'Expected numeric bucket count', 40241)
  const count = Number(integer(spec.buckets, 40242))
  check(count >= -2147483648 && count <= 2147483647, 'Expected int32 bucket count', 40242)
  check(count > 0, 'Expected positive bucket count', 40243)
  const round = Object.hasOwn(spec, 'granularity') ? rounder(spec.granularity) : undefined
  const init = outputs(output, vars, true)
  const order = (a: any, b: any) => cmp(a, b, vars)
  const keys = rows.map((row) => {
    const key = expression(spec.groupBy, row, vars) ?? null
    if (round) {
      check(numeric(key), 'Expected numeric bucket key', 40258)
      check(!Number.isNaN(Number(key)), 'Invalid NaN bucket key', 40259)
      check(order(key, 0) >= 0, 'Expected nonnegative bucket key', 40260)
    }
    return key
  })
  const positions = sortValues(
    keys.map((_, i) => i),
    (a, b) => order(keys[a], keys[b]),
  )
  const keyAt = (i: number) => keys[positions[i]]
  const size = Math.max(1, Math.round(rows.length / count))
  const results: Doc[] = []
  let previous: any
  for (let start = 0; start < rows.length;) {
    const min = round ? (start ? previous : round(keyAt(start), false)) : keyAt(start)
    let end = results.length + 1 === count ? rows.length : Math.min(start + size, rows.length)
    let max = round ? round(keyAt(end - 1), true) : keyAt(end - 1)
    // Extend the tentative cut through equal keys and any values covered by
    // rounding. Every boundary except the final one is exclusive.
    while (
      end < rows.length &&
      (order(keyAt(end - 1), keyAt(end)) === 0 || (round && order(max, keyAt(end)) > 0))
    )
      end++
    if (!round) max = keyAt(Math.min(end, rows.length - 1))
    else if (end < rows.length && Number(max) === 0) max = round(keyAt(end), false)
    previous = max
    const state = init({ min, max })
    for (let i = start; i < end; i++) state.add(rows[positions[i]], false, positions[i])
    if (state.original) {
      const original = positions.slice(start, end).sort((a, b) => a - b)
      for (const index of original) state.add(rows[index], true)
    }
    results.push(state.result())
    start = end
  }
  return results
}
