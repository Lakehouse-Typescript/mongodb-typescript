import { checkTraversal, aggregationPath, writePath } from './aggregation-path.js'
import { arithmetic } from '../expressions/arithmetic.js'
import { dateMillis, fromMillis } from '../bson/bson-date.js'
import { addDate, calendar, fixed } from '../expressions/calendar.js'
import { integer } from '../expressions/convert-numeric.js'
import { expression } from '../expressions/expressions.js'
import { sorted } from '../indexes/keys.js'
import { cmp } from '../query/options.js'
import { TreeMap } from '../storage/tree.js'
import { check, compare, fail, numeric, object, own, type, type Doc, type Sort } from '../values.js'

const maxGenerated = 500000

function parse(spec: Doc, vars: Doc) {
  check(object(spec), 'Expected $densify object', 9)
  for (const name of Object.keys(spec))
    check(['field', 'partitionByFields', 'range'].includes(name), 'Unknown $densify field', 40415)
  const { field, range } = spec
  check(field != null && range != null, 'Missing field or range', 40414)
  check(typeof field === 'string' && object(range), 'Expected field name and range object', 14)
  const partitions = spec.partitionByFields ?? []
  check(
    Array.isArray(partitions) && partitions.every((k) => k == null || typeof k === 'string'),
    'Expected partition field names',
    14,
  )
  const names: string[] = partitions.filter((k) => k != null)
  for (const name of Object.keys(range))
    check(['bounds', 'unit', 'step'].includes(name), 'Unknown range field', 40415)
  const { bounds, unit, step } = range
  check(step != null && Object.hasOwn(range, 'bounds'), 'Missing range bounds or step', 40414)
  check(
    numeric(step) && (unit == null || typeof unit === 'string'),
    'Expected numeric step and string unit',
    14,
  )
  check(compare(step, 0) > 0, 'Expected positive step', 5733401)
  const amount = unit == null ? 0n : integer(step, 6586400)
  if (unit != null)
    check(Object.hasOwn(fixed, unit) || Object.hasOwn(calendar, unit), 'Unknown time unit', 9)
  if (Array.isArray(bounds)) {
    check(bounds.length === 2, 'Expected two bounds', 5733403)
    const [lo, hi] = bounds
    check(compare(lo, hi) <= 0, 'Expected ascending bounds', 5733402)
    if (numeric(lo)) {
      check(unit == null, 'Numeric bounds require a numeric step without units', 5733409)
      check(numeric(hi), 'Expected numeric upper bound', 5733406)
      check(
        type(lo) === type(hi) && type(lo) === type(step),
        'Both bounds and step must have the same numeric type',
        5876900,
      )
    } else if (lo instanceof Date) {
      check(hi instanceof Date, 'Expected date upper bound', 5733405)
      check(unit != null, 'Date bounds require a time unit', 5733410)
    } else fail(5946800, 'Expected numeric or date bounds')
  } else {
    check(typeof bounds === 'string', 'Expected bounds array or string', 5733404)
    check(bounds === 'full' || bounds === 'partition', 'Expected full or partition bounds', 5946802)
  }
  let partition: Doc = {}
  for (const name of names) {
    check(name !== field, 'Cannot partition on the densified field', 8993000)
    partition = writePath(partition, aggregationPath(name, vars), '$' + name)
  }
  const path = aggregationPath(field, vars)
  check(
    bounds !== 'partition' || names.length,
    'Partition bounds require partitionByFields',
    5733408,
  )
  const keys = bounds === 'full' ? [field] : [...names, field]
  check(new Set(keys).size === keys.length, 'Duplicate sort field', 7472501)
  const sort: Sort = Object.fromEntries(keys.map((k) => [k, 1]))
  function advance(value: any, backwards = false): any {
    if (unit == null) {
      if (
        typeof value === 'number' &&
        typeof step === 'number' &&
        type(value) === 'int' &&
        type(step) === 'int'
      ) {
        const n = backwards ? value - step : value + step
        if (type(n) === 'int') return n
      }
      return arithmetic(backwards ? '$subtract' : '$add', value, step)
    }
    const n = backwards ? -amount : amount
    if (unit === 'millisecond') {
      const time = dateMillis(value) + n
      check(BigInt.asIntN(64, time) === time, 'Date arithmetic overflow', 159)
      return fromMillis(time)
    }
    return addDate(value, Number(n), unit)
  }
  return { path, sort, partition, partitioned: names.length !== 0, bounds, unit, advance }
}

function read(row: Doc, path: string[]) {
  let value: any = row
  for (const name of path) {
    if (!object(value)) return undefined
    value = own(value, name)
  }
  return value
}

function checkOutput(key: Doc, path: string[]) {
  check(read(key, path) === undefined, 'Partition includes the densified field', 5733306)
  let current: any = key
  for (const name of path) {
    current = own(current, name)
    if (current === undefined) return
    check(!Array.isArray(current), 'Cannot create a densified field inside an array', 5733307)
    check(object(current), 'Cannot overwrite a partition value', 5733308)
  }
}

// Advance from the last on-step value. Off-step measurements pass through
// without shifting the grid, and duplicate input rows are preserved.
export function* densify(rows: Doc[], spec: Doc, vars: Doc): Generator<Doc> {
  const { path, sort, partition, partitioned, bounds, unit, advance } = parse(spec, vars)
  const order = (a: any, b: any) => cmp(a, b, vars)
  const groups = new TreeMap<Doc, { last: any }>(order)
  const explicit = Array.isArray(bounds)
  const full = bounds === 'full'
  const [low, high] = explicit ? bounds : [undefined, undefined]
  if (explicit && !partitioned) groups.set({}, { last: advance(low, true) })
  let bottom: any,
    top: any,
    generated = 0
  function* gap(key: Doc, start: any, end: any, inclusive: boolean, group: { last: any }) {
    const inside = (value: any) => (inclusive ? compare(value, end) <= 0 : compare(value, end) < 0)
    if (!inside(start)) return
    if (partitioned) checkOutput(key, path)
    let value = start
    do {
      const next = advance(value)
      group.last = value
      yield path.length === 1 ? { ...key, [path[0]]: value } : writePath(key, path, value)
      check(++generated <= maxGenerated, 'Exceeded the $densify document generation limit', 5897900)
      value = next
    } while (inside(value))
  }
  const input = sorted(rows, sort, order, vars)
  if (input.length) checkTraversal(path, vars)
  for (let i = 0; i < input.length; i++) {
    const row = input[i]
    const value = read(row, path)
    if (value == null) {
      yield row
      continue
    }
    check(
      numeric(value) || value instanceof Date,
      'Expected a numeric or date value for $densify',
      5733201,
    )
    check(
      value instanceof Date === (unit != null),
      'Date values require units and numeric values exclude units',
      6053600,
    )
    const key = partitioned ? expression(partition, row, vars) : {}
    if (full) {
      bottom ??= value
      top = value
    }
    let group = groups.get(key)
    let last
    if (!group || i === 0) {
      group = { last: value }
      groups.set(key, group)
      if (explicit && compare(value, low) > 0) {
        group.last = low
        last = advance(low, true)
      } else if (full && compare(value, bottom) > 0) {
        // A newly seen partition can start at or inside the first global step.
        // In 8.0 this defers its leading gap until another row or end of input.
        group.last = advance(bottom, true)
        if (compare(value, advance(bottom)) > 0) last = group.last
      }
    } else if (!explicit || compare(group.last, high) < 0) {
      last = explicit && compare(group.last, low) < 0 ? advance(low, true) : group.last
    }
    if (last !== undefined && compare(last, value) <= 0) {
      const next = advance(last)
      const end = explicit && compare(high, value) < 0 ? high : value
      if (compare(next, end) < 0) {
        yield* gap(key, next, end, false, group)
        if (compare(value, advance(group.last)) === 0) group.last = value
      } else if (compare(value, next) === 0) group.last = value
    }
    yield row
  }
  if (bounds === 'partition') return
  for (const [key, group] of groups) {
    const min = full ? bottom : low
    const start = compare(group.last, min) < 0 ? min : advance(group.last)
    yield* gap(key, start, full ? top : high, full, group)
  }
}
