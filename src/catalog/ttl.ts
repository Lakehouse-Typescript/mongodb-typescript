import { decimalInteger } from '../expressions/convert-numeric.js'
import { dateMillis, fromMillis } from '../bson/bson-date.js'
import { Decimal128, type Double, type Int32, type Long } from '../bson/bson.js'
import { check, numeric } from '../values.js'
import type { State, Table } from '../indexes/indexes.js'

export type Expiration = number | Int32 | Long | Double | Decimal128
export interface TTLStats {
  passes: number
  subPasses: number
  deletedDocuments: number
  failures: number
  lastError?: string
}

const maximum = 2147483647
export function interval(value = 60000) {
  check(
    Number.isSafeInteger(value) && value >= 0 && value <= maximum,
    'Invalid ttlMonitorIntervalMS',
  )
  return value
}

// MongoDB truncates ordinary double values, and converts decimal values using
// nearest-even rounding. Work on the coefficient so a long fractional tail is exact.
function asInteger(value: Expiration) {
  if (!(value instanceof Decimal128) || !Number.isFinite(Number(value)))
    return Math.trunc(Number(value))
  return Number(decimalInteger(value, 'nearest', 67))
}
export function ttlSeconds(value: Expiration, modify = false) {
  check(numeric(value), 'Expected numeric expireAfterSeconds', modify ? 14 : 67)
  let n = asInteger(value)
  // collMod coerces the option to a signed int before checking its range.
  if (modify) n = Number.isNaN(n) ? 0 : Math.min(n, maximum)
  check(
    n >= 0 && n <= maximum,
    'expireAfterSeconds must be between 0 and 2147483647',
    modify ? 72 : 67,
  )
  return n || 0
}
export function hasTTL(state: State) {
  for (const t of state.values()) {
    if (t.options.expireAfterSeconds !== undefined) return true
    for (const { spec } of t.indexes.values())
      if (spec.expireAfterSeconds !== undefined) return true
  }
  return false
}

// Iterate only BSON Date keys through the cutoff. Each multikey bucket
// represents one date and the first eligible date expires the entire record.
export function* expired(t: Table, now: number) {
  if (t.series) {
    const span = BigInt(t.options.timeseries!.bucketMaxSpanSeconds!) * 1000n
    const partial = [...t.indexes.values()].filter((i) => i.spec.expireAfterSeconds !== undefined)
    for (const [, bucket] of t.series.buckets) {
      const sample = t.docs.get(bucket.records[0])!
      let seconds = Number(t.options.expireAfterSeconds ?? Infinity)
      for (const index of partial)
        if (index.matches(sample)) seconds = Math.min(seconds, index.spec.expireAfterSeconds!)
      if (Number.isFinite(seconds) && bucket.start + span + BigInt(seconds) * 1000n <= BigInt(now))
        yield* bucket.records
    }
    return
  }
  for (const { spec, pattern, buckets } of t.indexes.values()) {
    const seconds = spec.clustered ? t.options.expireAfterSeconds : spec.expireAfterSeconds
    if (seconds === undefined) continue
    const cutoff = now - 1000 * Number(seconds)
    const boundary = fromMillis(BigInt(cutoff))
    const direction = pattern.directions[0]
    const range = ([value]: any[]) => {
      if (value instanceof Date) return dateMillis(value) > cutoff ? direction : 0
      return pattern.compareValues(value, boundary) * direction
    }
    for (const [[date], ids] of buckets.range(range, direction === -1)) {
      if (!(date instanceof Date && dateMillis(date) <= cutoff)) continue
      for (const [id] of ids) yield id
    }
  }
}
