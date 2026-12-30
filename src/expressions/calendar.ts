import { dateMillis, fromMillis } from '../bson/bson-date.js'
import { BSONDate, Long, ObjectId, Timestamp } from '../bson/bson.js'
import { check, fail } from '../values.js'

export const dayMS = 86400000
export const fixed: Record<string, number> = {
  millisecond: 1,
  second: 1000,
  minute: 60000,
  hour: 3600000,
  day: dayMS,
  week: dayMS * 7,
}
export const calendar: Record<string, number> = { month: 1, quarter: 3, year: 12 }
export function dateValue(value: unknown, code = 16006) {
  if (value instanceof ObjectId) return value.getTimestamp()
  if (value instanceof Timestamp) return new Date(value.t * 1000)
  check(
    value instanceof Date && (value instanceof BSONDate || Number.isFinite(+value)),
    'Expected Date, Timestamp or ObjectId',
    code,
  )
  return value
}
export function civil(year: number, month = 1, day = 1, hour = 0, minute = 0, second = 0, ms = 0) {
  // Date.UTC treats years 0 through 99 as offsets from 1900.
  const result = new Date(0)
  result.setUTCFullYear(year, month - 1, day)
  result.setUTCHours(hour, minute, second, ms)
  return result
}
export function isoStart(year: number) {
  const fourth = civil(year, 1, 4)
  return +fourth - ((fourth.getUTCDay() + 6) % 7) * dayMS
}
// Gregorian dates and weekdays repeat every 400 years. Map distant dates
// into a native Date on the same side of modern time-zone transitions.
const cycle = 146097n * BigInt(dayMS)
function mapped(ms: bigint) {
  const cycles =
    ms > 8500000000000000n ? ms / cycle - 1n : ms < -8500000000000000n ? ms / cycle + 1n : 0n
  return { local: new Date(Number(ms - cycles * cycle)), cycles }
}
export function dateParts(date: Date, tz: Zone = 0) {
  const { local, cycles } = mapped(wallMillis(date, tz))
  const shift = 400 * Number(cycles)
  const year = local.getUTCFullYear()
  const dayOfWeek = local.getUTCDay() + 1
  const dayOfYear = Math.floor((+local - Number(civil(year))) / dayMS) + 1
  const isoDayOfWeek = local.getUTCDay() || 7
  const isoWeekYear = new Date(+local + (4 - isoDayOfWeek) * dayMS).getUTCFullYear()
  return {
    year: year + shift,
    month: local.getUTCMonth() + 1,
    dayOfMonth: local.getUTCDate(),
    hour: local.getUTCHours(),
    minute: local.getUTCMinutes(),
    second: local.getUTCSeconds(),
    millisecond: local.getUTCMilliseconds(),
    dayOfWeek,
    dayOfYear,
    week: Math.floor((dayOfYear + 7 - dayOfWeek) / 7),
    isoWeekYear: isoWeekYear + shift,
    isoWeek: Math.floor((+local - isoStart(isoWeekYear)) / (dayMS * 7)) + 1,
    isoDayOfWeek,
  }
}

export type Zone = number | Intl.DateTimeFormat
const zones = new Map<string, Intl.DateTimeFormat>()
export function parseOffset(id: string) {
  const match = /^([+-])(\d\d)(?::?(\d\d))?$/.exec(id)
  if (match)
    return (match[1] === '-' ? -1 : 1) * (Number(match[2]) * 60 + Number(match[3] ?? 0)) * 60000
}
export function zone(id: unknown, code = 40517): Zone {
  check(typeof id === 'string', 'Expected timezone string', code)
  if (id === 'UTC') return 0
  const offset = parseOffset(id)
  if (offset !== undefined) return offset
  const cached = zones.get(id)
  if (cached) return cached
  // ICU also accepts case-insensitive spellings and non-IANA abbreviations.
  check(
    /^[A-Z]/.test(id) &&
      !['PST', 'PDT', 'EDT', 'CDT', 'CST', 'MDT', 'IST', 'ACT', 'AST', 'JST'].includes(id),
    'Unrecognized time zone ' + id,
    40485,
  )
  try {
    const formatter = new Intl.DateTimeFormat('en-US', { timeZone: id, timeZoneName: 'longOffset' })
    const canonical = formatter.resolvedOptions().timeZone
    check(
      canonical.toLowerCase() !== id.toLowerCase() || canonical === id,
      'Unrecognized time zone ' + id,
      40485,
    )
    if (zones.size >= 128) zones.clear()
    zones.set(id, formatter)
    return formatter
  } catch {
    fail(40485, 'Unrecognized time zone ' + id)
  }
}
export function offsetAt(t: number, tz: Zone) {
  if (typeof tz === 'number') return tz
  const name = tz.formatToParts(t).find((p) => p.type === 'timeZoneName')?.value
  if (name === 'GMT' || name === 'UTC') return 0
  const match = /^(?:GMT|UTC)([+-])(\d{1,2}):(\d\d)(?::(\d\d))?$/.exec(name ?? '')
  check(match, 'Unable to resolve time zone offset', 40485)
  return (
    (match[1] === '-' ? -1 : 1) *
    (Number(match[2]) * 3600 + Number(match[3]) * 60 + Number(match[4] ?? 0)) *
    1000
  )
}
export function offsetFor(date: Date, tz: Zone) {
  if (typeof tz === 'number') return tz
  return offsetAt(date instanceof BSONDate ? +mapped(dateMillis(date)).local : +date, tz)
}
function wallMillis(date: Date, tz: Zone) {
  return dateMillis(date) + BigInt(offsetFor(date, tz))
}
export function instant(local: Date, tz: Zone, preferred?: number) {
  const t = +local
  check(Number.isFinite(t), 'Date outside supported range', 5976500)
  if (typeof tz === 'number') return new Date(t - tz)
  const before = offsetAt(t - 2 * dayMS, tz)
  const after = offsetAt(t + 2 * dayMS, tz)
  if (before === after) return new Date(t - before)
  // The two valid instants of a fold share one wall clock. Calendar additions
  // prefer their original offset. A skipped clock time advances by the gap.
  if (preferred !== undefined && offsetAt(t - preferred, tz) === preferred)
    return new Date(t - preferred)
  const later = t - Math.min(before, after),
    earlier = t - Math.max(before, after)
  if (later + offsetAt(later, tz) === t) return new Date(later)
  if (earlier + offsetAt(earlier, tz) === t) return new Date(earlier)
  return new Date(later)
}
const maxDays = Number(0xffffffffffffffffn / BigInt(dayMS) + 1n)
const maxYears = Math.floor(maxDays / 365) + 1
function checkedDate(ms: bigint, code: number) {
  check(BigInt.asIntN(64, ms) === ms, 'Date arithmetic overflow', code)
  return fromMillis(ms)
}
function calendarResult(ms: bigint) {
  // The server checks conversion of the floor second to milliseconds before
  // it restores the subsecond portion, even at the lower signed limit.
  const seconds = floorDiv(ms, 1000n)
  check(seconds >= -9223372036854775n, 'Date arithmetic overflow', 5166406)
  return checkedDate(ms, 5166406)
}
export function addDate(date: Date, n: number, unit: string, tz: Zone = 0): Date {
  const time = dateMillis(date)
  if (unit === 'millisecond') return checkedDate(time + BigInt(n), 159)
  const months = calendar[unit]
  const max = months ? (maxYears * 12) / months : Math.floor((maxDays * dayMS) / fixed[unit])
  check(Math.abs(n) < max, 'Invalid date addition amount', 5976500)
  // MongoDB 8.0.12 combines floor seconds with the signed remainder.
  const remainder = time % 1000n
  const whole = time - remainder - (remainder < 0n ? 1000n : 0n)
  if (!months && (fixed[unit] < dayMS || typeof tz === 'number')) {
    const adjusted = whole + BigInt(n) * BigInt(fixed[unit])
    return calendarResult(adjusted + remainder)
  }
  const original = offsetFor(date, tz)
  const wall = whole + BigInt(original)
  let target: bigint
  if (months) {
    const { local, cycles } = mapped(wall)
    const month = local.getUTCMonth() + n * months
    const extra = Math.trunc(month / 4800)
    const day = local.getUTCDate()
    local.setUTCMonth((month % 4800) + 1, 0)
    local.setUTCDate(Math.min(day, local.getUTCDate()))
    target = BigInt(+local) + (cycles + BigInt(extra)) * cycle
  } else target = wall + BigInt(n) * BigInt(fixed[unit])
  const { local, cycles } = mapped(target)
  return calendarResult(BigInt(+instant(local, tz, original)) + cycles * cycle + remainder)
}
const weekdays = ['sunday', 'monday', 'tuesday', 'wednesday', 'thursday', 'friday', 'saturday']
export function weekday(value: unknown) {
  check(typeof value === 'string', 'Expected startOfWeek string', 5439015)
  const name = value.toLowerCase()
  const day = weekdays.findIndex((d) => d === name || d.slice(0, 3) === name)
  check(day >= 0, 'Invalid startOfWeek', 5439016)
  return day
}
function floorDiv(a: bigint, b: bigint) {
  return a / b - (a % b < 0n ? 1n : 0n)
}
function bucket(ms: bigint, unit: string, weekStart: number) {
  if (Object.hasOwn(calendar, unit)) {
    const { local, cycles } = mapped(ms)
    const months = BigInt(local.getUTCFullYear() * 12 + local.getUTCMonth()) + cycles * 4800n
    return floorDiv(months, BigInt(calendar[unit]))
  }
  if (unit === 'week') return floorDiv(floorDiv(ms, BigInt(dayMS)) + BigInt(4 - weekStart), 7n)
  return floorDiv(ms, BigInt(fixed[unit]))
}
export function dateDifference(a: Date, b: Date, unit: string, tz: Zone, weekStart: number) {
  if (unit === 'millisecond') {
    const diff = dateMillis(b) - dateMillis(a)
    check(BigInt.asIntN(64, diff) === diff, 'Date difference overflow', 5166308)
    return new Long(diff)
  }
  const from = offsetFor(a, tz),
    to = offsetFor(b, tz)
  let n =
    bucket(dateMillis(b) + BigInt(to), unit, weekStart) -
    bucket(dateMillis(a) + BigInt(from), unit, weekStart)
  if (fixed[unit] < dayMS) n -= BigInt(to - from) / BigInt(fixed[unit])
  return new Long(n)
}
export function truncateDate(date: Date, unit: string, size: bigint, tz: Zone, weekStart: number) {
  const anchor = civil(2000, 1, unit === 'week' ? 1 + ((weekStart + 1) % 7) : 1)
  if (fixed[unit] < dayMS) {
    const origin = dateMillis(instant(anchor, tz))
    const width = size * BigInt(fixed[unit])
    check(width <= 9223372036854775807n, 'Time bin size overflow', 5439002)
    const diff = dateMillis(date) - origin
    check(BigInt.asIntN(64, diff) === diff, 'Date truncation overflow', 5439000)
    const remainder = ((diff % width) + width) % width
    return checkedDate(dateMillis(date) - remainder, 5439001)
  }
  check(size <= 100000000000n, 'Unsupported bin size', 5439006)
  const n =
    bucket(wallMillis(date, tz), unit, weekStart) - bucket(dateMillis(anchor), unit, weekStart)
  return addDate(instant(anchor, tz), Number(floorDiv(n, size) * size), unit, tz)
}
