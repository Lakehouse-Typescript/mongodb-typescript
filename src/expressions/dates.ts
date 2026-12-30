import { dateMillis, fromMillis } from '../bson/bson-date.js'
import { decimalInteger, integer, truncatedInteger } from './convert-numeric.js'
import { Decimal128, Long } from '../bson/bson.js'
import {
  dateParts,
  dateValue,
  instant,
  civil,
  isoStart,
  dayMS,
  zone,
  weekday,
  addDate,
  truncateDate,
  dateDifference,
  fixed,
  calendar,
} from './calendar.js'
import { parseDate, formatDate, validateFormat } from './date-text.js'
import { check, numeric, object, type, MongoError, type Doc } from '../values.js'

type Eval = (arg: any) => any
const parts = new Set([
  '$year',
  '$month',
  '$dayOfMonth',
  '$dayOfYear',
  '$dayOfWeek',
  '$hour',
  '$minute',
  '$second',
  '$millisecond',
  '$week',
  '$isoWeekYear',
  '$isoWeek',
  '$isoDayOfWeek',
])
const ops = new Set([
  '$dateToParts',
  '$dateFromParts',
  '$dateToString',
  '$dateFromString',
  '$dateAdd',
  '$dateSubtract',
  '$dateDiff',
  '$dateTrunc',
])
export function isDateExpression(op: string) {
  return parts.has(op) || ops.has(op)
}
function shape(arg: Doc, allowed: string[], badType: number, badField: number) {
  check(object(arg), 'Expected date option object', badType)
  for (const k of Object.keys(arg))
    check(allowed.includes(k), 'Unexpected date option ' + k, badField)
}
function requireOption(arg: Doc, key: string, code: number) {
  check(Object.hasOwn(arg, key), 'Missing ' + key, code)
}
function option(arg: Doc, key: string, ev: Eval, fallback: any) {
  return Object.hasOwn(arg, key) ? ev(arg[key]) : fallback
}
function readPart(op: string, arg: any, ev: Eval) {
  let date: any,
    tz: any = 'UTC'
  if (object(arg) && !Object.keys(arg)[0]?.startsWith('$')) {
    shape(arg, ['date', 'timezone'], 40539, 40535)
    requireOption(arg, 'date', 40539)
    date = ev(arg.date)
    tz = option(arg, 'timezone', ev, 'UTC')
  } else if (Array.isArray(arg)) {
    check(arg.length === 1, 'Expected one date argument', 40536)
    date = ev(arg[0])
  } else date = ev(arg)
  if (date == null || tz == null) return null
  const result = dateParts(dateValue(date), zone(tz, 40533))
  if (op === '$isoWeekYear') return Long.fromNumber(result.isoWeekYear)
  return result[op.slice(1) as keyof typeof result]
}
function fromParts(arg: Doc, ev: Eval) {
  const standard = ['year', 'month', 'day'],
    iso = ['isoWeekYear', 'isoWeek', 'isoDayOfWeek']
  const time = ['hour', 'minute', 'second', 'millisecond']
  shape(arg, [...standard, ...iso, ...time, 'timezone'], 40519, 40518)
  const normal = Object.hasOwn(arg, 'year')
  check(normal || Object.hasOwn(arg, 'isoWeekYear'), 'Expected year or isoWeekYear', 40516)
  check(
    !(normal ? iso : standard).some((k) => Object.hasOwn(arg, k)),
    'Mixed ISO and calendar fields',
    normal ? 40489 : 40525,
  )
  const values: number[] = []
  for (const k of [...(normal ? standard : iso), ...time]) {
    const v = option(arg, k, ev, time.includes(k) ? 0 : 1)
    if (v == null) return null
    const number = Number(integer(v, 40515))
    if (k === 'year' || k === 'isoWeekYear')
      check(number >= 1 && number <= 9999, 'Year out of range', normal ? 40523 : 31095)
    else if (k !== 'second' && k !== 'millisecond')
      check(number >= -32768 && number <= 32767, 'Date component out of range', 31034)
    values.push(number)
  }
  const tz = option(arg, 'timezone', ev, 'UTC')
  if (tz == null) return null
  const [year, month, day, hour, minute, second, ms] = values
  const local = normal
    ? civil(year, month, day)
    : new Date(isoStart(year) + ((month - 1) * 7 + day - 1) * dayMS)
  local.setUTCHours(hour, minute, second, ms)
  return instant(local, zone(tz))
}
function toParts(arg: Doc, ev: Eval) {
  shape(arg, ['date', 'timezone', 'iso8601'], 40524, 40520)
  requireOption(arg, 'date', 40522)
  const date = ev(arg.date),
    tz = option(arg, 'timezone', ev, 'UTC'),
    iso = option(arg, 'iso8601', ev, false)
  if (date == null || tz == null || iso == null) return null
  check(typeof iso === 'boolean', 'Expected boolean iso8601', 40521)
  const {
    year,
    month,
    dayOfMonth,
    isoWeekYear,
    isoWeek,
    isoDayOfWeek,
    hour,
    minute,
    second,
    millisecond,
  } = dateParts(dateValue(date), zone(tz))
  return {
    ...(iso ? { isoWeekYear, isoWeek, isoDayOfWeek } : { year, month, day: dayOfMonth }),
    hour,
    minute,
    second,
    millisecond,
  }
}
function textDate(op: string, arg: Doc, ev: Eval) {
  const read = op === '$dateFromString'
  const key = read ? 'dateString' : 'date'
  shape(
    arg,
    [key, 'format', 'timezone', 'onNull', ...(read ? ['onError'] : [])],
    read ? 40540 : 18629,
    read ? 40541 : 18534,
  )
  requireOption(arg, key, read ? 40542 : 18628)
  const value = ev(arg[key]),
    format = option(arg, 'format', ev, undefined)
  if (format != null) validateFormat(format, read)
  const tz = option(arg, 'timezone', ev, 'UTC')
  const resolved = tz == null ? null : zone(tz)
  if (value == null) return option(arg, 'onNull', ev, null)
  if (resolved === null || (Object.hasOwn(arg, 'format') && format == null)) return null
  if (!read) return formatDate(dateValue(value), resolved, format)
  try {
    return parseDate(value, resolved, format)
  } catch (e) {
    if (e instanceof MongoError && e.code === 241 && Object.hasOwn(arg, 'onError'))
      return ev(arg.onError)
    throw e
  }
}
function math(op: string, arg: Doc, ev: Eval) {
  const diff = op === '$dateDiff',
    trunc = op === '$dateTrunc'
  const key = trunc ? 'date' : 'startDate'
  if (diff) {
    shape(arg, ['startDate', 'endDate', 'unit', 'timezone', 'startOfWeek'], 5166301, 5166302)
    requireOption(arg, 'startDate', 5166303)
    requireOption(arg, 'endDate', 5166304)
    requireOption(arg, 'unit', 5166305)
  } else if (trunc) {
    shape(arg, ['date', 'unit', 'binSize', 'timezone', 'startOfWeek'], 5439007, 5439008)
    requireOption(arg, 'date', 5439009)
    requireOption(arg, 'unit', 5439010)
  } else {
    shape(arg, ['startDate', 'unit', 'amount', 'timezone'], 5166400, 5166401)
    for (const k of ['startDate', 'unit', 'amount']) requireOption(arg, k, 5166402)
  }
  const value = ev(arg[key]),
    unit = ev(arg.unit),
    id = option(arg, 'timezone', ev, 'UTC')
  const operand = diff ? ev(arg.endDate) : trunc ? option(arg, 'binSize', ev, 1) : ev(arg.amount)
  if (value == null || unit == null || id == null || operand == null) return null
  check(typeof unit === 'string', 'Expected a time unit string', 5439013)
  check(Object.hasOwn(fixed, unit) || Object.hasOwn(calendar, unit), 'Unknown time unit ' + unit, 9)
  const week =
    unit === 'week' && (diff || trunc) ? option(arg, 'startOfWeek', ev, 'sunday') : 'sunday'
  if (week == null) return null
  const start = weekday(week),
    tz = zone(id)
  const date = dateValue(value, diff ? 5166307 : trunc ? 5439012 : 5166403)
  if (diff) return dateDifference(date, dateValue(operand, 5166307), unit, tz, start)
  const n = integer(operand, trunc ? 5439017 : 5166405)
  if (trunc) {
    check(n > 0n, 'Expected positive binSize', 5439018)
    return truncateDate(date, unit, n, tz, start)
  }
  if (op === '$dateSubtract')
    check(n !== -9223372036854775808n, 'Invalid date subtraction amount', 6045000)
  const delta = op === '$dateSubtract' ? -n : n
  if (unit === 'millisecond') {
    const result = dateMillis(date) + delta
    check(BigInt.asIntN(64, result) === result, 'Date arithmetic overflow', 159)
    return fromMillis(result)
  }
  return addDate(date, Number(delta), unit, tz)
}
export function dateExpression(op: string, arg: any, ev: Eval): any {
  if (parts.has(op)) return readPart(op, arg, ev)
  switch (op) {
    case '$dateToParts':
      return toParts(arg, ev)
    case '$dateFromParts':
      return fromParts(arg, ev)
    case '$dateToString':
    case '$dateFromString':
      return textDate(op, arg, ev)
    default:
      return math(op, arg, ev)
  }
}
export function toDate(value: any) {
  if (typeof value === 'string') return parseDate(value)
  if (['long', 'double', 'decimal'].includes(type(value)))
    return fromMillis(truncatedInteger(value, true))
  return dateValue(value, 241)
}

// $add rounds each operand once it has encountered a date. A double rounds
// halfway values away from zero, while Decimal128 uses ties to even.
export function shiftMillis(date: Date, operand: any, subtract = false) {
  check(numeric(operand), 'Expected numeric date offset', 14)
  let delta: bigint
  if (operand instanceof Decimal128) delta = decimalInteger(operand, 'nearest', 15)
  else if (operand instanceof Long) delta = operand.toBigInt()
  else if (typeof operand === 'bigint') delta = operand
  else {
    const n = Number(operand)
    check(Number.isFinite(n), 'Date overflow', 15)
    delta = BigInt(n < 0 ? -Math.round(-n) : Math.round(n))
  }
  const result = dateMillis(date) + (subtract ? -delta : delta)
  check(
    BigInt.asIntN(64, delta) === delta && BigInt.asIntN(64, result) === result,
    'Date overflow',
    15,
  )
  return fromMillis(result)
}
