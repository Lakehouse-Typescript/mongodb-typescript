import { doubleDecimal } from '../bson/double-decimal.js'
import { dateMillis } from '../bson/bson-date.js'
import { Decimal128, Long } from '../bson/bson.js'
import { double } from './arithmetic.js'
import { check, fail, numberParts, numeric, type } from '../values.js'

// Inspect the coefficient before converting to a double. Even a very small
// fractional component matters for date options and binary subtypes.
export function decimalInteger(
  value: Decimal128,
  mode: 'exact' | 'truncate' | 'nearest',
  code: number,
) {
  check(Number.isFinite(Number(value)), 'Expected finite decimal', code)
  const { digits, exp } = numberParts(value)
  if (exp >= 0) return digits * 10n ** BigInt(exp)
  const scale = 10n ** BigInt(-exp)
  const quotient = digits / scale
  const remainder = digits % scale
  check(mode !== 'exact' || !remainder, 'Expected integer', code)
  if (mode === 'nearest') {
    const twice = 2n * (remainder < 0n ? -remainder : remainder)
    if (twice > scale || (twice === scale && quotient % 2n))
      return quotient + (digits < 0n ? -1n : 1n)
  }
  return quotient
}

// Command time limits use integer milliseconds. Decimal128 is rounded
// to the nearest integer, while a fractional double is invalid.
export function commandTimeout(value: unknown) {
  check(numeric(value), 'maxTimeMS must be a number')
  let ms = Number(value)
  if (value instanceof Decimal128) {
    if (Number.isNaN(ms)) return 0
    if (Number.isFinite(ms)) ms = Number(decimalInteger(value, 'nearest', 2))
  }
  check(Number.isInteger(ms) && ms >= 0 && ms <= 2147483647, 'Invalid maxTimeMS')
  return ms
}

export function integer(value: any, code: number) {
  check(numeric(value), 'Expected integer', code)
  let n: bigint
  if (value instanceof Decimal128) n = decimalInteger(value, 'exact', code)
  else if (value instanceof Long) n = value.toBigInt()
  else if (typeof value === 'bigint') n = value
  else {
    const number = Number(value)
    check(Number.isInteger(number), 'Expected integer', code)
    n = BigInt(number)
  }
  check(n >= -9223372036854775808n && n <= 9223372036854775807n, 'Expected 64-bit integer', code)
  return n
}

export function int32(value: any, code: number, invalid = code + 1) {
  check(numeric(value), 'Expected a number', code)
  const n = integer(value, invalid)
  check(n >= -2147483648n && n <= 2147483647n, 'Expected a 32-bit integer', invalid)
  return Number(n)
}

export function searchBound(v: any) {
  const n = int32(v, 40096, 40096)
  check(n >= 0, 'Expected a nonnegative index', 40097)
  return n
}

export function truncatedInteger(input: any, long: boolean) {
  let n: bigint
  if (typeof input === 'string') {
    check(/^[+-]?\d+$/.test(input), 'Expected base-10 integer string', 241)
    const digits = input.replace(/^[+-]?0*/, '')
    check(digits.length <= 19, 'Integer overflow', 241)
    n = BigInt(digits) * (input.startsWith('-') ? -1n : 1n)
  } else if (input instanceof Decimal128) n = decimalInteger(input, 'truncate', 241)
  else if (input instanceof Long) n = input.toBigInt()
  else if (typeof input === 'bigint') n = input
  else {
    const value = Number(input)
    check(Number.isFinite(value), 'Expected finite number', 241)
    // The double conversion checks the bounds before truncation.
    if (!long) check(value >= -2147483648 && value <= 2147483647, 'Integer overflow', 241)
    n = BigInt(Math.trunc(value))
  }
  check(BigInt.asIntN(long ? 64 : 32, n) === n, 'Integer overflow', 241)
  return n
}

export function doubleString(value: number) {
  if (Object.is(value, -0)) return '-0'
  const magnitude = Math.abs(value)
  if (magnitude && (magnitude < 1e-4 || magnitude >= 1e16))
    return value.toExponential().replace(/e([+-])(\d)$/, 'e$10$2')
  return String(value)
}

function parseDecimal(text: string) {
  const parts = /^([+-]?)(?:(\d+)(?:\.(\d*))?|\.(\d+))(?:[eE]([+-]?\d+))?$/.exec(text)
  if (!parts) return Decimal128.fromString(text)
  const fraction = parts[3] ?? parts[4] ?? ''
  const digits = ((parts[2] ?? '') + fraction).replace(/^0+/, '')
  let exponent = Number(parts[5] ?? 0) - fraction.length
  if (!digits)
    return Decimal128.fromString(parts[1] + '0E' + Math.max(-6176, Math.min(6111, exponent)))
  // String conversion uses round-toward-zero at Decimal128 precision.
  const drop = Math.max(0, digits.length - 34)
  exponent += drop
  return Decimal128.fromString(parts[1] + digits.slice(0, 34) + 'E' + exponent)
}

function parseDouble(text: string) {
  if (/^[+-]?inf(?:inity)?$/i.test(text)) return text.startsWith('-') ? -Infinity : Infinity
  if (/^[+-]?nan(?:\([a-z0-9_]*\))?$/i.test(text)) return NaN
  let n: number
  let nonzero: boolean
  const hex = /^([+-]?)0[xX]([\da-f]*)(?:\.([\da-f]*))?(?:p([+-]?\d+))?$/i.exec(text)
  if (hex && !text.startsWith('0x')) {
    const fraction = hex[3] ?? ''
    const digits = hex[2] + fraction
    check(digits, 'Invalid hexadecimal number', 241)
    nonzero = /[^0]/.test(digits)
    n = Number('0x' + digits) * 2 ** (Number(hex[4] ?? 0) - 4 * fraction.length)
    if (hex[1] === '-') n = -n
  } else {
    check(
      /^[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?$/.test(text),
      'Invalid double string',
      241,
    )
    nonzero = /[1-9]/.test(text.split(/[eE]/, 1)[0])
    n = Number(text)
  }
  check(Number.isFinite(n) && (!nonzero || Math.abs(n) >= 2 ** -1022), 'Double out of range', 241)
  return n
}

export function toNumber(input: any, to: string) {
  const source = type(input)
  if (input instanceof Date) {
    check(to !== 'int', 'Cannot convert date to int', 241)
    input = dateMillis(input)
  } else if (typeof input === 'boolean') input = Number(input)
  else if (!numeric(input) && typeof input !== 'string')
    fail(241, 'Cannot convert ' + source + ' to ' + to)
  if (to === 'long') return new Long(truncatedInteger(input, true))
  if (to === 'int') return Number(truncatedInteger(input, false))
  if (to === 'decimal') {
    if (input instanceof Decimal128) return input
    if (source === 'double') return doubleDecimal(Number(input))
    return typeof input === 'string' ? parseDecimal(input) : Decimal128.fromString(String(input))
  }
  if (typeof input === 'string') return double(parseDouble(input))
  const value = Number(input)
  if (input instanceof Decimal128 && !/Infinity|NaN/.test(String(input)))
    check(
      Number.isFinite(value) && (Math.abs(value) >= 2 ** -1022 || numberParts(input).digits === 0n),
      'Double out of range',
      241,
    )
  return double(value)
}
