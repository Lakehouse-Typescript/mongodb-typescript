import { Decimal128, Long } from '../bson/bson.js'
import { decimalResult, double } from './arithmetic.js'
import { int32 } from './convert-numeric.js'
import { binaryParts } from '../bson/double-decimal.js'
import {
  asDecimal,
  binaryExp,
  binaryLog,
  decimalExp,
  decimalLog,
  decimalPower,
  decimalSqrt,
  quantize,
} from '../bson/decimal-math.js'
import { check, compare, numeric, type } from '../values.js'

const unary = new Set(['$abs', '$floor', '$ceil', '$sqrt', '$exp', '$ln', '$log10'])
const binary = new Set(['$pow', '$log'])
export function isMathExpression(op: string) {
  return unary.has(op) || binary.has(op) || op === '$round' || op === '$trunc'
}
export function mathArguments(op: string, arg: any) {
  const list = Array.isArray(arg) ? arg : [arg]
  if (op === '$round' || op === '$trunc')
    check(list.length >= 1 && list.length <= 2, 'Expected one or two operands for ' + op, 28667)
  else check(list.length === (unary.has(op) ? 1 : 2), 'Invalid operand count for ' + op, 16020)
  return list
}

function precision(p: any) {
  check(numeric(p), 'Expected numeric precision', 16004)
  if (type(p) === 'double')
    check(
      Number(p) >= -(2 ** 63) && Number(p) < 2 ** 63,
      'Precision cannot be represented as a long',
      31109,
    )
  const n = int32(p, 51082, 51082)
  check(n >= -20 && n <= 100, 'Precision outside [-20, 100]', 51083)
  return n
}

function rounded(op: '$round' | '$trunc', value: any, places: number) {
  if (value instanceof Decimal128) return quantize(value, places, op)
  if (type(value) === 'double') {
    const x = Number(value)
    if (!x || !Number.isFinite(x)) return value
    // Quantize the actual binary value at Decimal128 precision. A decimal
    // conversion intended for display would discard the low bits too early.
    const { coefficient, exp } = binaryParts(x)
    const dec = decimalResult(x < 0 ? -coefficient : coefficient, exp)
    return double(Number(quantize(dec, places, op)))
  }
  if (places >= 0) return value
  const v = BigInt(String(value))
  const scale = 10n ** BigInt(-places)
  let q = v / scale
  const twice = ((v < 0n ? -v : v) % scale) * 2n
  if (op === '$round' && (twice > scale || (twice === scale && q % 2n))) q += v < 0n ? -1n : 1n
  const n = q * scale
  check(BigInt.asIntN(64, n) === n, 'Rounding exceeds the signed 64-bit range', 51080)
  if (type(value) === 'long' || n > 2147483647n) return new Long(n)
  // MongoDB 8.0 narrows a rounded negative int32 back to its low 32 bits.
  return Number(BigInt.asIntN(32, n))
}

function power(a: any, b: any) {
  if (a instanceof Decimal128 || b instanceof Decimal128)
    return decimalPower(asDecimal(a), asDecimal(b))
  const x = Number(a),
    y = Number(b)
  check(x !== 0 || !(y < 0), 'Zero raised to a negative power', 28764)
  if (type(a) !== 'double' && type(b) !== 'double') {
    const base = BigInt(String(a)),
      exponent = BigInt(String(b))
    const result = (n: bigint) =>
      type(a) === 'long' || type(b) === 'long' || BigInt.asIntN(32, n) !== n
        ? new Long(n)
        : Number(n)
    if (!exponent || base === 1n) return result(1n)
    if (!base) return result(0n)
    if (base === -1n) return result(exponent % 2n ? -1n : 1n)
    if (exponent > 0n && exponent <= 63n) {
      const n = base ** exponent
      if (BigInt.asIntN(64, n) === n) return result(n)
    }
  }
  if (x === 1 || (x === -1 && Math.abs(y) === Infinity)) return double(1)
  // For very small exponents in exp(y * log(x)), the rounded linear term
  // determines the binary64 result around one.
  if (x > 0 && Math.abs(y * Math.log(x)) <= Number.EPSILON / 2) return double(1 + y * binaryLog(x))
  return double(Math.pow(x, y))
}

function logarithm(a: any, b: any) {
  if (a instanceof Decimal128 || b instanceof Decimal128) {
    const v = asDecimal(a),
      base = asDecimal(b)
    if (compare(v, 0) > 0 && compare(base, 0) > 0 && compare(base, 1) !== 0)
      return decimalLog(v, base)
  }
  const x = Number(a),
    y = Number(b)
  check(!(x <= 0), 'Expected a positive logarithm argument', 28758)
  check(!(y <= 0) && y !== 1, 'Expected a positive logarithm base other than one', 28759)
  return double(binaryLog(x) / binaryLog(y))
}

export function mathExpression(op: string, arg: any, ev: (v: any) => any) {
  const list = mathArguments(op, arg)
  const a = ev(list[0])
  if (binary.has(op)) {
    const b = ev(list[1])
    if (a == null || b == null) return null
    const pow = op === '$pow'
    check(numeric(a), 'Expected a numeric first operand', pow ? 28762 : 28756)
    check(numeric(b), 'Expected a numeric second operand', pow ? 28763 : 28757)
    return pow ? power(a, b) : logarithm(a, b)
  }
  if (a == null) return null
  if (op === '$round' || op === '$trunc') {
    check(numeric(a), 'Expected numeric value for ' + op, 51081)
    const p = list.length === 2 ? ev(list[1]) : 0
    return p == null ? null : rounded(op, a, precision(p))
  }
  check(numeric(a), 'Expected numeric value for ' + op, 28765)
  const x = Number(a)
  switch (op) {
    case '$abs': {
      if (a instanceof Decimal128) return Decimal128.fromString(String(a).replace(/^-/, ''))
      if (type(a) === 'double') return double(Math.abs(x))
      const n = BigInt(String(a))
      check(n !== -9223372036854775808n, 'Cannot take absolute value of minimum long', 28680)
      if (type(a) === 'long' || n === -2147483648n) return new Long(n < 0n ? -n : n)
      return Math.abs(x)
    }
    case '$ceil':
    case '$floor':
      if (a instanceof Decimal128) return quantize(a, 0, op)
      if (type(a) !== 'double') return a
      return double(op === '$ceil' ? Math.ceil(x) : Math.floor(x))
    case '$sqrt':
      if (a instanceof Decimal128) return decimalSqrt(a)
      check(!(x < 0), 'Negative square root', 28714)
      return double(Math.sqrt(x))
    case '$exp':
      return a instanceof Decimal128 ? decimalExp(a) : double(binaryExp(x))
    case '$ln':
    case '$log10':
      if (a instanceof Decimal128 && compare(a, 0) > 0)
        return decimalLog(a, op === '$ln' ? undefined : Decimal128.fromString('10'))
      check(!(x <= 0), 'Expected a positive logarithm argument', op === '$ln' ? 28766 : 28761)
      return double(binaryLog(x, op === '$log10'))
  }
}
