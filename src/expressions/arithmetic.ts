import { doubleDecimal } from '../bson/double-decimal.js'
import { Decimal128, Double, Long } from '../bson/bson.js'
import { check, numberParts, numeric, type } from '../values.js'

type Op = '$add' | '$subtract' | '$multiply' | '$divide' | '$mod'
const abs = (n: bigint) => (n < 0n ? -n : n)
const power = (exp: number) => 10n ** BigInt(exp)
export function decimalResult(
  coefficient: bigint,
  exp: number,
  sticky = false,
  negativeZero = false,
) {
  const negative = coefficient < 0n || (coefficient === 0n && negativeZero)
  let n = abs(coefficient)
  const drop = Math.max(0, String(n).length - 34, -6176 - exp)
  if (drop) {
    const divisor = power(drop)
    const twice = 2n * (n % divisor)
    n /= divisor
    // Decimal128 rounds halfway values to the nearest even coefficient.
    if (twice > divisor || (twice === divisor && (sticky || n % 2n !== 0n))) n++
    exp += drop
    if (n === power(34)) {
      n /= 10n
      exp++
    }
  }
  const sign = negative ? '-' : ''
  if (n && exp + String(n).length > 6145) return Decimal128.fromString(sign + 'Infinity')
  return Decimal128.fromString(sign + n + 'E' + exp)
}
function decimal(op: Op, a: any, b: any): Decimal128 {
  const leftValue = type(a) === 'double' ? doubleDecimal(Number(a)) : a
  const rightValue = type(b) === 'double' ? doubleDecimal(Number(b)) : b
  const as = String(leftValue),
    bs = String(rightValue)
  if (/Infinity|NaN/.test(as) || /Infinity|NaN/.test(bs)) {
    // For sums and products involving infinity, only the other operand's
    // sign and zero status matter. Finite decimals can exceed double range.
    const operand = (value: string) =>
      (op === '$add' || op === '$subtract' || op === '$multiply') && !/Infinity|NaN/.test(value)
        ? Number(numberParts(value).digits)
        : Number(value)
    return Decimal128.fromString(String(floating(op, operand(as), operand(bs))))
  }
  const x = numberParts(as),
    y = numberParts(bs)
  if (op === '$multiply')
    return decimalResult(
      x.digits * y.digits,
      x.exp + y.exp,
      false,
      as.startsWith('-') !== bs.startsWith('-'),
    )
  if (op === '$divide') {
    check(y.digits !== 0n, 'Division by zero', 2)
    const shift = 36 + String(abs(y.digits)).length - String(abs(x.digits)).length
    const scaled = x.digits * power(shift)
    let quotient = scaled / y.digits
    let exp = x.exp - y.exp - shift
    const remainder = scaled % y.digits
    if (!remainder)
      while (exp < x.exp - y.exp && quotient % 10n === 0n) {
        exp++
        quotient /= 10n
      }
    return decimalResult(quotient, exp, remainder !== 0n)
  }
  const exp = Math.min(x.exp, y.exp)
  const left = x.digits * power(x.exp - exp),
    right = y.digits * power(y.exp - exp)
  if (op === '$mod') check(right !== 0n, 'Cannot mod by zero', 5733415)
  return decimalResult(
    op === '$add' ? left + right : op === '$subtract' ? left - right : left % right,
    exp,
    false,
    left === 0n && as.startsWith('-') && (op === '$mod' || bs.startsWith('-') === (op === '$add')),
  )
}
function floating(op: Op, x: number, y: number) {
  switch (op) {
    case '$add':
      return x + y
    case '$subtract':
      return x - y
    case '$multiply':
      return x * y
    case '$divide':
      check(y !== 0, 'Division by zero', 2)
      return x / y
    case '$mod':
      check(y !== 0, 'Cannot mod by zero', 16610)
      return x % y
  }
}
export function double(n: number) {
  return type(n) === 'int' ? new Double(n) : n
}
export function arithmetic(
  op: Op,
  a: any,
  b: any,
  update = false,
): number | Long | Double | Decimal128 {
  check(numeric(a) && numeric(b), 'Expected numeric inputs for ' + op, 14)
  if (a instanceof Decimal128 || b instanceof Decimal128) return decimal(op, a, b)
  if (op === '$divide' || type(a) === 'double' || type(b) === 'double')
    return double(floating(op, Number(a), Number(b)))
  const x = BigInt(String(a)),
    y = BigInt(String(b))
  if (op === '$mod') check(y !== 0n, 'Cannot mod by zero', 16610)
  const n = op === '$add' ? x + y : op === '$subtract' ? x - y : op === '$multiply' ? x * y : x % y
  if (n < BigInt('-9223372036854775808') || n > 9223372036854775807n) {
    check(!update, 'Integer overflow', 2)
    return Number(n)
  }
  if (type(a) === 'long' || type(b) === 'long' || n < -2147483648n || n > 2147483647n)
    return new Long(n)
  return Number(n)
}
