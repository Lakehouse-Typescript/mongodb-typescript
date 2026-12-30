import { arithmetic, decimalResult } from '../expressions/arithmetic.js'
import { Decimal128 } from './bson.js'
import { binarySignificand, doubleDecimal } from './double-decimal.js'
import { check, compare, numberParts, type } from '../values.js'

const decimal = Decimal128.fromString
const magnitude = (n: bigint) => (n < 0n ? -n : n)
const ten = (places: number) => 10n ** BigInt(places)
const zero = () => decimal('0E-6176')
const one = () => decimal('1.' + '0'.repeat(33))
const special = (v: Decimal128) => /NaN|Infinity/.test(String(v))
export function asDecimal(v: any) {
  return v instanceof Decimal128
    ? v
    : type(v) === 'double'
      ? doubleDecimal(Number(v))
      : decimal(String(v))
}

type Rounding = '$round' | '$trunc' | '$floor' | '$ceil'
export function quantize(v: Decimal128, places: number, op: Rounding) {
  const integral = op === '$ceil' || op === '$floor'
  if (special(v)) return integral ? decimal('NaN') : v
  const { digits, exp } = numberParts(v)
  const negative = String(v).startsWith('-')
  let n = magnitude(digits)
  let target = -places
  if (n) {
    // A finer quantum than the 34-digit coefficient allows leaves the
    // normalized value intact. Ceil and floor require an exponent of zero.
    const finest = exp + String(n).length - 34
    if (integral && finest > 0) return decimal('NaN')
    target = Math.max(target, finest)
    if (exp >= target) n *= ten(exp - target)
    else {
      const divisor = ten(target - exp)
      const remainder = n % divisor
      n /= divisor
      if (op === '$round') {
        const twice = remainder * 2n
        if (twice > divisor || (twice === divisor && n % 2n)) n++
      } else if (integral && remainder && negative === (op === '$floor')) n++
    }
  }
  return decimal((negative ? '-' : '') + n + 'E' + target)
}

function root(n: bigint) {
  if (n < 2n) return n
  let x = 1n << BigInt(Math.ceil(n.toString(2).length / 2))
  for (;;) {
    const y = (x + n / x) / 2n
    if (y >= x) return x
    x = y
  }
}
export function decimalSqrt(v: Decimal128) {
  check(String(v) === 'NaN' || compare(v, 0) >= 0, 'Negative square root', 28714)
  if (special(v)) return v
  let { digits, exp } = numberParts(v)
  if (exp % 2) {
    digits *= 10n
    exp--
  }
  exp /= 2
  if (!digits) return decimal((String(v).startsWith('-') ? '-' : '') + '0E' + exp)
  const exact = root(digits)
  if (exact * exact === digits) return decimal(exact + 'E' + exp)
  // Keep guard digits and the nonzero tail when rounding an irrational root.
  return decimalResult(root(digits * ten(70)), exp - 35, true)
}

// Fixed-point intermediates retain extra digits for logarithms near one and
// for exponentiation of inputs outside the range of a JavaScript number.
const places = 96
const unit = ten(places)
function scaled(n: bigint, exp: number) {
  return exp >= 0 ? n * ten(exp) : n / ten(-exp)
}
function lnMantissa(m: bigint) {
  // ln(m) = 2 atanh((m-1)/(m+1)) with 1 <= m <= 2.
  const t = ((m - unit) * unit) / (m + unit)
  const square = (t * t) / unit
  let sum = 0n,
    term = t
  for (let i = 1n; term; i += 2n) {
    sum += term / i
    term = (term * square) / unit
  }
  return sum * 2n
}
const ln2 = lnMantissa(2n * unit)
const ln10 = lnMantissa((5n * unit) / 4n) + 3n * ln2
// Round to a binary128 significand (113 bits) and convert back to the
// caller's fixed-point scale. The reference decimal library uses binary128
// intermediates for transcendental functions.
function quad(value: bigint, exp = -places, truncate = false) {
  if (!value) return 0n
  const v = magnitude(value)
  let top = exp > 0 ? ten(exp) : 1n
  let bottom = exp < 0 ? ten(-exp) : 1n
  const product = v * top
  let power = product.toString(2).length - bottom.toString(2).length
  if (power < 0 ? product << BigInt(-power) < bottom : product < bottom << BigInt(power)) power--
  power -= 112
  if (power < 0) top <<= BigInt(-power)
  else bottom <<= BigInt(power)
  const x = v * top
  let q = x / bottom
  const r = (x % bottom) * 2n
  if (!truncate && (r > bottom || (r === bottom && q % 2n))) q++
  const result = (q * bottom + top / 2n) / top
  return value < 0n ? -result : result
}

function logScaled(m: bigint, scale: number) {
  let result = BigInt(scale) * ln10
  while (m >= unit * 2n) {
    m /= 2n
    result += ln2
  }
  return result + lnMantissa(m)
}
function normalized(v: Decimal128) {
  const { digits, exp } = numberParts(v)
  const n = magnitude(digits)
  const shift = String(n).length - 1
  return { m: n * ten(places - shift), scale: exp + shift }
}

function directLog(v: Decimal128, base?: 2 | 10) {
  if (special(v)) return v
  let { m, scale } = normalized(v)
  // Rescale very large and very small exponents to fit binary128.
  const offset = scale > 4464 ? 4464 : scale < -4464 ? -4464 : 0
  scale -= offset
  const q = quad(m, scale - places)
  const natural = logScaled(q, scale)
  let result = quad(base === 2 ? (natural * unit) / ln2 : natural)
  if (scale === 0 || scale === -1) {
    const input = scale === 0 ? m : m / 10n
    const rounded = scale === 0 ? q : q / 10n
    if (magnitude(rounded - unit) < unit / 2n) {
      let loss = rounded - unit - quad(input - unit)
      if (base === 2) loss = quad((loss * quad((unit * unit) / ln2)) / unit)
      result = quad(result - quad((loss * unit) / rounded))
    }
  }
  if (base === 10) result = quad((result * quad((unit * unit) / ln10)) / unit)
  if (offset) {
    const perDecade = base === 10 ? unit : base === 2 ? (ln10 * unit) / ln2 : ln10
    result = quad(result + quad(BigInt(offset) * perDecade))
  }
  if (result % unit === 0n) return decimal(String(result / unit))
  return decimalResult(result, -places)
}

export function decimalLog(v: Decimal128, base?: Decimal128) {
  if (!base) return directLog(v)
  if (!compare(base, 2)) return directLog(v, 2)
  if (!compare(base, 10)) return directLog(v, 10)
  const a = directLog(v),
    b = directLog(base)
  if (String(b) === 'Infinity' && !special(a))
    return decimal(compare(a, 0) < 0 ? '-0E-6176' : '0E-6176')
  if (!compare(a, 0) && compare(b, 0) < 0) return decimal('-0E' + -numberParts(b).exp)
  return arithmetic('$divide', a, b) as Decimal128
}

function expParts(n: bigint) {
  const shift = n / ln10
  // Reduce the remainder before evaluating exp, then square six times.
  const r = (n - shift * ln10) / 64n
  let sum = unit,
    term = unit
  for (let i = 1n; term; i++) {
    term = (term * r) / (unit * i)
    sum += term
  }
  for (let i = 0; i < 6; i++) sum = (sum * sum) / unit
  return { sum, exp: Number(shift) - places }
}

function exponential(n: bigint, baseTwo = false) {
  const factor = baseTwo ? ln2 : unit
  const exponent = (n * factor) / unit
  if (exponent > unit * 14200n) return decimal('Infinity')
  if (exponent < -unit * 14300n) return zero()
  if (!n) return decimal('1')
  // Split toward zero so the residual has the same sign as the input.
  const high = quad(n, -places, true)
  const split = high > 11000n * unit ? 11000n : high < -11000n * unit ? -11000n : 0n
  const { sum, exp } = expParts(((high - split * unit) * factor) / unit)
  const term = quad(sum, exp)
  const slope = baseTwo ? quad((term * quad(ln2)) / unit, exp) : term
  const corrected = quad(term + quad((slope * (n - high)) / unit, exp), exp)
  const value = exp === -places && corrected === unit ? decimal('1') : decimalResult(corrected, exp)
  if (!split) return value
  // The reference library scales tiny results with its downward-rounded
  // Decimal128 constant for exp(-11000).
  if (split < 0n && !baseTwo)
    return arithmetic(
      '$multiply',
      value,
      decimal('5.763669429168183696272822960961269E-4778'),
    ) as Decimal128
  const scale = expParts(split * factor)
  return arithmetic('$multiply', value, decimalResult(scale.sum, scale.exp)) as Decimal128
}
function fixed(v: Decimal128) {
  const { digits, exp } = numberParts(v)
  return scaled(digits, places + exp)
}
export function decimalExp(v: Decimal128) {
  if (special(v)) return String(v) === '-Infinity' ? decimal('0') : v
  return exponential(fixed(v))
}
function signed(v: Decimal128, negative: boolean) {
  if (!negative || !compare(v, 0)) return v
  return decimal('-' + v)
}
function normalizedPower(v: Decimal128) {
  if (special(v)) return v
  const { digits, exp } = numberParts(v)
  if (!digits) return zero()
  const padding = Math.min(34 - String(magnitude(digits)).length, exp + 6176)
  return decimalResult(digits * ten(padding), exp - padding)
}
export function decimalPower(x: Decimal128, y: Decimal128) {
  const a = String(x),
    b = String(y)
  const isZero = compare(x, 0) === 0
  check(!isZero || !b.startsWith('-'), 'Zero raised to a negative power', 28764)
  // MongoDB 8.0.12 routes base ten to exp10, which returns zero for ±0.
  if (!compare(y, 0)) return !compare(x, 10) ? zero() : one()
  if (!compare(x, 1)) return one()
  if (a === 'NaN' || b === 'NaN') return decimal('NaN')
  if (isZero) return zero()
  if (special(y)) {
    const diff = compare(decimal(a.replace(/^-/, '')), 1)
    if (!diff) return one()
    return diff > 0 !== b.startsWith('-') ? decimal('Infinity') : zero()
  }
  const { digits, exp } = numberParts(y)
  const integer = scaled(digits, exp)
  const whole = exp >= 0 || integer * ten(-exp) === digits
  const negative = a.startsWith('-') && whole && integer % 2n !== 0n
  if (special(x)) return signed(digits > 0n ? decimal('Infinity') : zero(), negative)
  if (a.startsWith('-') && !whole) return decimal('NaN')
  const { m, scale } = normalized(x)
  const log = logScaled(m, scale)
  let product = scaled(log * digits, exp)
  if (product > 14200n * unit || product < -14300n * unit) return exponential(product)
  if (!compare(x, 2)) return normalizedPower(exponential(fixed(y), true))
  if (!compare(x, 10)) {
    const k = fixed(quantize(y, 0, '$round')) / unit
    const fraction = quad(fixed(y) - k * unit)
    const parts = expParts((fraction * ln10) / unit)
    return normalizedPower(decimalResult(quad(parts.sum, parts.exp), parts.exp + Number(k)))
  }
  // A leading logarithm with 28 fractional digits controls the exponent.
  // Correct the rounded result once with the remaining logarithm bits.
  const place = ten(places - 28)
  let leading = (log / place) * place
  if (magnitude(log) / place < 2n * (1n << 64n)) {
    // Very close to one, the reference uses log1p through degree four.
    // Preserve the signed rounding residual for large exponents.
    const t = scaled(m, scale) - unit
    const square = (t * t) / unit
    const cube = (square * t) / unit
    const tail = -square / 2n + cube / 3n - (cube * t) / (4n * unit)
    leading = fixed(decimalResult(t + tail, -places))
    const residual = leading - t - tail
    product = scaled((leading + residual) * digits, exp)
  }
  const main = scaled(leading * digits, exp)
  const high = fixed(decimalResult(main, -places))
  const v = exponential(high)
  if (special(v)) return v
  const parts = numberParts(v)
  const corrected = decimalResult(parts.digits * (unit + product - high), parts.exp - places)
  return signed(normalizedPower(corrected), negative)
}

// Round each natural logarithm to binary64 before taking a ratio. This also
// avoids different last bits from the host runtime's log approximation.
export function binaryLog(value: number, baseTen = false) {
  if (!Number.isFinite(value) || value <= 0 || value === 1) return Math.log(value)
  const { mantissa, power } = binarySignificand(value)
  const shift = mantissa.toString(2).length - 1
  const exponent = power + shift
  const m = (mantissa * unit) >> BigInt(shift)
  if (baseTen) {
    // Keep the multiple of log10(2) exact in the high part across the
    // whole binary64 exponent range, then add its tail to log10(m).
    const n = exponent < 0 ? exponent + 1 : exponent
    const high = (ln2 << 41n) / ln10
    const low = (ln2 * unit) / ln10 - ((high * unit) >> 41n)
    const log = lnMantissa(exponent < 0 ? m / 2n : m)
    return (
      n * (Number(high) / 2 ** 41) +
      (n * Number(low + 'E-' + places) + Number(log + 'E-' + places) * Math.LOG10E)
    )
  }
  const log = BigInt(exponent) * ln2 + lnMantissa(m)
  return Number(log + 'E-' + places)
}

export function binaryExp(value: number) {
  if (!Number.isFinite(value) || value < -750 || value > 710) return Math.exp(value)
  const { mantissa, power } = binarySignificand(value)
  const input = (mantissa * unit) << BigInt(power)
  const { sum, exp } = expParts(value < 0 ? -input : input)
  return Number(sum + 'E' + exp)
}
