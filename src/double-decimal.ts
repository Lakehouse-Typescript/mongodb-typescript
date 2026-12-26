import { Decimal128 } from './bson.js'

export function binarySignificand(value: number) {
  const view = new DataView(new ArrayBuffer(8))
  view.setFloat64(0, Math.abs(value))
  const bits = view.getBigUint64(0)
  const exponent = Number(bits >> 52n)
  const mantissa = (bits & ((1n << 52n) - 1n)) + (exponent ? 1n << 52n : 0n)
  const power = (exponent || 1) - 1075
  return { mantissa, power }
}

export function binaryParts(value: number) {
  const { mantissa, power } = binarySignificand(value)
  const coefficient = power < 0 ? mantissa * 5n ** BigInt(-power) : mantissa << BigInt(power)
  return { coefficient, exp: Math.min(0, power) }
}

// MongoDB rounds binary doubles to 15 significant decimal digits, ties to even.
// Preserve trailing zeros in the exponent, including for whole-valued doubles.
export function doubleDecimal(value: number) {
  if (!Number.isFinite(value) || !value)
    return Decimal128.fromString(Object.is(value, -0) ? '-0' : String(value))
  const { coefficient, exp: scale } = binaryParts(value)
  const drop = String(coefficient).length - 15
  let exp = scale + drop
  const divisor = 10n ** BigInt(Math.max(0, drop))
  let digits = (coefficient / divisor) * 10n ** BigInt(Math.max(0, -drop))
  const twice = 2n * (coefficient % divisor)
  if (twice > divisor || (twice === divisor && digits % 2n)) digits++
  if (digits === 1000000000000000n) {
    digits /= 10n
    exp++
  }
  return Decimal128.fromString((value < 0 ? '-' : '') + digits + 'E' + exp)
}
