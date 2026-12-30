import { Decimal128, Long } from '../bson/bson.js'
import { decimalResult, double } from '../expressions/arithmetic.js'
import { check, compare, numberParts } from '../values.js'

// Renard and IEC preferred numbers, expressed as integral significands.
// MongoDB 8.0's R80 selector uses the intermediate Renard values.
const preferred: Record<string, number[]> = {
  R5: [10, 16, 25, 40, 63],
  R10: [100, 125, 160, 200, 250, 315, 400, 500, 630, 800],
  R20: [
    100, 112, 125, 140, 160, 180, 200, 224, 250, 280, 315, 355, 400, 450, 500, 560, 630, 710, 800,
    900,
  ],
  R40: [
    100, 106, 112, 118, 125, 132, 140, 150, 160, 170, 180, 190, 200, 212, 224, 236, 250, 265, 280,
    300, 315, 355, 375, 400, 425, 450, 475, 500, 530, 560, 600, 630, 670, 710, 750, 800, 850, 900,
    950,
  ],
  R80: [
    103, 109, 115, 122, 128, 136, 145, 155, 165, 175, 185, 195, 206, 218, 230, 243, 258, 272, 290,
    307, 325, 345, 365, 387, 412, 437, 462, 487, 515, 545, 575, 615, 650, 690, 730, 775, 825, 875,
    925, 975,
  ],
  '1-2-5': [10, 20, 50],
  E6: [10, 15, 22, 33, 47, 68],
  E12: [10, 12, 15, 18, 22, 27, 33, 39, 47, 56, 68, 82],
  E24: [
    10, 11, 12, 13, 15, 16, 18, 20, 22, 24, 27, 30, 33, 36, 39, 43, 47, 51, 56, 62, 68, 75, 82, 91,
  ],
}
for (const n of [48, 96, 192])
  preferred['E' + n] = Array.from({ length: n }, (_, i) =>
    n === 192 && i === 185 ? 920 : Math.round(100 * 10 ** (i / n)),
  )

function power(value: any, up: boolean) {
  const x = Number(value)
  if (!x || !Number.isFinite(x)) return value
  let e: number
  if (value instanceof Long || typeof value === 'bigint') {
    const n = BigInt(String(value))
    e = n.toString(2).length - 1
    if (up) e++
    else if (n === 1n << BigInt(e)) e--
  } else e = up ? Math.floor(Math.log2(x)) + 1 : Math.ceil(Math.log2(x)) - 1
  if (value instanceof Decimal128) {
    const digits = e < 0 ? 5n ** BigInt(-e) : 2n ** BigInt(e)
    const pad = Math.max(0, 34 - String(digits).length)
    return decimalResult(digits * 10n ** BigInt(pad), Math.min(0, e) - pad)
  }
  if (e >= 31 && e < 63) return new Long(1n << BigInt(e))
  return 2 ** e
}
function decimalBound(value: Decimal128, base: number[], up: boolean) {
  const { digits, exp } = numberParts(value)
  const size = String(base[0]).length
  const scale = String(digits).length + exp - size
  const at = (i: number, offset = 0) => {
    // Multiplication by a positive power of ten retains the original scale.
    const pad = Math.min(34 - size, 15 - size + Math.max(scale + offset, 0))
    return decimalResult(BigInt(base[i]) * 10n ** BigInt(pad), scale + offset - pad)
  }
  const i = base.findIndex((_, index) => compare(at(index), value) >= (up ? 1 : 0))
  if (up) return i < 0 ? at(0, 1) : at(i)
  return i === 0 ? at(base.length - 1, -1) : at((i < 0 ? base.length : i) - 1)
}
function preferredBound(value: any, base: number[], up: boolean) {
  const x = Number(value)
  if (!x || !Number.isFinite(x)) return value
  if (value instanceof Decimal128) return decimalBound(value, base, up)
  // Scale one decade at a time to retain the server's binary rounding at
  // boundaries such as 6.3. The next bucket starts at this exact same value.
  let scale = 1
  const first = base[0],
    last = base.at(-1)!
  while (up ? x >= last * scale : x > last * scale) {
    const prior = last * scale
    scale *= 10
    if (up ? x < first * scale : x <= first * scale) return double(up ? first * scale : prior)
  }
  while (up ? x < first * scale : x <= first * scale) {
    const prior = first * scale
    scale /= 10
    if (up ? x >= last * scale : x > last * scale) return double(up ? prior : last * scale)
  }
  const index = base.findIndex((n) => (up ? n * scale > x : n * scale >= x))
  return double(base[up ? index : index - 1] * scale)
}
export function rounder(name: unknown) {
  check(typeof name === 'string', 'Expected granularity name', 40261)
  if (name === 'POWERSOF2') return power
  check(Object.hasOwn(preferred, name), 'Unknown granularity ' + name, 40257)
  return (v: any, up: boolean) => preferredBound(v, preferred[name], up)
}
