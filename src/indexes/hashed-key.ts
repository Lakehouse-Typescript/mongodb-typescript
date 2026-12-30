import { MD5 } from '../security/md5.js'
import { Code, Decimal128, Long, serialize } from '../bson/bson.js'
import { decimalInteger } from '../expressions/convert-numeric.js'
import { ExpressionArray } from '../expressions/expression-array.js'
import { check, family } from '../values.js'

const canonical: Record<string, number> = {
  minKey: -1,
  missing: 0,
  null: 5,
  number: 10,
  string: 15,
  object: 20,
  array: 25,
  binData: 30,
  objectId: 35,
  bool: 40,
  date: 45,
  timestamp: 47,
  regex: 50,
  dbPointer: 55,
  javascript: 60,
  javascriptWithScope: 65,
  maxKey: 127,
}
const encoder = new TextEncoder()
const lo = -(1n << 63n),
  hi = (1n << 63n) - 1n
function normalized(value: any) {
  if (value instanceof Long) return value.toBigInt()
  if (typeof value === 'bigint') return BigInt.asIntN(64, value)
  const n = Number(value)
  if (Number.isNaN(n)) return 0n
  if (value instanceof Decimal128) {
    if (!Number.isFinite(n)) return n < 0 ? lo : hi
    const v = decimalInteger(value, 'nearest', 2)
    return v < lo ? lo : v > hi ? hi : v
  }
  // The exact double +2^63 historically wraps to the minimum int64.
  if (n === 2 ** 63 || n <= -(2 ** 63)) return lo
  return n > 2 ** 63 ? hi : BigInt(Math.trunc(n))
}
export function hashedIndexKey(input: any): Long {
  const digest = new MD5()
  digest.int(0)
  function element(value: any, depth: number, name?: string) {
    check(depth <= 200, 'Maximum BSON nesting depth exceeded')
    const kind = family(value)
    digest.int(canonical[kind])
    if (name !== undefined) {
      digest.raw(encoder.encode(name))
      digest.byte(0)
    }
    if (kind === 'number') {
      const v = normalized(value)
      digest.int(Number(BigInt.asIntN(32, v)))
      digest.int(Number(v >> 32n))
    } else if (kind === 'object' || kind === 'array' || kind === 'javascriptWithScope') {
      if (value instanceof Code) {
        digest.raw(encoder.encode(value.code))
        digest.byte(0)
        value = value.scope
      }
      if (Array.isArray(value)) {
        let i = 0
        for (const child of value) {
          if (child === undefined && value instanceof ExpressionArray) continue
          element(child ?? null, depth + 1, String(i++))
        }
      } else {
        for (const key of Object.keys(value))
          if (value[key] !== undefined) element(value[key], depth + 1, key)
      }
      digest.int(0)
    } else if (kind === 'string') {
      const bytes = encoder.encode(String(value))
      digest.int(bytes.length + 1)
      digest.raw(bytes)
      digest.byte(0)
    } else if (kind === 'bool') digest.byte(+value)
    else if (kind !== 'null' && kind !== 'minKey' && kind !== 'maxKey') {
      // Strip the document length, tag, empty field name and document terminator.
      digest.raw(serialize({ '': value }).subarray(6, -1))
    }
  }
  element(input ?? null, 0)
  return digest.low64()
}
