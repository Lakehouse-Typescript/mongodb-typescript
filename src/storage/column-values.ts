import {
  Binary,
  BSONError,
  Code,
  Decimal128,
  Double,
  Long,
  ObjectId,
  Timestamp,
  UUID,
  validate,
  serialize,
} from '../bson/bson.js'
import { dateMillis, fromMillis } from '../bson/bson-date.js'
import { type } from '../values.js'

const utf8 = new TextEncoder()
const text = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true })
const floats = new DataView(new ArrayBuffer(8))
const scales = [1, 10, 100, 10000, 100000000]
const oidOrder = [11, 3, 10, 2, 9, 1, 0]
function little(bytes: Uint8Array) {
  let n = 0n
  for (let i = bytes.length - 1; i >= 0; i--) n = (n << 8n) | BigInt(bytes[i])
  return n
}
function bytes(n: bigint, len: number) {
  const result = new Uint8Array(len)
  for (let i = 0; i < len; i++) {
    result[i] = Number(n & 255n)
    n >>= 8n
  }
  return result
}
function doubleBits(n: number, scale: number) {
  if (scale === 0) {
    floats.setFloat64(0, n, true)
    return floats.getBigInt64(0, true)
  }
  const factor = scales[scale - 1]
  const encoded = Math.round(n * factor)
  if (Number.isSafeInteger(encoded) && Object.is((encoded || 0) / factor, n)) return BigInt(encoded)
}
export function scaleFor(a: number, b: number) {
  for (let scale = 1; scale <= scales.length; scale++)
    if (doubleBits(a, scale) !== undefined && doubleBits(b, scale) !== undefined) return scale
  return 0
}
function numerical(v: any, kind: string, scale: number) {
  switch (kind) {
    case 'int':
      return BigInt(Number(v))
    case 'timestamp':
    case 'long':
      return typeof v === 'bigint' ? v : (v.toBigInt() as bigint)
    case 'date':
      return dateMillis(v)
    case 'double':
      return doubleBits(Number(v), scale)
    case 'bool':
      return v ? 1n : 0n
    case 'objectId':
      return little(Uint8Array.from(oidOrder, (i) => v.id[i]))
    case 'decimal':
      return little(v.bytes)
    case 'binData': {
      const data = v instanceof Binary ? v.buffer : v
      if (data.length <= 16) return little(data)
      break
    }
    case 'javascript':
    case 'string': {
      const str = kind === 'string' ? v : v.code
      if (str.length > 16 || str.startsWith('\0')) break
      const data = utf8.encode(str)
      if (data.length <= 16) return little(data.reverse())
    }
  }
}
function materialize(previous: any, kind: string, n: bigint, scale: number) {
  switch (kind) {
    case 'int':
      return Number(BigInt.asIntN(32, n))
    case 'long':
      return new Long(n)
    case 'timestamp':
      return new Timestamp(BigInt.asUintN(64, n))
    case 'date':
      return fromMillis(n)
    case 'bool':
      return n !== 0n
    case 'double': {
      floats.setBigInt64(0, n, true)
      const x = scale ? Number(n) / scales[scale - 1] : floats.getFloat64(0, true)
      return type(x) === 'int' ? new Double(x) : x
    }
    case 'objectId': {
      const id = new ObjectId(previous)
      for (const i of oidOrder) {
        id.id[i] = Number(n & 255n)
        n >>= 8n
      }
      return id
    }
    case 'decimal':
      return new Decimal128(bytes(n, 16))
    case 'binData': {
      validate(previous.buffer.length <= 16, 'Invalid binary delta')
      const data = bytes(n, previous.buffer.length)
      return previous instanceof UUID ? new UUID(data) : new Binary(data, previous.sub_type)
    }
    case 'string':
    case 'javascript': {
      const data = bytes(n, 16).reverse()
      const start = data.findIndex((x) => x !== 0)
      const s = start < 0 ? '' : text.decode(data.subarray(start))
      return kind === 'string' ? s : new Code(s)
    }
    default:
      throw new BSONError('Invalid delta type')
  }
}
function same(a: Uint8Array, b: Uint8Array) {
  return a.length === b.length && a.every((v, i) => v === b[i])
}
export function literal(v: any) {
  return serialize({ '': v }).subarray(4, -1)
}
// Scalar streams have independent predictors. A missing field consumes a
// position without touching either the previous value or the previous step.
export class Predictor {
  kind: string
  readonly width: number
  readonly second: boolean
  step = 0n
  constructor(public value: any) {
    this.kind = type(value)
    this.width = ['decimal', 'binData', 'string', 'javascript'].includes(this.kind) ? 128 : 64
    this.second = ['date', 'objectId', 'timestamp'].includes(this.kind)
  }
  delta(value: any, scale: number): bigint | undefined {
    if (this.kind !== type(value)) return
    const prev = this.value
    if (this.kind === 'objectId' && !same(prev.id.subarray(4, 9), value.id.subarray(4, 9))) return
    if (
      this.kind === 'binData' &&
      (prev.sub_type !== value.sub_type || prev.buffer.length !== value.buffer.length)
    )
      return
    let a = numerical(prev, this.kind, scale)
    const b = numerical(value, this.kind, scale)
    // An unencodable string literal seeds the 128-bit predictor at zero.
    // The next empty string still needs a literal because a zero delta repeats.
    if (a === undefined && (this.kind === 'string' || this.kind === 'javascript') && b !== 0n)
      a = 0n
    if (a === undefined || b === undefined) {
      if (same(literal(prev), literal(value))) return 0n
      return
    }
    const step = BigInt.asIntN(this.width, b - a)
    const delta = BigInt.asIntN(this.width, step - this.step)
    if (this.second) this.step = step
    this.value = value
    return delta < 0n ? -2n * delta - 1n : 2n * delta
  }
  read(code: bigint, scale: number) {
    validate(this.kind === 'double' || !scale, 'Unexpected scaling on a BSON column')
    if (!this.second && code === 0n) return this.value
    const numeric = numerical(this.value, this.kind, scale)
    validate(
      numeric !== undefined || this.kind === 'string' || this.kind === 'javascript',
      'Invalid BSON column delta',
    )
    const delta = code & 1n ? -(code >> 1n) - 1n : code >> 1n
    const step = BigInt.asIntN(this.width, delta + this.step)
    if (this.second) this.step = step
    const n = BigInt.asIntN(this.width, (numeric ?? 0n) + step)
    return (this.value = materialize(this.value, this.kind, n, scale))
  }
}
