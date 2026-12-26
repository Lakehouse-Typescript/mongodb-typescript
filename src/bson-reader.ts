import { codecDepth } from './bson-depth.js'
import {
  Binary,
  BSONError,
  BSONRegExp,
  BSONSymbol,
  Code,
  DBPointer,
  Decimal128,
  Double,
  Int32,
  Long,
  MaxKey,
  MinKey,
  ObjectId,
  Timestamp,
  UUID,
  validate,
  type Document,
} from './bson-types.js'
import { fromMillis } from './bson-date.js'
import type { DeserializeOptions } from './bson.js'
const decoder = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true })
export class WireDepthError extends BSONError {
  constructor(path: string[]) {
    super(
      "BSONObj exceeds maximum nested object depth in element with field name '" +
        path.join('.') +
        "' in object with unknown _id",
    )
  }
}
export class BSONReader {
  private readonly path?: string[]
  view: DataView
  offset = 0
  limit: number
  constructor(
    readonly bytes: Uint8Array,
    readonly options: DeserializeOptions,
    readonly maxDepth?: number,
    readonly codecLimit = codecDepth,
  ) {
    if (maxDepth !== undefined) this.path = []
    this.view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength)
    this.limit = bytes.length
  }
  take(size: number) {
    const start = this.offset
    validate(size >= 0 && start + size <= this.limit, 'Truncated BSON value')
    this.offset += size
    return start
  }
  raw(n: number) {
    return this.bytes.subarray(this.take(n), this.offset)
  }
  int() {
    return this.view.getInt32(this.take(4), true)
  }
  byte() {
    return this.bytes[this.take(1)]
  }
  string(cstring = false) {
    const size = cstring ? this.bytes.indexOf(0, this.offset) - this.offset + 1 : this.int()
    validate(size > 0, 'Invalid string length')
    const data = this.raw(size)
    validate(data[size - 1] === 0, 'String terminator expected')
    try {
      return decoder.decode(data.subarray(0, -1))
    } catch {
      throw new BSONError('Invalid UTF-8')
    }
  }
  doc(depth: number, array = false): Document {
    if (this.maxDepth !== undefined && depth > this.maxDepth)
      throw new WireDepthError(this.path!.slice(0, depth))
    validate(depth < this.codecLimit, 'BSON depth limit exceeded')
    const prev = this.limit
    const end = this.offset + this.int()
    validate(end > this.offset && end <= prev, 'Invalid BSON document size')
    this.limit = end - 1
    const out: Document = array ? [] : {}
    while (this.offset < this.limit) {
      const tag = this.byte(),
        k = this.string(true)
      if (this.path) this.path[depth] = k
      const v = this.value(tag, depth)
      if (array) out.push(v)
      else
        Object.defineProperty(out, k, {
          value: v,
          enumerable: true,
          writable: true,
          configurable: true,
        })
    }
    this.limit = prev
    validate(this.byte() === 0, 'Invalid document terminator')
    return out
  }
  value(tag: number, depth: number): any {
    const {
      promoteValues = true,
      promoteLongs = true,
      bsonRegExp = false,
      useBigInt64 = false,
      preserveDoubles = false,
    } = this.options
    switch (tag) {
      case 1: {
        const n = this.view.getFloat64(this.take(8), true)
        const integral =
          Number.isInteger(n) && n >= -2147483648 && n <= 2147483647 && !Object.is(n, -0)
        return !promoteValues ||
          preserveDoubles === true ||
          (preserveDoubles === 'integral' && integral)
          ? new Double(n)
          : n
      }
      case 2:
        return this.string()
      case 3:
      case 4:
        return this.doc(depth + 1, tag === 4)
      case 5: {
        let n = this.int()
        const sub = this.byte()
        if (sub === 2) {
          n -= 4
          validate(n === this.int(), 'Invalid legacy binary length')
        }
        const bytes = this.raw(n)
        return sub === 4 && n === 16 ? new UUID(bytes) : new Binary(bytes, sub)
      }
      case 6:
        return undefined
      case 7:
        return new ObjectId(this.raw(12))
      case 8: {
        const n = this.byte()
        validate(n < 2, 'Invalid boolean')
        return !!n
      }
      case 9:
        return fromMillis(this.view.getBigInt64(this.take(8), true))
      case 10:
        return null
      case 11: {
        const pattern = this.string(true),
          flags = this.string(true)
        if (bsonRegExp || /[lx]/.test(flags)) return new BSONRegExp(pattern, flags)
        try {
          return new RegExp(pattern, flags)
        } catch {
          return new BSONRegExp(pattern, flags)
        }
      }
      case 12:
        return new DBPointer(this.string(), new ObjectId(this.raw(12)))
      case 13:
        return new Code(this.string())
      case 14:
        return new BSONSymbol(this.string())
      case 15: {
        const end = this.offset + this.int()
        if (this.path) this.path[depth + 1] = ''
        const code = this.string(),
          scope = this.doc(depth + (this.path ? 2 : 1))
        validate(this.offset === end, 'Invalid code scope size')
        return new Code(code, scope)
      }
      case 16:
        return promoteValues ? this.int() : new Int32(this.int())
      case 17:
        return new Timestamp(this.view.getBigUint64(this.take(8), true))
      case 18: {
        const n = this.view.getBigInt64(this.take(8), true)
        if (useBigInt64) return n
        return promoteLongs && promoteValues && Number.isSafeInteger(Number(n))
          ? Number(n)
          : new Long(n)
      }
      case 19:
        return new Decimal128(this.raw(16))
      case 127:
        return new MaxKey()
      case 255:
        return new MinKey()
      default:
        throw new BSONError('Unknown BSON tag ' + tag)
    }
  }
}
