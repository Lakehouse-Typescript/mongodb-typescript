import { codecDepth } from './bson-depth.js'
import { byteLength } from './utf8.js'
import { ExpressionArray, DistinctArray } from '../expressions/expression-array.js'
import { BSONReader } from './bson-reader.js'
import { dateMillis } from './bson-date.js'
import { driverType, driverValue } from './driver-bson.js'
import {
  Binary,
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
  validate,
  type Document,
} from './bson-types.js'
export * from './bson-types.js'

const utf8 = new TextEncoder()
export interface SerializeOptions {
  ignoreUndefined?: boolean
}
export interface DeserializeOptions {
  promoteLongs?: boolean
  promoteValues?: boolean
  bsonRegExp?: boolean
  useBigInt64?: boolean
  preserveDoubles?: boolean | 'integral'
}
export interface DepthPolicy {
  limit: number
  kind: 'storage' | 'result' | 'codec'
  overflow: () => never
}
// Sizing and encoding share BSON traversal, validation and type selection.
// The sizing pass advances offsets without allocating an output buffer.
class Writer {
  private inScope = false
  bytes?: Uint8Array
  view?: DataView
  offset = 0
  seen = new Set<object>()
  constructor(
    readonly options: SerializeOptions,
    measure = false,
    readonly depth?: DepthPolicy,
  ) {
    if (!measure) {
      this.bytes = new Uint8Array(256)
      this.view = new DataView(this.bytes.buffer)
    }
  }
  reserve(n: number) {
    const at = this.offset
    this.offset += n
    if (this.bytes && this.offset > this.bytes.length) {
      // A large final value still needs the enclosing document terminators.
      const next = new Uint8Array(Math.max(this.bytes.length * 2, this.offset + 256))
      next.set(this.bytes)
      this.bytes = next
      this.view = new DataView(next.buffer)
    }
    return at
  }
  byte(v: number) {
    const i = this.reserve(1)
    if (this.bytes) this.bytes[i] = v
  }
  raw(v: Uint8Array) {
    const i = this.reserve(v.length)
    this.bytes?.set(v, i)
  }
  int(v: number) {
    const i = this.reserve(4)
    this.view?.setInt32(i, v, true)
  }
  long(v: bigint | Long) {
    const i = this.reserve(8)
    this.view?.setBigInt64(i, typeof v === 'bigint' ? v : v.toBigInt(), true)
  }
  string(v: string, cstring = false) {
    if (cstring) validate(!v.includes('\0'), 'Null byte in cstring')
    if (!this.bytes) {
      this.offset += byteLength(v) + (cstring ? 1 : 5)
      return
    }
    if (v.length >= 4096) {
      const length = byteLength(v)
      if (!cstring) this.int(length + 1)
      const offset = this.reserve(length + 1)
      const output = this.bytes.subarray(offset, offset + length)
      const { read, written } = utf8.encodeInto(v, output)
      // A short write would leave a zero byte inside a field name or string.
      if (read < v.length) output.set(utf8.encode(v.slice(read)), written)
      this.bytes[offset + length] = 0
    } else {
      const bytes = utf8.encode(v)
      if (!cstring) this.int(bytes.length + 1)
      this.raw(bytes)
      this.byte(0)
    }
  }
  doc(value: Document) {
    validate(!this.seen.has(value), 'Circular or deeply nested document')
    if (
      this.depth &&
      (!this.inScope || this.depth.kind === 'codec') &&
      this.seen.size >= this.depth.limit
    ) {
      // Storage measures the deepest field. Conversion also counts each
      // object it opens, and only descends into arrays with elements.
      const { kind } = this.depth
      const empty = Array.isArray(value)
        ? value.length === 0
        : kind === 'storage' &&
          !Object.keys(value).some(
            (k) => value[k] !== undefined || this.options.ignoreUndefined === false,
          )
      if (kind === 'codec' || !empty) this.depth.overflow()
    }
    validate(this.seen.size < codecDepth, 'BSON depth limit exceeded')
    this.seen.add(value)
    const start = this.reserve(4)
    if (Array.isArray(value)) {
      if (value instanceof ExpressionArray) {
        let i = 0
        for (const v of value) if (v !== undefined) this.element(String(i++), v)
      } else if (value instanceof DistinctArray) {
        for (let i = 0; i < value.length; i++) this.element(String(i), value[i])
      } else for (let i = 0; i < value.length; i++) this.element(String(i), value[i] ?? null)
    } else {
      for (const k of Object.keys(value)) {
        const v = value[k]
        if (v === undefined && this.options.ignoreUndefined !== false) continue
        this.element(k, v)
      }
    }
    this.byte(0)
    this.view?.setInt32(start, this.offset - start, true)
    this.seen.delete(value)
  }
  element(k: string, v: any) {
    const tag = this.reserve(1)
    this.string(k, true)
    const mark = (n: number) => {
      if (this.bytes) this.bytes[tag] = n
    }
    if (v === undefined) {
      mark(6)
      return
    }
    if (v === null) {
      mark(10)
      return
    }
    if (typeof v === 'string') {
      mark(2)
      return this.string(v)
    }
    if (typeof v === 'boolean') {
      mark(8)
      return this.byte(+v)
    }
    const driver = typeof v === 'object' ? driverType(v) : undefined
    if (driver && driver !== 'Binary') v = driverValue(v, driver)
    if (
      v instanceof Int32 ||
      (typeof v === 'number' &&
        Number.isInteger(v) &&
        v >= -2147483648 &&
        v <= 2147483647 &&
        !Object.is(v, -0))
    ) {
      mark(16)
      return this.int(Number(v))
    }
    if (typeof v === 'number' || v instanceof Double) {
      mark(1)
      const i = this.reserve(8)
      this.view?.setFloat64(i, Number(v), true)
      return
    }
    if (typeof v === 'bigint' || v instanceof Long) {
      mark(v instanceof Timestamp ? 17 : 18)
      return this.long(v)
    }
    if (v instanceof Decimal128) {
      mark(19)
      return this.raw(v.bytes)
    }
    if (v instanceof ObjectId) {
      mark(7)
      return this.raw(v.id)
    }
    if (v instanceof Date) {
      mark(9)
      return this.long(dateMillis(v))
    }
    if (v instanceof MinKey) {
      mark(255)
      return
    }
    if (v instanceof MaxKey) {
      mark(127)
      return
    }
    if (v instanceof Binary || v instanceof Uint8Array || driver === 'Binary') {
      mark(5)
      const data = v instanceof Uint8Array ? v : v.value(),
        sub = v instanceof Uint8Array ? 0 : v.sub_type
      this.int(data.length + (sub === 2 ? 4 : 0))
      this.byte(sub)
      if (sub === 2) this.int(data.length)
      return this.raw(data)
    }
    if (v instanceof RegExp || v instanceof BSONRegExp) {
      mark(11)
      this.string(v instanceof RegExp ? v.source : v.pattern, true)
      this.string(v instanceof RegExp ? v.flags.replace(/[dgvy]/g, '') : v.options, true)
      return
    }
    if (v instanceof DBPointer) {
      mark(12)
      this.string(v.namespace)
      return this.raw(v.oid.id)
    }
    if (v instanceof BSONSymbol) {
      mark(14)
      return this.string(v.value)
    }
    if (v instanceof Code) {
      if (!v.scope) {
        mark(13)
        return this.string(v.code)
      }
      mark(15)
      const start = this.reserve(4)
      this.string(v.code)
      // Storage treats JavaScript with scope as one scalar BSON value.
      const inScope = this.inScope
      this.inScope = true
      this.doc(v.scope)
      this.inScope = inScope
      this.view?.setInt32(start, this.offset - start, true)
      return
    }
    validate(typeof v === 'object', 'Unsupported BSON type')
    mark(Array.isArray(v) ? 4 : 3)
    this.doc(v)
  }
}
function write(doc: Document, options: SerializeOptions, measure: boolean, depth?: DepthPolicy) {
  validate(doc && typeof doc === 'object' && !Array.isArray(doc), 'Expected a BSON document')
  const writer = new Writer(options, measure, depth)
  writer.doc(doc)
  return writer
}
// A scan can reuse its BSON buffer when it consumes each view before
// encoding the next document. Public serialize() still returns owned bytes.
export function documentEncoder() {
  const writer = new Writer({})
  return (doc: Document) => {
    writer.offset = 0
    writer.doc(doc)
    return writer.bytes!.subarray(0, writer.offset)
  }
}
// The listener owns the backing store until the socket finishes writing.
export function serializeEnvelope(doc: Document, prefix: number, suffix: number) {
  const writer = new Writer({})
  writer.reserve(prefix)
  writer.doc(doc)
  writer.reserve(suffix)
  return writer.bytes!.subarray(0, writer.offset)
}
export function serialize(
  doc: Document,
  options: SerializeOptions = {},
  depth?: DepthPolicy,
): Uint8Array {
  const writer = write(doc, options, false, depth)
  return writer.bytes!.slice(0, writer.offset)
}
export function calculateObjectSize(
  doc: Document,
  options: SerializeOptions = {},
  depth?: DepthPolicy,
) {
  return write(doc, options, true, depth).offset
}

export function deserialize(
  data: Uint8Array,
  options: DeserializeOptions = {},
  maxDepth?: number,
  codecLimit?: number,
): Document {
  const reader = new BSONReader(data, options, maxDepth, codecLimit)
  const result = reader.doc(0)
  validate(reader.offset === data.length, 'Unexpected trailing bytes')
  return result
}
