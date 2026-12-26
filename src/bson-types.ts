export type Document = Record<string, any>
export const BSONType = {
  double: 1,
  string: 2,
  object: 3,
  array: 4,
  binData: 5,
  undefined: 6,
  objectId: 7,
  bool: 8,
  date: 9,
  null: 10,
  regex: 11,
  dbPointer: 12,
  javascript: 13,
  symbol: 14,
  javascriptWithScope: 15,
  int: 16,
  timestamp: 17,
  long: 18,
  decimal: 19,
  minKey: -1,
  maxKey: 127,
} as const
export class BSONError extends Error {
  override name = 'BSONError'
}
export function validate(valid: unknown, msg: string): asserts valid {
  if (!valid) throw new BSONError(msg)
}
export const hex = (data: Uint8Array) =>
  Array.from(data, (v) => v.toString(16).padStart(2, '0')).join('')
export function fromHex(s: string) {
  validate(typeof s === 'string' && /^(?:[\da-f]{2})*$/i.test(s), 'Invalid hex string')
  return Uint8Array.from(s.match(/../g) ?? [], (x) => parseInt(x, 16))
}
let processBytes: Uint8Array | undefined,
  counter = 0
function freshId() {
  if (!processBytes) {
    processBytes = crypto.getRandomValues(new Uint8Array(5))
    counter = crypto.getRandomValues(new Uint32Array(1))[0] & 0xffffff
  }
  const id = new Uint8Array(12)
  const view = new DataView(id.buffer)
  view.setUint32(0, Math.floor(Date.now() / 1000))
  counter = (counter + 1) & 0xffffff
  view.setUint32(8, counter)
  id.set(processBytes, 4)
  return id
}
export class ObjectId {
  readonly id: Uint8Array
  constructor(input?: string | Uint8Array | ObjectId) {
    const id =
      input === undefined
        ? freshId()
        : typeof input === 'string'
          ? fromHex(input)
          : input instanceof ObjectId
            ? input.id
            : input
    validate(id instanceof Uint8Array && id.length === 12, 'Expected a 12-byte ObjectId')
    this.id = new Uint8Array(id)
  }
  static createFromHexString(hex: string) {
    return new ObjectId(hex)
  }
  static createFromTime(seconds: number) {
    const bytes = new Uint8Array(12)
    new DataView(bytes.buffer).setUint32(0, seconds)
    return new ObjectId(bytes)
  }
  static isValid(v: unknown) {
    return (
      v instanceof ObjectId ||
      (typeof v === 'string' && /^[a-f\d]{24}$/i.test(v)) ||
      (v instanceof Uint8Array && v.length === 12)
    )
  }
  getTimestamp() {
    return new Date(new DataView(this.id.buffer, this.id.byteOffset).getUint32(0) * 1000)
  }
  toHexString() {
    return hex(this.id)
  }
  toString() {
    return this.toHexString()
  }
  toJSON() {
    return this.toHexString()
  }
  equals(id: unknown) {
    return ObjectId.isValid(id) && new ObjectId(id as ObjectId).toHexString() === this.toHexString()
  }
}
export class Int32 {
  constructor(readonly value: number) {
    validate(
      Number.isInteger(value) && value >= -2147483648 && value <= 2147483647,
      'Invalid Int32',
    )
  }
  valueOf() {
    return this.value
  }
  toString() {
    return String(this.value)
  }
  toJSON() {
    return this.value
  }
}
export class Double {
  constructor(readonly value: number) {}
  valueOf() {
    return this.value
  }
  toString() {
    return String(this.value)
  }
  toJSON() {
    return this.value
  }
}
export class Long {
  readonly low: number
  readonly high: number
  constructor(
    low: number | bigint = 0,
    high = 0,
    readonly unsigned = false,
  ) {
    const n = typeof low === 'bigint' ? low : (BigInt(high | 0) << 32n) | BigInt(low >>> 0)
    this.low = Number(BigInt.asIntN(32, n))
    this.high = Number(BigInt.asIntN(32, n >> 32n))
  }
  static ZERO = new Long()
  static ONE = new Long(1)
  static MAX_VALUE = new Long(9223372036854775807n)
  static MIN_VALUE = new Long(-9223372036854775808n)
  static fromString(s: string, unsigned = false) {
    validate(/^[+-]?\d+$/.test(s), 'Invalid Long')
    return new Long(BigInt(s), 0, unsigned)
  }
  static fromNumber(n: number, unsigned = false) {
    return new Long(BigInt(Math.trunc(n)), 0, unsigned)
  }
  static fromBigInt(n: bigint, unsigned = false) {
    return new Long(n, 0, unsigned)
  }
  static fromBits(low: number, high: number, unsigned = false) {
    return new Long(low, high, unsigned)
  }
  static fromValue(n: Long | string | number | bigint) {
    return n instanceof Long ? n : typeof n === 'number' ? Long.fromNumber(n) : new Long(BigInt(n))
  }
  static isLong(n: unknown) {
    return n instanceof Long
  }
  toBigInt() {
    return (BigInt(this.unsigned ? this.high >>> 0 : this.high) << 32n) | BigInt(this.low >>> 0)
  }
  toString(radix = 10) {
    return this.toBigInt().toString(radix)
  }
  toNumber() {
    return Number(this.toBigInt())
  }
  isZero() {
    return this.low === 0 && this.high === 0
  }
  compare(n: Long) {
    const x = this.toBigInt(),
      y = n.toBigInt()
    return x < y ? -1 : x > y ? 1 : 0
  }
  equals(n: Long) {
    return this.compare(n) === 0
  }
  add(n: Long) {
    return new Long(this.toBigInt() + n.toBigInt(), 0, this.unsigned)
  }
  multiply(n: Long) {
    return new Long(this.toBigInt() * n.toBigInt(), 0, this.unsigned)
  }
}
// Native Date clips values outside ±100 million days. Keep the signed BSON
// milliseconds for those values, including when a document is reserialized.
export class BSONDate extends Date {
  readonly #milliseconds: bigint
  constructor(milliseconds: bigint) {
    validate(
      typeof milliseconds === 'bigint' && BigInt.asIntN(64, milliseconds) === milliseconds,
      'Expected signed 64-bit milliseconds',
    )
    super(Number(milliseconds))
    this.#milliseconds = milliseconds
  }
  toBigInt() {
    const time = this.getTime()
    return Number.isFinite(time) ? BigInt(time) : this.#milliseconds
  }
}
export class Timestamp extends Long {
  constructor(value: { t: number; i: number } | bigint) {
    super(
      typeof value === 'bigint' ? value : value.i,
      typeof value === 'bigint' ? 0 : value.t,
      true,
    )
  }
  get t() {
    return this.high >>> 0
  }
  get i() {
    return this.low >>> 0
  }
}
export class Binary {
  static SUBTYPE_DEFAULT = 0
  static SUBTYPE_UUID = 4
  static SUBTYPE_COLUMN = 7
  static SUBTYPE_SENSITIVE = 8
  readonly buffer: Uint8Array
  constructor(
    data: Uint8Array = new Uint8Array(),
    readonly sub_type = 0,
  ) {
    validate(
      Number.isInteger(sub_type) && sub_type >= 0 && sub_type <= 255,
      'Invalid binary subtype',
    )
    this.buffer = new Uint8Array(data)
  }
  value() {
    return this.buffer
  }
  length() {
    return this.buffer.length
  }
}
export class UUID extends Binary {
  constructor(value?: string | Uint8Array) {
    const data = value ?? crypto.randomUUID()
    super(typeof data === 'string' ? fromHex(data.replaceAll('-', '')) : data, 4)
    validate(this.buffer.length === 16, 'Expected 16 UUID bytes')
  }
  toHexString() {
    const h = hex(this.buffer)
    return [h.slice(0, 8), h.slice(8, 12), h.slice(12, 16), h.slice(16, 20), h.slice(20)].join('-')
  }
  override toString() {
    return this.toHexString()
  }
}
export class BSONRegExp {
  readonly options: string
  constructor(
    readonly pattern: string,
    options = '',
  ) {
    validate(!pattern.includes('\0') && /^[ilmsux]*$/.test(options), 'Invalid BSON regex')
    this.options = [...options].sort().join('')
  }
}
export class Code {
  constructor(
    readonly code: string,
    readonly scope?: Document,
  ) {}
}
export class BSONSymbol {
  constructor(readonly value: string) {}
  toString() {
    return this.value
  }
}
export class DBPointer {
  constructor(
    readonly namespace: string,
    readonly oid: ObjectId,
  ) {}
}
export class MinKey {}
export class MaxKey {}
export class Decimal128 {
  readonly bytes: Uint8Array
  constructor(bytes: Uint8Array) {
    validate(bytes.length === 16, 'Expected 16 bytes for Decimal128')
    this.bytes = new Uint8Array(bytes)
  }
  static fromString(input: string) {
    validate(typeof input === 'string' && input.length <= 10000, 'Invalid decimal input')
    const sign = input.startsWith('-') ? 1n << 127n : 0n
    let bits: bigint
    if (/^[+-]?nan$/i.test(input)) bits = 31n << 122n
    else if (/^[+-]?inf(inity)?$/i.test(input)) bits = sign | (30n << 122n)
    else {
      const match = /^[+-]?(?:(\d+)(?:\.(\d*))?|\.(\d+))(?:[Ee]([+-]?\d+))?$/.exec(input)
      validate(match, 'Invalid decimal literal')
      const fraction = match[2] ?? match[3] ?? ''
      let digits = ((match[1] ?? '') + fraction).replace(/^0+/, '') || '0'
      let exp = Number(match[4] ?? 0) - fraction.length
      if (digits === '0') exp = Math.max(-6176, Math.min(6111, exp))
      while ((digits.length > 34 || exp < -6176) && digits.endsWith('0') && digits.length > 1) {
        digits = digits.slice(0, -1)
        exp++
      }
      validate(
        exp >= -6176 && digits.length + Math.max(0, exp - 6111) <= 34,
        'Decimal128 out of range or inexact',
      )
      if (exp > 6111) {
        digits += '0'.repeat(exp - 6111)
        exp = 6111
      }
      bits = sign | (BigInt(exp + 6176) << 113n) | BigInt(digits)
    }
    return new Decimal128(
      Uint8Array.from({ length: 16 }, (_, i) => Number((bits >> BigInt(i * 8)) & 255n)),
    )
  }
  toString() {
    const bits = this.bytes.reduceRight((n, x) => (n << 8n) | BigInt(x), 0n)
    const prefix = bits >> 127n ? '-' : ''
    const combination = (bits >> 122n) & 31n
    if (combination === 31n) return 'NaN'
    if (combination === 30n) return prefix + 'Infinity'
    const large = combination >= 24n
    const exp = Number((bits >> (large ? 111n : 113n)) & 16383n) - 6176
    const coefficient = bits & ((1n << 113n) - 1n)
    const digits = large || coefficient >= 10n ** 34n ? '0' : String(coefficient)
    const adjusted = exp + digits.length - 1
    if (exp > 0 || adjusted < -6)
      return (
        prefix +
        digits[0] +
        (digits.length > 1 ? '.' + digits.slice(1) : '') +
        'E' +
        (adjusted >= 0 ? '+' : '') +
        adjusted
      )
    if (!exp) return prefix + digits
    if (adjusted < 0) return prefix + '0.' + '0'.repeat(-adjusted - 1) + digits
    return prefix + digits.slice(0, adjusted + 1) + '.' + digits.slice(adjusted + 1)
  }
}
