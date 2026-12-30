import { Binary, Decimal128, Long } from '../bson/bson.js'
import { dateMillis } from '../bson/bson-date.js'
import { binaryParts } from '../bson/double-decimal.js'
import { compare, family, numberParts, type Doc } from '../values.js'

// RecordId contains the sortable key bytes, without BSON type restoration bits.
const tags: Record<string, number> = {
  minKey: 10,
  missing: 15,
  null: 20,
  number: 30,
  string: 60,
  object: 70,
  array: 80,
  binData: 90,
  objectId: 100,
  bool: 110,
  date: 120,
  timestamp: 130,
  regex: 140,
  dbPointer: 150,
  javascript: 160,
  javascriptWithScope: 170,
  maxKey: 240,
}
const utf8 = new TextEncoder()
const bits = new DataView(new ArrayBuffer(8))
function binary(n: number) {
  bits.setFloat64(0, n)
  return bits.getBigUint64(0)
}
function bytes(out: number[], value: bigint, width: number, invert = false) {
  if (invert) value = ~value
  for (let i = width - 1; i >= 0; i--) out.push(Number((value >> BigInt(8 * i)) & 255n))
}
function scale(n: bigint, places: number, ceil = false) {
  if (places >= 0) return n * 10n ** BigInt(places)
  const unit = 10n ** BigInt(-places)
  return (n + (ceil ? unit - 1n : 0n)) / unit
}

// Decimal fractions use the nearest binary magnitude below the original,
// with an extra coefficient when 15 decimal digits do not identify the value.
function decimalParts(value: Decimal128) {
  const { digits, exp } = numberParts(value)
  const magnitude = digits < 0n ? -digits : digits
  const normalized = Math.max(-6176, exp + String(magnitude).length - 34)
  const full = scale(magnitude, exp - normalized)
  const integer = scale(magnitude, exp)
  let n = Math.abs(Number(value))
  if (compare(n, Decimal128.fromString(String(magnitude) + 'E' + exp)) > 0) {
    bits.setBigUint64(0, binary(n) - 1n)
    n = bits.getFloat64(0)
  }
  if (!n || n === Number.MAX_VALUE) {
    return { n, raw: (BigInt(normalized + 6176) << 113n) | full }
  }
  if (n >= 2 ** 53 && n < 2 ** 63) {
    const tail = full - scale(integer, -normalized)
    return { n, integer, tail: tail || undefined }
  }
  const scaled = n < 2 ** -1022
  if (scaled) {
    const factor = scale(1n << 256n, -44)
    const product = full * factor
    const trim = String(product).length - 34
    const adjusted = scale(product, -trim)
    const value = Decimal128.fromString(String(adjusted) + 'E' + (normalized + 44 + trim))
    let upper = Number(value)
    if (compare(upper, value) > 0) {
      bits.setBigUint64(0, binary(upper) - 1n)
      upper = bits.getFloat64(0)
    }
    const shifted = Math.max(upper, n * 2 ** 256)
    const { coefficient, exp } = binaryParts(shifted)
    const excess = String(coefficient).length - 34
    const exact = scale(coefficient, -excess)
    const down = 10n ** 111n / (1n << 256n)
    const restored = exact * down
    const drop = String(restored).length - 34
    const base = exp + excess - 111 + drop
    const tail = scale(full, normalized - base) - scale(restored, -drop)
    return { n, shifted, tail }
  }
  const { coefficient, exp: binaryScale } = binaryParts(n)
  const stored = scale(coefficient, binaryScale - normalized, true)
  const rounded = scale(coefficient, binaryScale - normalized - 19, true) * 10n ** 19n
  if (n >= 2 ** -255 && n < 2 ** 53 && full === rounded) return { n, marker: 2 }
  return { n, marker: full < rounded ? 1 : 3, tail: full - stored }
}
function number(out: number[], v: any) {
  let n = Math.abs(Number(v))
  const neg = String(v).startsWith('-')
  if (Number.isNaN(n)) return out.push(30)
  let marker = 0,
    tail: bigint | undefined
  let integer = v instanceof Long ? (neg ? -v.toBigInt() : v.toBigInt()) : undefined
  if (v instanceof Decimal128 && !/Infinity/.test(String(v)) && compare(v, Number(v)) !== 0) {
    const part = decimalParts(v)
    if (part.raw !== undefined) {
      out.push(part.n ? (neg ? 31 : 51) : neg ? 40 : 42)
      return bytes(out, part.raw | (part.n ? 1n << 127n : 0n), 16, neg)
    }
    if (part.shifted !== undefined) {
      out.push(neg ? 40 : 42)
      bytes(out, (1n << 62n) + (binary(part.shifted) << 1n) + 1n, 8, neg)
      return bytes(out, part.tail!, 8, neg)
    }
    n = part.n
    integer = part.integer
    marker = part.marker ?? 0
    tail = part.tail
  }
  if (!n) return out.push(41)
  if (n < 1) {
    out.push(neg ? 40 : 42)
    const key =
      n >= 2 ** -255
        ? (binary(n) << 2n) | BigInt(marker)
        : (1n << 62n) + (binary(n * 2 ** 256) << 1n) + BigInt(tail !== undefined)
    bytes(out, key, 8, neg)
  } else if (integer !== undefined ? integer >= 1n << 63n : n >= 2 ** 63) {
    out.push(neg ? 31 : 51)
    bytes(
      out,
      Number.isFinite(n) ? BigInt.asUintN(63, binary(n) << 1n) | BigInt(tail !== undefined) : -1n,
      8,
      neg,
    )
  } else {
    const whole = integer ?? BigInt(Math.floor(n))
    const width = Math.ceil((whole << 1n).toString(2).length / 8)
    out.push(neg ? 40 - width : 42 + width)
    if (integer !== undefined || (Number.isInteger(n) && !marker)) {
      bytes(out, (whole << 1n) | BigInt(tail !== undefined), width, neg)
      if (tail !== undefined && width < 8) out.push(neg ? 252 : 3)
    } else {
      const shift = 8 * (8 - width)
      const encoded = BigInt(n * 2 ** shift) + ((whole + 1n) << BigInt(shift))
      bytes(out, encoded | BigInt(marker), 8, neg)
    }
  }
  if (tail !== undefined) bytes(out, tail, 8, neg)
}

export function clusteredId(id: any) {
  const out: number[] = []
  function text(value: string) {
    for (const b of utf8.encode(value)) {
      out.push(b)
      if (!b) out.push(255)
    }
    out.push(0)
  }
  function document(doc: Doc) {
    for (const [name, value] of Object.entries(doc)) {
      out.push(tags[family(value)])
      text(name)
      write(value)
    }
    out.push(0)
  }
  function write(value: any) {
    const kind = family(value)
    if (kind === 'number') {
      number(out, value)
      return
    }
    out.push(tags[kind] + Number(value === true))
    switch (kind) {
      case 'string':
        text(String(value))
        break
      case 'object':
        document(value)
        break
      case 'array':
        for (const v of value) write(v)
        out.push(0)
        break
      case 'date':
        bytes(out, dateMillis(value) + (1n << 63n), 8)
        break
      case 'timestamp':
        bytes(out, value.toBigInt(), 8)
        break
      case 'objectId':
        out.push(...value.id)
        break
      case 'binData': {
        const data = value.value()
        out.push(Math.min(255, data.length))
        if (data.length >= 255) bytes(out, BigInt(data.length), 4)
        out.push(value.sub_type)
        for (const b of data) out.push(b)
        break
      }
      case 'regex':
        text(value.pattern ?? value.source)
        text(value.options ?? value.flags)
        break
      case 'dbPointer': {
        const ns = utf8.encode(value.namespace)
        bytes(out, BigInt(ns.length), 4)
        for (const b of ns) out.push(b)
        out.push(...value.oid.id)
        break
      }
      case 'javascript':
      case 'javascriptWithScope':
        text(value.code)
        if (value.scope) document(value.scope)
        break
    }
  }
  write(id)
  return new Binary(Uint8Array.from(out))
}
