import { dateMillis, fromMillis } from './bson-date.js'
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
  UUID,
  validate,
  type Document,
} from './bson-types.js'
interface Options {
  relaxed?: boolean
}
interface ReadOptions extends Options {
  useBigInt64?: boolean
}
export function encodeBinary(data: Uint8Array) {
  let raw = ''
  for (let i = 0; i < data.length; i += 16384)
    raw += String.fromCharCode(...data.subarray(i, i + 16384))
  return btoa(raw)
}
function serialize(v: any, options: Options = {}): any {
  const { relaxed = true } = options
  const convert = (x: any) => serialize(x, options)
  if (v === undefined) return { $undefined: true }
  if (v === null || typeof v === 'string' || typeof v === 'boolean') return v
  const driver = typeof v === 'object' ? driverType(v) : undefined
  if (driver && driver !== 'Binary') v = driverValue(v, driver)
  if (v instanceof Timestamp) return { $timestamp: { t: v.t, i: v.i } }
  if (v instanceof Long || typeof v === 'bigint')
    return relaxed ? Number(v) : { $numberLong: String(v) }
  if (v instanceof Decimal128) return { $numberDecimal: v.toString() }
  if (typeof v === 'number' || v instanceof Double || v instanceof Int32) {
    const n = Number(v)
    if (relaxed && Number.isFinite(n)) return n
    if (
      !(v instanceof Double) &&
      Number.isInteger(n) &&
      n >= -2147483648 &&
      n <= 2147483647 &&
      !Object.is(n, -0)
    )
      return { $numberInt: String(n) }
    const text = Object.is(n, -0)
      ? '-0.0'
      : Math.abs(n) >= 1e16 && Number.isFinite(n)
        ? n.toExponential().toUpperCase()
        : Number.isInteger(n)
          ? n + '.0'
          : String(n)
    return { $numberDouble: text }
  }
  if (v instanceof ObjectId) return { $oid: v.toHexString() }
  if (v instanceof Binary || v instanceof Uint8Array || driver === 'Binary')
    return {
      $binary: {
        base64: encodeBinary(v instanceof Uint8Array ? v : v.value()),
        subType: (v instanceof Uint8Array ? 0 : v.sub_type).toString(16).padStart(2, '0'),
      },
    }
  if (v instanceof Date)
    return {
      $date:
        relaxed && +v >= 0 && v.getUTCFullYear() < 10000
          ? v.toISOString().replace('.000Z', 'Z')
          : { $numberLong: String(dateMillis(v)) },
    }
  if (v instanceof MinKey) return { $minKey: 1 }
  if (v instanceof MaxKey) return { $maxKey: 1 }
  if (v instanceof BSONRegExp || v instanceof RegExp)
    return {
      $regularExpression: {
        pattern: v instanceof RegExp ? v.source : v.pattern,
        options: v instanceof RegExp ? v.flags.replace(/[dgvy]/g, '') : v.options,
      },
    }
  if (v instanceof BSONSymbol) return { $symbol: v.value }
  if (v instanceof Code)
    return v.scope ? { $code: v.code, $scope: convert(v.scope) } : { $code: v.code }
  if (v instanceof DBPointer) return { $dbPointer: { $ref: v.namespace, $id: convert(v.oid) } }
  if (Array.isArray(v)) return v.map(convert)
  return Object.fromEntries(Object.entries(v).map(([k, x]) => [k, convert(x)]))
}
const tags = new Set(
  '$oid $numberInt $numberDouble $numberDecimal $numberLong $binary $uuid $timestamp $regularExpression $minKey $maxKey $undefined $symbol $code $date $dbPointer'.split(
    ' ',
  ),
)
function deserialize(v: any, options: ReadOptions = {}): any {
  const { relaxed = true } = options
  const convert = (x: any) => deserialize(x, options)
  if (!v || typeof v !== 'object') return v
  if (Array.isArray(v)) return v.map(convert)
  const keys = Object.keys(v)
  validate(!keys.some((k) => k.includes('\0')), 'Invalid key')
  const tag = keys.find((k) => tags.has(k))
  if (!tag) return Object.fromEntries(Object.entries(v).map(([k, x]) => [k, convert(x)]))
  const value = v[tag]
  const valid = (ok: unknown) => validate(ok, 'Invalid Extended JSON ' + tag)
  valid(keys.length === 1 || (tag === '$code' && keys.length === 2 && Object.hasOwn(v, '$scope')))
  const text = () => {
    valid(typeof value === 'string')
    return value as string
  }
  const int64 = (input: unknown) => {
    validate(typeof input === 'string' && /^[+-]?\d+$/.test(input), 'Invalid Extended JSON ' + tag)
    const n = BigInt(input)
    valid(n === BigInt.asIntN(64, n))
    return n
  }
  const fields = (...names: string[]) =>
    valid(
      value &&
        typeof value === 'object' &&
        Object.keys(value).length === names.length &&
        names.every((n) => Object.hasOwn(value, n)),
    )
  switch (tag) {
    case '$oid':
      return new ObjectId(text())
    case '$numberInt': {
      valid(/^[+-]?\d+$/.test(text()))
      const n = new Int32(Number(value))
      return relaxed ? Number(n) : n
    }
    case '$numberLong': {
      const n = int64(value)
      return options.useBigInt64 ? n : relaxed ? Number(n) : new Long(n)
    }
    case '$numberDouble': {
      valid(/^(?:[+-]?(?:(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?|Infinity)|NaN)$/.test(text()))
      return relaxed ? Number(value) : new Double(Number(value))
    }
    case '$numberDecimal':
      return Decimal128.fromString(text())
    case '$uuid':
      valid(/^[a-f\d]{8}-(?:[a-f\d]{4}-){3}[a-f\d]{12}$/i.test(text()))
      return new UUID(value)
    case '$binary': {
      fields('base64', 'subType')
      valid(
        typeof value.base64 === 'string' &&
          typeof value.subType === 'string' &&
          /^[a-f\d]{1,2}$/i.test(value.subType),
      )
      const bytes = Uint8Array.from(atob(value.base64), (s) => s.charCodeAt(0))
      const sub = parseInt(value.subType, 16)
      return sub === 4 && bytes.length === 16 ? new UUID(bytes) : new Binary(bytes, sub)
    }
    case '$timestamp':
      fields('t', 'i')
      valid([value.t, value.i].every((n) => Number.isInteger(n) && n >= 0 && n <= 0xffffffff))
      return new Timestamp(value)
    case '$regularExpression':
      fields('pattern', 'options')
      valid(typeof value.pattern === 'string' && typeof value.options === 'string')
      return new BSONRegExp(value.pattern, value.options)
    case '$minKey':
    case '$maxKey':
      valid(value === 1)
      return tag === '$minKey' ? new MinKey() : new MaxKey()
    case '$undefined':
      valid(value === true)
      return undefined
    case '$symbol':
      return new BSONSymbol(text())
    case '$code':
      if (keys.length === 2)
        valid(v.$scope && typeof v.$scope === 'object' && !Array.isArray(v.$scope))
      return new Code(text(), convert(v.$scope))
    case '$date': {
      if (typeof value !== 'string') {
        fields('$numberLong')
        return fromMillis(int64(value.$numberLong))
      }
      const date = new Date(value)
      valid(Number.isFinite(+date))
      return date
    }
    case '$dbPointer': {
      fields('$ref', '$id')
      const id = convert(value.$id)
      valid(typeof value.$ref === 'string' && id instanceof ObjectId)
      return new DBPointer(value.$ref, id)
    }
  }
}
export const EJSON = {
  serialize,
  deserialize,
  parse(input: string, options?: ReadOptions): Document {
    return deserialize(JSON.parse(input), options)
  },
  stringify(input: any, options?: Options): string {
    return JSON.stringify(serialize(input, options))
  },
}
