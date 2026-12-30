import { binaryParts } from './bson/double-decimal.js'
import { dateMillis } from './bson/bson-date.js'
import { driverType } from './bson/driver-bson.js'
import {
  BSONType,
  Code,
  DBPointer,
  BSONSymbol,
  BSONDate,
  deserialize,
  serialize,
  ObjectId,
  Long,
  Decimal128,
  Double,
  Int32,
  Timestamp,
  Binary,
  MinKey,
  MaxKey,
  BSONRegExp,
  type Document,
  type DepthPolicy,
} from './bson/bson.js'

export type Doc = Document
export type Sort = Record<string, 1 | -1 | { $meta: 'textScore' }>
export type IndexKey = Record<string, 1 | -1 | 'hashed' | '2d' | '2dsphere' | 'text'>
export class MongoError extends Error {
  override name = 'MongoError'
  constructor(
    public readonly code: number,
    message: string,
    public readonly details: Doc = {},
  ) {
    super(message)
  }
}

export class MongoInvalidArgumentError extends MongoError {
  override name = 'MongoInvalidArgumentError'
  constructor(message: string) {
    super(2, message)
  }
}
export function argument(ok: unknown, message: string): asserts ok {
  if (!ok) throw new MongoInvalidArgumentError(message)
}
export function fail(code: number, message: string): never {
  throw new MongoError(code, message)
}
export function check(ok: unknown, message: string, code = 2): asserts ok {
  if (!ok) fail(code, message)
}
export function object(v: any): v is Doc {
  return (
    !!v &&
    typeof v === 'object' &&
    (Object.getPrototypeOf(v) === Object.prototype || Object.getPrototypeOf(v) === null)
  )
}
export function own(v: any, k: string): any {
  return v != null && Object.hasOwn(v, k) ? v[k] : undefined
}
export function put(o: Doc, k: string, v: any) {
  Object.defineProperty(o, k, { value: v, enumerable: true, writable: true, configurable: true })
}
export function clone<T>(v: T): T {
  return copyValue(v)
}
export function copyValue<T>(v: T, depth?: DepthPolicy): T {
  if (v == null || typeof v !== 'object') return v
  return deserialize(serialize({ v }, {}, depth), {
    promoteLongs: false,
    preserveDoubles: 'integral',
  }).v
}
export function pathParts(path: string) {
  check(
    typeof path === 'string' && !path.includes('\0') && path.split('.').every(Boolean),
    'Invalid document path',
  )
  return path.split('.')
}
export const arrayIndex = (k: string) => /^(0|[1-9]\d*)$/.test(k)
export function get(doc: any, path: string) {
  return path.split('.').reduce(own, doc)
}
export function set(doc: Doc, path: string, value: any, remove = false) {
  const parts = pathParts(path)
  let cur = doc
  for (const [i, k] of parts.entries()) {
    const array = Array.isArray(cur)
    check(object(cur) || array, 'Cannot traverse scalar at ' + path, 28)
    if (array) {
      check(arrayIndex(k) && Number(k) < 1500000, 'Invalid array index ' + k, 28)
      if (remove && Number(k) >= cur.length) return
      while (cur.length < Number(k)) cur.push(null)
    }
    if (i === parts.length - 1) {
      if (remove && !array) delete cur[k]
      else put(cur, k, remove ? null : value)
    } else {
      if (!Object.hasOwn(cur, k)) {
        if (remove) return
        put(cur, k, {})
      }
      cur = cur[k]
    }
  }
}
// Query traversal keeps the separate values reached through arrays.
export function values(doc: any, path: string | string[], fixed?: Set<any[]>): any[] {
  const parts = typeof path === 'string' ? pathParts(path) : path
  const found: any[] = []
  function walk(v: any, i: number): void {
    if (i === parts.length) {
      found.push(v)
      return
    }
    const k = parts[i]
    if (Array.isArray(v)) {
      // A trailing empty component addresses this array as a whole.
      // On a document it still names the literal empty-string field.
      if (k === '' && i + 1 === parts.length) {
        found.push(v)
        return
      }
      // A numeric component may name both an array position and a child field.
      for (const item of v) if (object(item)) walk(item, i)
      if (arrayIndex(k) && Object.hasOwn(v, k)) {
        const child = v[Number(k)]
        if (i + 1 === parts.length && Array.isArray(child)) fixed?.add(child)
        if (i + 1 === parts.length || object(child) || Array.isArray(child)) walk(child, i + 1)
      }
      return
    }
    if (object(v)) walk(own(v, k), i + 1)
    else found.push(undefined)
  }
  walk(doc, 0)
  return found
}
// Aggregation paths preserve array structure and omit missing children.
export function field(doc: any, path: string): any {
  const parts = pathParts(path)
  function walk(v: any, i: number): any {
    if (i === parts.length) return v
    if (Array.isArray(v))
      return v
        .filter(object)
        .map((x) => walk(x, i))
        .filter((x) => x !== undefined)
    return object(v) ? walk(own(v, parts[i]), i + 1) : undefined
  }
  return walk(doc, 0)
}
export function type(v: any): string {
  if (v === undefined) return 'missing'
  if (v === null) return 'null'
  if (typeof v === 'string') return 'string'
  if (typeof v === 'boolean') return 'bool'
  if (typeof v === 'number')
    return Number.isInteger(v) && v >= -2147483648 && v <= 2147483647 && !Object.is(v, -0)
      ? 'int'
      : 'double'
  if (v instanceof Timestamp) return 'timestamp'
  if (v instanceof Long || typeof v === 'bigint') return 'long'
  if (v instanceof Decimal128) return 'decimal'
  if (v instanceof Int32) return 'int'
  if (v instanceof Double) return 'double'
  if (v instanceof ObjectId) return 'objectId'
  if (v instanceof Binary || v instanceof Uint8Array) return 'binData'
  if (v instanceof Date) return 'date'
  if (v instanceof RegExp || v instanceof BSONRegExp) return 'regex'
  if (v instanceof Code) return v.scope ? 'javascriptWithScope' : 'javascript'
  if (v instanceof BSONSymbol) return 'symbol'
  if (v instanceof DBPointer) return 'dbPointer'
  if (v instanceof MinKey) return 'minKey'
  if (v instanceof MaxKey) return 'maxKey'
  if (Array.isArray(v)) return 'array'
  // Predicates can contain driver values directly, before any BSON encoding.
  switch (driverType(v)) {
    case 'Long':
      return 'long'
    case 'Int32':
      return 'int'
    case 'Double':
      return 'double'
    case 'Decimal128':
      return 'decimal'
    case 'ObjectId':
      return 'objectId'
    case 'Binary':
      return 'binData'
    case 'Timestamp':
      return 'timestamp'
  }
  return 'object'
}
const order = [
  'minKey',
  'missing',
  'null',
  'number',
  'string',
  'object',
  'array',
  'binData',
  'objectId',
  'bool',
  'date',
  'timestamp',
  'regex',
  'dbPointer',
  'javascript',
  'javascriptWithScope',
  'maxKey',
]
export function numeric(v: any) {
  return ['int', 'long', 'double', 'decimal'].includes(type(v))
}
export function family(v: any) {
  if (v instanceof BSONSymbol) return 'string'
  return numeric(v) ? 'number' : type(v)
}
export function matchesType(v: any, t: any): boolean {
  if (Array.isArray(t)) return t.some((x) => matchesType(v, x))
  const name = type(v)
  return (
    name === t ||
    (t === 'number' && numeric(v)) ||
    (typeof t === 'number' && own(BSONType, name) === t)
  )
}
const encoder = new TextEncoder()
function bytes(a: Uint8Array, b: Uint8Array) {
  for (let i = 0; i < Math.min(a.length, b.length); i++) if (a[i] !== b[i]) return a[i] - b[i]
  return a.length - b.length
}
export function numberParts(n: any) {
  const [m, e = '0'] = String(n).toLowerCase().split('e')
  const [w, f = ''] = m.split('.')
  const digits = BigInt(w + f)
  return { digits, exp: Number(e) - f.length }
}
// A double's shortest decimal string may equal a different Decimal128 or Long.
// Compare the exact binary value and give equivalent index keys the same spelling.
function comparisonParts(value: any) {
  if (typeof value !== 'number' && !(value instanceof Double) && driverType(value) !== 'Double')
    return numberParts(value)
  const n = Number(value)
  if (Number.isInteger(n)) return { digits: BigInt(n), exp: 0 }
  const { coefficient, exp } = binaryParts(n)
  return { digits: n < 0 ? -coefficient : coefficient, exp }
}
function compareNumber(a: any, b: any) {
  if (typeof a === 'number' && typeof b === 'number' && !Number.isNaN(a) && !Number.isNaN(b))
    return a < b ? -1 : a > b ? 1 : 0
  for (const n of ['NaN', '-Infinity', 'Infinity']) {
    if (String(a) === n || String(b) === n)
      return String(a) === String(b) ? 0 : (String(a) === n ? 1 : -1) * (n === 'Infinity' ? 1 : -1)
  }
  const x = comparisonParts(a),
    y = comparisonParts(b)
  const diff =
    x.digits * 10n ** BigInt(Math.max(0, x.exp - y.exp)) -
    y.digits * 10n ** BigInt(Math.max(0, y.exp - x.exp))
  return diff < 0n ? -1 : diff > 0n ? 1 : 0
}
export function compare(a: any, b: any, collation?: Pick<Intl.Collator, 'compare'>): number {
  if (a === b) return 0
  const t = family(a),
    delta = order.indexOf(t) - order.indexOf(family(b))
  if (delta) return delta
  switch (t) {
    case 'number':
      return compareNumber(a, b)
    case 'string':
      return collation ? collation.compare(a, b) : bytes(encoder.encode(a), encoder.encode(b))
    case 'date':
      if (a instanceof BSONDate || b instanceof BSONDate)
        return Number(dateMillis(a) - dateMillis(b))
      return +a - +b
    case 'timestamp':
      return a.t - b.t || a.i - b.i
    case 'array':
      for (let i = 0; i < Math.min(a.length, b.length); i++) {
        const c = compare(a[i], b[i], collation)
        if (c) return c
      }
      return a.length - b.length
    case 'object': {
      const x = Object.keys(a),
        y = Object.keys(b)
      for (let i = 0; i < Math.min(x.length, y.length); i++) {
        const l = a[x[i]],
          r = b[y[i]]
        const c =
          order.indexOf(family(l)) - order.indexOf(family(r)) ||
          compare(x[i], y[i]) ||
          compare(l, r, collation)
        if (c) return c
      }
      return x.length - y.length
    }
    case 'binData': {
      const x = a instanceof Uint8Array ? a : a.value(),
        y = b instanceof Uint8Array ? b : b.value()
      return x.length - y.length || (a.sub_type ?? 0) - (b.sub_type ?? 0) || bytes(x, y)
    }
    case 'dbPointer': {
      const left = encoder.encode(a.namespace),
        right = encoder.encode(b.namespace)
      return left.length - right.length || bytes(left, right) || compare(a.oid, b.oid)
    }
    case 'javascript':
    case 'javascriptWithScope':
      return compare(a.code, b.code) || compare(a.scope, b.scope)
    case 'regex':
      return (
        compare(a.source ?? a.pattern, b.source ?? b.pattern) ||
        compare(a.flags ?? a.options, b.flags ?? b.options)
      )
    default:
      return a < b ? -1 : a > b ? 1 : 0
  }
}
export const equal = (a: any, b: any) => compare(a, b) === 0
export function key(v: any): string {
  if (v instanceof BSONSymbol) return key(v.value)
  const t = family(v)
  switch (t) {
    case 'array':
      return JSON.stringify([t, v.map(key)])
    case 'object':
      return JSON.stringify([t, Object.keys(v).map((k) => [k, key(v[k])])])
    case 'number': {
      if (
        !Number.isFinite(Number(v)) &&
        !(type(v) === 'decimal' && !/Infinity|NaN/.test(String(v)))
      )
        return 'n' + String(v)
      let { digits, exp } = comparisonParts(v)
      if (!digits) return 'n0'
      while (digits % 10n === 0n) {
        digits /= 10n
        exp++
      }
      return 'n' + digits + 'e' + exp
    }
    default:
      return t + ':' + Array.from(serialize({ v })).join(',')
  }
}
