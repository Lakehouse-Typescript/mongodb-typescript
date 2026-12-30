import { Binary, BSONError, BSONType, ObjectId, UUID, fromHex, hex } from '../bson/bson.js'
import { doubleString, integer, toNumber } from './convert-numeric.js'
import { formatDate } from './date-text.js'
import { toDate } from './dates.js'
import { encodeBinary } from '../bson/ejson.js'
import { check, equal, fail, MongoError, numeric, object, own, type, type Doc } from '../values.js'

export const shorthand: Record<string, string> = {
  $toBool: 'bool',
  $toDate: 'date',
  $toDecimal: 'decimal',
  $toDouble: 'double',
  $toInt: 'int',
  $toLong: 'long',
  $toObjectId: 'objectId',
  $toString: 'string',
  $toUUID: 'binData',
}
const formats = new Set(['auto', 'base64', 'base64url', 'hex', 'utf8', 'uuid'])
const codes = new Map<number, string>(Object.entries(BSONType).map(([name, code]) => [code, name]))
codes.set(0, 'missing')
const decoder = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true })
const encoder = new TextEncoder()
export function isConversion(op: string) {
  return op === '$convert' || Object.hasOwn(shorthand, op)
}
function target(value: any) {
  if (value == null) return null
  const name = object(value) ? own(value, 'type') : value
  if (typeof name === 'string') {
    check(name === 'missing' || Object.hasOwn(BSONType, name), 'Unknown type name: ' + name, 2)
    return name
  }
  const resolved = codes.get(Number(integer(name, 9)))
  check(resolved, 'Unknown BSON type code', 9)
  return resolved
}

function subtypeOf(to: any) {
  if (!object(to) || !Object.hasOwn(to, 'subtype')) return 0
  check(numeric(to.subtype), 'Expected numeric binary subtype', 4341108)
  const n = Number(integer(to.subtype, 4341106))
  check((n >= 0 && n <= 9) || (n >= 128 && n <= 255), 'Invalid binary subtype', 4341107)
  return n
}
function decodeBase64(text: string, url: boolean) {
  const valid = url ? /^[a-z0-9_-]*={0,2}$/i : /^[a-z0-9+/]*={0,2}$/i
  check(valid.test(text) && (url || text.length % 4 === 0), 'Invalid base64 string', 241)
  const data = url ? text.replaceAll('-', '+').replaceAll('_', '/') : text
  const padded = data.padEnd(Math.ceil(data.length / 4) * 4, '=')
  check(!padded.endsWith('==='), 'Invalid base64 padding', 241)
  return Uint8Array.from(atob(padded), (s) => s.charCodeAt(0))
}
function binary(value: string | Binary | Uint8Array, to: any, format: string | undefined) {
  if (typeof value !== 'string') {
    const bytes = value instanceof Binary ? value.buffer : value
    const subtype = subtypeOf(to)
    return subtype === 4 && bytes.length === 16 ? new UUID(bytes) : new Binary(bytes, subtype)
  }
  check(format, 'Expected format for binary conversion', 4341115)
  const subtype = subtypeOf(to)
  if (format === 'uuid') {
    check(
      subtype === 4 && /^[\da-f]{8}(?:-[\da-f]{4}){3}-[\da-f]{12}$/i.test(value),
      'Expected UUID string and subtype 4',
      241,
    )
    return new UUID(value)
  }
  check(subtype !== 4, 'Expected uuid format for subtype 4', 241)
  switch (format) {
    case 'hex':
      return new Binary(fromHex(value), subtype)
    case 'utf8':
      return new Binary(encoder.encode(value), subtype)
    case 'base64':
    case 'base64url':
      return new Binary(decodeBase64(value, format === 'base64url'), subtype)
    default:
      fail(241, 'Expected binary input format')
  }
}
function binaryText(value: Binary | Uint8Array, format: string | undefined) {
  check(format, 'Expected format for binary conversion', 4341115)
  const uuid = value instanceof Binary && value.sub_type === 4
  const bytes = value instanceof Binary ? value.buffer : value
  switch (format === 'auto' ? (uuid ? 'uuid' : 'base64') : format) {
    case 'uuid':
      check(uuid && bytes.length === 16, 'Expected UUID binary value', 241)
      return new UUID(bytes).toString()
    case 'hex':
      return hex(bytes).toUpperCase()
    case 'utf8':
      try {
        return decoder.decode(bytes)
      } catch {
        fail(241, 'Invalid UTF-8 binary value')
      }
    case 'base64url':
      return encodeBinary(bytes).replaceAll('+', '-').replaceAll('/', '_').replace(/=+$/, '')
    default:
      return encodeBinary(bytes)
  }
}

function convert(input: any, name: string, to: any, format: string | undefined) {
  const source = type(input)
  switch (name) {
    case 'bool':
      return input !== false && (!numeric(input) || !equal(input, 0))
    case 'string':
      if (source === 'binData') return binaryText(input, format)
      if (source === 'date') return formatDate(input, 0)
      if (source === 'double') return doubleString(Number(input))
      if (numeric(input) || ['string', 'bool', 'objectId'].includes(source)) return String(input)
      break
    case 'binData':
      if (source === 'binData' || source === 'string') return binary(input, to, format)
      break
    case 'date':
      return toDate(input)
    case 'objectId':
      if (input instanceof ObjectId) return input
      if (typeof input === 'string') return new ObjectId(input)
      break
    case 'int':
    case 'long':
    case 'double':
    case 'decimal':
      return toNumber(input, name)
  }
  fail(241, 'Unsupported conversion from ' + source + ' to ' + name)
}

export function conversion(op: string, arg: any, ev: (value: any) => any): any {
  let spec: Doc
  if (op === '$convert') {
    check(object(arg), 'Expected named arguments for $convert', 9)
    for (const k of Object.keys(arg))
      check(
        ['to', 'input', 'format', 'onNull', 'onError'].includes(k),
        'Unknown $convert option ' + k,
        9,
      )
    for (const k of ['input', 'to']) check(Object.hasOwn(arg, k), 'Missing $convert option ' + k, 9)
    spec = arg
  } else {
    const args = Array.isArray(arg) ? arg : [arg]
    check(args.length === 1, op + ' requires a single argument', 50723)
    spec = { input: args[0], to: shorthand[op] }
    if (op === '$toString') spec.format = 'auto'
    if (op === '$toUUID') {
      spec.to = { type: 'binData', subtype: 4 }
      spec.format = 'uuid'
    }
  }
  const to = ev(spec.to),
    input = ev(spec.input),
    format = ev(own(spec, 'format'))
  const name = target(to)
  if (input == null) return Object.hasOwn(spec, 'onNull') ? ev(spec.onNull) : null
  if (name === null) return null
  if (format != null) {
    check(typeof format === 'string', 'Expected string format', 4341114)
    check(formats.has(format), 'Invalid conversion format', 4341125)
  }
  // Fallbacks handle conversion failures only. Expression evaluation and invalid
  // target, subtype or format options keep their own server error codes.
  try {
    return convert(input, name, to, format)
  } catch (e) {
    if (!(e instanceof BSONError || (e instanceof MongoError && e.code === 241))) throw e
    if (Object.hasOwn(spec, 'onError')) return ev(spec.onError)
    if (e instanceof BSONError) fail(241, 'Cannot convert ' + type(input) + ' to ' + name)
    throw e
  }
}
