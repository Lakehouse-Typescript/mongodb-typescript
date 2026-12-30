import { byteLength } from '../bson/utf8.js'
import { maxDocumentSize } from '../limits.js'
import { BSONSymbol, Code, Decimal128, Timestamp } from '../bson/bson.js'
import { decimalInteger, int32, searchBound } from './convert-numeric.js'
import { formatDate } from './date-text.js'
import { binaryParts } from '../bson/double-decimal.js'
import { check, compare, fail, numeric, object, type, type Doc } from '../values.js'

const one = new Set(['$toLower', '$toUpper', '$strLenBytes', '$strLenCP'])
const two = new Set(['$split', '$strcasecmp'])
const three = new Set(['$substr', '$substrBytes', '$substrCP'])
const search = new Set(['$indexOfBytes', '$indexOfCP'])
const trimming = new Set(['$trim', '$ltrim', '$rtrim'])
const replace = new Set(['$replaceOne', '$replaceAll'])
const utf8 = new TextEncoder()
const decoder = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true })
const whitespace = new Set(
  '\0\t\n\v\f\r \u00a0\u1680\u2000\u2001\u2002\u2003\u2004\u2005\u2006\u2007\u2008\u2009\u200a',
)
type Evaluate = (x: any) => any

export function isStringExpression(op: string) {
  return (
    op === '$concat' ||
    one.has(op) ||
    two.has(op) ||
    three.has(op) ||
    search.has(op) ||
    trimming.has(op) ||
    replace.has(op)
  )
}
export function stringArguments(op: string, arg: any): any[] {
  if (trimming.has(op) || replace.has(op)) {
    const trim = trimming.has(op)
    check(object(arg), 'Expected object for ' + op, trim ? 50696 : 51751)
    const keys = trim ? ['input', 'chars'] : ['input', 'find', 'replacement']
    for (const key of Object.keys(arg))
      check(keys.includes(key), 'Unknown ' + op + ' option ' + key, trim ? 50694 : 51750)
    check(Object.hasOwn(arg, 'input'), 'Missing input for ' + op, trim ? 50695 : 51749)
    if (!trim) {
      check(Object.hasOwn(arg, 'find'), 'Missing find for ' + op, 51748)
      check(Object.hasOwn(arg, 'replacement'), 'Missing replacement for ' + op, 51747)
    }
    return []
  }
  const args = Array.isArray(arg) ? arg : [arg]
  if (search.has(op))
    check(args.length >= 2 && args.length <= 4, 'Expected two to four operands for ' + op, 28667)
  else if (op !== '$concat')
    check(
      args.length === (one.has(op) ? 1 : two.has(op) ? 2 : 3),
      'Invalid argument count for ' + op,
      16020,
    )
  return args
}

// The implicit string conversion used by substring and case expressions has
// six significant digits and rounds exact halfway values to the even digit.
function formatDouble(n: number) {
  if (Number.isNaN(n)) return 'nan'
  const sign = n < 0 || Object.is(n, -0) ? '-' : ''
  if (!Number.isFinite(n)) return sign + 'inf'
  if (!n) return sign + '0'
  const { coefficient, exp } = binaryParts(n)
  const drop = String(coefficient).length - 6
  const divisor = 10n ** BigInt(Math.max(0, drop))
  let digits = (coefficient / divisor) * 10n ** BigInt(Math.max(0, -drop))
  const twice = 2n * (coefficient % divisor)
  if (twice > divisor || (twice === divisor && digits % 2n)) digits++
  let exponent = exp + drop + 5
  if (digits === 1000000n) {
    digits = 100000n
    exponent++
  }
  const text = String(digits).replace(/0+$/, '')
  if (exponent < -4 || exponent >= 6)
    return (
      sign +
      text[0] +
      (text.length > 1 ? '.' + text.slice(1) : '') +
      'e' +
      (exponent < 0 ? '-' : '+') +
      String(Math.abs(exponent)).padStart(2, '0')
    )
  const point = exponent + 1
  if (point <= 0) return sign + '0.' + '0'.repeat(-point) + text
  if (point >= text.length) return sign + text.padEnd(point, '0')
  return sign + text.slice(0, point) + '.' + text.slice(point)
}
const months = 'Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec'.split(' ')
function coerce(value: any): string {
  if (value == null) return ''
  if (typeof value === 'string') return value
  if (value instanceof BSONSymbol) return value.value
  if (value instanceof Code && !value.scope) return value.code
  if (value instanceof Date) return formatDate(value, 0)
  if (value instanceof Timestamp) {
    const date = new Date(value.t * 1000)
    const time = [date.getHours(), date.getMinutes(), date.getSeconds()]
      .map((n) => String(n).padStart(2, '0'))
      .join(':')
    return (
      months[date.getMonth()] +
      ' ' +
      String(date.getDate()).padStart(2, ' ') +
      ' ' +
      time +
      ':' +
      value.i
    )
  }
  if (numeric(value)) return type(value) === 'double' ? formatDouble(Number(value)) : String(value)
  fail(16007, 'Cannot convert ' + type(value) + ' to a string')
}
function upper(value: string) {
  return value.replace(/[a-z]/g, (c) => c.toUpperCase())
}
export function codePoints(text: string, from = 0, end = text.length) {
  let n = 0
  for (let i = from; i < end; n++) i += text.codePointAt(i)! > 0xffff ? 2 : 1
  return n
}
function offset(text: string, start: number, count: number) {
  let i = start
  for (; i < text.length && count > 0; count--) i += text.codePointAt(i)! > 0xffff ? 2 : 1
  return i
}
function width(cp: number) {
  return cp < 0x80 ? 1 : cp < 0x800 ? 2 : cp < 0x10000 ? 3 : 4
}
function indexOf(cp: boolean, args: any[], ev: Evaluate) {
  const text = ev(args[0])
  if (text == null) return null
  check(typeof text === 'string', 'Expected a string to search', cp ? 40093 : 40091)
  const needle = ev(args[1])
  check(typeof needle === 'string', 'Expected a string to find', cp ? 40094 : 40092)
  const start = args.length >= 3 ? searchBound(ev(args[2])) : 0
  const end = args.length >= 4 ? searchBound(ev(args[3])) : Infinity
  if (start > end) return -1
  if (cp) {
    if (!text && !needle && !start) return 0
    const from = offset(text, 0, start)
    if (from === text.length || start === end) return -1
    const pos = text.indexOf(needle, from)
    if (pos < 0) return -1
    const index = start + codePoints(text, from, pos)
    return index < end ? index : -1
  }
  if (!needle) return start <= byteLength(text) ? start : -1
  // Move a partial UTF-8 start to the next complete character, then delegate
  // the actual search to the runtime even for long, repetitive needles.
  let from = 0,
    skipped = 0
  while (skipped < start && from < text.length) {
    const cp = text.codePointAt(from)!
    skipped += width(cp)
    from += cp > 0xffff ? 2 : 1
  }
  const pos = text.indexOf(needle, from)
  if (pos < 0) return -1
  const index = byteLength(text, pos)
  return index + byteLength(needle) <= end ? index : -1
}

function byteIndex(value: any) {
  if (value instanceof Decimal128) {
    if (!Number.isFinite(Number(value))) return -1
    const n = decimalInteger(value, 'nearest', 31109)
    return n > 9223372036854775807n || n < -9223372036854775808n ? -1 : Number(n)
  }
  const n = Math.trunc(Number(value))
  if (type(value) === 'double')
    check(n >= -(2 ** 63) && n < 2 ** 63, 'Expected a signed 64-bit index', 31109)
  return n
}
function substring(cp: boolean, [value, index, size]: any[]) {
  const text = coerce(value)
  if (cp) {
    const start = int32(index, 34450)
    const length = int32(size, 34452)
    check(length >= 0, 'Expected a nonnegative length', 34454)
    check(start >= 0, 'Expected a nonnegative start index', 34455)
    const from = offset(text, 0, start)
    return text.slice(from, offset(text, from, length))
  }
  check(numeric(index), 'Expected a numeric byte index', 16034)
  check(numeric(size), 'Expected a numeric byte count', 16035)
  const start = byteIndex(index),
    length = byteIndex(size)
  check(start >= 0, 'Expected a nonnegative byte index', 50752)
  const bytes = utf8.encode(text)
  if (start >= bytes.length) return ''
  const end = length < 0 ? bytes.length : Math.min(bytes.length, start + length)
  check((bytes[start] & 0xc0) !== 0x80, 'Start is a UTF-8 continuation byte', 28656)
  check(end === bytes.length || (bytes[end] & 0xc0) !== 0x80, 'End splits a UTF-8 character', 28657)
  return decoder.decode(bytes.subarray(start, end))
}
function trim(op: string, arg: Doc, ev: Evaluate) {
  const text = ev(arg.input)
  if (text == null) return null
  check(typeof text === 'string', 'Expected string input for ' + op, 50699)
  let chars = whitespace
  if (Object.hasOwn(arg, 'chars')) {
    const v = ev(arg.chars)
    if (v == null) return null
    check(typeof v === 'string', 'Expected string chars for ' + op, 50700)
    chars = new Set(v)
  }
  let start = 0,
    end = text.length
  if (op !== '$rtrim')
    for (const c of text) {
      if (!chars.has(c)) break
      start += c.length
    }
  if (op !== '$ltrim')
    while (end > start) {
      const last = text.charCodeAt(end - 1)
      const at = end - (last >= 0xdc00 && last <= 0xdfff ? 2 : 1)
      if (!chars.has(text.slice(at, end))) break
      end = at
    }
  return text.slice(start, end)
}
function stringResult(value: string) {
  // A UTF-16 unit needs at most three bytes when encoded as UTF-8.
  if (value.length * 3 >= maxDocumentSize)
    check(byteLength(value) < maxDocumentSize, 'String exceeds the aggregation size limit', 16493)
  return value
}
function replacement(op: string, arg: Doc, ev: Evaluate) {
  const input = ev(arg.input),
    find = ev(arg.find),
    value = ev(arg.replacement)
  check(input == null || typeof input === 'string', 'Expected a string input', 51746)
  check(find == null || typeof find === 'string', 'Expected a string to find', 51745)
  check(value == null || typeof value === 'string', 'Expected a replacement string', 51744)
  if (input == null || find == null || value == null) return null
  if (op === '$replaceOne') return stringResult(input.replace(find, () => value))
  if (!find && value && /[^\x00-\x7f]/.test(input))
    fail(22, 'Replacement would split a UTF-8 character')
  const growth = value.length - find.length
  if (growth > 0 && input.length + (input.length + 1) * growth >= maxDocumentSize) {
    let count = 0
    if (!find) count = input.length + 1
    else
      for (let i = input.indexOf(find); i !== -1; i = input.indexOf(find, i + find.length)) count++
    check(input.length + count * growth < maxDocumentSize, 'Replacement string too large', 16493)
  }
  return stringResult(input.replaceAll(find, () => value))
}
export function stringExpression(op: string, arg: any, ev: Evaluate) {
  const args = stringArguments(op, arg)
  if (trimming.has(op)) return trim(op, arg, ev)
  if (replace.has(op)) return replacement(op, arg, ev)
  if (search.has(op)) return indexOf(op === '$indexOfCP', args, ev)
  if (three.has(op)) return substring(op === '$substrCP', args.map(ev))
  if (op === '$concat') {
    let result = ''
    for (const arg of args) {
      const part = ev(arg)
      if (part == null) return null
      check(typeof part === 'string', 'Expected strings for $concat', 16702)
      // Keep evaluating for nulls and type errors after the result is known
      // to be oversized, while bounding the accumulated string.
      if (result.length < maxDocumentSize) result += part
    }
    return stringResult(result)
  }
  const [a, b] = args.map(ev)
  switch (op) {
    case '$split':
      if (a == null || b == null) return null
      check(typeof a === 'string', 'Expected a string input for $split', 40085)
      check(typeof b === 'string', 'Expected a string separator', 40086)
      check(b.length, 'Expected a nonempty separator', 40087)
      return a.split(b)
    case '$strLenCP':
      check(typeof a === 'string', 'Expected a string for $strLenCP', 34471)
      return codePoints(a)
    case '$strLenBytes':
      check(typeof a === 'string', 'Expected a string for $strLenBytes', 34473)
      return byteLength(a)
    case '$toLower':
      return coerce(a).replace(/[A-Z]/g, (c) => c.toLowerCase())
    case '$toUpper':
      return upper(coerce(a))
    case '$strcasecmp':
      return Math.sign(compare(upper(coerce(a)), upper(coerce(b))))
  }
}
