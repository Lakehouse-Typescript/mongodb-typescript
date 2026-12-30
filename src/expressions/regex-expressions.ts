import { constantOperand } from './expressions.js'
import { compilePattern, isRegex, patternParts } from '../query/patterns.js'
import { byteLength } from '../bson/utf8.js'
import { codePoints } from './string-expressions.js'
import { check, object, type Doc } from '../values.js'

// The 8.0 server accounts for each match document and its captured values.
// Short strings fit directly in the BSON value slot.
const bufferLimit = 125 * 1024 * 1024
function stringStorage(value: string | null) {
  if (!value || value.length <= 4) return 0
  const bytes = byteLength(value)
  return bytes > 12 ? 24 + bytes : 0
}

type Evaluate = (arg: any) => any
export const regexExpressions = new Set(['$regexMatch', '$regexFind', '$regexFindAll'])
function prepare(value: any, options: any) {
  check(
    value == null || typeof value === 'string' || isRegex(value),
    'Expected a string or regex',
    51105,
  )
  check(options == null || typeof options === 'string', 'Expected a string for options', 51106)
  const parts = patternParts(value ?? '')
  check(options == null || !parts.options, 'Multiple regex option sets', 51107)
  check(!parts.pattern.includes('\0'), 'Null byte in regex', 51109)
  check(!options?.includes('\0'), 'Null byte in regex options', 51110)
  if (value == null) return null
  return compilePattern(parts.pattern, options ?? parts.options, true)
}
export function regexArguments(op: string, arg: any, ev: Evaluate) {
  check(object(arg), 'Expected object for ' + op, 51103)
  for (const key of Object.keys(arg))
    check(['input', 'regex', 'options'].includes(key), 'Unknown regex option ' + key, 31024)
  check(Object.hasOwn(arg, 'input'), 'Missing input for ' + op, 31022)
  check(Object.hasOwn(arg, 'regex'), 'Missing regex for ' + op, 31023)
  if (constantOperand(arg.regex) && constantOperand(arg.options))
    return prepare(ev(arg.regex), ev(arg.options))
}
export function regexExpression(op: string, arg: Doc, ev: Evaluate) {
  const constant = regexArguments(op, arg, ev)
  const text = ev(arg.input)
  const pattern = constant === undefined ? ev(arg.regex) : undefined
  const options = constant === undefined ? ev(arg.options) : undefined
  check(text == null || typeof text === 'string', 'Expected a string input for ' + op, 51104)
  const compiled = constant === undefined ? prepare(pattern, options) : constant
  const all = op === '$regexFindAll'
  if (text == null || !compiled) return all ? [] : op === '$regexMatch' ? false : null
  const { re, hidden } = compiled
  re.lastIndex = 0
  if (op === '$regexMatch') return re.test(text)
  const results: Doc[] = []
  let used = 0
  let cursor = 0,
    idx = 0
  do {
    const found = re.exec(text)
    if (!found) break
    const captures: (string | null)[] = []
    for (let i = 1; i < found.length; i++) if (!hidden.has(i)) captures.push(found[i] ?? null)
    idx += codePoints(text, cursor, found.index)
    const row = { match: found[0], idx, captures }
    if (!all) return row
    used += 429 + stringStorage(found[0]) + captures.length * 16
    for (const capture of captures) used += stringStorage(capture)
    check(used <= bufferLimit, 'Exceeded the $regexFindAll output buffer limit', 51151)
    results.push(row)
    cursor = found.index
    // Resume after one complete code point on a zero-width match.
    if (!found[0]) re.lastIndex += text.codePointAt(cursor)! > 0xffff ? 2 : 1
  } while (re.lastIndex < text.length)
  return all ? results : null
}
