import {
  civil,
  dateParts,
  dayMS,
  instant,
  isoStart,
  offsetFor,
  parseOffset,
  type Zone,
} from './calendar.js'
import { check, fail } from '../values.js'

const months =
  'January February March April May June July August September October November December'.split(' ')
const short = months.map((name) => name.slice(0, 3))
const digits = (n: number, width = 2) => String(n).padStart(width, '0')
export function validateFormat(format: unknown, reading: boolean): asserts format is string {
  check(typeof format === 'string', 'Expected date format string', reading ? 40684 : 18533)
  for (let i = 0; i < format.length; i++) {
    if (format[i] !== '%') continue
    check(++i < format.length, 'Trailing % in date format', 18535)
    check(
      'bdjmuzBGHLMSVYZ%'.includes(format[i]) || (!reading && 'Uw'.includes(format[i])),
      'Unknown date format token %' + format[i],
      18536,
    )
  }
}
export function formatDate(date: Date, tz: Zone, format?: string) {
  const p = dateParts(date, tz)
  const offset = Math.trunc(offsetFor(date, tz) / 60000)
  const abs = Math.abs(offset)
  const pieces: Record<string, string> = {
    Y: digits(p.year, 4),
    m: digits(p.month),
    d: digits(p.dayOfMonth),
    H: digits(p.hour),
    M: digits(p.minute),
    S: digits(p.second),
    L: digits(p.millisecond, 3),
    U: digits(p.week),
    w: String(p.dayOfWeek),
    j: digits(p.dayOfYear, 3),
    G: digits(p.isoWeekYear, 4),
    V: digits(p.isoWeek),
    u: String(p.isoDayOfWeek),
    z: (offset < 0 ? '-' : '+') + digits(Math.floor(abs / 60)) + digits(abs % 60),
    Z: String(offset),
    b: short[p.month - 1],
    B: months[p.month - 1],
    '%': '%',
  }
  const pattern = format ?? '%Y-%m-%dT%H:%M:%S.%L' + (tz === 0 ? 'Z' : '')
  return pattern.replace(/%(.)/g, (_, key: string) => {
    if (key === 'Y' || key === 'G')
      check(
        pieces[key].length === 4 && !pieces[key].includes('-'),
        'Date year outside four digit range',
        18537,
      )
    return pieces[key]
  })
}

type Fields = {
  Y?: number
  m?: number
  d?: number
  H?: number
  M?: number
  S?: number
  L?: number
  G?: number
  V?: number
  u?: number
  j?: number
  offset?: number
}
function invalid(): never {
  fail(241, 'Cannot parse date string')
}
function monthNumber(name: string) {
  const n = months.findIndex(
    (s, i) =>
      s.toLowerCase() === name.toLowerCase() || short[i].toLowerCase() === name.toLowerCase(),
  )
  return n < 0 ? invalid() : n + 1
}
const abbreviations: Record<string, number> = {
  Z: 0,
  UTC: 0,
  GMT: 0,
  EST: -5,
  EDT: -4,
  CST: -6,
  CDT: -5,
  MST: -7,
  MDT: -6,
  PST: -8,
  PDT: -7,
  CET: 1,
  CEST: 2,
  BST: 1,
  IST: 2,
  JST: 9,
  HST: -10,
  NZST: 12,
  NZDT: 13,
  EET: 2,
  EEST: 3,
  AKST: -9,
  AKDT: -8,
  AEST: 10,
  AEDT: 11,
  AWST: 8,
}
function textOffset(text: string) {
  const name = text.toUpperCase().replace(/^\(([A-Z]+)\)$/, '$1')
  if (Object.hasOwn(abbreviations, name)) return abbreviations[name] * 3600000
  if (name.length === 1) {
    const military = 'YXWVUTSRQPONZABCDEFGHIKLM'.indexOf(name)
    if (military >= 0) return (military - 12) * 3600000
  }
  const numeric = /^(?:GMT)?([+-])(\d{1,2})(?::?(\d\d))?$/.exec(name)
  if (!numeric || Number(numeric[3]) > 59) invalid()
  return parseOffset(numeric[1] + numeric[2].padStart(2, '0') + (numeric[3] ?? '')) ?? invalid()
}
function millisecond(text: string) {
  return Number(text.slice(0, 3).padEnd(3, '0'))
}
// Consume fields left to right. Literal separators never become regular expressions.
function explicit(text: string, pattern: string) {
  const out: Fields = {}
  let pos = 0
  function read(re: RegExp) {
    const match = re.exec(text.slice(pos))
    if (!match) invalid()
    pos += match[0].length
    return match[0]
  }
  for (let i = 0; i < pattern.length; i++) {
    if (pattern[i] !== '%') {
      if (text[pos++] !== pattern[i]) invalid()
      continue
    }
    const key = pattern[++i]
    switch (key) {
      case '%':
        if (text[pos++] !== '%') invalid()
        break
      case 'b':
      case 'B':
        out.m = monthNumber(read(/^[a-z]+/i))
        break
      case 'Y':
      case 'G':
        out[key] = Number(read(/^\d{1,4}/))
        break
      case 'L':
        out.L = millisecond(read(/^\d{1,3}/))
        break
      case 'u':
        out.u = Number(read(/^\d/))
        break
      case 'j':
        out.j = Number(read(/^\d{1,3}/))
        break
      case 'z':
        out.offset = textOffset(read(/^(?:(?:GMT)?[+-]\d{1,2}(?::?\d\d)?|[A-Z]+)/i))
        break
      case 'Z':
        out.offset = Number(read(/^[+-]\d+/)) * 60000
        break
      case 'M':
      case 'S':
        out[key] = Number(read(/^\d\d/))
        break
      case 'm':
      case 'd':
      case 'H':
      case 'V':
        out[key] = Number(read(/^\d{1,2}/))
        break
      default:
        invalid()
    }
  }
  if (pos !== text.length) invalid()
  return out
}

function automatic(value: string) {
  const text = value.trim().replace(/^(?:Mon|Tue|Wed|Thu|Fri|Sat|Sun),?\s+/i, '')
  const out: Fields = {}
  let match: RegExpExecArray | null
  if ((match = /^(\d{4})-?W(\d\d)(?:-?(\d))?/i.exec(text))) {
    out.G = +match[1]
    out.V = +match[2]
    out.u = Number(match[3] ?? 1)
  } else if (
    (match = /^(\d{4})[-/](\d{1,2})(?:[-/](\d{1,2}))?/.exec(text)) ||
    (match = /^(\d{4})(\d\d)(\d\d)/.exec(text))
  ) {
    out.Y = +match[1]
    out.m = +match[2]
    out.d = Number(match[3] ?? 1)
  } else if ((match = /^(\d{4})[-\s]+([a-z]+)[-\s]+(\d{1,2})/i.exec(text))) {
    out.Y = +match[1]
    out.m = monthNumber(match[2])
    out.d = +match[3]
  } else if ((match = /^(\d{1,2})\/(\d{1,2})\/(\d\d)(?!\d)/.exec(text))) {
    out.m = +match[1]
    out.d = +match[2]
    out.Y = +match[3] + (+match[3] < 70 ? 2000 : 1900)
  } else if ((match = /^(\d{1,2})([/.\-])(\d{1,2})\2(\d{4})/.exec(text))) {
    out.Y = +match[4]
    out.m = Number(match[match[2] === '/' ? 1 : 3])
    out.d = Number(match[match[2] === '/' ? 3 : 1])
  } else if ((match = /^(\d{1,2})[\s-]+([a-z]+)[,\s-]+(\d{4})/i.exec(text))) {
    out.Y = +match[3]
    out.m = monthNumber(match[2])
    out.d = +match[1]
  } else if ((match = /^([a-z]+)[\s-]+(\d{1,2})(?:st|nd|rd|th)?[,\s-]+(\d{4})/i.exec(text))) {
    out.Y = +match[3]
    out.m = monthNumber(match[1])
    out.d = +match[2]
  } else invalid()
  let rest = text.slice(match[0].length)
  const named = /^\s+(noon|midnight)\b/i.exec(rest)
  if (named) {
    out.H = named[1].toLowerCase() === 'noon' ? 12 : 0
    rest = rest.slice(named[0].length)
  }
  const clock =
    /^(?:T|\s+)(\d{1,2})(?::?(\d\d)(?:[:.]?(\d\d)(?:[.,](\d+))?)?)?(?:\s*([ap]m))?/i.exec(rest)
  if (clock) {
    out.H = +clock[1]
    out.M = Number(clock[2] ?? 0)
    out.S = Number(clock[3] ?? 0)
    out.L = millisecond(clock[4] ?? '')
    if (clock[5]) {
      if (out.H < 1 || out.H > 12) invalid()
      out.H = (out.H % 12) + (clock[5].toLowerCase() === 'pm' ? 12 : 0)
    }
    rest = rest.slice(clock[0].length)
  }
  if (rest.length) out.offset = textOffset(rest.trim())
  return out
}
export function parseDate(text: unknown, tz: Zone = 0, format?: string) {
  if (typeof text !== 'string') invalid()
  const {
    Y,
    m,
    d,
    H = 0,
    M = 0,
    S = 0,
    L = 0,
    G,
    V,
    u = 1,
    j,
    offset,
  } = format === undefined ? automatic(text) : explicit(text, format)
  if (H > 23 || M > 59 || S > 59) invalid()
  let local: Date
  if (G !== undefined) {
    if (
      Y !== undefined ||
      m !== undefined ||
      d !== undefined ||
      j !== undefined ||
      u < 1 ||
      u > 7 ||
      (V ?? 1) < 1 ||
      (V ?? 1) > 53
    )
      invalid()
    local = new Date(isoStart(G) + (((V ?? 1) - 1) * 7 + u - 1) * dayMS)
  } else if (Y !== undefined && j !== undefined) {
    // The parser counts elapsed days from January 1 for %j.
    local = civil(Y, 1, j + 1)
  } else {
    if (Y === undefined || m === undefined || d === undefined) invalid()
    local = civil(Y, m, d)
    if (local.getUTCFullYear() !== Y || local.getUTCMonth() + 1 !== m || local.getUTCDate() !== d)
      invalid()
  }
  local.setUTCHours(H, M, S, L)
  if (offset !== undefined && tz !== 0) invalid()
  const result = instant(local, offset ?? tz)
  if (!Number.isFinite(+result)) invalid()
  return result
}
