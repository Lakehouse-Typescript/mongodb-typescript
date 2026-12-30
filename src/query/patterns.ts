import { BSONRegExp, BSONSymbol } from '../bson/bson.js'
import { check, fail, type Doc } from '../values.js'

export const isRegex = (v: any): v is RegExp | BSONRegExp =>
  v instanceof RegExp || v instanceof BSONRegExp
export function patternParts(value: RegExp | BSONRegExp | string) {
  if (typeof value === 'string') return { pattern: value, options: '' }
  if (value instanceof RegExp)
    return { pattern: value.source, options: value.flags.replace(/[dgvy]/g, '') }
  return { pattern: value.pattern, options: value.options }
}

const ascii: Record<string, string> = {
  alnum: 'A-Za-z0-9',
  alpha: 'A-Za-z',
  ascii: '\\x00-\\x7f',
  blank: ' \\t',
  cntrl: '\\x00-\\x1f\\x7f',
  digit: '0-9',
  graph: '!-~',
  lower: 'a-z',
  print: ' -~',
  punct: '!-/:-@\\[-\x60{-~',
  space: '\\t-\\r ',
  upper: 'A-Z',
  word: 'A-Za-z0-9_',
  xdigit: 'A-Fa-f0-9',
}
const unicode: Record<string, string> = {
  ...ascii,
  alnum: '\\p{L}\\p{N}',
  alpha: '\\p{L}',
  lower: '\\p{Ll}',
  upper: '\\p{Lu}',
  digit: '\\p{Nd}',
  space: '\\p{White_Space}',
  word: '\\p{L}\\p{N}_',
  cntrl: '\\p{Cc}',
}
const horizontal = '\\t \\u00a0\\u1680\\u180e\\u2000-\\u200a\\u202f\\u205f\\u3000'
const vertical = '\\n-\\r\\x85\\u2028\\u2029'
const utf8 = new TextEncoder()
const escape = (s: string) => s.replace(/[\\^$.*+?()[\]{}|]/g, '\\$&')
type Mode = { ignore: boolean; multi: boolean; dotAll: boolean; extended: boolean }
function mode(on: string, off = '', base?: Mode): Mode {
  const setting = (letter: string, value = false) =>
    on.includes(letter) || (!off.includes(letter) && value)
  return {
    ignore: setting('i', base?.ignore),
    multi: setting('m', base?.multi),
    dotAll: setting('s', base?.dotAll),
    extended: setting('x', base?.extended),
  }
}

// Translate text patterns to Unicode regular expressions. MongoDB uses LF as
// the newline convention and ASCII character classes until UCP is requested.
function translate(pattern: string, options: string, code: number) {
  let i = 0,
    captures = 0,
    serial = 0
  const hidden = new Set<number>()
  const ucp = pattern.startsWith('(*UCP)')
  if (ucp) i += 6
  const initial = mode(options)
  const classes = ucp ? unicode : ascii
  function atomic(atom: string, before: number) {
    // A lookahead commits the first match. Keep its internal capture separate
    // from the original group numbering, including nested atomic groups.
    const name = '$atomic' + serial++
    for (const n of [...hidden].sort((a, b) => b - a))
      if (n > before) {
        hidden.delete(n)
        hidden.add(n + 1)
      }
    hidden.add(before + 1)
    captures++
    return '(?=(?<' + name + '>' + atom + '))\\k<' + name + '>'
  }
  function escaped(inClass: boolean) {
    const char = pattern[i++]
    check(char !== undefined, 'Trailing escape in regular expression', code)
    if (char === 'Q') {
      const stop = pattern.indexOf('\\E', i)
      const literal = pattern.slice(i, stop < 0 ? undefined : stop)
      i = stop < 0 ? pattern.length : stop + 2
      return escape(literal)
    }
    if (!inClass) {
      if (char === 'A') return '^'
      if (char === 'z') return '$'
      if (char === 'Z') return '(?=\\n?$)'
      if (char === 'R') return '(?:\\r\\n|[\\n-\\x0c\\x85\\u2028\\u2029]|\\r(?!\\n))'
      if (char === 'N') return '[^\\n]'
      if (ucp && (char === 'b' || char === 'B')) {
        const word = '[\\p{L}\\p{N}_]'
        const boundary = '(?:(?<=' + word + ')(?!' + word + ')|(?<!' + word + ')(?=' + word + '))'
        return char === 'b' ? boundary : '(?!' + boundary + ')'
      }
    }
    if (!inClass && /[1-9]/.test(char)) {
      const from = i - 1
      while (i < pattern.length && /\d/.test(pattern[i])) i++
      return '\0' + pattern.slice(from, i) + '\0'
    }
    if (char === 'p' || char === 'P') {
      const prop = /^(?:\{([^}]+)\}|([A-Za-z]))/.exec(pattern.slice(i))
      check(prop, 'Expected a Unicode property', code)
      i += prop[0].length
      const name = prop[1] ?? prop[2]
      const symbol = '\\' + char
      if (/^[a-zA-Z_]+$/.test(name) && name.length > 2) {
        try {
          new RegExp(symbol + '{' + name + '}', 'u')
        } catch {
          return symbol + '{Script_Extensions=' + name + '}'
        }
      }
      return symbol + '{' + name + '}'
    }
    if (char === 'x' && pattern[i] === '{') return '\\u'
    if (char === 'a') return '\\x07'
    if (char === 'e') return '\\x1b'
    const lower = char.toLowerCase()
    const set =
      lower === 'h'
        ? horizontal
        : lower === 'v'
          ? vertical
          : lower === 's'
            ? ucp
              ? '\\p{White_Space}'
              : ascii.space
            : lower === 'w' && ucp
              ? '\\p{L}\\p{N}_'
              : lower === 'd' && ucp
                ? '\\p{Nd}'
                : null
    if (set !== null) {
      if (!inClass) return '[' + (char === lower ? '' : '^') + set + ']'
      if (char === lower) return set
    }
    if (!/[a-zA-Z0-9]/.test(char) && char.charCodeAt(0) < 128)
      return '\\x' + char.charCodeAt(0).toString(16).padStart(2, '0')
    return '\\' + char
  }
  function characterClass() {
    let out = '['
    const alternatives: string[] = []
    if (pattern[i] === '^') {
      out += '^'
      i++
    }
    if (pattern[i] === ']') {
      out += '\\]'
      i++
    }
    while (i < pattern.length) {
      const c = pattern[i++]
      if (c === ']') {
        if (!alternatives.length) return out + ']'
        const exclude = out.startsWith('[^')
        const rest = out.slice(exclude ? 2 : 1)
        if (rest) alternatives.push('[' + rest + ']')
        const union = '(?:' + alternatives.join('|') + ')'
        return exclude ? '(?!' + union + ')[\\s\\S]' : union
      }
      if (c === '[' && pattern[i] === ':') {
        const end = pattern.indexOf(':]', i + 1)
        const negate = pattern[i + 1] === '^'
        const name = pattern.slice(i + (negate ? 2 : 1), end)
        check(end !== -1 && Object.hasOwn(ascii, name), 'Unknown POSIX class', code)
        if (negate) alternatives.push('[^' + classes[name] + ']')
        else out += classes[name]
        i = end + 2
      } else out += c === '\\' ? escaped(true) : c
    }
    fail(code, 'Unclosed regular expression character class')
  }
  function group(flags: Mode, depth: number): string {
    check(depth <= 250, 'Regular expression nesting limit', code)
    let out = '',
      suffix = ''
    while (i < pattern.length) {
      const c = pattern[i++]
      if (c === ')') {
        check(depth > 0, 'Unexpected closing parenthesis', code)
        return out + suffix
      }
      if (flags.extended) {
        if (/[ \t\r\n\f\v]/.test(c)) continue
        if (c === '#') {
          const line = pattern.indexOf('\n', i)
          i = line < 0 ? pattern.length : line + 1
          continue
        }
      }
      let atom = c
      const previous = captures
      if (c === '(') {
        let commit = false
        let head = '(',
          inner = flags
        if (pattern.startsWith('?>', i)) {
          i += 2
          head = '(?:'
          commit = true
        } else if (pattern.startsWith('?P=', i)) {
          const name = /^\?P=([a-zA-Z_]\w*)\)/.exec(pattern.slice(i))
          check(name, 'Invalid named backreference', code)
          i += name[0].length
          out += '\\k<' + name[1] + '>'
          continue
        } else if (pattern[i] === '?') {
          if (pattern.startsWith('?#', i)) {
            const end = pattern.indexOf(')', i + 2)
            check(end >= 0, 'Unclosed regular expression comment', code)
            i = end + 1
            continue
          }
          const modify = /^\?([imsx]*)(?:-([imsx]+))?([:)])/.exec(pattern.slice(i))
          if (modify) {
            i += modify[0].length
            inner = mode(modify[1], modify[2], flags)
            head = inner.ignore === flags.ignore ? '(?:' : inner.ignore ? '(?i:' : '(?-i:'
            if (modify[3] === ')') {
              if (inner.ignore !== flags.ignore) {
                out += head
                suffix += ')'
              }
              flags = inner
              continue
            }
          } else {
            const special = /^\?(?:[=!]|<[=!]|P?<([a-zA-Z_]\w*)>|'([a-zA-Z_]\w*)')/.exec(
              pattern.slice(i),
            )
            check(special, 'Unsupported regular expression group', code)
            i += special[0].length
            const name = special[1] ?? special[2]
            head = name ? '(?<' + name + '>' : '(' + special[0]
            if (name) captures++
          }
        } else captures++
        atom = head + group(inner, depth + 1) + ')'
        if (commit) atom = atomic(atom, previous)
      } else if (c === '[') atom = characterClass()
      else if (c === '\\') atom = escaped(false)
      else if (c === '.') atom = flags.dotAll ? '[\\s\\S]' : '[^\\n]'
      else if (c === '^') atom = flags.multi ? '(?:^|(?<=\\n)(?!$))' : '^'
      else if (c === '$') atom = flags.multi ? '(?=\\n|$)' : '(?=\\n?$)'
      else if (c.codePointAt(0)! >= 0xd800 && c.codePointAt(0)! <= 0xdbff && i < pattern.length)
        atom += pattern[i++]
      if (/[?*+{]/.test(pattern[i] ?? '')) {
        const quant = /^(?:[?*+]|\{\d+(?:,\d*)?\})[+?]?/.exec(pattern.slice(i))?.[0]
        if (quant) {
          i += quant.length
          if (quant.length > 1 && quant.endsWith('+')) {
            atom = atomic(atom + quant.slice(0, -1), previous)
          } else atom += quant
        }
      }
      out += atom
    }
    check(!depth, 'Unclosed regular expression group', code)
    return out + suffix
  }
  const translated = group(initial, 0)
  const indices = Array.from({ length: captures }, (_, i) => i + 1).filter((n) => !hidden.has(n))
  const source = translated.replace(/\0(\d+)\0/g, (_, n) => '\\' + (indices[Number(n) - 1] ?? n))
  return { source, hidden, flags: initial.ignore ? 'iu' : 'u' }
}

const cache = new Map<string, { re: RegExp; hidden: Set<number> }>()
export function compilePattern(pattern: string, options: string, aggregate: boolean) {
  const code = aggregate ? 51111 : 51091
  check(/^[imsxu]*$/.test(options), 'Invalid regular expression option', 51108)
  check(pattern.length <= 16384, 'Regular expression exceeds 16384 bytes', code)
  const key = (aggregate ? 'a' : 'q') + options + '\0' + pattern
  const saved = cache.get(key)
  if (saved) return saved
  check(utf8.encode(pattern).length <= 16384, 'Regular expression exceeds 16384 bytes', code)
  const { source, hidden, flags } = translate(pattern, options, code)
  try {
    const re = new RegExp(source, flags + (aggregate ? 'g' : ''))
    const compiled = { re, hidden }
    if (cache.size >= 128) cache.delete(cache.keys().next().value!)
    cache.set(key, compiled)
    return compiled
  } catch {
    fail(code, 'Invalid regular expression')
  }
}

export function regexPredicate(pattern: any, query?: Doc) {
  check(isRegex(pattern) || typeof pattern === 'string', 'Expected a string or regex')
  const parts = patternParts(pattern)
  const hasOptions = query && Object.hasOwn(query, '$options')
  const options = hasOptions ? query.$options : undefined
  if (hasOptions) check(typeof options === 'string', 'Expected string $options')
  if (hasOptions && parts.options) {
    const first = Object.keys(query).indexOf('$options') < Object.keys(query).indexOf('$regex')
    check(first && !options, 'Multiple regex option sets', first ? 51074 : 51075)
  }
  check(!parts.pattern.includes('\0'), 'Null byte in regular expression')
  const flags = parts.options || options || ''
  const { re } = compilePattern(parts.pattern, flags, false)
  return (v: any) => {
    if (typeof v === 'string' || v instanceof BSONSymbol) return re.test(String(v))
    if (!isRegex(v)) return false
    const other = patternParts(v)
    return parts.pattern === other.pattern && flags === other.options
  }
}
