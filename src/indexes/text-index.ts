import { double } from '../expressions/arithmetic.js'
import { stem } from '../snowball.js'
import { languages, stopWords, type Language as Canonical } from './text-stop.js'
import type { IndexOptions, IndexSpec } from './indexes.js'
import { check, numeric, object, own, put, type Doc, type IndexKey } from '../values.js'

type Language = Canonical | keyof typeof languages
export type TextIndex = {
  language: Language
  override: string
  version: number
  weights: Record<string, number>
  ancestors: Set<string>
  wildcard: boolean
  prefix: string[]
  suffix: string[]
}

export function languageOf(name: string, version: number, code: number): Language {
  const key = version === 1 ? name : name.toLowerCase()
  if (version === 1 && Object.hasOwn(languages, key)) return key as keyof typeof languages
  const language = own(languages, key) ?? key
  if (Object.hasOwn(stopWords, language)) return language
  check(version === 1, 'Unsupported text search language ' + name, code)
  return 'none'
}

export function textIndex(fields: IndexKey, opts: IndexOptions) {
  const keys = Object.keys(fields)
  const first = keys.findIndex((k) => fields[k] === 'text')
  if (first < 0) {
    check(opts.weights === undefined, 'Weights require a text index', 67)
    return
  }
  const rawVersion = opts.textIndexVersion === undefined ? 3 : opts.textIndexVersion
  check(numeric(rawVersion), 'Expected numeric text index version', 14)
  const version = Math.trunc(Number(rawVersion))
  check([1, 2, 3].includes(version), 'Unsupported text index version', 67)
  const { default_language: defaultName = 'english', language_override: override = 'language' } =
    opts
  check(
    typeof defaultName === 'string' && typeof override === 'string',
    'Expected a string language option',
    14,
  )
  check(
    override.length && !override.startsWith('$') && !override.includes('.'),
    'Invalid language override',
    67,
  )
  const language = languageOf(defaultName, version, 67)
  let end = first
  const weights: Record<string, number> = {}
  if (keys[first] === '_fts') {
    check(keys[first + 1] === '_ftsx' && fields._ftsx === 1, 'Expected _ftsx: 1', 67)
    end += 2
  } else {
    check(!keys.includes('_fts') && !keys.includes('_ftsx'), 'Reserved text index key', 67)
    while (end < keys.length && fields[keys[end]] === 'text') put(weights, keys[end++], 1)
  }
  const prefix = keys.slice(0, first),
    suffix = keys.slice(end)
  check(
    [...prefix, ...suffix].every((k) => typeof fields[k] === 'number' && !k.startsWith('$')),
    'Text keys must be adjacent',
    67,
  )
  if (opts.weights !== undefined) {
    if (opts.weights === '$**') put(weights, '$**', 1)
    else {
      check(
        object(opts.weights),
        'Expected text weights',
        typeof opts.weights === 'string' ? 67 : 14,
      )
      for (const [k, v] of Object.entries(opts.weights)) {
        const weight = numeric(v) ? Math.trunc(Number(v)) : 0
        check(weight > 0 && weight < 100000, 'Invalid text weight', 67)
        put(weights, k, weight)
      }
    }
  }
  const names = Object.keys(weights).sort()
  check(names.length, 'Missing text index fields', 67)
  const ancestors = new Set<string>()
  for (const name of names) {
    if (name === '$**') continue
    const path = name.split('.')
    check(
      path.every((part) => part.length && !part.startsWith('$')),
      'Invalid text field',
      67,
    )
    for (let i = 1; i < path.length; i++) ancestors.add(path.slice(0, i).join('.'))
  }
  const key: IndexKey = {}
  for (const k of prefix) put(key, k, fields[k])
  key._fts = 'text'
  key._ftsx = 1
  for (const k of suffix) put(key, k, fields[k])
  const text: TextIndex = {
    prefix,
    suffix,
    language,
    override,
    version,
    weights,
    ancestors,
    wildcard: Object.hasOwn(weights, '$**'),
  }
  const spec: Partial<IndexSpec> = {
    weights: Object.fromEntries(names.map((k) => [k, weights[k]])),
    default_language: defaultName,
    language_override: override,
    textIndexVersion: text.version,
  }
  return { text, spec, key }
}

const asciiLower = (s: string) => s.replace(/[A-Z]/g, (c) => c.toLowerCase())
function fold(s: string, language: Language, version: number) {
  if (version < 3) return asciiLower(s)
  if (language === 'turkish') s = s.replace(/I/g, 'ı').replace(/İ/g, 'i')
  return s.toLowerCase().replace(/ς/g, 'σ')
}
function plain(s: string) {
  return s
    .normalize('NFD')
    .replace(/[\p{Diacritic}\ufeff]/gu, '')
    .normalize('NFC')
}
export function phraseText(s: string, language: Language, version: number, options: Doc) {
  if (!options.$caseSensitive) s = fold(s, language, version)
  return version === 3 && !options.$diacriticSensitive ? plain(s) : s
}
const delimiters =
  /[\p{White_Space}\p{Dash}\p{Quotation_Mark}\p{Terminal_Punctuation}\p{Pattern_Syntax}\u00ad\u30fb\uff65]+/u
const englishDelimiters =
  /(?:(?!')[\p{White_Space}\p{Dash}\p{Quotation_Mark}\p{Terminal_Punctuation}\p{Pattern_Syntax}\u00ad\u30fb\uff65])+/u
const legacy = /[\x09-\x0d\x20-\x2f\x3a-\x40\x5b-\x5e\x60\x7b-\x7e]+/
const legacyEnglish = /[\x09-\x0d\x20-\x26\x28-\x2f\x3a-\x40\x5b-\x5e\x60\x7b-\x7e]+/
export function* tokens(source: string, language: Language, version: number, options?: Doc) {
  const base: Canonical = own(languages, language) ?? language
  const english = base === 'english'
  const separator =
    version === 3 ? (english ? englishDelimiters : delimiters) : english ? legacyEnglish : legacy
  for (const word of source.split(separator)) {
    if (!word) continue
    const lower = fold(word, language, version)
    if (base === language && stopWords[base].has(lower)) continue
    const token = stem(base, options?.$caseSensitive ? word : lower)
    yield version === 3 && !options?.$diacriticSensitive ? plain(token) : token
  }
}

// Each array string is scored independently. Nested objects can set a local language.
export function textFields(
  index: TextIndex,
  row: Doc,
  visit: (s: string, language: Language, weight: number) => void,
) {
  const { weights, ancestors, wildcard, override, version } = index
  function walk(doc: Doc, prefix: string, language: Language) {
    if (Object.hasOwn(doc, override)) {
      const name = doc[override]
      check(typeof name === 'string', 'Language override must be a string', 17261)
      language = languageOf(name, version, 17262)
    }
    for (const [key, value] of Object.entries(doc)) {
      if (key.startsWith('$') || key.includes('.') || (wildcard && key === override)) continue
      const path = prefix + key
      const weight = own(weights, path) ?? (wildcard ? 1 : 0),
        nested = wildcard || ancestors.has(path)
      if (!weight && !nested) continue
      function item(v: any, inArray: boolean) {
        if (typeof v === 'string' && weight) visit(v, language, weight)
        else if (nested && object(v)) walk(v, path + '.', language)
        else if (Array.isArray(v) && (!inArray || wildcard))
          for (const entry of v) item(entry, true)
      }
      item(value, false)
    }
  }
  walk(row, '', index.language)
}
export function textEntries(index: TextIndex, row: Doc) {
  function field(path: string) {
    let value: any = row
    for (const k of path.split('.')) {
      value = own(value, k)
      check(!Array.isArray(value), 'Array in a non-text index field', 201)
    }
    return value ?? null
  }
  const prefix = index.prefix.map(field),
    suffix = index.suffix.map(field)
  const scores = new Map<string, number>()
  textFields(index, row, (s, language, weight) => {
    const counts = new Map<string, number>()
    let total = 0
    for (const term of tokens(s, language, index.version)) {
      counts.set(term, (counts.get(term) ?? 0) + 1)
      total++
    }
    const whole = counts.size === 1 ? asciiLower(s) : undefined
    for (const [term, count] of counts) {
      // The first occurrence contributes one, then each repeat adds half as much.
      const frequency = 2 - 2 ** (1 - count)
      const density = 0.5 + (0.5 * count) / total
      const score = weight * frequency * density * (term === whole ? 1.1 : 1)
      scores.set(term, (scores.get(term) ?? 0) + score)
    }
  })
  return Array.from(scores, ([term, score]) => [...prefix, term, double(score), ...suffix])
}
