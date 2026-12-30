import { check, object, type Doc } from '../values.js'
import { languageOf, phraseText, textFields, tokens, type TextIndex } from './text-index.js'

export function textFilter(filter: Doc) {
  let found: { spec: Doc; disjunction: boolean } | undefined
  function walk(doc: Doc, disjunction = false, negative = false) {
    if (!object(doc)) return
    if (Object.hasOwn(doc, '$text')) {
      check(!found && !negative, 'Only one positive text search is permitted')
      const spec = doc.$text
      check(object(spec), 'Expected text search options')
      check(Object.hasOwn(spec, '$search'), 'Missing $search field', 4)
      for (const [key, value] of Object.entries(spec)) {
        check(
          ['$search', '$language', '$caseSensitive', '$diacriticSensitive'].includes(key),
          'Unknown text query option',
        )
        check(
          typeof value === (key === '$search' || key === '$language' ? 'string' : 'boolean'),
          'Invalid text query option type',
          14,
        )
      }
      found = { spec, disjunction }
    }
    for (const key of ['$and', '$or', '$nor']) {
      if (!Object.hasOwn(doc, key) || !Array.isArray(doc[key])) continue
      for (const group of doc[key])
        walk(group, disjunction || key === '$or', negative || key === '$nor')
    }
  }
  walk(filter)
  return found
}

export function textQuery(text: TextIndex, spec: Doc) {
  const version = text.version
  const language = spec.$language ? languageOf(spec.$language, version, 2) : text.language
  const sensitive = spec.$caseSensitive || spec.$diacriticSensitive
  const lookups = new Set<string>(),
    positive = new Set<string>(),
    negative = new Set<string>()
  const phrases: string[] = [],
    negatedPhrases: string[] = []
  function add(value: string, exclude: boolean) {
    if (!exclude) for (const term of tokens(value, language, version)) lookups.add(term)
    for (const term of tokens(value, language, version, spec))
      (exclude ? negative : positive).add(term)
  }
  // A minus starts an exclusion at the beginning of a space-delimited
  // group. A hyphen between words simply separates terms.
  const query: string = spec.$search
  let start = 0,
    quoted = false,
    exclude = false
  for (let i = 0; i <= query.length; i++) {
    const end = i === query.length,
      quote = query[i] === '"'
    if (!end && !quote && (quoted || !/[ \r\n]/u.test(query[i]))) continue
    const piece = query.slice(start, i)
    if (quoted) {
      if (!end) (exclude ? negatedPhrases : phrases).push(piece)
      if (!exclude) add(piece, false)
    } else {
      if ((start === 0 || /[ \r\n]/u.test(query[start - 1])) && piece.startsWith('-'))
        exclude = true
      if (piece) add(piece, exclude)
      if (!quote) exclude = false
    }
    if (quote) quoted = !quoted
    start = i + 1
  }
  const normalize = (s: string) => phraseText(s, language, version, spec)
  const wanted = phrases.map(normalize),
    blocked = negatedPhrases.map(normalize)
  function matches(row: Doc) {
    if (!sensitive && !negative.size && !wanted.length && !blocked.length) return true
    let reject = false,
      hit = !sensitive
    const missing = new Set(wanted)
    textFields(text, row, (s, lang) => {
      if (reject) return
      if (missing.size || blocked.length) {
        const value = normalize(s)
        if (blocked.some((p) => value.includes(p))) reject = true
        for (const phrase of missing) if (value.includes(phrase)) missing.delete(phrase)
      }
      if (!hit || negative.size) {
        for (const term of tokens(s, lang, version, spec)) {
          if (negative.has(term)) reject = true
          if (positive.has(term)) hit = true
        }
      }
    })
    return hit && !reject && !missing.size
  }
  const parsed = {
    terms: [...positive].sort(),
    negatedTerms: [...negative].sort(),
    phrases,
    negatedPhrases,
  }
  return { parsed, matches, terms: [...lookups].sort() }
}
