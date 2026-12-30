import { BSONType, Long } from '../bson/bson.js'
import { doubleDecimal } from '../bson/double-decimal.js'
import { queryInteger } from '../expressions/numeric-predicates.js'
import { compilePattern, isRegex, regexPredicate } from '../query/patterns.js'
import {
  check,
  compare,
  fail,
  key,
  matchesType,
  numberParts,
  numeric,
  object,
  own,
  type,
  values,
  type Doc,
} from '../values.js'

const keywords = new Set(
  'bsonType type properties patternProperties additionalProperties dependencies required items additionalItems minimum maximum exclusiveMinimum exclusiveMaximum multipleOf minItems maxItems minLength maxLength minProperties maxProperties uniqueItems pattern enum allOf anyOf oneOf not title description'.split(
    ' ',
  ),
)
const jsonTypes = new Set(['object', 'array', 'string', 'number', 'boolean', 'null'])
type Rule = (v: any, failures?: Doc[], candidates?: any[]) => boolean
type Parsed = { test: Rule; metadata: Doc; impossible?: Doc }
const has = Object.hasOwn

// Schema equality ignores field order at every object level. Array order and
// the normal BSON numeric comparison rules still apply.
function schemaValue(v: any): unknown {
  if (Array.isArray(v)) return ['array', v.map(schemaValue)]
  if (object(v))
    return [
      'object',
      Object.keys(v)
        .sort()
        .map((k) => [k, schemaValue(v[k])]),
    ]
  return key(v)
}
function schemaKey(v: any): string {
  return JSON.stringify(schemaValue(v))
}
function names(v: any, keyword: string): string[] {
  check(
    Array.isArray(v) && v.every((x) => typeof x === 'string'),
    keyword + ' expects an array of strings',
    14,
  )
  check(
    v.length && new Set(v).size === v.length,
    keyword + ' expects unique entries in a nonempty array',
    9,
  )
  return v
}
function types(spec: Doc) {
  const bson = has(spec, 'bsonType')
  check(!bson || !has(spec, 'type'), 'Choose type or bsonType', 9)
  if (!bson && !has(spec, 'type')) return
  const keyword = bson ? 'bsonType' : 'type'
  const raw = spec[keyword]
  const list = names(Array.isArray(raw) ? raw : [raw], keyword)
  return list.map((name) => {
    check(name !== 'integer', 'Use a numeric BSON type for integers', 9)
    check(
      bson ? name === 'number' || has(BSONType, name) : jsonTypes.has(name),
      'Unknown ' + keyword + ' ' + name,
    )
    return name === 'boolean' ? 'bool' : name
  })
}
function entries(spec: Doc, keyword: string) {
  if (!has(spec, keyword)) return []
  check(object(spec[keyword]), keyword + ' expects an object', 14)
  return Object.entries(spec[keyword] as Doc)
}
function optionalSchema(spec: Doc, keyword: string) {
  if (!has(spec, keyword)) return true
  const v = spec[keyword]
  return typeof v === 'boolean' ? v : parse(v)
}
function detail(rule: Parsed, v: any, candidates?: any[]) {
  if (rule.impossible) return rule.impossible
  const failures: Doc[] = []
  rule.test(v, failures, candidates)
  return failures
}
function simple(
  spec: Doc,
  operatorName: string,
  test: (v: any) => boolean,
  reason: string,
  extra?: (v: any) => Doc,
  exclusive?: string,
): Rule {
  return (v, errors, candidates) => {
    if (candidates ? candidates.some(test) : test(v)) return true
    if (errors) {
      const specifiedAs: Doc = { [operatorName]: spec[operatorName] }
      if (exclusive && spec[exclusive]) specifiedAs[exclusive] = true
      if (candidates) {
        const actual = [...new Set(candidates.map(type))].sort()
        errors.push({
          operatorName,
          specifiedAs,
          reason,
          consideredValues: candidates.slice(0, 10),
          ...(candidates.length > 10 ? { consideredValuesTruncated: true } : {}),
          ...(extra
            ? actual.length === 1
              ? { consideredType: actual[0] }
              : { consideredTypes: actual }
            : {}),
        })
      } else errors.push({ operatorName, specifiedAs, reason, consideredValue: v, ...extra?.(v) })
    }
    return false
  }
}
function codePoints(value: string) {
  let count = 0
  for (let i = 0; i < value.length; i++, count++) if (value.codePointAt(i)! > 0xffff) i++
  return count
}
function lengthRules(spec: Doc, kind: 'Length' | 'Properties' | 'Items', rules: Rule[]) {
  for (const prefix of kind === 'Length' ? ['max', 'min'] : ['min', 'max']) {
    const operatorName = prefix + kind
    if (!has(spec, operatorName)) continue
    const bound = queryInteger(spec[operatorName])
    check(bound !== undefined && bound >= 0n, operatorName + ' requires a nonnegative integer', 9)
    const limit = Number(bound)
    rules.push((v, errors) => {
      const count =
        kind === 'Length' ? codePoints(v) : kind === 'Properties' ? Object.keys(v).length : v.length
      if (prefix === 'max' ? count <= limit : count >= limit) return true
      if (errors) {
        const info = { operatorName, specifiedAs: { [operatorName]: spec[operatorName] } }
        if (kind === 'Properties')
          errors.push({
            ...info,
            reason: 'specified number of properties was not satisfied',
            numberOfProperties: count,
          })
        else if (kind === 'Items')
          errors.push({
            ...info,
            reason: 'array did not match specified length',
            consideredValue: v,
            numberOfItems: count,
          })
        else
          errors.push({
            ...info,
            reason: 'specified string length was not satisfied',
            consideredValue: v,
          })
      }
      return false
    })
  }
}
function multiple(v: any, y: ReturnType<typeof numberParts>) {
  if (/Infinity|NaN/.test(String(v))) return false
  const x = numberPartsForModulo(v)
  const scale = Math.min(x.exp, y.exp)
  return (
    (x.digits * 10n ** BigInt(x.exp - scale)) % (y.digits * 10n ** BigInt(y.exp - scale)) === 0n
  )
}
function numberPartsForModulo(v: any) {
  return numberParts(type(v) === 'double' ? doubleDecimal(Number(v)) : v)
}
function scalarRules(spec: Doc, root: boolean, strings: Rule[], numbers: Rule[]) {
  if (has(spec, 'pattern')) {
    check(typeof spec.pattern === 'string', 'Expected a string pattern', 14)
    if (!root) {
      strings.push(
        simple(spec, 'pattern', regexPredicate(spec.pattern), 'regular expression did not match'),
      )
    }
  }
  lengthRules(spec, 'Length', strings)
  if (has(spec, 'multipleOf')) {
    const n = spec.multipleOf
    check(numeric(n), 'Expected numeric multipleOf', 14)
    check(String(n) === 'NaN' || compare(n, 0) > 0, 'Expected a positive divisor', 9)
    if (!root) {
      check(!/Infinity|NaN/.test(String(n)), 'Expected finite multipleOf')
      const divisor = numberPartsForModulo(n)
      numbers.push(
        simple(
          spec,
          'multipleOf',
          (v) => multiple(v, divisor),
          'considered value is not a multiple of the specified value',
        ),
      )
    }
  }
  for (const keyword of ['maximum', 'minimum']) {
    const exclusive = keyword === 'maximum' ? 'exclusiveMaximum' : 'exclusiveMinimum'
    if (has(spec, exclusive)) {
      check(has(spec, keyword), exclusive + ' requires ' + keyword, 9)
      check(typeof spec[exclusive] === 'boolean', exclusive + ' must be boolean', 14)
    }
    if (!has(spec, keyword)) continue
    const n = spec[keyword]
    check(numeric(n), keyword + ' expects a number', 14)
    numbers.push(
      simple(
        spec,
        keyword,
        (v) => {
          const cmp = compare(v, n)
          if (!cmp) return !spec[exclusive]
          if (String(v) === 'NaN' || String(n) === 'NaN') return false
          return keyword === 'maximum' ? cmp < 0 : cmp > 0
        },
        'comparison failed',
        undefined,
        exclusive,
      ),
    )
  }
}

function arrayRules(spec: Doc, rules: Rule[]) {
  lengthRules(spec, 'Items', rules)
  if (has(spec, 'uniqueItems'))
    check(typeof spec.uniqueItems === 'boolean', 'Expected boolean uniqueItems', 14)
  if (spec.uniqueItems)
    rules.push((v: any[], errors) => {
      const seen = new Set<string>()
      for (const item of v) {
        const k = schemaKey(item)
        if (seen.has(k)) {
          errors?.push({
            operatorName: 'uniqueItems',
            specifiedAs: { uniqueItems: true },
            reason: 'found a duplicate item',
            consideredValue: v,
            duplicatedValue: item,
          })
          return false
        }
        seen.add(k)
      }
      return true
    })
  const tuple = Array.isArray(spec.items)
    ? (spec.items.map((s: any) => parse(s)) as Parsed[])
    : undefined
  const items = !tuple && has(spec, 'items') ? parse(spec.items) : undefined
  const extra = optionalSchema(spec, 'additionalItems')
  if (tuple?.length)
    rules.push((v: any[], errors) => {
      const details = errors ? ([] as Doc[]) : undefined
      for (let i = 0; i < tuple.length && i < v.length; i++) {
        if (tuple[i].test(v[i])) continue
        if (!details) return false
        details.push({ itemIndex: new Long(BigInt(i)), details: detail(tuple[i], v[i]) })
      }
      if (!details?.length) return true
      errors?.push({ operatorName: 'items', details })
      return false
    })
  if (tuple && extra === false)
    rules.push((v: any[], errors) => {
      if (v.length <= tuple.length) return true
      errors?.push({
        operatorName: 'additionalItems',
        specifiedAs: { additionalItems: false },
        reason: 'found additional items',
        additionalItems: v.slice(tuple.length),
      })
      return false
    })
  const child = items ?? (tuple && typeof extra !== 'boolean' ? extra : undefined)
  if (child)
    rules.push((v: any[], errors) => {
      for (let i = tuple?.length ?? 0; i < v.length; i++) {
        if (child.test(v[i])) continue
        errors?.push({
          operatorName: items ? 'items' : 'additionalItems',
          ...child.metadata,
          reason: items
            ? 'At least one item did not match the sub-schema'
            : 'At least one additional item did not match the sub-schema',
          itemIndex: i,
          details: detail(child, v[i]),
        })
        return false
      }
      return true
    })
}
function fields(v: Doc, name: string) {
  if (!name.includes('.') || name.split('.').some((x) => !x))
    return has(v, name) ? [own(v, name)] : []
  return values(v, name).filter((x) => x !== undefined)
}
function present(v: Doc, name: string) {
  return name.includes('.') ? fields(v, name).length > 0 : has(v, name)
}
function objectRules(spec: Doc, root: boolean, rules: Rule[]) {
  const required = has(spec, 'required') ? [...names(spec.required, 'required')].sort(compare) : []
  const properties = new Map(entries(spec, 'properties').map(([name, s]) => [name, parse(s)]))
  if (properties.size)
    rules.push((v: Doc, errors) => {
      const failing = errors ? ([] as Doc[]) : undefined
      let ok = true
      for (const [propertyName, child] of properties) {
        const found = fields(v, propertyName)
        const candidates = found.length > 1 ? found : undefined
        if (!found.length || child.test(found[0], undefined, candidates)) continue
        if (!failing) return false
        ok = false
        const details = detail(child, found[0], candidates)
        if (!Array.isArray(details) || details.length)
          failing.push({ propertyName, ...child.metadata, details })
      }
      if (failing?.length)
        errors?.push({ operatorName: 'properties', propertiesNotSatisfied: failing })
      return ok
    })
  const patterns = entries(spec, 'patternProperties').map(([pattern, s]) => {
    const child = parse(s)
    try {
      return { pattern, child, re: compilePattern(pattern, '', false).re }
    } catch {
      fail(2, 'Invalid regular expression in patternProperties')
    }
  })
  const extra = optionalSchema(spec, 'additionalProperties')
  if (patterns.length || extra !== true)
    rules.push((v: Doc, errors) => {
      const additional: string[] = []
      const failed = new Map<string, Doc>()
      let invalid: Doc | undefined
      for (const name of Object.keys(v)) {
        let allowed = properties.has(name)
        for (const { pattern, child, re } of patterns) {
          if (!re.test(name)) continue
          allowed = true
          if (failed.has(pattern) || child.test(v[name])) continue
          if (!errors) return false
          failed.set(pattern, {
            propertyName: name,
            ...child.metadata,
            regexMatched: pattern,
            details: detail(child, v[name]),
          })
        }
        if (allowed || extra === true || invalid) continue
        if (extra === false) {
          if (!errors) return false
          additional.push(name)
        } else if (!extra.test(v[name])) {
          if (!errors) return false
          invalid = {
            operatorName: 'additionalProperties',
            ...extra.metadata,
            reason: 'at least one additional property did not match the subschema',
            failingProperty: name,
            details: detail(extra, v[name]),
          }
        }
      }
      if (additional.length)
        errors?.push({
          operatorName: 'additionalProperties',
          specifiedAs: { additionalProperties: false },
          additionalProperties: additional,
        })
      if (invalid) errors?.push(invalid)
      if (failed.size)
        errors?.push({
          operatorName: 'patternProperties',
          details: patterns.flatMap(({ pattern }) => failed.get(pattern) ?? []),
        })
      return !additional.length && !invalid && !failed.size
    })
  if (required.length)
    rules.push((v, errors) => {
      if (!errors) return required.every((name) => present(v, name))
      const missingProperties = required.filter((name) => !present(v, name))
      if (!missingProperties.length) return true
      errors.push({
        operatorName: 'required',
        specifiedAs: { required: spec.required },
        missingProperties,
      })
      return false
    })
  lengthRules(spec, 'Properties', rules)
  const deps = entries(spec, 'dependencies').map(([name, s]) => ({
    name,
    child: Array.isArray(s) ? names(s, 'dependencies') : parse(s, root),
  }))
  if (deps.length)
    rules.push((v, errors) => {
      const failures = errors ? ([] as Doc[]) : undefined
      for (const { name, child } of deps) {
        if (!present(v, name)) continue
        if (Array.isArray(child)) {
          const missingProperties = child.filter((x) => !present(v, x))
          if (!missingProperties.length) continue
          if (!failures) return false
          failures.push({ conditionalProperty: name, missingProperties })
        } else if (!child.test(v)) {
          if (!failures) return false
          failures.push({ conditionalProperty: name, details: detail(child, v) })
        }
      }
      if (!failures?.length) return true
      errors?.push({ operatorName: 'dependencies', failingDependencies: failures })
      return false
    })
}

function logicalRules(spec: Doc, root: boolean, rules: Rule[]) {
  for (const operatorName of ['allOf', 'anyOf', 'oneOf']) {
    if (!has(spec, operatorName)) continue
    const list = spec[operatorName]
    check(Array.isArray(list), operatorName + ' expects an array', 14)
    check(list.length, operatorName + ' expects at least one schema')
    const children = list.map((s) => parse(s, root))
    rules.push((v, errors, candidates) => {
      const matches: number[] = []
      for (const [index, child] of children.entries()) {
        if (child.test(v, undefined, candidates)) {
          if (operatorName === 'anyOf') return true
          matches.push(index)
          if (!errors && operatorName === 'oneOf' && matches.length > 1) return false
        } else if (!errors && operatorName === 'allOf') return false
      }
      if (operatorName === 'allOf' ? matches.length === children.length : matches.length === 1)
        return true
      if (errors) {
        if (operatorName === 'oneOf' && matches.length > 1)
          errors.push({
            operatorName,
            reason: 'more than one subschema matched',
            matchingSchemaIndexes: matches,
          })
        else
          errors.push({
            operatorName,
            schemasNotSatisfied: children.flatMap((child, index) =>
              matches.includes(index)
                ? []
                : [{ index, ...child.metadata, details: detail(child, v, candidates) }],
            ),
          })
      }
      return false
    })
  }
  if (has(spec, 'not')) {
    const child = parse(spec.not, root)
    rules.push((v, errors, candidates) => {
      if (!child.test(v, undefined, candidates)) return true
      errors?.push({ operatorName: 'not', reason: 'child expression matched' })
      return false
    })
  }
  if (has(spec, 'enum')) {
    check(Array.isArray(spec.enum), 'Expected an enum array', 14)
    const allowed = new Set(spec.enum.map(schemaKey))
    check(
      allowed.size && allowed.size === spec.enum.length,
      'Expected a nonempty enum with unique values',
      9,
    )
    rules.push(
      simple(spec, 'enum', (v) => allowed.has(schemaKey(v)), 'value was not found in enum'),
    )
  }
}

function parse(spec: Doc, root = false): Parsed {
  check(object(spec), 'Expected a JSON schema', 14)
  for (const k of Object.keys(spec)) check(keywords.has(k), 'Unknown $jsonSchema keyword: ' + k, 9)
  const metadata: Doc = {}
  for (const name of ['title', 'description']) {
    if (!has(spec, name)) continue
    check(typeof spec[name] === 'string', name + ' expects a string', 14)
    metadata[name] = spec[name]
  }
  const allowed = types(spec)
  const rules: Rule[] = [],
    strings: Rule[] = [],
    numbers: Rule[] = [],
    arrays: Rule[] = [],
    objects: Rule[] = []
  scalarRules(spec, root, strings, numbers)
  arrayRules(spec, arrays)
  objectRules(spec, root, objects)
  logicalRules(spec, root, rules)
  if (root && allowed && !allowed.includes('object'))
    return {
      metadata,
      test: () => false,
      impossible: {
        operatorName: '$jsonSchema',
        specifiedAs: { $jsonSchema: spec },
        reason: 'expression always evaluates to false',
      },
    }
  if (allowed && !root)
    rules.push(
      simple(
        spec,
        has(spec, 'type') ? 'type' : 'bsonType',
        (v) => matchesType(v, allowed),
        'type did not match',
        (v) => ({ consideredType: type(v) }),
      ),
    )
  const stated = allowed?.length === 1 ? allowed[0] : undefined
  const numericRules = !stated || ['number', 'int', 'long', 'double', 'decimal'].includes(stated)
  // On a query or a successful write, stop at the first failed constraint.
  // A rejected write can run the same rules with an error collector attached.
  return {
    metadata,
    test: (v, errors, candidates) => {
      let ok = true
      if (candidates) {
        // A dotted property can traverse several array elements. Each rule
        // independently matches any value reached through that path.
        for (const [kind, group] of [
          ['string', strings],
          ['number', numbers],
          ['array', arrays],
          ['object', objects],
        ] as const) {
          if (!group.length || (stated && (kind === 'number' ? !numericRules : kind !== stated)))
            continue
          const xs = candidates.filter((x) => matchesType(x, kind))
          if (xs.length && !group.every((rule) => xs.some((x) => rule(x)))) {
            if (!errors) return false
            ok = false
          }
        }
      } else {
        const restricted =
          typeof v === 'string'
            ? strings
            : numeric(v)
              ? numbers
              : Array.isArray(v)
                ? arrays
                : object(v)
                  ? objects
                  : undefined
        if (errors && stated === 'string' && has(spec, 'pattern') && isRegex(v))
          strings[0](v, errors)
        if (
          restricted &&
          (!stated || (restricted === numbers ? numericRules : matchesType(v, stated)))
        )
          for (const rule of restricted) {
            if (!rule(v, errors)) {
              if (!errors) return false
              ok = false
            }
          }
      }
      for (const rule of rules)
        if (!rule(v, errors, candidates)) {
          if (!errors) return false
          ok = false
        }
      return ok
    },
  }
}
export function schema(spec: Doc): (v: any) => boolean {
  return parse(spec, true).test
}
export function schemaDetails(spec: Doc, v: Doc) {
  const parsed = parse(spec, true)
  return (
    parsed.impossible ?? {
      operatorName: '$jsonSchema',
      ...parsed.metadata,
      schemaRulesNotSatisfied: detail(parsed, v),
    }
  )
}
