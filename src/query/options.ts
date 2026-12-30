import { strictApi } from '../commands/api-index.js'
import { depthLimit } from '../bson/bson-depth.js'
import {
  diskUse,
  pipelineLimit,
  aggregationMemory,
  type AggregationMemory,
} from '../aggregation/aggregation-memory.js'
import { check, compare, fail, numeric, object, put, type Doc, type IndexKey } from '../values.js'
import { variable } from '../expressions/array-expressions.js'
import { Timestamp } from '../bson/bson.js'
import { commandLet, expression, validateExpression } from '../expressions/expressions.js'
export interface Collation {
  locale: string
  strength?: 1 | 2 | 3 | 4 | 5
  caseLevel?: boolean
  numericOrdering?: boolean
  caseFirst?: 'upper' | 'lower' | 'off'
  alternate?: 'non-ignorable' | 'shifted'
  maxVariable?: 'punct' | 'space'
  backwards?: boolean
  normalization?: boolean
  version?: string
}
export interface QueryOptions {
  readConcern?: import('../replication/read-concern.js').ReadConcern
  let?: Doc
  collation?: Collation
  hint?: string | IndexKey
}
const collator = Symbol('collator')
const signature = Symbol('collation')
export function collationKey(vars: Doc): string {
  return Reflect.get(vars, signature) ?? 'simple'
}
type Order = Pick<Intl.Collator, 'compare'>
const cachedOrders = new Map<string, Order>()
const types: Record<keyof Required<Collation>, string> = {
  locale: 'string',
  strength: 'number',
  caseLevel: 'boolean',
  caseFirst: 'string',
  numericOrdering: 'boolean',
  alternate: 'string',
  maxVariable: 'string',
  normalization: 'boolean',
  backwards: 'boolean',
  version: 'string',
}
function language(name: string) {
  const [base, modifier, ...extra] = name.split('@')
  check(!extra.length && !base.includes('-'), 'Invalid collation locale')
  const locale = Intl.getCanonicalLocales(base.replaceAll('_', '-'))[0]
  check(locale.replaceAll('-', '_') === base || base === 'en_US_POSIX', 'Invalid collation locale')
  if (modifier === undefined) return locale
  check(modifier.startsWith('collation='), 'Invalid collation locale')
  let type = modifier.slice('collation='.length)
  if (type === 'phonebook') type = 'phonebk'
  if (type === 'traditional') type = 'trad'
  return new Intl.Locale(locale, { collation: type }).toString()
}
export function expandedCollation(c: Collation): Collation | undefined {
  check(object(c), 'Invalid collation', 14)
  if (!Object.keys(c).length) return
  for (const [key, value] of Object.entries(c)) {
    check(Object.hasOwn(types, key), 'Unknown collation field ' + key, 40415)
    const type = types[key as keyof Collation]
    check(
      type === 'number' ? numeric(value) : typeof value === type,
      'Invalid collation field ' + key,
      14,
    )
  }
  check(Object.hasOwn(c, 'locale'), 'Missing collation locale', 40414)
  const {
    caseLevel = false,
    numericOrdering = false,
    caseFirst = 'off',
    alternate = 'non-ignorable',
    maxVariable = 'punct',
    normalization = false,
    backwards = c.locale === 'fr_CA',
  } = c
  const strength = Math.trunc(Number(c.strength ?? 3))
  check(
    [1, 2, 3, 4, 5].includes(strength) &&
      ['upper', 'lower', 'off'].includes(caseFirst) &&
      ['non-ignorable', 'shifted'].includes(alternate) &&
      ['punct', 'space'].includes(maxVariable),
    'Invalid collation options',
  )
  if (c.locale === 'simple') return
  check(
    c.version === undefined || c.version === '57.1',
    'Incompatible MongoDB 8.0 collation version',
    161,
  )
  return {
    locale: c.locale,
    caseLevel,
    caseFirst,
    strength: strength as Collation['strength'],
    numericOrdering,
    alternate,
    maxVariable,
    normalization,
    backwards,
    version: '57.1',
  }
}
function resolve(c: Collation) {
  const normalized = expandedCollation(c)
  if (!normalized) return
  const {
    strength = 3,
    caseLevel,
    numericOrdering,
    caseFirst,
    alternate,
    maxVariable,
    normalization,
    backwards,
  } = normalized
  const id = JSON.stringify([
    c.locale,
    strength,
    caseLevel,
    numericOrdering,
    caseFirst,
    alternate,
    maxVariable,
    normalization,
    backwards,
  ])
  const cached = cachedOrders.get(id)
  if (cached) return { id, order: cached }
  try {
    const locale = language(c.locale)
    const shifted = alternate === 'shifted'
    const spaces = shifted && maxVariable === 'space'
    const settings: Intl.CollatorOptions = {
      sensitivity:
        strength === 1
          ? caseLevel
            ? 'case'
            : 'base'
          : strength === 2 && !caseLevel
            ? 'accent'
            : 'variant',
      numeric: numericOrdering,
      caseFirst: caseFirst === 'off' ? 'false' : caseFirst,
      ignorePunctuation: shifted && !spaces,
    }
    const regular = new Intl.Collator(locale, settings)
    check(regular.resolvedOptions().locale === locale, 'Unsupported collation locale')
    // French Canadian collation compares accents starting at the end of a word.
    // Keep primary weights in the requested locale when overriding that default.
    const override = strength >= 2 && backwards !== (locale === 'fr-CA')
    const primary = override
      ? new Intl.Collator(locale, { ...settings, sensitivity: 'base' })
      : undefined
    const secondary = override
      ? new Intl.Collator(backwards ? 'fr-CA' : 'fr', { ...settings, sensitivity: 'accent' })
      : undefined
    const fourth =
      shifted && strength >= 4
        ? new Intl.Collator(locale, { ...settings, ignorePunctuation: false })
        : undefined
    function prepare(value: string) {
      if (normalization) value = value.normalize('NFD')
      return spaces ? value.replace(/\p{White_Space}/gu, '') : value
    }
    const order: Order =
      !normalization && !spaces && !override && !fourth && strength < 5
        ? regular
        : {
            compare(a, b) {
              const x = prepare(a),
                y = prepare(b)
              const difference =
                primary?.compare(x, y) ||
                secondary?.compare(x, y) ||
                regular.compare(x, y) ||
                fourth?.compare(a, b)
              if (difference) return difference
              return strength === 5 ? compare(a.normalize('NFD'), b.normalize('NFD')) : 0
            },
          }
    if (cachedOrders.size >= 64) cachedOrders.delete(cachedOrders.keys().next().value!)
    cachedOrders.set(id, order)
    return { order, id }
  } catch {
    fail(2, 'Invalid collation locale')
  }
}
// Installed by the Node listener. Embedded and browser operations use an empty role list.
export const roleContext: { current?: () => Doc[] | undefined } = {}
export const writeTimestamp = Symbol('writeTimestamp')
export function timestampSource(clock: Doc, bypass = false): (() => Timestamp) | undefined {
  return bypass ? undefined : Reflect.get(clock, writeTimestamp)
}

// Only fresh document copies pass through here. Nested values and _id are literals.
export function fillEmptyTimestamps(row: Doc, reserve?: () => Timestamp) {
  if (reserve)
    for (const key of Object.keys(row)) {
      const value = row[key]
      if (key !== '_id' && value instanceof Timestamp && value.isZero()) row[key] = reserve()
    }
  return row
}
export function constants(time: Timestamp, memory?: AggregationMemory, reserve?: () => Timestamp) {
  return {
    NOW: new Date(),
    CLUSTER_TIME: time,
    ...(reserve && { [writeTimestamp]: reserve }),
    ...(memory && {
      [aggregationMemory]: memory.current,
      [pipelineLimit]: memory.pipelineLengthLimit,
      [depthLimit]: memory.maxBSONDepth,
      [diskUse]: memory.allowDiskUseByDefault,
    }),
  }
}

export function variables(
  options: QueryOptions = {},
  fallback?: Collation,
  clock?: Doc,
  kind: 'read' | 'find' | 'write' = 'read',
) {
  const vars: Doc = {}
  if (
    Reflect.get(options, 'apiStrict') === true ||
    Reflect.has(options, strictApi) ||
    (clock && Reflect.has(clock, strictApi))
  )
    Reflect.set(vars, strictApi, true)
  Reflect.set(
    vars,
    diskUse,
    Reflect.get(options, 'allowDiskUse') ?? (clock && Reflect.get(clock, diskUse)) ?? true,
  )
  if (clock && Reflect.has(clock, depthLimit))
    Reflect.set(vars, depthLimit, Reflect.get(clock, depthLimit))
  if (clock && Reflect.has(clock, pipelineLimit))
    Reflect.set(vars, pipelineLimit, Reflect.get(clock, pipelineLimit))
  if (clock && Reflect.has(clock, aggregationMemory))
    Reflect.set(vars, aggregationMemory, Reflect.get(clock, aggregationMemory))
  const c = options.collation === undefined ? fallback : options.collation
  const resolved = c === undefined ? undefined : resolve(c)
  if (resolved) {
    Object.defineProperty(vars, collator, { value: resolved.order, enumerable: true })
    Object.defineProperty(vars, signature, { value: resolved.id, enumerable: true })
  }
  // Write commands receive their runtime constants before evaluating let.
  // Reads bind their variables first, in declaration order.
  if (kind === 'write' && clock) Object.assign(vars, clock)
  if (options.let != null) {
    check(object(options.let), 'Expected a let document', 14)
    const scope: Doc = { ...vars, [commandLet]: true, SEARCH_META: undefined }
    for (const [name, value] of Object.entries(options.let)) {
      check(
        !['NOW', 'CLUSTER_TIME', 'USER_ROLES', 'JS_SCOPE', 'IS_MR'].includes(name),
        'Reserved system variable ' + name,
        4738901,
      )
      variable(name)
      validateExpression(value, scope)
      const result = expression(value, {}, scope)
      put(scope, name, result)
      put(vars, name, result)
    }
  }
  vars.NOW = clock?.NOW ?? new Date()
  if (clock?.CLUSTER_TIME) vars.CLUSTER_TIME = clock.CLUSTER_TIME
  vars.USER_ROLES ??= roleContext.current?.() ?? []
  if (kind === 'find') vars.SEARCH_META = undefined
  return vars
}
export function cmp(a: any, b: any, vars: Doc) {
  const c: Order | undefined = Reflect.get(vars, collator)
  return compare(a, b, c)
}
