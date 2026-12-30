import { defaultBSONDepth, maximumBSONDepth, reservedLevels } from '../bson/bson-depth.js'
import { Binary, calculateObjectSize } from '../bson/bson.js'
import { maxInternalSize } from '../limits.js'
import { byteLength } from '../bson/utf8.js'
import { check, numeric, object, type, type Doc } from '../values.js'

const names = {
  sortBytes: 'internalQueryMaxBlockingSortMemoryUsageBytes',
  pushBytes: 'internalQueryMaxPushBytes',
  addToSetBytes: 'internalQueryMaxAddToSetBytes',
  topNBytes: 'internalQueryTopNAccumulatorBytes',
  rangeBytes: 'internalQueryMaxRangeBytes',
  mapReduceBytes: 'internalQueryMaxMapReduceExpressionBytes',
  facetBytes: 'internalQueryFacetMaxOutputDocSizeBytes',
  lookupBytes: 'internalLookupStageIntermediateDocumentMaxSizeBytes',
}
type Key = keyof typeof names
export type AggregationLimits = Partial<Record<Key, number>>
type Limits = Required<AggregationLimits>
const defaults = Object.freeze(
  Object.fromEntries(Object.keys(names).map((k) => [k, 100 * 1024 * 1024])) as Limits,
)
export const pipelineLimit = Symbol('pipeline length limit')
export const defaultPipelineLength = 1000
export const diskUse = Symbol('allow disk use')
export const aggregationMemory = Symbol('aggregation memory')
export const slotGroups = Symbol('slot-based group inputs')
export function memoryLimits(vars: Doc): Limits {
  return Reflect.get(vars, aggregationMemory) ?? defaults
}
function validated(options: AggregationLimits): Limits {
  check(object(options), 'Expected aggregation limits', 14)
  for (const [key, n] of Object.entries(options)) {
    check(Object.hasOwn(names, key), 'Unknown aggregation limit ' + key)
    const min = key === 'lookupBytes' ? maxInternalSize : key === 'sortBytes' ? 0 : 1
    const max = ['addToSetBytes', 'facetBytes', 'lookupBytes'].includes(key)
      ? Number.MAX_SAFE_INTEGER
      : 2147483647
    check(Number.isSafeInteger(n) && n >= min && n <= max, 'Invalid byte limit for ' + key)
  }
  return Object.freeze({ ...defaults, ...options })
}
export class AggregationMemory {
  current: Limits
  constructor(
    options: AggregationLimits = {},
    public allowDiskUseByDefault = true,
    readonly pipelineLengthLimit = defaultPipelineLength,
    readonly maxBSONDepth = defaultBSONDepth,
  ) {
    check(
      typeof allowDiskUseByDefault === 'boolean',
      'Expected a boolean allowDiskUseByDefault',
      14,
    )
    check(
      Number.isInteger(pipelineLengthLimit) &&
        pipelineLengthLimit > 0 &&
        pipelineLengthLimit <= 2147483647,
      'Expected a positive int32 pipeline length limit',
    )
    check(
      Number.isInteger(maxBSONDepth) &&
        maxBSONDepth > reservedLevels &&
        maxBSONDepth <= maximumBSONDepth,
      'Expected maxBSONDepth to be an integer between 21 and 250',
    )
    this.current = validated(options)
  }
  parameters() {
    return {
      allowDiskUseByDefault: this.allowDiskUseByDefault,
      ...Object.fromEntries(
        Object.entries(names).map(([k, name]) => [name, this.current[k as Key]]),
      ),
    }
  }
  update(cmd: Doc) {
    const next = { ...this.current }
    for (const [k, name] of Object.entries(names))
      if (Object.hasOwn(cmd, name)) {
        const v = cmd[name]
        check(numeric(v) || typeof v === 'boolean', 'Expected numeric byte limit for ' + name)
        next[k as Key] = Math.trunc(Number(v))
      }
    this.current = validated(next)
    if (Object.hasOwn(cmd, 'allowDiskUseByDefault')) {
      const flag = cmd.allowDiskUseByDefault
      this.allowDiskUseByDefault =
        flag != null && flag !== false && (!numeric(flag) || Number(flag) !== 0)
    }
  }
}

// MongoDB 8 tracks retained values rather than the size of the final BSON reply.
// Inline strings, raw BSON views and materialized arrays have different costs.
export function documentBytes(row: Doc) {
  return 112 + calculateObjectSize(row)
}
// A computed projection uses a field table in addition to its retained values.
export function facetSizer(stages: Doc[]) {
  let computed = false
  for (const stage of stages) {
    if (stage.$group || stage.$count || stage.$bucket || stage.$bucketAuto || stage.$sortByCount)
      computed = true
    if (
      stage.$project &&
      Object.values(stage.$project).some((v) => typeof v !== 'boolean' && typeof v !== 'number')
    )
      computed = true
  }
  if (!computed) return documentBytes
  return (row: Doc) => {
    let n = 181
    for (const value of Object.values(row)) n += 16 + classicBytes(value)
    return n
  }
}
export function classicBytes(v: any): number {
  if (typeof v === 'string') {
    const n = byteLength(v)
    return n <= 12 ? 16 : 40 + n
  }
  if (v == null || typeof v !== 'object') return 16
  if (Array.isArray(v)) {
    let n = 56
    for (const item of v) n += classicBytes(item)
    return n
  }
  if (object(v)) return 16 + documentBytes(v)
  if (v instanceof Uint8Array || v instanceof Binary)
    return 40 + (v instanceof Binary ? v.length() : v.length)
  return type(v) === 'decimal' ? 48 : 16
}
function slotBytes(v: any, raw: boolean): number {
  if (typeof v === 'string') {
    const n = byteLength(v)
    return n <= 7 ? 9 : 14 + n
  }
  if (v == null || typeof v !== 'object') return 9
  if (Array.isArray(v) || object(v)) {
    if (raw) return 9 + (Array.isArray(v) ? calculateObjectSize({ v }) - 8 : calculateObjectSize(v))
    let n = Array.isArray(v) ? 33 : 81
    if (Array.isArray(v)) for (const item of v) n += slotBytes(item, false)
    else for (const [k, item] of Object.entries(v)) n += byteLength(k) + slotBytes(item, false)
    return n
  }
  if (v instanceof Uint8Array || v instanceof Binary)
    return 14 + (v instanceof Binary ? v.length() : v.length)
  switch (type(v)) {
    case 'objectId':
      return 21
    case 'decimal':
      return 25
    default:
      return 9
  }
}
export function accumulatorBudget(op: string, vars: Doc, slots = false, raw = false, auto = false) {
  const limits = memoryLimits(vars)
  const limit =
    op === '$push' ? limits.pushBytes : op === '$addToSet' ? limits.addToSetBytes : limits.topNBytes
  const base =
    op === '$push'
      ? 72
      : op === '$addToSet'
        ? 96
        : op === '$firstN' || op === '$lastN'
          ? 152
          : op === '$minN' || op === '$maxN'
            ? 120
            : 496
  let used = slots
    ? 0
    : auto && op === '$push'
      ? 48
      : auto && (op === '$firstN' || op === '$lastN')
        ? 144
        : base
  return (v: any, sign = 1, key?: any[]) => {
    let size = slots ? slotBytes(v, raw) : classicBytes(v)
    if (auto && op === '$push') size += 48
    if (key) {
      if (slots) size += key.length === 1 ? slotBytes(key[0], true) : slotBytes(key, false)
      else size += 32 + (key.length === 1 ? classicBytes(key[0]) : classicBytes(key))
    }
    used += size * sign
    if (sign > 0)
      check(slots ? used < limit : used <= limit, 'Exceeded memory limit for ' + op, 146)
  }
}
