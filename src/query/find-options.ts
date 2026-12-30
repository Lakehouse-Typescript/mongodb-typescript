import { clusteredId } from '../catalog/clustered-id.js'
import {
  geoMetadata,
  metadataProvider,
  type MetadataProvider,
  type MetadataReader,
} from '../metadata.js'
import { Long, MaxKey, MinKey } from '../bson/bson.js'
import { scanDirection } from '../indexes/bounds.js'
import { coveredRead, keyMatcher, type CoveredRead } from './planning/covered.js'
import type { FindOptions } from './cursor.js'
import type { Index, Scan } from '../indexes/indexes.js'
import { sortKeys, tupleOrder, type KeyPattern } from '../indexes/keys.js'
import { cmp, collationKey } from './options.js'
import { isRegex } from './patterns.js'
import { projector } from './projection.js'
import { check, family, object, own, put, type Doc } from '../values.js'

function fields(doc?: Doc) {
  return Object.keys(doc ?? {})
}
function sameFields(a: string[], b: string[]) {
  return a.length === b.length && a.every((name, i) => b[i] === name)
}
export function validateFind(options: FindOptions, view = false) {
  for (const v of [options.min, options.max])
    check(v === undefined || object(v), 'Expected an index bound document', 14)
  for (const v of [options.returnKey, options.showRecordId, options.allowDiskUse])
    check(v === undefined || typeof v === 'boolean', 'Expected a boolean find option', 14)
  const lower = fields(options.min),
    upper = fields(options.max)
  check(
    !lower.length || !upper.length || sameFields(lower, upper),
    'min and max must have the same field names',
    51176,
  )
  if (view)
    check(
      !lower.length && !upper.length && !options.returnKey && !options.showRecordId,
      'Find option unavailable on a view',
      168,
    )
  return !!(lower.length || upper.length)
}

export function idEquality(filter: Doc) {
  return (
    fields(filter).length === 1 &&
    Object.hasOwn(filter, '_id') &&
    !isRegex(filter._id) &&
    !Array.isArray(filter._id) &&
    (!object(filter._id) ||
      !fields(filter._id).some((k) => k.startsWith('$')) ||
      Object.hasOwn(filter._id, '$eq'))
  )
}

// min and max constrain the complete index tuple in physical key order.
// An additional query predicate still runs against the original document.
export function boundedScan(
  index: Index | undefined,
  filter: Doc,
  find: FindOptions,
  vars: Doc,
): Scan {
  check(index, 'A min or max bound requires an index hint', 291)
  const { pattern, multiKeyPaths, wildcard } = index
  const compatible = index.collation === collationKey(vars)
  function endpoint(doc: Doc | undefined, low: boolean) {
    if (!fields(doc).length)
      return pattern.directions.map((d) => ((d === 1) === low ? new MinKey() : new MaxKey()))
    const values = Object.values(doc!)
    check(
      !wildcard &&
        sameFields(fields(doc), pattern.paths) &&
        (compatible || values.every((v) => !['string', 'object', 'array'].includes(family(v)))),
      'The hinted index is incompatible with min or max',
      51174,
    )
    return values
  }
  const low = endpoint(find.min, true),
    high = endpoint(find.max, false)
  const order = tupleOrder(pattern)
  check(order(low, high) < 0, 'min must precede max in the hinted index', 51175)
  const start = fields(find.min).length,
    end = fields(find.max).length
  const manual = (tuple: any[]) => (order(tuple, low) < 0 ? -1 : order(tuple, high) >= 0 ? 1 : 0)
  // The MongoDB simple-range planner omits sort components whose two
  // endpoints compare equal, even when an earlier compound field varies.
  const fixed = pattern.paths.map(
    (_, i) => !!start && !!end && !pattern.compareValues(low[i], high[i]),
  )
  const requested = Object.entries(find.sort ?? {}).filter(
    ([k]) => !fixed[pattern.paths.indexOf(k)],
  )
  let leading = 0
  while (fixed[leading]) leading++
  const direction =
    !compatible || !find.sort
      ? 0
      : !requested.length && fields(find.sort).length
        ? 1
        : scanDirection(
            pattern,
            multiKeyPaths,
            { prefixes: [low.slice(0, leading)], range: {} },
            Object.fromEntries(requested),
          )
  const empty = !fields(filter).length
  const cover =
    empty && find.returnKey && (!find.sort || direction)
      ? keyOutput(() => true)
      : empty && !find.returnKey && find.projection && compatible && index.collation === 'simple'
        ? coveredRead(pattern, multiKeyPaths, filter, find.projection, find.sort, vars, false)
        : undefined
  return {
    index,
    bounds: { prefixes: [[]], manual },
    direction,
    cost: index.buckets.rangeSize(manual, true),
    cover,
  }
}

function keyOutput(matches: CoveredRead['matches']): CoveredRead {
  return { stage: 'PROJECTION_DEFAULT', matches, materialize: () => ({}) }
}

export function returnKeyCover(
  index: Index,
  filter: Doc,
  find: FindOptions,
  ordered: boolean,
  vars: Doc,
) {
  if (
    (find.sort && !ordered) ||
    index.series ||
    (!find.hint && !find.showRecordId && idEquality(filter))
  )
    return
  if (fields(filter).length && index.collation !== collationKey(vars)) return
  const matches = keyMatcher(index.pattern, index.multiKeyPaths, filter, vars)
  if (matches) return keyOutput(matches)
}

export function hasMetadata(spec: unknown): boolean {
  if (Array.isArray(spec)) return spec.some(hasMetadata)
  if (!object(spec) || Object.hasOwn(spec, '$literal') || Object.hasOwn(spec, '$const'))
    return false
  return Object.hasOwn(spec, '$meta') || Object.values(spec).some(hasMetadata)
}

interface Source {
  score?: number
  geo?: { distance: number; location: any }
  id: number
  clusteredKey?: any
  key?: Doc
}

// Keep scan metadata separate from user fields, including when sorting,
// skipping, or applying a projection after a covered read.
export class FindMetadata {
  near = false
  readonly sources = new WeakMap<Doc, Source>()
  constructor(
    private readonly omitKey = false,
    readonly clustered = false,
  ) {}
  remember(
    row: Doc,
    id: number,
    pattern?: KeyPattern,
    tuple?: any[],
    table?: import('../indexes/indexes.js').Table,
  ) {
    let key: Doc | undefined
    if (pattern && tuple && !this.omitKey) {
      key = {}
      for (const [i, name] of pattern.paths.entries()) {
        if (pattern.wildcard !== undefined && !pattern.routes && i === pattern.wildcard + 1)
          continue
        put(key, name, tuple[i])
      }
    }
    const source: Source = { id, key }
    if (this.clustered && table && !Object.hasOwn(row, '_id'))
      source.clusteredKey = table.docs.get(id)!._id
    this.sources.set(row, source)
    return row
  }
}

export function bindMetadata(
  vars: Doc,
  options: FindOptions,
  metadata?: FindMetadata,
  afterStage = false,
) {
  const sortFields = new Map<string, MetadataReader>()
  let sorter: ReturnType<typeof sortKeys> | undefined
  const meta: MetadataProvider = (kind, path) => {
    if (kind === 'recordId')
      return (row: Doc) => {
        if (afterStage) return undefined
        const source = metadata?.sources.get(row)
        if (!source) return
        if (!metadata?.clustered) return Long.fromNumber(source.id)
        return clusteredId(Object.hasOwn(source, 'clusteredKey') ? source.clusteredKey : row._id)
      }
    if (kind === 'indexKey') return (row: Doc) => metadata?.sources.get(row)?.key
    if (kind === 'sortKey') {
      if (afterStage && !options.sort) return () => []
      check(
        options.sort && fields(options.sort).length && !Object.hasOwn(options.sort, '$natural'),
        'sortKey metadata requires a sort',
      )
      const sort = options.sort
      const keys = fields(sort)
      sorter ??= sortKeys(sort, (a, b) => cmp(a, b, vars), vars)
      const value = (row: Doc) => {
        const key = metadata?.sources.get(row)?.key
        return options.returnKey &&
          !Object.keys(row).length &&
          key &&
          keys.every((k) => Object.hasOwn(key, k))
          ? keys.map((k) => own(key, k))
          : sorter!.key(row)
      }
      if (path) sortFields.set(path, value)
      return value
    }
    return () => undefined
  }
  if (metadata?.near) Reflect.set(vars, geoMetadata, metadata.sources)
  Reflect.set(vars, metadataProvider, meta)
  return sortFields
}

export function findProjector(
  options: FindOptions,
  filter: Doc,
  vars: Doc,
  metadata?: FindMetadata,
) {
  let spec = options.projection
  if (options.showRecordId && !Object.hasOwn(spec ?? {}, '$recordId'))
    spec = { ...spec, $recordId: { $meta: 'recordId' } }
  if (!spec && !options.returnKey) return
  const sortFields = bindMetadata(vars, options, metadata)
  const project = spec && projector(spec, vars, true, filter, true)
  if (!options.returnKey) return project
  return (row: Doc) => {
    const out = { ...metadata?.sources.get(row)?.key }
    for (const [path, value] of sortFields) put(out, path, value(row))
    return out
  }
}
