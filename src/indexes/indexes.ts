import { planningTable } from '../commands/api-index.js'
import { ClusteredScan } from '../catalog/clustered-scan.js'
import {
  ClusteredPostings,
  clusteredOptions,
  primaryName,
  records,
  type ClusteredIndex,
} from '../catalog/clustered.js'
import { sortBudget, indexSortBytes } from '../query/planning/sort-budget.js'
import { prepareCache, type PlanningMode } from '../query/planning/plan-cache.js'
import { groupMatch } from '../expressions/expressions.js'
import type { LookupStats, GraphStats } from '../aggregation/join-read.js'
import { FindScan, scanKeys, scanRows, type FindStream } from '../query/find-scan.js'
import { MultiScan } from '../query/planning/multi-scan.js'
export { scanKeys } from '../query/find-scan.js'
import { textFilter } from './text-query.js'
import { textRead } from './text-plan.js'
import { textEntries, textIndex, type TextIndex } from './text-index.js'
import { geoIndex, geoEntries, geoOrder, type GeoIndex } from './geo-index.js'
import { geoFilter } from './geo-query.js'
import { spatialRead } from './geo-plan.js'
import { Metrics, indexUsage } from '../metrics.js'
import {
  boundedScan,
  FindMetadata,
  hasMetadata,
  idEquality,
  returnKeyCover,
  validateFind,
} from '../query/find-options.js'
import {
  wildcardSpec,
  wildcardPattern,
  wildcardEntries,
  expandIndex,
  wildcardTerms,
  type Wildcard,
} from './wildcard.js'
import { patternParts } from '../query/patterns.js'
import { hashedIndexKey } from './hashed-key.js'
import { coveredRead, keyMatcher, type CoveredRead } from '../query/planning/covered.js'
import {
  BucketCatalog,
  timeSeries,
  seriesExpiration,
  metadataPath,
  metadataFilter,
  measurement,
  type TimeSeriesOptions,
  type StoredBucket,
} from '../timeseries/timeseries.js'
import { cappedOptions, type CappedLimit } from '../catalog/capped.js'
import { maxDocumentSize, writeDepth } from '../limits.js'
import { validator as compileValidator, validationError } from '../catalog/validation.js'
import { ttlSeconds, type Expiration } from '../catalog/ttl.js'
import type { FindOptions } from '../query/cursor.js'
import {
  alternatives,
  orderedAlternatives,
  implies,
  indexBounds,
  boundIdentity,
  emptyAll,
  nullPoints,
  position,
  queryTerms,
  scanDirection,
  type Bounds,
} from './bounds.js'
import type { Mutation } from '../change-streams/changes.js'
import { changesDocument, updateDelta, type ModifierLog } from '../write/update-diff.js'
import { expandKeys, pattern, tupleOrder, sortKeys, sortRows, type KeyPattern } from './keys.js'
import { sortPage } from '../query/planning/sorter.js'
import { TreeMap } from '../storage/tree.js'
import {
  fillEmptyTimestamps,
  variables,
  type QueryOptions,
  type Collation,
  cmp,
  collationKey,
} from '../query/options.js'
import { dateMillis } from '../bson/bson-date.js'
import {
  Binary,
  Double,
  Timestamp,
  hex,
  ObjectId,
  UUID,
  serialize,
  deserialize,
  calculateObjectSize,
} from '../bson/bson.js'
import { expressionBounds } from '../expressions/expression-bounds.js'
import { compile, condition, isRegex } from '../query/query.js'
import {
  check,
  arrayIndex,
  clone,
  equal,
  family,
  MongoError,
  numeric,
  object,
  own,
  pathParts,
  type Doc,
  type Sort,
  type IndexKey,
} from '../values.js'

export interface IndexOptions {
  weights?: Record<string, number> | '$**'
  default_language?: string
  language_override?: string
  textIndexVersion?: number
  bits?: number
  min?: number
  max?: number
  '2dsphereIndexVersion'?: number
  wildcardProjection?: Doc
  expireAfterSeconds?: Expiration
  hidden?: boolean
  collation?: Collation
  name?: string
  unique?: boolean
  prepareUnique?: boolean
  sparse?: boolean
  partialFilterExpression?: Doc
}
export interface IndexSpec extends IndexOptions {
  clustered?: true
  expireAfterSeconds?: number
  key: IndexKey
  name: string
}
export interface Index {
  recordOrder?: KeyPattern['compareValues']
  identity: symbol
  text?: TextIndex
  geo?: GeoIndex
  usage: ReturnType<typeof indexUsage>
  byteSize?: number
  wildcard?: Wildcard
  opaquePaths?: ReadonlySet<string>
  // Wildcard metadata keys outlive a reset of the multikey flag.
  wildcardMetadata?: string[]
  series?: TimeSeriesOptions
  collation: string
  pattern: KeyPattern
  // Intl.Collator supplies equivalence, but no portable binary sort key.
  // Keep one hash representative for each live collated value.
  representatives?: TreeMap<any, { key: ReturnType<typeof hashedIndexKey>; uses: number }>
  multiKeyPaths: string[][]
  spec: IndexSpec
  buckets: TreeMap<any[], TreeMap<number, any[]>>
  matches: (row: Doc) => boolean
}
export interface CreateOptions {
  clusteredIndex?: ClusteredIndex
  capped?: boolean
  size?: CappedLimit
  max?: CappedLimit
  timeseries?: TimeSeriesOptions
  expireAfterSeconds?: Expiration
  collation?: Collation
  changeStreamPreAndPostImages?: { enabled: boolean }
  validator?: Doc
  validationLevel?: 'strict' | 'moderate' | 'off'
  validationAction?: 'error' | 'warn'
  viewOn?: string
  pipeline?: Doc[]
}
export interface Table {
  metrics: Metrics
  series?: BucketCatalog
  inTransaction?: boolean
  uuid: UUID
  record?: (change: Mutation, row?: Doc) => void
  routeChange?: (row: Doc) => { shard: string; documentKey: Doc & { _id: any } }
  options: CreateOptions
  valid: (doc: Doc) => boolean
  docs: TreeMap<number, Doc>
  dataSize: number
  nextId: number
  indexes: Map<string, Index>
}
export type State = Map<string, Table>
type TableSource = 'create' | 'output' | 'restore'
export function configure(t: Table, options: CreateOptions, source: TableSource = 'create') {
  const {
    validator: supplied,
    validationLevel: level,
    validationAction: action,
    viewOn,
    pipeline,
    changeStreamPreAndPostImages,
    collation,
  } = options
  const timeseries =
    options.timeseries == null ? undefined : timeSeries(options.timeseries, undefined, source)
  if (timeseries) {
    check(!(options as Doc).capped, 'Time-series buckets manage collection size', 72)
    for (const field of [
      'validator',
      'validationLevel',
      'validationAction',
      'changeStreamPreAndPostImages',
      'viewOn',
      'pipeline',
      'size',
      'max',
      'clusteredIndex',
    ])
      check((options as Doc)[field] == null, 'Incompatible time-series option ' + field, 72)
  }
  const clusteredIndex = clusteredOptions(options, source === 'create')
  check(
    options.expireAfterSeconds == null || timeseries || clusteredIndex,
    'Collection expiration requires a time-series or clustered collection',
    72,
  )
  const expireAfterSeconds = seriesExpiration(options.expireAfterSeconds)
  const validator = supplied ?? undefined,
    validationLevel = level ?? undefined,
    validationAction = action ?? undefined
  check(validator === undefined || object(validator), 'Expected a validator document', 14)
  check(
    validationLevel === undefined || typeof validationLevel === 'string',
    'Expected a validation level string',
    14,
  )
  check(
    validationAction === undefined || typeof validationAction === 'string',
    'Expected a validation action string',
    14,
  )
  check(
    changeStreamPreAndPostImages === undefined ||
      (!viewOn && typeof changeStreamPreAndPostImages?.enabled === 'boolean'),
    'Invalid changeStreamPreAndPostImages option',
  )
  check(!viewOn || !validator, 'A view cannot have a validator')
  check(
    viewOn === undefined || (typeof viewOn === 'string' && viewOn.length),
    'Invalid view source',
  )
  check(
    !pipeline ||
      (viewOn && Array.isArray(pipeline) && !pipeline.some((stage) => stage.$out || stage.$merge)),
    'Invalid view pipeline',
  )
  check(
    validationLevel === undefined || ['strict', 'moderate', 'off'].includes(validationLevel),
    'Invalid validation level',
  )
  check(
    validationAction === undefined || ['error', 'warn'].includes(validationAction),
    'Invalid validation action',
  )
  t.options = clone({
    ...cappedOptions(options),
    ...(clusteredIndex && {
      clusteredIndex,
      ...((options as Doc).autoIndexId === true && { autoIndexId: true }),
    }),
    expireAfterSeconds,
    timeseries,
    validator: validator && Object.keys(validator).length ? validator : undefined,
    validationLevel,
    validationAction,
    viewOn,
    pipeline,
    changeStreamPreAndPostImages,
    collation,
  })
  t.valid = compileValidator(t.options.validator, variables({ collation }))
}
export function table(options: CreateOptions = {}, source: TableSource = 'create'): Table {
  const t: Table = {
    metrics: new Metrics(),
    uuid: new UUID(),
    docs: new TreeMap((a, b) => a - b),
    nextId: 1,
    dataSize: 0,
    indexes: new Map(),
    options: {},
    valid: () => true,
  }
  configure(t, options, source)
  const ts = t.options.timeseries
  if (ts) {
    t.series = new BucketCatalog()
    if (source !== 'restore' && ts.metaField !== undefined) {
      check(ts.timeField && !ts.timeField.startsWith('$'), 'Invalid bucket index field', 67)
      addIndex(
        t,
        { [ts.metaField]: 1, [ts.timeField]: 1 },
        { name: ts.metaField + '_1_' + ts.timeField + '_1' },
      )
    }
  } else {
    const name = primaryName(t)
    addIndex(t, { _id: 1 }, { name, unique: true })
    if (t.options.clusteredIndex) t.indexes.get(name)!.spec.clustered = true
  }
  return t
}
export function copyTable(t: Table): Table {
  return {
    ...t,
    docs: t.docs.fork(),
    series: t.series?.fork(),
    indexes: new Map(
      [...t.indexes].map(([k, v]) => [
        k,
        { ...v, buckets: v.buckets.fork(), representatives: v.representatives?.fork() },
      ]),
    ),
  }
}
function collatable(index: Index, value: any) {
  return index.representatives && ['string', 'object'].includes(family(value))
    ? index.representatives
    : undefined
}
export function hashFor(index: Index, value: any) {
  return collatable(index, value)?.get(value)?.key ?? hashedIndexKey(value)
}
interface Entries {
  opaquePaths?: Set<string>
  clusterKey?: any
  original?: any
  keys: any[][]
  paths: string[][]
}
function entries(index: Index, row: Doc): Entries {
  let paths = index.multiKeyPaths
  let opaquePaths: Set<string> | undefined
  const keys: any[][] = []
  let original
  if (index.matches(row)) {
    if (index.text) {
      for (const tuple of textEntries(index.text, row)) keys.push(tuple)
    } else if (index.geo) {
      const tuples = geoEntries(index, row, (i) => {
        if (paths[i].length) return
        if (paths === index.multiKeyPaths) paths = paths.slice()
        paths[i] = [index.pattern.paths[i]]
      })
      for (const tuple of tuples) keys.push(tuple)
    } else if (index.wildcard) {
      const i = index.wildcard.column + 1
      wildcardEntries(
        index,
        row,
        (tuple) => keys.push(tuple),
        (path) => {
          if (!paths[i].includes(path)) {
            if (paths === index.multiKeyPaths) paths = paths.slice()
            paths[i] = [...paths[i], path]
          }
        },
        (path) => {
          if (!index.opaquePaths?.has(path)) (opaquePaths ??= new Set(index.opaquePaths)).add(path)
        },
      )
    } else
      expandKeys(
        row,
        index.pattern,
        !!index.spec.sparse,
        (tuple) => {
          const column = index.pattern.hashed
          if (column !== undefined) {
            original = tuple[column]
            tuple[column] = hashFor(index, original)
          }
          keys.push(tuple)
        },
        (i, path) => {
          if (index.series)
            check(
              metadataPath(index.pattern.paths[i], index.series.metaField),
              'Indexed measurement field contains an array',
              5930501,
            )
          if (!paths[i].includes(path)) {
            if (paths === index.multiKeyPaths) paths = paths.slice()
            paths[i] = [...paths[i], path]
          }
        },
      )
  }
  if (keys.length > 1) {
    const order = tupleOrder(index.pattern)
    keys.sort(order)
    let count = 1
    for (let i = 1; i < keys.length; i++) {
      if (order(keys[count - 1], keys[i]) !== 0) keys[count++] = keys[i]
    }
    keys.length = count
  }
  return { keys, paths, original, opaquePaths, clusterKey: row._id }
}
function change(
  index: Index,
  id: number,
  { keys, paths, original, opaquePaths, clusterKey }: Entries,
  remove = false,
) {
  if (keys.length) index.byteSize = undefined
  const reps = collatable(index, original)
  if (reps && keys.length) {
    const uses = (reps.get(original)?.uses ?? 0) + (remove ? -1 : 1)
    if (!uses) reps.delete(original)
    else reps.set(original, { key: keys[0][index.pattern.hashed!], uses })
  }
  if (!remove) {
    index.multiKeyPaths = paths
    if (opaquePaths) index.opaquePaths = opaquePaths
  }
  for (const k of keys) {
    const ids =
      index.buckets.get(k)?.fork() ??
      (index.recordOrder
        ? new ClusteredPostings(index.recordOrder)
        : new TreeMap<number, any[]>((a, b) => a - b))
    if (ids instanceof ClusteredPostings) ids.write(id, clusterKey, k, remove)
    else if (remove) ids.delete(id)
    // Equal index keys can have different BSON types. Retain each record's actual tuple.
    else ids.set(id, k)
    if (ids.size) index.buckets.set(k, ids, ids.size)
    else index.buckets.delete(k)
  }
}
function validate(index: Index, id: number, { keys }: Entries, insert: boolean) {
  if (!index.spec.unique && !index.spec.prepareUnique) return
  for (const k of keys) {
    const ids = index.buckets.get(k)
    if (ids?.size && (insert || !ids.get(id))) {
      const keyValue = Object.fromEntries(index.pattern.paths.map((p, i) => [p, k[i]]))
      throw new MongoError(11000, 'E11000 duplicate key error index: ' + index.spec.name, {
        keyPattern: clone(index.spec.key),
        keyValue: clone(keyValue),
      })
    }
  }
}
export { entries as indexEntries }
export function indexBuilder(source: Index) {
  const rebuilt: Index = {
    ...source,
    identity: Symbol(),
    buckets: source.buckets.empty(),
    representatives: source.representatives?.empty(),
    multiKeyPaths: source.pattern.paths.map(() => []),
    opaquePaths: undefined,
    byteSize: undefined,
  }
  return {
    index: rebuilt,
    add(id: number, row: Doc) {
      const pairs = entries(rebuilt, row)
      if (rebuilt.spec.unique) validate(rebuilt, id, pairs, true)
      change(rebuilt, id, pairs)
    },
  }
}
export function rebuildIndex(t: Table, source: Index) {
  const builder = indexBuilder(source)
  for (const [id, row] of t.docs) builder.add(id, row)
  return builder.index
}
function validPartial(doc: Doc): boolean {
  return (
    object(doc) &&
    Object.entries(doc).every(([path, clause]) => {
      if (path === '$and' || path === '$or')
        return Array.isArray(clause) && clause.length > 0 && clause.every(validPartial)
      if (path.startsWith('$') || isRegex(clause)) return false
      if (!object(clause) || !Object.keys(clause).some((k) => k.startsWith('$'))) return true
      return Object.entries(clause).every(([op, arg]) =>
        op === '$exists'
          ? arg === true
          : op === '$in'
            ? Array.isArray(arg) && !arg.some(isRegex)
            : ['$eq', '$gt', '$gte', '$lt', '$lte', '$type'].includes(op),
      )
    })
  )
}
export function resolveIndex(t: Table, selector: string | IndexKey) {
  const matches = [...t.indexes.values()].filter((i) =>
    typeof selector === 'string' ? i.spec.name === selector : equal(i.spec.key, selector),
  )
  check(matches.length, 'Index not found', 27)
  check(matches.length === 1, 'Multiple indexes match this key pattern', 181)
  return matches[0]
}
export function addIndex(
  t: Table,
  fields: IndexKey,
  options: IndexOptions = {},
  restoring = false,
): string {
  check(
    object(fields) &&
      Object.keys(fields).length &&
      Object.values(fields).every(
        (v) =>
          v === 1 || v === -1 || v === 'text' || v === 'hashed' || v === '2d' || v === '2dsphere',
      ),
    'Invalid index direction or type',
    67,
  )
  const fullText = textIndex(fields, options)
  if (fullText) {
    check(!t.series, 'Text indexes are unavailable on time-series collections', 72)
    check(
      (options.collation ?? t.options.collation ?? { locale: 'simple' }).locale === 'simple',
      'Text indexes require simple collation',
      67,
    )
  }
  const wildcard = fullText
    ? undefined
    : wildcardSpec(fields, options, t.options.timeseries?.metaField)
  const spatial = geoIndex(fields, options, !!wildcard, t.options.timeseries)
  if (wildcard && t.options.timeseries)
    check(
      metadataPath(Object.keys(fields)[wildcard.column], t.options.timeseries.metaField),
      'Time-series wildcard indexes require metadata',
      7246201,
    )
  const hashed = Object.keys(fields).filter((k) => fields[k] === 'hashed')
  check(hashed.length <= 1, 'Only one hashed field is allowed per index', 31303)
  if (hashed.length) {
    check(!Number(options.unique), 'Hashed indexes cannot guarantee uniqueness', 16764)
    check(
      !Object.hasOwn(options, 'seed') && !Object.hasOwn(options, 'hashVersion'),
      'Invalid hashed index option',
      197,
    )
    if (t.options.timeseries)
      check(
        metadataPath(hashed[0], t.options.timeseries.metaField),
        'Hashed time-series indexes require metadata',
        67,
      )
  }
  for (const k of Object.keys(fields)) if (k !== t.options.timeseries?.metaField) pathParts(k)
  const name = options.name ?? Object.entries(fields).flat().join('_')
  const primary = primaryName(t)
  const clustered = t.options.clusteredIndex
  if (!clustered || t.indexes.size)
    check(typeof name === 'string' && name.length && !name.includes('\0'), 'Invalid index name', 67)
  if (clustered && t.indexes.size && !equal(fields, { _id: 1 })) {
    check(name !== primary, 'Index name conflicts with clustered index', 6100906)
    check(name !== '_id_', 'Reserved _id index name', 2)
  }
  check(
    !(options.sparse && options.partialFilterExpression),
    'Cannot combine partial and sparse',
    67,
  )
  const series = t.options.timeseries
  if (series) {
    check(!options.unique, 'Time-series indexes cannot be unique', 72)
    if (options.sparse)
      check(
        Object.keys(fields).every((k) => metadataPath(k, series.metaField)),
        'Sparse index requires metadata fields',
        72,
      )
    if (options.expireAfterSeconds !== undefined) {
      check(options.partialFilterExpression, 'Time-series TTL requires a metadata filter', 72)
      check(Object.keys(fields).length === 1, 'TTL requires a single time field', 67)
      check(
        Object.hasOwn(fields, series.timeField) &&
          series.metaField !== undefined &&
          metadataFilter(options.partialFilterExpression!, series.metaField),
        'Time-series TTL requires a metadata filter on the time field',
        72,
      )
    }
  }
  const collation = options.collation ?? t.options.collation
  const vars = variables({ collation })
  const signature = collationKey(vars)
  const id =
    !fullText &&
    !spatial &&
    !hashed.length &&
    Object.keys(fields).length === 1 &&
    Object.hasOwn(fields, '_id')
  if (id && !series && t.indexes.has(primary)) {
    check(options.expireAfterSeconds === undefined, 'The _id field cannot be a TTL index', 197)
    check(
      fields._id === 1 && t.indexes.get(primary)!.collation === signature,
      'Invalid _id index',
      2,
    )
    check(
      options.unique === undefined &&
        options.prepareUnique === undefined &&
        options.sparse === undefined &&
        options.hidden === undefined &&
        !options.partialFilterExpression,
      'Invalid _id index options',
      197,
    )
    return name
  }
  check(
    !options.partialFilterExpression || validPartial(options.partialFilterExpression),
    'Invalid partial index filter',
    67,
  )
  const spec: IndexSpec = {
    key: clone(fullText?.key ?? fields),
    name,
    ...spatial?.spec,
    ...fullText?.spec,
  }
  if (options.wildcardProjection) spec.wildcardProjection = clone(options.wildcardProjection)
  if (wildcard && options.sparse === false) spec.sparse = false
  if (options.expireAfterSeconds !== undefined) {
    check(Object.keys(fields).length === 1, 'TTL indexes require one field', 67)
    check(
      !Object.keys(fields)[0]
        .split('.')
        .some((part) => part.startsWith('$')),
      'Invalid TTL index path',
      67,
    )
    spec.expireAfterSeconds = ttlSeconds(options.expireAfterSeconds)
  }
  if (options.hidden) spec.hidden = true
  if (collation) spec.collation = clone(collation)
  for (const flag of ['unique', 'prepareUnique'] as const) {
    const value = options[flag]
    if (value === undefined) continue
    check(typeof value === 'boolean' || numeric(value), 'Expected boolean ' + flag, 14)
    if (Number(value) !== 0) spec[flag] = true
  }
  check(
    !(spec.unique && spec.prepareUnique),
    'An index cannot be unique and prepared for conversion at the same time',
    67,
  )
  if (options.sparse) spec.sparse = true
  if (options.partialFilterExpression)
    spec.partialFilterExpression = clone(options.partialFilterExpression)
  for (const existing of t.indexes.values()) {
    const other = existing.spec
    if (fullText && existing.text) check(other.name === name, 'Only one text index is allowed', 85)
    const equivalent =
      equal(other.key, spec.key) &&
      signature === existing.collation &&
      !!spec.sparse === !!other.sparse &&
      equal(spec.wildcardProjection, other.wildcardProjection) &&
      spec.unique === other.unique &&
      equal(spec.partialFilterExpression, other.partialFilterExpression)
    if (other.name === name) {
      check(equivalent, 'Index key specifications conflict', 86)
      check(
        spec.hidden === other.hidden &&
          spec.prepareUnique === other.prepareUnique &&
          spec.expireAfterSeconds === other.expireAfterSeconds &&
          equal(spec.weights, other.weights) &&
          spec.default_language === other.default_language &&
          spec.language_override === other.language_override &&
          spec.textIndexVersion === other.textIndexVersion &&
          spec.bits === other.bits &&
          spec.min === other.min &&
          spec.max === other.max &&
          (spec['2dsphereIndexVersion'] ?? 3) === (other['2dsphereIndexVersion'] ?? 3),
        'Index options conflict',
        85,
      )
      return name
    }
    // An in-place conversion may leave two named unique indexes with identical keys.
    check(
      !equivalent || (restoring && spec.unique),
      'Equivalent index already exists as ' + other.name,
      85,
    )
  }
  const compareValues = (a: any, b: any) => cmp(a, b, vars)
  const fieldsPattern = wildcard
    ? wildcardPattern(spec.key, wildcard, compareValues)
    : pattern(spec.key, compareValues, series?.metaField)
  const index: Index = {
    identity: Symbol(),
    usage: indexUsage(),
    text: fullText?.text,
    geo: spatial?.geo,
    wildcard,
    series,
    spec,
    collation: signature,
    pattern: fieldsPattern,
    recordOrder: clustered && !id ? t.indexes.get(primary)!.pattern.compareValues : undefined,
    representatives:
      hashed.length && signature !== 'simple'
        ? new TreeMap(fieldsPattern.compareValues)
        : undefined,
    multiKeyPaths: fieldsPattern.paths.map(() => []),
    buckets: new TreeMap(
      spatial ? geoOrder(spatial.geo, tupleOrder(fieldsPattern)) : tupleOrder(fieldsPattern),
    ),
    matches: compile(spec.partialFilterExpression, vars),
  }
  for (const [id, row] of t.docs) {
    const pairs = entries(index, row)
    // Preparation protects future writes and retains all pre-existing duplicate groups.
    if (spec.unique) validate(index, id, pairs, true)
    change(index, id, pairs)
  }
  t.indexes.set(name, index)
  t.record?.({
    operationType: 'createIndexes',
    operationDescription: { indexes: [{ v: 2, ...spec }] },
  })
  return name
}
interface StoreOptions {
  previous?: Doc
  bypass?: boolean
  update?: 'pipeline' | ModifierLog
  insertMode?: 'insert' | 'upsert' | 'restore'
  restoredBucket?: StoredBucket
  reserveTimestamp?: () => Timestamp
  maxDepth?: number
}

export function store(
  t: Table,
  input: Doc,
  {
    previous,
    bypass = false,
    update,
    insertMode = 'insert',
    restoredBucket,
    reserveTimestamp,
    maxDepth,
  }: StoreOptions = {},
): Doc {
  check(!t.inTransaction || !t.options.capped, 'Capped writes cannot run in a transaction', 263)
  check(object(input), 'Expected a document')
  const series = t.options.timeseries
  if (series) {
    check(!t.inTransaction, 'Time-series writes cannot run in a transaction', 263)
    const date = Object.hasOwn(input, series.timeField) ? input[series.timeField] : undefined
    check(
      date instanceof Date && (Number.isFinite(+date) || 'toBigInt' in date),
      'Expected a valid date in ' + series.timeField,
    )
  }
  const supplied = Object.hasOwn(input, '_id')
  const idValue = supplied ? input._id : previous ? previous._id : new ObjectId()
  const depth =
    maxDepth === undefined ? undefined : writeDepth(maxDepth, !!previous || insertMode === 'upsert')
  const bytes = serialize({ _id: idValue, ...input }, {}, depth)
  if (bytes.length > maxDocumentSize) {
    check(!previous, 'Resulting document after update exceeds 16 MiB', 17419)
    check(insertMode !== 'upsert', 'Document to upsert exceeds 16 MiB', 17420)
    // A plain insert checks size before adding the ObjectId. Restoring a
    // snapshot must accept the same 17-byte element on a stored document.
    const generated = !supplied || (insertMode === 'restore' && idValue instanceof ObjectId)
    check(generated && bytes.length <= maxDocumentSize + 17, 'Document to insert exceeds 16 MiB', 2)
  }
  let row = deserialize(bytes, { promoteLongs: false, preserveDoubles: 'integral' })
  if (series) row = measurement(row, series)
  else {
    fillEmptyTimestamps(row, reserveTimestamp)
    check(row._id !== undefined, 'Invalid _id')
    check(!Array.isArray(row._id) && !isRegex(row._id), 'Invalid _id type', 53)
    check(
      !object(row._id) || !Object.keys(row._id).some((k) => k.startsWith('$')),
      'Invalid _id field name',
      52,
    )
  }
  check(!previous || equal(previous._id, row._id), 'The _id field is immutable', 66)
  if (
    !bypass &&
    t.options.validator &&
    t.options.validationLevel !== 'off' &&
    t.options.validationAction !== 'warn' &&
    (!previous || t.options.validationLevel !== 'moderate' || t.valid(previous)) &&
    !t.valid(row)
  ) {
    throw new MongoError(121, 'Document failed validation', {
      errInfo: validationError(
        t.options.validator,
        row,
        variables({ collation: t.options.collation }),
      ),
    })
  }
  // An update pipeline can remove or reposition _id. The stored row restores
  // its identifier, while the oplog delta describes the pipeline's own output.
  const transformed =
    previous && update === 'pipeline' && Object.keys(input)[0] !== '_id'
      ? Object.fromEntries(
          Object.keys(input)
            .filter((key) => Object.hasOwn(row, key))
            .map((key) => [key, row[key]]),
        )
      : row
  if (previous && !changesDocument(previous, transformed, update)) return previous
  const delta =
    t.record && previous && update ? updateDelta(previous, transformed, update) : undefined
  const id = previous ? recordId(t, previous) : t.nextId
  const writes = [...t.indexes.values()].map((index) => {
    const pairs = entries(index, row)
    validate(index, id, pairs, !previous)
    return { index, pairs }
  })
  t.series?.add(series!, id, row, bytes.length, t.docs, previous, restoredBucket)
  for (const { index, pairs } of writes) {
    if (previous) change(index, id, entries(index, previous), true)
    change(index, id, pairs)
  }
  if (!previous) t.nextId++
  t.docs.set(id, row)
  t.dataSize += bytes.length - (previous ? calculateObjectSize(previous) : 0)
  if (t.record) {
    const images = t.options.changeStreamPreAndPostImages?.enabled
    const change: Mutation = {
      operationType: previous ? (delta ? 'update' : 'replace') : 'insert',
      ...(t.routeChange?.(previous ?? row) ?? { documentKey: { _id: row._id } }),
    }
    if (previous && t.routeChange) {
      const destination = t.routeChange(row)
      if (destination.shard !== change.shard)
        change.relocation = { ...destination, fullDocument: row }
    }
    if (previous && images) change.before = previous
    if (delta) {
      change.rawUpdateDescription = delta
    } else change.fullDocument = row
    t.record(change, row)
  }
  // Updates and cap reductions can leave a collection above its limits until the next insert.
  if (t.options.capped && !previous && insertMode !== 'restore') {
    const max = Number(t.options.max ?? Infinity)
    while (t.docs.size > 1 && (t.dataSize > Number(t.options.size) || t.docs.size > max))
      erase(t, records(t).next().value![1])
  }
  return row
}
// Table forks retain the object identity of every unmodified row. Use the
// collection's own _id comparator, including its collation, for both versions.
export function findById(table: Table, id: any) {
  const entry = table.indexes
    .get(primaryName(table))!
    .buckets.get([id])
    ?.[Symbol.iterator]()
    .next().value
  return entry && table.docs.get(entry[0])
}

export function recordId(t: Table, row: Doc) {
  if (t.series) return t.series.position(row).id
  const bucket = t.indexes.get(primaryName(t))!.buckets.get([row._id])
  const first = bucket?.[Symbol.iterator]().next().value
  check(first, 'Missing record identifier')
  return first[0]
}
export function erase(t: Table, row: Doc) {
  const id = recordId(t, row)
  for (const index of t.indexes.values()) change(index, id, entries(index, row), true)
  t.series?.remove(row)
  t.docs.delete(id)
  t.dataSize -= calculateObjectSize(row)
  t.record?.({
    operationType: 'delete',
    ...(t.routeChange?.(row) ?? { documentKey: { _id: row._id } }),
    before: t.options.changeStreamPreAndPostImages?.enabled ? row : undefined,
  })
}
export interface Plan {
  queryShapeHash?: string
  querySettings?: import('../query/query-settings.js').QueryConfiguration['settings']
  queryHash?: string
  planCacheShapeHash?: string
  planCacheKey?: string
  indexFilterSet?: boolean
  isCached?: boolean
  rejectedPlans?: Doc[]
  trialStats?: Doc[]
  minRecord?: any
  maxRecord?: any
  stage:
    | 'CLUSTERED_IXSCAN'
    | 'EXPRESS_CLUSTERED_IXSCAN'
    | 'MULTI_ITERATOR'
    | 'EQ_LOOKUP'
    | 'CHANGE_STREAM'
    | 'LIST_LOCAL_SESSIONS'
    | 'CURRENT_OP'
    | 'SHARDED_DATA_DISTRIBUTION'
    | 'QUERY_STATS'
    | 'LIST_SAMPLED_QUERIES'
    | 'QUERY_SETTINGS'
    | 'LIST_CLUSTER_CATALOG'
    | 'PLAN_CACHE_STATS'
    | 'INDEX_STATS'
    | 'COLL_STATS'
    | 'TEXT_MATCH'
    | 'GEO_NEAR_2D'
    | 'GEO_NEAR_2DSPHERE'
    | 'COLLSCAN'
    | 'IXSCAN'
    | 'OR'
    | 'SORT_MERGE'
    | 'DISTINCT_SCAN'
    | 'EOF'
    | 'COUNT_SCAN'
    | 'RECORD_STORE_FAST_COUNT'
    | 'IDHACK'
    | 'EXPRESS_IXSCAN'
  sample?: {
    size: import('../bson/bson.js').Long
    randomCursor: boolean
    counted?: number
    dependencies?: Doc
    pipeline?: import('../aggregation/union.js').UnionStats
    namespace?: string
  }
  strategy?: import('../aggregation/equality-join.js').JoinStrategy
  foreignCollection?: string
  localField?: string
  foreignField?: string
  asField?: string
  indexKeyPattern?: IndexKey
  inputStage?: Plan
  joinReturned?: number
  joinTail?: { nReturned: number; executionTimeMillisEstimate: number }[]
  parsedTextQuery?: Doc
  textIndexVersion?: number
  indexPrefix?: Doc
  returnKey?: boolean
  sortKeyGenerator?: boolean
  nCounted?: number
  nSkipped?: number
  indexBounds?: Doc
  view?: {
    source: string
    namespace: string
    pipeline?: import('../aggregation/union.js').UnionStats
    dependencies?: Doc
    groupInputs?: number[]
    buffered?: boolean
  }
  unionStats?: import('../aggregation/union.js').UnionStats
  graphProjection?: Doc
  graphStats?: (GraphStats & { stage: number })[]
  lookupStats?: (LookupStats & { stage: number })[]
  sessionOptions?: Doc
  sessionFilter?: Doc
  pipelineStats?: { nReturned: number; executionTimeMillisEstimate: number }[]
  countGroup?: { skip: number; limit: number; field?: string; missing?: boolean }
  distinctKey?: string
  distinctProjection?: string
  sortPattern?: Sort
  dupsDropped?: number
  dupsTested?: number
  keysReturned?: number
  fetchReturned?: number
  maxScansToExplodeReached?: boolean
  subplan?: boolean
  fetchBeforeMerge?: boolean
  fetchAfterMerge?: boolean
  sortBeforeFetch?: boolean
  sortStats?: import('../query/planning/sort-budget.js').SortStats
  blockingSort?: { pattern: Sort; input: number; limit?: number }
  inputStages?: Plan[]
  indexName?: string
  keyPattern?: IndexKey
  isMultiKey?: boolean
  isUnique?: boolean
  isSparse?: boolean
  isPartial?: boolean
  indexVersion?: number
  multiKeyPaths?: Record<string, string[]>
  direction?: 'forward' | 'backward'
  totalKeysExamined?: number
  totalDocsExamined: number
  nReturned: number
  inMemorySort?: boolean
  covered?: boolean
  projectionStage?: CoveredRead['stage'] | 'PROJECTION_SIMPLE'
  skipBeforeFetch?: boolean
}
const maxMergeScans = 200
export interface Scan {
  merge?: boolean
  exceeded?: number
  boundIdentity?: string
  branchFilter?: (doc: Doc) => boolean
  residual?: (doc: Doc) => boolean
  cover?: CoveredRead
  accepts?: (tuple: any[]) => boolean
  index: Index
  bounds: Bounds
  direction: number
  cost: number
  expression?: boolean
}
// Reject impossible keys before fetching a record. A null key can also
// represent a missing field, so either interpretation keeps a candidate.
function keyFilter(index: Index, filter: Doc, terms: ReturnType<typeof queryTerms>, vars: Doc) {
  const { paths, parts } = index.pattern
  if (index.pattern.wide || !terms.has(paths[index.pattern.wildcard === 0 ? 1 : 0])) return
  const tests: ((tuple: any[]) => boolean)[] = []
  for (const [i, path] of paths.entries()) {
    if (i === index.pattern.hashed) continue
    if (parts[i].some(arrayIndex)) {
      // A preceding range can leave this column outside the contiguous scan.
      // Apply its null points to the key before fetching the document.
      const entries = terms.get(path)
      if (!i || index.spec.sparse || entries?.length !== 1 || entries[0].scopes.size) continue
      if (
        index.multiKeyPaths[i].some((root) =>
          paths.some(
            (other, j) => j !== i && terms.has(other) && index.multiKeyPaths[j].includes(root),
          ),
        )
      )
        continue
      const points = nullPoints(entries[0].clause)
      if (points)
        tests.push((tuple) => points.some((v) => !index.pattern.compareValues(tuple[i], v)))
      continue
    }
    if (index.multiKeyPaths[i].length) continue
    for (const { clause, scopes } of terms.get(path) ?? []) {
      if (scopes.size) continue
      const test = condition(clause, vars)
      const missing = test([undefined])
      tests.push((tuple) => {
        const value = tuple[i]
        if (value === null && missing) return true
        return test([value], Array.isArray(value) ? new Set([value]) : undefined)
      })
    }
  }
  const expr = own(filter, '$expr')
  if (object(expr) && !Object.hasOwn(vars, 'CURRENT') && Object.keys(expr).length === 1) {
    const [op, args] = Object.entries(expr)[0]
    if (
      ['$gt', '$gte', '$lt', '$lte', '$eq'].includes(op) &&
      Array.isArray(args) &&
      args.length === 2 &&
      typeof args[0] === 'string' &&
      args[0].startsWith('$') &&
      numeric(args[1])
    ) {
      const i = paths.indexOf(args[0].slice(1))
      if (
        i >= 0 &&
        i !== index.pattern.hashed &&
        !index.multiKeyPaths[i].length &&
        !parts[i].some(arrayIndex)
      )
        tests.push((tuple) => {
          const c = cmp(tuple[i], args[1], vars)
          return op === '$gt'
            ? c > 0
            : op === '$gte'
              ? c >= 0
              : op === '$lt'
                ? c < 0
                : op === '$lte'
                  ? c <= 0
                  : c === 0
        })
    }
  }
  return tests.length ? (tuple: any[]) => tests.every((test) => test(tuple)) : undefined
}

// String ordering changes with the collator. Numeric and other scalar bounds
// retain their ordering even when the query and index use different locales.
function independentBounds(terms: ReturnType<typeof queryTerms>, paths: string[]) {
  const scalar = (value: any) =>
    ['number', 'date', 'bool', 'null', 'objectId', 'binData', 'timestamp'].includes(family(value))
  return paths.every((path) =>
    (terms.get(path) ?? []).every(
      ({ clause }) =>
        scalar(clause) ||
        (object(clause) &&
          Object.entries(clause).every(([op, v]) =>
            op === '$in'
              ? Array.isArray(v) && v.every(scalar)
              : ['$eq', '$gt', '$gte', '$lt', '$lte'].includes(op) && scalar(v),
          )),
    ),
  )
}

export function withoutBound(doc: Doc, path: string): Doc {
  const rest = { ...doc }
  delete rest[path]
  if (Array.isArray(rest.$and)) rest.$and = rest.$and.map((part: Doc) => withoutBound(part, path))
  return rest
}

// A multikey path may satisfy separate predicates on different elements.
// Compare the available bounds for $all and positional predicates without
// requiring their witnesses to come from the same array element.
function* indexChoices(base: Index, terms: ReturnType<typeof queryTerms>) {
  for (const index of expandIndex(base, terms)) {
    const { pattern, multiKeyPaths } = index
    const path = pattern.paths[0]
    const entries = terms.get(path)
    if (
      !index.wildcard &&
      entries &&
      entries.length > 1 &&
      entries.length <= 64 &&
      multiKeyPaths[0].length &&
      ((pattern.parts[0].some(arrayIndex) && entries.every((t) => !t.scopes.size)) ||
        entries.some((t) => t.fromAll))
    ) {
      const choices = entries.filter(
        (t) => !t.fromAll || !object(t.clause) || !Object.hasOwn(t.clause, '$elemMatch'),
      )
      if (!choices.length) yield { index, boundsTerms: terms, identity: undefined }
      for (const [i, entry] of choices.entries()) {
        if (
          !entry.scopes.size &&
          choices
            .slice(0, i)
            .some((other) => !other.scopes.size && equal(other.clause, entry.clause))
        )
          continue
        yield {
          index,
          boundsTerms: new Map(terms).set(path, [entry]),
          identity: boundIdentity(entries, entry),
        }
      }
    } else yield { index, boundsTerms: terms, identity: undefined }
  }
}

export function chooseIndex(
  t: Table,
  filter: Doc,
  forced: Index | undefined,
  vars: Doc,
  find?: FindOptions,
  candidates?: Scan[],
) {
  const terms = queryTerms(filter)
  const expressions = expressionBounds(filter, vars)
  const signature = collationKey(vars)
  let winner: Scan | undefined
  for (const base of t.indexes.values()) {
    if (base.text || base.geo || base.spec.hidden || (forced && base !== forced)) continue
    for (const { index, boundsTerms, identity } of indexChoices(base, terms)) {
      const { spec, pattern, multiKeyPaths, buckets } = index
      const incompatible = signature !== index.collation
      const incomplete =
        !!spec.partialFilterExpression && !implies(terms, spec.partialFilterExpression, vars)
      const unusable =
        incompatible &&
        (index.wildcard || spec.partialFilterExpression || !independentBounds(terms, pattern.paths))
      if (!forced && (unusable || incomplete)) continue
      const predicate = indexBounds(
        pattern,
        multiKeyPaths,
        unusable || incomplete ? new Map() : wildcardTerms(index, boundsTerms),
        !!spec.sparse,
        !!forced,
        (locate) => buckets.rangeSize(locate, true),
        (value) => hashFor(index, value),
        index.collation === 'simple',
        incompatible || incomplete || spec.sparse || index.wildcard || index.series
          ? undefined
          : expressions,
      )
      const bounds = predicate ?? { prefixes: [[]] }
      if (index.wildcard) {
        if (incompatible || incomplete || !predicate) continue
        const width = bounds.prefixes[0]?.length ?? Infinity
        const column = index.wildcard.column
        if (pattern.routes && width < column + Number(!pattern.wide)) {
          if (pattern.wide || width + 1 !== column || !bounds.range || bounds.intervals) continue
          const suffix = {
            ...pattern,
            wildcard: 0,
            paths: pattern.paths.slice(column),
            parts: pattern.parts.slice(column),
            directions: pattern.directions.slice(column),
          }
          const tail = indexBounds(
            suffix,
            multiKeyPaths.slice(column),
            wildcardTerms(index, terms),
            false,
            !!forced,
            () => 0,
            (value) => value,
            index.collation === 'simple',
          )
          if (!tail || tail.overflowPrefix) continue
          bounds.suffix = { pattern: suffix, bounds: tail }
        }
        if (!width && !bounds.range) continue
      } else if (
        predicate &&
        !spec.sparse &&
        pattern.hashed === undefined &&
        !bounds.intervals &&
        !bounds.suffix &&
        !bounds.overflowPrefix &&
        pattern.parts[0].some(arrayIndex)
      ) {
        // A suffix after an unconstrained column may require several seeks.
        // Those seeks participate in the race against a competing index.
        const width = bounds.prefixes[0]?.length ?? Infinity
        const column = width + 1
        if (
          column < pattern.paths.length &&
          !multiKeyPaths.slice(column).some((p) => p.length) &&
          pattern.paths.slice(column).some((p) => terms.has(p))
        ) {
          const suffix = {
            ...pattern,
            paths: pattern.paths.slice(column),
            parts: pattern.parts.slice(column),
            directions: pattern.directions.slice(column),
          }
          const tail = indexBounds(
            suffix,
            multiKeyPaths.slice(column),
            terms,
            false,
            !!forced,
            () => 0,
            (value) => value,
            index.collation === 'simple',
          )
          if (tail && !tail.overflowPrefix && !tail.exactExclusion)
            bounds.suffix = { pattern: suffix, bounds: tail }
        }
      }
      let direction = incompatible ? 0 : scanDirection(pattern, multiKeyPaths, bounds, find?.sort)
      let merge = false
      let exceeded: number | undefined
      const prefixes = bounds.prefixes
      const point = bounds.overflowPrefix ?? prefixes[0]
      if (
        !direction &&
        !incompatible &&
        !index.series &&
        find?.sort &&
        (bounds.overflowPrefix || prefixes.length > 1) &&
        Object.keys(find.sort)[0] === pattern.paths[point.length]
      ) {
        // Holding one equality tuple fixed makes the suffix independently ordered.
        const suffix = scanDirection(
          pattern,
          multiKeyPaths,
          { ...bounds, prefixes: [point] },
          find.sort,
        )
        if (suffix) {
          if (bounds.overflowPrefix || prefixes.length > maxMergeScans) exceeded = suffix
          else {
            merge = true
            direction = suffix
          }
        }
      }
      const cover = find?.returnKey
        ? returnKeyCover(index, filter, find, !!direction, vars)
        : find?.projection &&
            !pattern.wide &&
            !index.series &&
            index.collation === 'simple' &&
            !incompatible &&
            !(incomplete && Object.keys(filter).length)
          ? coveredRead(
              pattern,
              multiKeyPaths,
              filter,
              find.projection,
              find.sort,
              vars,
              spec.name === '_id_' && !forced && !find.showRecordId,
            )
          : undefined
      // A residual predicate on the leading key (for example $not) can still be
      // evaluated entirely from an index even without a single bounded interval.
      if (!predicate && (spec.sparse || (!direction && !(cover && terms.has(pattern.paths[0])))))
        continue
      let cost = 0
      for (const prefix of bounds.prefixes) {
        if (prefix.length === pattern.paths.length) cost += buckets.get(prefix)?.size ?? 0
        else {
          for (const range of bounds.intervals ?? [bounds.range]) {
            const locate = position(pattern, prefix, range)
            cost += index.wildcard
              ? buckets.rangeSize(locate, true)
              : buckets.rangeSize(locate) * Math.max(1, t.docs.size / Math.max(1, buckets.size))
          }
        }
      }
      if (find?.sort && !direction) cost *= 1 + Math.log2(1 + cost)
      if (direction && find?.limit && (predicate || !Object.keys(filter).length))
        cost = Math.min(
          cost,
          (find.skip ?? 0) + Math.abs(find.limit) + (merge ? prefixes.length - 1 : 0),
        )
      const excluded = bounds.exactExclusion
      const candidate: Scan = {
        boundIdentity: identity,
        residual: excluded
          ? compile(withoutBound(filter, excluded), vars, undefined, !!find)
          : undefined,
        expression: !!expressions || Object.hasOwn(filter, '$expr'),
        index,
        bounds,
        merge,
        exceeded,
        direction,
        cost,
        cover,
        accepts:
          !cover && !incompatible && !incomplete && (pattern.hashed !== 0 || !!prefixes[0]?.length)
            ? keyFilter(index, filter, terms, vars)
            : undefined,
      }
      candidates?.push(candidate)
      if (
        !winner ||
        cost < winner.cost ||
        (cost === winner.cost &&
          ((direction && !winner.direction) ||
            (!!direction === !!winner.direction && cover && !winner.cover)))
      )
        winner = candidate
      if (!candidates && cost === 0 && (!find?.projection || cover) && (!find?.sort || direction))
        return winner
    }
  }
  return winner
}
// Disjoint alternatives on a trailing compound key use separate seeks.
// Keep the original predicate as a residual above the deduplicating OR.
function expressionUnion(t: Table, filter: Doc, vars: Doc, scan: Scan | undefined) {
  const branches = own(own(filter, '$expr'), '$or')
  if (!scan?.expression || !Array.isArray(branches) || branches.length < 2 || branches.length > 64)
    return
  const { bounds, index } = scan
  const width = bounds.prefixes[0]?.length ?? 0
  if (
    bounds.intervals
      ? !width || bounds.intervals.length !== branches.length
      : width < 2 || bounds.prefixes.length !== branches.length
  )
    return
  const operators = ['$eq', '$gt', '$gte', '$lt', '$lte']
  const seeks: { rank: number; scan: Scan }[] = []
  for (const clause of branches) {
    if (!object(clause)) return
    const rank = operators.indexOf(Object.keys(clause)[0])
    if (rank < 0) return
    const branch = chooseIndex(t, { ...filter, $expr: clause }, index, vars)
    if (!branch || branch.bounds.prefixes.length !== 1 || branch.bounds.intervals) return
    seeks.push({ rank, scan: branch })
  }
  return seeks.sort((a, b) => a.rank - b.rank).map((candidate) => candidate.scan)
}

export function unionScans(
  t: Table,
  filter: Doc,
  vars: Doc,
  best: Scan | undefined,
  sort: boolean,
  forced?: Index,
  find?: FindOptions,
  groups?: ReturnType<typeof orderedAlternatives>,
) {
  const branches = groups
    ? groups.branches.map((clause) => (groups.common ? { $and: [groups.common, clause] } : clause))
    : alternatives(filter)
  if (!branches) return
  const scans: Scan[] = []
  let cost = 0
  for (const branch of branches) {
    const candidate = chooseIndex(
      t,
      branch,
      forced,
      vars,
      find?.returnKey && !sort ? find : undefined,
    )
    if (!candidate) return
    cost += candidate.cost
    if (best && cost >= best.cost) return
    scans.push(candidate)
  }
  if (sort && best && cost * (1 + Math.log2(1 + cost)) >= best.cost) return
  if (best && !sort) {
    // A union finishes each child separately. Disjoint positional null
    // intervals also inspect keys between seeks before reaching EOF.
    let seeks = 0
    for (const scan of scans) {
      const { prefixes } = scan.bounds
      if (
        prefixes.length > 1 &&
        scan.index.pattern.parts[0].some(arrayIndex) &&
        prefixes.some((p) => p[0] === null)
      )
        seeks += prefixes.length - 1
    }
    if (seeks && cost + seeks + scans.length - 1 >= best.cost) return
  }
  return scans
}

// A disjunction of scalar equalities uses the same ordered intervals as $in.
export function equalityList(filter: Doc): Doc {
  if (Object.keys(filter).length !== 1 || !Object.hasOwn(filter, '$or')) return filter
  const field = Object.keys(filter.$or[0])[0]
  if (!field || field.startsWith('$')) return filter
  const values = []
  for (const clause of filter.$or) {
    if (Object.keys(clause).length !== 1 || !Object.hasOwn(clause, field)) return filter
    let value = clause[field]
    if (object(value) && Object.keys(value).some((key) => key.startsWith('$'))) {
      if (Object.keys(value).length !== 1 || !Object.hasOwn(value, '$eq')) return filter
      value = value.$eq
    }
    if (value === undefined || Array.isArray(value) || isRegex(value)) return filter
    values.push(value)
  }
  return { [field]: { $in: values } }
}

function splitScan(scan: Scan): Scan[] {
  if (!scan.merge) return [scan]
  const prefixes = scan.bounds.prefixes.slice()
  const { compareValues, directions } = scan.index.pattern
  // The first equality field advances fastest in the Cartesian product.
  if (prefixes[0].length > 1)
    prefixes.sort((a, b) => {
      for (let i = a.length - 1; i >= 0; i--) {
        const c = compareValues(a[i], b[i])
        if (c) return c * Number(directions[i])
      }
      return 0
    })
  if (scan.direction < 0) prefixes.reverse()
  return prefixes.map((prefix) => ({
    ...scan,
    merge: false,
    bounds: { ...scan.bounds, prefixes: [prefix] },
  }))
}

function exactKeys(scan: Scan, filter: Doc, vars: Doc) {
  if (scan.bounds.manual && Object.keys(filter).length) return
  return (
    scan.cover?.matches ?? keyMatcher(scan.index.pattern, scan.index.multiKeyPaths, filter, vars)
  )
}

interface Merge {
  scans: Scan[]
  union: boolean
  blocking?: boolean
  subplan: boolean
  residual?: (doc: Doc) => boolean
}

// Conjunctions precede simple branches. The classic planner then follows
// index catalog order, with canonical predicate order for the same index.
function orderBranches(t: Table, scans: Scan[], clauses: Doc[]) {
  if (scans.length < 2) return
  const compound = new Set(
    scans.filter((_, i) => Object.keys(clauses[i]).length > 1 || Object.hasOwn(clauses[i], '$and')),
  )
  const rank = new Map(Array.from(t.indexes.keys(), (name, i) => [name, i]))
  scans.sort(
    (a, b) =>
      Number(compound.has(b)) - Number(compound.has(a)) ||
      rank.get(a.index.spec.name)! - rank.get(b.index.spec.name)!,
  )
}

function orderedUnion(t: Table, filter: Doc, vars: Doc, find: FindOptions): Merge | undefined {
  const groups = orderedAlternatives(filter)
  if (!groups) return
  const { branches, common } = groups
  const scans: Scan[] = []
  let residual = false
  let count = 0
  for (const clause of branches) {
    const branch = common ? { $and: [common, clause] } : clause
    const scan = chooseIndex(t, branch, undefined, vars, find)
    if (
      !scan ||
      (!scan.direction && !scan.exceeded) ||
      scan.index.series ||
      !(scan.bounds.prefixes[0]?.length || scan.bounds.range)
    )
      return
    let exact = exactKeys(scan, branch, vars)
    if (!exact && common) {
      residual = true
      exact = exactKeys(scan, clause, vars)
    }
    if (exact) scan.accepts = exact
    else scan.branchFilter = scan.residual ?? compile(clause, vars)
    count += scan.exceeded ? maxMergeScans + 1 : scan.merge ? scan.bounds.prefixes.length : 1
    scans.push(scan)
  }
  const blocking = count > maxMergeScans
  if (count < 2 || (blocking && (residual || scans.length === 1))) return
  orderBranches(t, scans, branches)
  return {
    scans: blocking ? scans : scans.flatMap(splitScan),
    blocking,
    union: scans.length > 1,
    subplan: Object.keys(filter).length === 1 && Object.hasOwn(filter, '$or'),
    residual: residual ? compile(common, vars) : undefined,
  }
}

function describeBounds(pattern: KeyPattern, bounds: Bounds, reverse: boolean, visible: number[]) {
  const format = (v: any): string => {
    if (family(v) === 'minKey') return 'MinKey'
    if (family(v) === 'maxKey') return 'MaxKey'
    if (v instanceof Date) return 'new Date(' + dateMillis(v) + ')'
    if (v instanceof ObjectId) return "ObjectId('" + v.toHexString() + "')"
    if (isRegex(v)) {
      const { pattern, options } = patternParts(v)
      return '/' + pattern + '/' + options
    }
    if (v instanceof Timestamp) return 'Timestamp(' + v.t + ', ' + v.i + ')'
    if (v instanceof Binary || v instanceof Uint8Array)
      return (
        'BinData(' +
        (v instanceof Binary ? v.sub_type : 0) +
        ', ' +
        hex(v instanceof Binary ? v.value() : v).toUpperCase() +
        ')'
      )
    if ((v instanceof Double || typeof v === 'number') && !Number.isFinite(Number(v)))
      return Number.isNaN(Number(v)) ? 'nan.0' : Number(v) < 0 ? '-inf.0' : 'inf.0'
    if (typeof v === 'string') return '"' + v + '"'
    if (Array.isArray(v)) return v.length ? '[ ' + v.map(format).join(', ') + ' ]' : '[]'
    if (object(v))
      return Object.keys(v).length
        ? '{ ' +
            Object.entries(v)
              .map(([k, v]) => k + ': ' + format(v))
              .join(', ') +
            ' }'
        : '{}'
    return String(v)
  }
  return Object.fromEntries(
    visible.map((i) => {
      const path = pattern.paths[i]
      const dir = pattern.directions[i] * (reverse ? -1 : 1)
      const offset = bounds.suffix
        ? pattern.paths.length - bounds.suffix.pattern.paths.length
        : Infinity
      const selected = i >= offset ? bounds.suffix!.bounds : bounds
      const column = i >= offset ? i - offset : i
      const prefixes = selected.emptyAfter ?? selected.prefixes
      const prefix = prefixes[0]
      if (selected.emptyAfter && column === prefix?.length) return [path, []]
      if (!prefix) return [path, []]
      if (column < prefix.length) {
        const points = [...new Set(prefixes.map((p) => format(p[column])))]
        if (reverse) points.reverse()
        return [path, points.map((v) => '[' + v + ', ' + v + ']')]
      }
      const ranges =
        column === prefix.length ? (selected.intervals ?? [selected.range]) : [undefined]
      const rendered = ranges.map((range) => {
        if (range?.typeSample === '') return dir === 1 ? '["", {})' : '({}, ""]'
        if (range?.typeSample === null) return '[null, null]'
        if (numeric(range?.typeSample)) return dir === 1 ? '[nan.0, inf.0]' : '[inf.0, nan.0]'
        const low = range?.lower,
          high = range?.upper
        const number = !range?.unbracketed && numeric(low?.value ?? high?.value)
        const start = low ? format(low.value) : number ? '-inf.0' : 'MinKey'
        const end = high ? format(high.value) : number ? 'inf.0' : 'MaxKey'
        const [a, b, from, to] = dir === 1 ? [low, high, start, end] : [high, low, end, start]
        return (a && !a.inclusive ? '(' : '[') + from + ', ' + to + (b && !b.inclusive ? ')' : ']')
      })
      return [path, reverse ? rendered.reverse() : rendered]
    }),
  )
}

export function describeScan(
  scan: Pick<Scan, 'index' | 'direction' | 'exceeded' | 'cover' | 'expression'> & {
    bounds?: Bounds
  },
): Plan {
  const { pattern, multiKeyPaths, spec } = scan.index
  const visible = pattern.paths
    .map((_, i) => i)
    .filter((i) => pattern.wildcard === undefined || pattern.routes || i !== pattern.wildcard + 1)
  const indexKey =
    pattern.wildcard === undefined
      ? spec.key
      : Object.fromEntries(visible.map((i) => [pattern.paths[i], pattern.directions[i] as 1 | -1]))
  return {
    stage: 'IXSCAN',
    ...(scan.cover && { covered: true, projectionStage: scan.cover.stage }),
    indexName: spec.name,
    keyPattern: indexKey,
    ...((scan.expression || pattern.hashed !== undefined || pattern.wildcard !== undefined) &&
      scan.bounds && {
        indexBounds: describeBounds(
          pattern,
          scan.bounds,
          (scan.exceeded ?? scan.direction) === -1,
          visible,
        ),
      }),
    isMultiKey: multiKeyPaths.some((p) => p.length > 0),
    isUnique: !!spec.unique,
    isSparse: !!spec.sparse,
    isPartial: !!spec.partialFilterExpression,
    indexVersion: 2,
    multiKeyPaths: Object.fromEntries(visible.map((i) => [pattern.paths[i], multiKeyPaths[i]])),
    direction: (scan.exceeded ?? scan.direction) === -1 ? 'backward' : 'forward',
    totalKeysExamined: 0,
    keysReturned: 0,
    totalDocsExamined: 0,
    nReturned: 0,
  }
}

function openMulti(
  t: Table,
  merge: Merge,
  plan: Plan,
  find: FindOptions,
  vars: Doc,
  metadata?: FindMetadata,
) {
  const { scans, residual, blocking } = merge
  const sort = plan.stage === 'SORT_MERGE' ? find.sort : undefined
  const inputs = (plan.inputStages = scans.map((scan) =>
    describeScan({ ...scan, cover: undefined }),
  ))
  if (blocking) {
    plan.stage = 'OR'
    plan.inMemorySort = true
    plan.maxScansToExplodeReached = true
    plan.sortBeforeFetch = true
  } else if (sort) plan.sortPattern = sort
  plan.dupsDropped = 0
  plan.dupsTested = 0
  plan.keysReturned = 0
  if (merge.subplan) plan.subplan = true
  delete plan.direction
  if (!residual && scans.every((scan) => scan.cover)) plan.covered = true
  const fetchInside = scans.every((scan) => scan.branchFilter)
  const projectKeys =
    !fetchInside && !residual && scans.every((scan) => scan.cover || scan.branchFilter)
  if (projectKeys && !find.returnKey) plan.projectionStage = 'PROJECTION_DEFAULT'
  if (fetchInside) plan.fetchBeforeMerge = true
  else if (!projectKeys) plan.fetchAfterMerge = true
  for (const [i, scan] of scans.entries()) if (scan.branchFilter) inputs[i].fetchBeforeMerge = true
  if (plan.fetchAfterMerge) plan.fetchReturned = 0
  const skip = find.skip ?? 0
  if (
    skip > 0 &&
    (!plan.inMemorySort || blocking) &&
    !residual &&
    !fetchInside &&
    Number.isSafeInteger(skip)
  )
    plan.skipBeforeFetch = true
  return new MultiScan(t, plan, scans, metadata, {
    vars,
    sort,
    deduplicate: merge.union || inputs.some((input) => input.isMultiKey),
    residual,
    projectKeys,
    skip: plan.skipBeforeFetch ? skip : 0,
    sortLimit: blocking ? (find.limit ? skip + Math.abs(find.limit) : Infinity) : undefined,
  })
}

export function resolveHint(t: Table | undefined, hint: QueryOptions['hint'], sort?: Sort) {
  const naturalHint = object(hint) ? own(hint, '$natural') : undefined
  const naturalSort = own(sort, '$natural')
  if (naturalSort !== undefined) {
    check(
      (naturalSort === 1 || naturalSort === -1) && Object.keys(sort!).length === 1,
      'Invalid $natural sort',
    )
    check(hint === undefined || naturalHint === naturalSort, 'Hint conflicts with $natural sort')
  }
  if (naturalHint !== undefined)
    check(
      (naturalHint === 1 || naturalHint === -1) && Object.keys(hint!).length === 1,
      'Invalid $natural hint',
    )
  const natural = naturalSort ?? naturalHint
  const hinted =
    hint === undefined || natural !== undefined
      ? []
      : [...(t?.indexes.values() ?? [])].filter(
          (x) =>
            !x.spec.hidden &&
            (typeof hint === 'string' ? x.spec.name === hint : equal(x.spec.key, hint)),
        )
  check(hinted.length <= 1, 'Multiple indexes match hint. Specify an index name.', 27)
  const forced = hinted[0]
  check(
    hint === undefined || natural !== undefined || forced,
    'Hint does not correspond to an existing index',
  )
  return { natural, forced }
}
export function select(
  t: Table | undefined,
  filter: Doc,
  options: QueryOptions = {},
  vars = variables(options, t?.options.collation),
  find?: FindOptions,
  incremental = false,
  mode?: PlanningMode,
): {
  rows: Doc[]
  plan: Plan
  ordered: boolean
  skipped: boolean
  metadata?: FindMetadata
  scan?: FindStream
} {
  const spatial = geoFilter(filter)
  const text = textFilter(filter)
  const bounded = find && validateFind(find, !!t?.series)
  if (text) {
    check(
      !spatial?.near &&
        options.hint === undefined &&
        !bounded &&
        !Object.hasOwn(find?.sort ?? {}, '$natural'),
      'Invalid combination with text search',
    )
    return textRead(t, filter, text, vars, find)
  }
  let match = compile(spatial?.filter ?? filter, vars, undefined, !!find)
  const hasMeta = hasMetadata(find?.projection)
  if (!t && (bounded || find?.showRecordId || find?.returnKey || hasMeta))
    return {
      rows: [],
      plan: { stage: 'EOF', totalDocsExamined: 0, totalKeysExamined: 0, nReturned: 0 },
      ordered: false,
      skipped: false,
    }
  const metadata =
    find && (find.returnKey || find.showRecordId || hasMeta)
      ? new FindMetadata(
          !find.returnKey && !find.hint && !find.showRecordId && idEquality(filter),
          !!t?.options.clusteredIndex,
        )
      : undefined
  if (t) t = planningTable(t, vars)
  const original = t
  const cache = !spatial ? prepareCache(t, filter, options, vars, find, mode) : undefined
  if (cache) t = cache.table
  const { natural, forced } = resolveHint(t, cache ? cache.hint : options.hint, find?.sort)
  if (!bounded && emptyAll(filter))
    return {
      rows: [],
      plan: {
        ...cache?.report,
        stage: 'EOF',
        totalDocsExamined: 0,
        totalKeysExamined: 0,
        nReturned: 0,
      },
      ordered: true,
      skipped: true,
      metadata,
    }
  if (t && (spatial || forced?.geo)) {
    check(!bounded || !forced?.geo, 'Invalid index bounds on a spatial index', 51174)
    check(!spatial?.near || natural === undefined, 'Near cannot use natural order', 2)
    if (natural === undefined && !bounded) {
      const result = spatialRead(t, spatial, forced, match, vars, find)
      if (result) return result
    }
  }
  if (t && forced?.text) {
    const rows: Doc[] = []
    const plan = describeScan({ index: forced, direction: 1 })
    const seen = new Set<number>()
    for (const [, ids] of forced.buckets)
      for (const [id, tuple] of ids) {
        plan.totalKeysExamined!++
        if (seen.has(id)) continue
        seen.add(id)
        plan.totalDocsExamined++
        const row = t.docs.get(id)!
        if (match(row)) {
          metadata?.remember(row, id, forced.pattern, tuple)
          rows.push(row)
        }
      }
    plan.nReturned = rows.length
    if (find?.sort) plan.inMemorySort = true
    return { rows, metadata, plan, ordered: false, skipped: false }
  }
  const naturalSort = own(find?.sort, '$natural')
  const query = find && natural === undefined ? equalityList(filter) : filter
  const scan = bounded
    ? boundedScan(forced, filter, find!, vars)
    : t && natural === undefined
      ? cache
        ? cache.choose(query, forced, match)
        : chooseIndex(t, query, forced, vars, find)
      : undefined
  let merge =
    t && natural === undefined && !forced && find?.sort
      ? orderedUnion(t, query, vars, find)
      : undefined
  if (!merge && scan?.merge) {
    const exact = exactKeys(scan, query, vars)
    if (exact) scan.accepts = exact
    merge = {
      scans: splitScan(scan),
      union: false,
      subplan: false,
      residual: exact ? undefined : (scan.residual ?? match),
    }
  }
  const canUnion = t && natural === undefined && (!forced || forced.wildcard) && !merge
  const groups = canUnion && find ? orderedAlternatives(query) : undefined
  const union =
    t && canUnion
      ? ((!find?.sort && !groups ? expressionUnion(t, query, vars, scan) : undefined) ??
        unionScans(t, query, vars, scan, !!find?.sort, forced, find, groups))
      : undefined
  check(!forced?.wildcard || scan || union, 'No query solutions for the hinted wildcard index', 291)
  if (!union && !merge && scan?.residual) match = scan.residual
  let ordered = !!merge || (!union && !!scan?.direction) || naturalSort !== undefined
  const inMemorySort = !!find?.sort && !ordered
  const plan: Plan = {
    ...cache?.report,
    stage: merge ? 'SORT_MERGE' : union ? 'OR' : scan ? 'IXSCAN' : 'COLLSCAN',
    totalDocsExamined: 0,
    nReturned: 0,
    totalKeysExamined: 0,
    direction: (scan?.direction ?? natural) === -1 ? 'backward' : 'forward',
    inMemorySort,
  }
  let rows: Doc[] = []
  // Aggregations, sorted writes and explain consume the same bounded page
  // as a find cursor. Feed matches directly into the heap during the scan.
  const pageSize = find?.limit ? (find.skip ?? 0) + Math.abs(find.limit) : Infinity
  const pageSort =
    !incremental &&
    !metadata &&
    inMemorySort &&
    (Number.isSafeInteger(pageSize) || pageSize === Infinity) &&
    find?.sort &&
    Object.values(find.sort).every((v) => v === 1 || v === -1)
      ? find.sort
      : undefined
  const stream = (incremental || !!pageSort) && !t?.series
  let reader: FindStream | undefined
  let target = inMemorySort ? Infinity : pageSize
  function add(row: Doc, id?: number, index?: Index, tuple?: any[]) {
    plan.totalDocsExamined++
    if (match(row)) {
      if (id !== undefined) metadata?.remember(row, id, index?.pattern, tuple)
      rows.push(row)
    }
    return rows.length >= target
  }
  if (t && (merge || union)) {
    if (union) {
      // A failed branch predicate must leave the record eligible for the next
      // branch. Shared predicates run once, after deduplication.
      if (groups) {
        for (const [i, branch] of union.entries()) {
          const clause = groups.branches[i]
          const exact = exactKeys(branch, clause, vars)
          if (exact) branch.accepts = exact
          else branch.branchFilter = branch.residual ?? compile(clause, vars)
        }
        orderBranches(t, union, groups.branches)
      }
      merge = {
        scans: union,
        union: true,
        subplan: !forced && Object.keys(query).length === 1 && Object.hasOwn(query, '$or'),
        residual: groups ? (groups.common ? compile(groups.common, vars) : undefined) : match,
      }
    }
    reader = openMulti(t, merge!, plan, find ?? {}, vars, metadata)
    if (!stream) {
      if (plan.skipBeforeFetch) target -= find!.skip!
      for (let row; rows.length < target && (row = reader.next()) !== undefined;) rows.push(row)
      reader = undefined
    }
  } else if (original?.options.clusteredIndex && (!scan || scan.index.spec.clustered)) {
    const primary = original.indexes.get(primaryName(original))!
    const cluster = bounded || !scan ? chooseIndex(original, query, primary, vars, find) : scan
    if (find?.sort?._id === -1 && !plan.inMemorySort) plan.direction = 'backward'
    check(
      !bounded || plan.direction !== 'backward',
      'Clustered min and max require a forward scan',
      6137402,
    )
    const point =
      natural === undefined &&
      !bounded &&
      !options.hint &&
      !find?.skip &&
      !find?.showRecordId &&
      !find?.returnKey &&
      idEquality(filter) &&
      !Object.hasOwn(filter._id ?? {}, '$eq') &&
      cluster?.bounds.prefixes[0]?.length === 1
        ? filter
        : undefined
    plan.stage = 'COLLSCAN'
    reader = new ClusteredScan(
      original,
      plan,
      match,
      metadata,
      primary,
      cluster?.bounds,
      find,
      point,
      scan?.bounds.manual,
    )
    if (!stream) {
      for (let row; rows.length < target && (row = reader.next()) !== undefined;) rows.push(row)
      reader = undefined
    }
  } else if (t && scan) {
    Object.assign(plan, describeScan(scan))
    if (bounded) plan.indexBounds = {}
    else if ((mode === 'explain' || metadata || query !== filter) && !plan.indexBounds)
      plan.indexBounds = describeBounds(
        scan.index.pattern,
        scan.bounds,
        (scan.exceeded ?? scan.direction) === -1,
        scan.index.pattern.paths.map((_, i) => i),
      )
    if (scan.exceeded) plan.maxScansToExplodeReached = true
    let skip = 0
    const { index } = scan
    const page = find?.skip && find.skip > 0 && Number.isSafeInteger(find.skip) ? find.skip : 0
    const matches =
      (page || inMemorySort) &&
      !index.series &&
      index.collation === 'simple' &&
      collationKey(vars) === 'simple'
        ? exactKeys(scan, query, vars)
        : undefined
    let entries: Iterable<[number, any[]]> = scanKeys(scan, plan, Reflect.has(vars, groupMatch))
    if (matches) {
      if (!scan.cover) scan.accepts = matches
      if (inMemorySort && find?.sort && !(stream && find.batchSize === 0)) {
        // A blocking sort can still defer fetching until after pagination.
        const fields = Object.entries(find.sort)
        const columns = fields.map(([k]) => index.pattern.paths.indexOf(k))
        if (
          fields.length &&
          fields.every(([, d]) => d === 1 || d === -1) &&
          columns.every(
            (i) =>
              i >= 0 &&
              i !== index.pattern.hashed &&
              !index.multiKeyPaths[i].length &&
              !index.pattern.parts[i].some(arrayIndex),
          )
        ) {
          target = pageSize
          entries = sortPage(
            [entries],
            ([, a], [, b]) => {
              for (const [i, column] of columns.entries()) {
                const c = index.pattern.compareValues(a[column], b[column])
                if (c) return c * Number(fields[i][1])
              }
              return 0
            },
            target,
            sortBudget<[number, any[]]>(
              vars,
              ([, tuple]) => indexSortBytes(tuple, columns),
              plan,
              undefined,
              'default',
            ),
          )
          ordered = true
          plan.sortBeforeFetch = true
        }
      }
      if ((!inMemorySort || plan.sortBeforeFetch) && page) {
        skip = page
        target -= skip
        plan.skipBeforeFetch = true
      }
    }
    if (stream && !plan.sortBeforeFetch) {
      reader = new FindScan(t, plan, match, metadata, scan, skip)
    } else
      for (const [id, tuple] of entries) {
        if (skip > 0) {
          skip--
          continue
        }
        if (scan.cover) {
          const row = scan.cover.materialize(tuple)
          metadata?.remember(row, id, index.pattern, tuple, t)
          rows.push(row)
          if (rows.length >= target) break
        } else if (add(t.docs.get(id)!, id, index, tuple)) break
      }
  } else if (t?.series) {
    for (const row of t.series.rows(t.docs, natural === -1)) if (add(row)) break
  } else if (t && stream) {
    reader = new FindScan(t, plan, match, metadata)
  } else if (t) {
    for (const [id, row] of records(t, natural === -1)) if (add(row, id)) break
  }
  if (
    plan.stage !== 'EXPRESS_CLUSTERED_IXSCAN' &&
    !plan.projectionStage &&
    find?.projection &&
    Object.keys(find.projection).length
  ) {
    const simple = Object.entries(find.projection).every(
      ([key, value]) => !key.includes('.') && (typeof value === 'boolean' || numeric(value)),
    )
    plan.projectionStage = simple ? 'PROJECTION_SIMPLE' : 'PROJECTION_DEFAULT'
  }
  if (find?.returnKey) {
    plan.returnKey = true
    delete plan.projectionStage
  } else if (hasMeta || (find?.showRecordId && !Object.hasOwn(find.projection ?? {}, '$recordId')))
    plan.projectionStage = 'PROJECTION_DEFAULT'
  if (ordered && Object.values(find?.projection ?? {}).some((v) => own(v, '$meta') === 'sortKey'))
    plan.sortKeyGenerator = true
  if (
    metadata &&
    !find?.hint &&
    !find?.showRecordId &&
    idEquality(filter) &&
    plan.indexName === '_id_'
  ) {
    plan.stage = 'IDHACK'
    delete plan.indexName
    delete plan.direction
    delete plan.indexBounds
    delete plan.keyPattern
    plan.inMemorySort = false
  }
  let sortInput: number | undefined
  if (reader && pageSort) {
    const sorter = sortKeys(pageSort, (a, b) => cmp(a, b, vars), vars)
    const page = sortRows(scanRows(reader), sorter, pageSize, vars, plan)
    rows = page.rows
    sortInput = page.input
    ordered = true
    reader = undefined
  }
  if (!reader && plan.inMemorySort && find?.sort) {
    plan.blockingSort = {
      pattern: find.sort,
      input: plan.sortBeforeFetch ? (plan.keysReturned ?? rows.length) : (sortInput ?? rows.length),
      ...(find.limit && { limit: pageSize }),
    }
  }
  plan.nReturned = rows.length
  return { rows, plan, ordered, skipped: !!plan.skipBeforeFetch, metadata, scan: reader }
}
