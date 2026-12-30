import type { CollectionIdentity } from '../catalog/collection-uuid.js'
import { indexUsage } from '../metrics.js'
import type { CappedLimit } from '../catalog/capped.js'
import type { TimeSeriesModification } from '../timeseries/timeseries.js'
import { Long, calculateObjectSize } from '../bson/bson.js'
import { resolveIndex, type Table, type CreateOptions } from '../indexes/indexes.js'
import { ttlSeconds, type Expiration } from '../catalog/ttl.js'
import { check, clone, MongoError, numeric, object, type Doc, type IndexKey } from '../values.js'

export interface ModifyCollectionOptions
  extends
    CollectionIdentity,
    Omit<
      CreateOptions,
      'timeseries' | 'expireAfterSeconds' | 'capped' | 'size' | 'max' | 'clusteredIndex'
    > {
  cappedSize?: CappedLimit
  cappedMax?: CappedLimit
  timeseries?: TimeSeriesModification
  expireAfterSeconds?: Expiration | 'off'
  dryRun?: boolean
  index?: {
    name?: string
    keyPattern?: IndexKey
    hidden?: boolean
    expireAfterSeconds?: Expiration
    prepareUnique?: boolean
    unique?: boolean
  }
}
export interface ModifyCollectionResult {
  ok: number
  hidden_old?: boolean
  hidden_new?: boolean
  expireAfterSeconds_old?: number
  expireAfterSeconds_new?: number
  prepareUnique_old?: boolean
  prepareUnique_new?: boolean
  unique_new?: true
}

export interface IndexViolation {
  ids: unknown[]
}
export class IndexConversionError extends MongoError {
  override name = 'IndexConversionError'
  readonly codeName = 'CannotConvertIndexToUnique'
  constructor(
    readonly violations: IndexViolation[],
    readonly truncated: boolean,
  ) {
    super(
      359,
      truncated
        ? 'Cannot convert the index to unique. Too many conflicting documents. Resolve the reported conflicts and retry.'
        : 'Cannot convert the index to unique. Resolve conflicting documents and retry.',
      { codeName: 'CannotConvertIndexToUnique', violations },
    )
  }
}

// A bucket already contains one record per distinct indexed tuple. Walking the
// tree preserves BSON ordering, collation and multikey grouping for the report.
function checkConflicts(t: Table, index: ReturnType<typeof resolveIndex>) {
  const violations: IndexViolation[] = []
  let bytes = 0
  for (const [, records] of index.buckets) {
    if (records.size < 2) continue
    const ids: unknown[] = []
    for (const [id] of records) {
      const _id = t.docs.get(id)!._id
      // Count the BSON element alone, excluding the document length and terminator.
      bytes += calculateObjectSize({ _id }) - 5
      if (bytes > 8 * 1024 * 1024) {
        if (!violations.length && !ids.length) ids.push(clone(_id))
        if (ids.length) violations.push({ ids })
        throw new IndexConversionError(violations, true)
      }
      ids.push(clone(_id))
    }
    violations.push({ ids })
  }
  if (violations.length) throw new IndexConversionError(violations, false)
}

function flag(value: unknown, name: string) {
  if (value == null) return
  check(typeof value === 'boolean' || numeric(value), 'Invalid ' + name + ' value', 14)
  return Number(value) !== 0
}

const otherOptions = [
  'validator',
  'validationLevel',
  'validationAction',
  'changeStreamPreAndPostImages',
  'viewOn',
  'pipeline',
]
export function modifyIndex(t: Table, options: ModifyCollectionOptions) {
  const result: ModifyCollectionResult = { ok: 1 }
  const previousIndex: Doc = {}
  const dryRun = flag(options.dryRun, 'dryRun') ?? false
  const spec = options.index
  if (spec === undefined) {
    check(!dryRun, 'Dry run requires a unique index conversion', 72)
    return { result, previousIndex, dryRun, indexChange: undefined }
  }
  check(object(spec), 'Expected index options', 14)
  check(
    Object.keys(spec).every((k) =>
      ['name', 'keyPattern', 'expireAfterSeconds', 'hidden', 'unique', 'prepareUnique'].includes(k),
    ),
    'Unknown index modification',
    40415,
  )
  check(spec.name == null || typeof spec.name === 'string', 'Expected an index name', 14)
  check(spec.keyPattern == null || object(spec.keyPattern), 'Expected an index key pattern', 14)
  check((spec.name != null) !== (spec.keyPattern != null), 'Expected one index selector', 72)
  const hidden = flag(spec.hidden, 'hidden')
  const prepare = flag(spec.prepareUnique, 'prepareUnique')
  const unique = flag(spec.unique, 'unique')
  const ttl = spec.expireAfterSeconds
  if (t.series)
    check(
      prepare === undefined && unique === undefined && ttl == null,
      'Unsupported time-series index change',
      72,
    )
  check(
    hidden !== undefined || ttl != null || prepare !== undefined || unique !== undefined,
    'Expected an index modification',
    72,
  )
  const combined =
    hidden !== undefined || ttl != null || otherOptions.some((k) => Object.hasOwn(options, k))
  check(
    !dryRun || (unique && !combined && prepare === undefined),
    'Dry run requires only unique: true',
    72,
  )
  check(unique !== false, 'Cannot make an index non-unique')
  const index = resolveIndex(t, spec.name ?? spec.keyPattern!)
  if (index.spec.clustered) {
    check(hidden === undefined, 'Cannot hide a clustered index', 6011800)
    check(false, 'No secondary index matches this selector', 27)
  }
  const updated = { ...index.spec }
  const description: Doc = { name: updated.name }
  if (unique && !updated.unique)
    check(updated.prepareUnique, 'Set prepareUnique before converting to unique', 72)
  if (prepare !== undefined && !updated.unique && prepare !== !!updated.prepareUnique) {
    check(!combined && unique === undefined, 'prepareUnique must be changed separately', 72)
    result.prepareUnique_old = previousIndex.prepareUnique = !!updated.prepareUnique
    result.prepareUnique_new = description.prepareUnique = prepare
    if (prepare) updated.prepareUnique = true
    else delete updated.prepareUnique
  }
  if (ttl != null) {
    check(
      !index.wildcard && updated.name !== '_id_' && index.pattern.paths.length === 1,
      'TTL requires one non-_id field',
      72,
    )
    const seconds = ttlSeconds(ttl, true)
    if (updated.expireAfterSeconds !== undefined) {
      result.expireAfterSeconds_old = updated.expireAfterSeconds
      previousIndex.expireAfterSeconds = Long.fromNumber(updated.expireAfterSeconds)
    }
    result.expireAfterSeconds_new = updated.expireAfterSeconds = seconds
    description.expireAfterSeconds = Long.fromNumber(seconds)
  }
  if (hidden !== undefined) {
    check(updated.name !== '_id_', 'Cannot hide _id index')
    if (!!updated.hidden !== hidden) {
      result.hidden_old = previousIndex.hidden = !!updated.hidden
      result.hidden_new = description.hidden = hidden
      if (hidden) updated.hidden = true
      else delete updated.hidden
    }
  }
  if (unique && !updated.unique) {
    checkConflicts(t, index)
    check(!index.wildcard, 'Wildcard indexes cannot be unique', 67)
    check(index.pattern.hashed === undefined, 'Hashed indexes cannot guarantee uniqueness', 16764)
    if (!dryRun) {
      delete updated.prepareUnique
      updated.unique = result.unique_new = description.unique = true
    }
  }
  if (!dryRun) {
    index.spec = updated
    if (Object.keys(description).length > 1) index.usage = indexUsage()
  }
  return {
    result,
    previousIndex,
    dryRun,
    indexChange: Object.keys(description).length > 1 ? description : undefined,
  }
}
