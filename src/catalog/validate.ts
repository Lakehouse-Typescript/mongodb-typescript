import { primaryName, secondaryCount } from './clustered.js'
import {
  Binary,
  BSONRegExp,
  BSONSymbol,
  Code,
  DBPointer,
  UUID,
  type Timestamp,
  serialize,
  deserialize,
  calculateObjectSize,
} from '../bson/bson.js'
import { decodeColumn } from '../bson/bson-column.js'
import { truth } from '../expressions/expressions.js'
import {
  indexEntries,
  rebuildIndex,
  type Index,
  type State,
  type Table,
} from '../indexes/indexes.js'
import { now } from '../metrics.js'
import { unpack } from '../timeseries/timeseries.js'
import { MongoError, check, clone, equal, object, put, type Doc } from '../values.js'
import type { Access } from '../database.js'

export interface ValidateOptions {
  metadata?: boolean
  full?: boolean
  background?: boolean
  repair?: boolean
  checkBSONConformance?: boolean
  enforceFastCount?: boolean
}
interface IndexEntry {
  indexName: string
  recordId: number
  indexKey: Doc
  idKey?: Doc
}
export interface MetadataValidation {
  ns: string
  uuid: UUID
  valid: boolean
  repaired: boolean
  errors: string[]
  warnings: string[]
  missingIndexEntries: IndexEntry[]
  extraIndexEntries: IndexEntry[]
  corruptRecords: number[]
}
export interface ValidationReport extends MetadataValidation {
  nrecords: number
  nIndexes: number
  nInvalidDocuments: number
  nNonCompliantDocuments: number
  keysPerIndex: Record<string, number>
  indexDetails: Record<string, { valid: boolean; errors?: string[]; warnings?: string[] }>
  readTimestamp?: Timestamp
  numRemovedCorruptRecords?: number
  numRemovedExtraIndexEntries?: number
  numInsertedMissingIndexEntries?: number
  numDocumentsMovedToLostAndFound?: number
  numOutdatedMissingIndexEntry?: number
}
export interface ValidationSnapshot {
  state: State
  time: Timestamp
}
export const validateCommand = Symbol('validate command')
export const validationSnapshot = Symbol('validation snapshot')
export interface ValidationContext {
  database: string
  replicated: boolean
  checkpoint?: ValidationSnapshot
}

function options(input: ValidateOptions, context: ValidationContext) {
  check(object(input), 'Expected validate options', 14)
  const full = truth(input.full),
    metadata = truth(input.metadata),
    repair = truth(input.repair),
    background = truth(input.background),
    enforceFastCount = truth(input.enforceFastCount),
    conformance = truth(input.checkBSONConformance)
  function conflict(left: string, right: string): never {
    throw new MongoError(
      72,
      'Running the validate command with both { ' +
        left +
        ': true } and { ' +
        right +
        ': true } is not supported.',
    )
  }
  if (background && full) conflict('background', 'full')
  if (background && enforceFastCount) conflict('background', 'enforceFastCount')
  check(
    !(Object.hasOwn(input, 'checkBSONConformance') && !conformance && (full || enforceFastCount)),
    "Cannot explicitly set 'checkBSONConformance: false' with full validation set.",
    72,
  )
  if (background && repair) conflict('background', 'repair')
  if (enforceFastCount && repair) conflict('enforceFastCount', 'repair')
  if (conformance && repair) conflict('checkBSONConformance', 'repair')
  check(
    !(repair && context.replicated),
    'Running the validate command with { repair: true } can only be performed in standalone mode.',
    72,
  )
  check(
    !(metadata && (background || full || enforceFastCount || conformance || repair)),
    'Running the validate command with { metadata: true } is not supported with any other options',
    72,
  )
  check(
    !background || context.replicated,
    'Running the validate command with { background: true } is not supported in standalone mode',
    115,
  )
  check(
    !background || context.database !== 'local',
    'Running the validate command with { background: true } is not supported on unreplicated collections',
    115,
  )
  return {
    full: full || enforceFastCount,
    conformance: conformance || full || enforceFastCount,
    metadata,
    background,
    repair,
    enforceFastCount,
    adjust: !context.replicated && !metadata && !enforceFastCount,
  }
}
type Mode = ReturnType<typeof options>

// Stored rows have already passed the BSON reader. Deprecated values and
// malformed subtypes remain readable but count as conformance warnings.
function conformant(value: any): boolean {
  if (value === null || typeof value !== 'object') return true
  if (value instanceof Binary) {
    const sub = value.sub_type
    if (sub === 4 || sub === 5) return value.length() === 16
    if (sub === 7) {
      try {
        decodeColumn(value)
        return true
      } catch {
        return false
      }
    }
    return [0, 1, 8, 9, 128].includes(sub)
  }
  if (value instanceof BSONSymbol || value instanceof DBPointer) return false
  if (value instanceof Code) return !value.scope
  if (value instanceof BSONRegExp) return /^[ilmsux]*$/.test(value.options)
  if (Array.isArray(value)) return value.every(conformant)
  if (object(value))
    for (const field of Object.keys(value)) if (!conformant(value[field])) return false
  return true
}

function inspectRecords(t: Table, report: ValidationReport, mode: Mode) {
  let bytes = 0,
    records = 0
  if (mode.full && !t.docs.verify()) report.errors.push('Invalid record tree')
  const warnings = new Set<string>()
  const schema = t.options.validator && t.options.validationLevel !== 'off'
  for (const [id, row] of t.docs) {
    records++
    try {
      if (mode.conformance) {
        const raw = serialize(row)
        deserialize(raw, { promoteLongs: false, bsonRegExp: true })
        bytes += raw.length
      } else bytes += calculateObjectSize(row)
    } catch {
      report.nInvalidDocuments++
      if (report.corruptRecords.length < 100) report.corruptRecords.push(id)
      continue
    }
    if (!conformant(row)) {
      report.nNonCompliantDocuments++
      warnings.add(
        'Detected one or more documents in this collection not conformant to BSON specifications. For more info, see logs with log id 6825900',
      )
    }
    if (schema && !t.valid(row)) {
      report.nNonCompliantDocuments++
      warnings.add(
        "Detected one or more documents not compliant with the collection's schema. Check logs for log id 5363500.",
      )
    }
  }
  if (!t.series) report.nrecords = records
  if (mode.enforceFastCount && records !== t.docs.size)
    report.errors.push('Stored record count does not match the collection')
  report.warnings.push(...warnings)
  if (report.nInvalidDocuments) report.errors.push('Invalid BSON records detected')
  if (!report.nInvalidDocuments && bytes !== t.dataSize) {
    if (mode.adjust) {
      t.dataSize = bytes
      report.repaired = true
      report.warnings.push('Updated collection data size')
    } else if (mode.enforceFastCount)
      report.errors.push('Stored data size does not match the collection')
  }
  if (!t.series) return
  const seen = new Set<number>()
  if (mode.full && !t.series.buckets.verify()) report.errors.push('Invalid time-series bucket tree')
  let physicalCount = 0
  for (const [key, bucket] of t.series.buckets) {
    physicalCount++
    for (const id of bucket.records) {
      const row = t.docs.get(id)
      let position
      try {
        position = row && t.series.position(row)
      } catch {
        report.errors.push('Missing time-series record position')
        return
      }
      if (!position || seen.has(id) || position.id !== id || position.bucket !== key) {
        report.errors.push('Invalid time-series bucket membership')
        return
      }
      seen.add(id)
    }
  }
  if (mode.enforceFastCount && physicalCount !== t.series.buckets.size)
    report.errors.push('Stored bucket count does not match the collection')
  report.nrecords = physicalCount
  if (seen.size !== records) report.errors.push('Missing time-series measurements')
  if (mode.full) {
    const spec = t.options.timeseries!
    try {
      for (const bucket of t.series.pack(spec, t.docs)) {
        const ids = t.series.buckets.get(bucket._id.toHexString())!.records
        let i = 0
        for (const row of unpack(bucket, spec)) {
          const expected = t.docs.get(ids[i++])!
          if (
            Object.keys(expected).length !== Object.keys(row).length ||
            Object.keys(expected).some((k) => !Object.hasOwn(row, k) || !equal(row[k], expected[k]))
          )
            throw new Error()
        }
        if (i !== ids.length) throw new Error()
      }
    } catch {
      report.errors.push('Invalid time-series bucket data')
    }
  }
}

// Limit samples across all indexes. Counts and repair work still cover every entry.
function diagnostics() {
  let remaining = 1024 * 1024
  return (entries: IndexEntry[], index: Index, id: number, tuple: any[], row?: Doc) => {
    if (remaining <= 0) return false
    const indexKey = Object.fromEntries(index.pattern.paths.map((path, i) => [path, tuple[i]]))
    const entry = {
      indexName: index.spec.name,
      recordId: id,
      indexKey,
      ...(row && { idKey: { _id: row._id } }),
    }
    remaining -= calculateObjectSize(entry) + 8
    if (remaining < 0) return false
    entries.push(clone(entry))
    return true
  }
}
export function validIndexSpec(name: string, index: Index) {
  const fields = object(index.spec.key) ? Object.entries(index.spec.key) : []
  if (index.wildcard) fields.splice(index.wildcard.column, 0, ['$_path', 1])
  const { paths, directions, hashed } = index.pattern
  return !(
    name !== index.spec.name ||
    !fields.length ||
    fields.length !== paths.length ||
    directions.length !== paths.length ||
    fields.some(
      ([field, kind], i) =>
        field !== paths[i] ||
        directions[i] !== (typeof kind === 'string' ? 1 : kind) ||
        (kind === 'hashed') !== (i === hashed),
    ) ||
    (name === '_id_' &&
      !index.series &&
      (!index.spec.unique || fields.length !== 1 || fields[0][0] !== '_id' || fields[0][1] !== 1))
  )
}
function metadataErrors(name: string, index: Index) {
  const errors: string[] = []
  if (!validIndexSpec(name, index)) errors.push('Invalid index specification for ' + name)
  if (
    !Array.isArray(index.multiKeyPaths) ||
    index.multiKeyPaths.length !== index.pattern.paths.length ||
    index.multiKeyPaths.some(
      (paths, i) =>
        !Array.isArray(paths) ||
        new Set(paths).size !== paths.length ||
        paths.some(
          (p) =>
            typeof p !== 'string' ||
            !p ||
            (!(index.wildcard && i === index.wildcard.column + 1) &&
              !(index.pattern.paths[i] + '.').startsWith(p + '.')),
        ),
    )
  )
    errors.push('Invalid multikey metadata for ' + name)
  return errors
}

function inspectIndex(
  t: Table,
  name: string,
  index: Index,
  report: ValidationReport,
  mode: Mode,
  samples: { missing: ReturnType<typeof diagnostics>; extra: ReturnType<typeof diagnostics> },
) {
  const errors = metadataErrors(name, index)
  if (errors.length) {
    put(report.indexDetails, name, { valid: false, errors })
    report.errors.push(...errors)
    return
  }
  const observed: Index = {
    ...index,
    multiKeyPaths: index.pattern.paths.map(() => []),
    opaquePaths: undefined,
  }
  const missing: IndexEntry[] = [],
    extra: IndexEntry[] = []
  let count = 0,
    expected = 0,
    missingCount = 0,
    duplicate = false
  let badTree = mode.full && !index.buckets.verify((ids) => ids.size)
  for (const [, ids] of index.buckets) {
    if (mode.full && !ids.verify()) badTree = true
    count += ids.size
    if (index.spec.unique && ids.size > 1) duplicate = true
  }
  const badWeight = count !== index.buckets.rangeSize(() => 0, true)
  // Index keys are held per measurement in memory. MongoDB reports the
  // physical entries, one set of metadata keys for each matching bucket.
  const buckets = t.series && new Map<string, number>()
  for (const [id, row] of t.docs) {
    const pairs = indexEntries(observed, row)
    observed.multiKeyPaths = pairs.paths
    if (pairs.opaquePaths) observed.opaquePaths = pairs.opaquePaths
    if (buckets && pairs.keys.length) {
      const key = t.series!.position(row).bucket
      buckets.set(key, Math.max(buckets.get(key) ?? 0, pairs.keys.length))
    }
    expected += pairs.keys.length
    for (const tuple of pairs.keys) {
      const stored = index.buckets.get(tuple)?.get(id)
      if (!stored || !equal(stored, tuple)) {
        missingCount++
        samples.missing(missing, index, id, tuple, row)
      }
    }
  }
  const extraCount = count - expected + missingCount
  if (extraCount) {
    outer: for (const [, ids] of index.buckets)
      for (const [id, tuple] of ids) {
        const row = t.docs.get(id)
        if (
          !row ||
          index.buckets.get(tuple) !== ids ||
          !indexEntries(index, row).keys.some((k) => equal(k, tuple))
        ) {
          if (!samples.extra(extra, index, id, tuple)) break outer
        }
      }
  }
  const actual = observed.multiKeyPaths
  const untracked = actual.some((paths, i) =>
    paths.some((p) => !index.multiKeyPaths[i].includes(p)),
  )
  const stale = index.multiKeyPaths.some((paths, i) => paths.some((p) => !actual[i].includes(p)))
  const wasMultikey = index.multiKeyPaths.some((p) => p.length)
  const isMultikey = actual.some((p) => p.length)
  const wildcard = index.wildcard && index.wildcard.column + 1
  // Wildcard path keys survive a multikey reset, even across later resets.
  const wildcardKeys =
    wildcard === undefined
      ? []
      : [
          ...new Set([
            ...(index.wildcardMetadata ?? []),
            ...index.multiKeyPaths[wildcard],
            ...actual[wildcard],
          ]),
        ]
  let rebuilt = false
  if (
    mode.repair &&
    !report.nInvalidDocuments &&
    (badTree || badWeight || duplicate || missingCount || extraCount || untracked)
  ) {
    try {
      const replacement = rebuildIndex(t, index)
      if (index.wildcard) replacement.wildcardMetadata = wildcardKeys
      t.indexes.set(name, replacement)
      report.repaired = rebuilt = true
      report.numInsertedMissingIndexEntries =
        (report.numInsertedMissingIndexEntries ?? 0) + missingCount
      report.numRemovedExtraIndexEntries = (report.numRemovedExtraIndexEntries ?? 0) + extraCount
      report.warnings.push('Rebuilt index: ' + name)
      count = expected
    } catch (e) {
      errors.push('Could not rebuild ' + name + ': ' + (e instanceof Error ? e.message : String(e)))
    }
  }
  if (!rebuilt) {
    if (badTree) errors.push(name + ' has an invalid index tree')
    if (badWeight) errors.push(name + ' has an incorrect record total')
    if (missingCount) errors.push(name + ' has ' + missingCount + ' missing index entries')
    if (extraCount) errors.push(name + ' has ' + extraCount + ' extra index entries')
    if (duplicate) errors.push(name + ' has duplicate unique keys')
    if (untracked) errors.push(name + ' has untracked multikey paths')
    report.missingIndexEntries.push(...missing)
    report.extraIndexEntries.push(...extra)
    if (
      mode.adjust &&
      stale &&
      !errors.length &&
      !report.nInvalidDocuments &&
      wasMultikey &&
      (!index.wildcard || !isMultikey)
    ) {
      const replacement = { ...index, multiKeyPaths: actual, opaquePaths: observed.opaquePaths }
      if (index.wildcard) replacement.wildcardMetadata = wildcardKeys
      t.indexes.set(name, replacement)
      report.repaired = true
      report.warnings.push((isMultikey ? 'Updated' : 'Unset') + ' index multikey metadata: ' + name)
    }
  }
  const total = buckets ? [...buckets.values()].reduce((n, v) => n + v, 0) : count
  put(report.keysPerIndex, name, total + wildcardKeys.length)
  put(report.indexDetails, name, errors.length ? { valid: false, errors } : { valid: true })
  report.errors.push(...errors)
}

function validateTable(
  t: Table,
  ns: string,
  mode: Mode,
  time?: Timestamp,
): MetadataValidation | ValidationReport {
  const base: MetadataValidation = {
    ns,
    uuid: new UUID(t.uuid.value()),
    valid: true,
    repaired: false,
    warnings: [],
    errors: [],
    extraIndexEntries: [],
    missingIndexEntries: [],
    corruptRecords: [],
  }
  if (!t.series && !t.indexes.has(primaryName(t))) base.errors.push('Missing _id index')
  if (mode.metadata) {
    for (const [name, index] of t.indexes) base.errors.push(...metadataErrors(name, index))
    base.valid = !base.errors.length
    return base
  }
  const report: ValidationReport = {
    ...base,
    nrecords: t.series?.buckets.size ?? t.docs.size,
    nIndexes: secondaryCount(t),
    nInvalidDocuments: 0,
    nNonCompliantDocuments: 0,
    keysPerIndex: {},
    indexDetails: {},
    ...(time && { readTimestamp: clone(time) }),
  }
  inspectRecords(t, report, mode)
  const samples = { missing: diagnostics(), extra: diagnostics() }
  for (const [name, index] of t.indexes) {
    try {
      inspectIndex(t, name, index, report, mode, samples)
      if (index.spec.clustered) {
        delete report.keysPerIndex[name]
        delete report.indexDetails[name]
      }
    } catch (e) {
      const error =
        'Error validating index ' + name + ': ' + (e instanceof Error ? e.message : String(e))
      put(report.indexDetails, name, { valid: false, errors: [error] })
      report.errors.push(error)
    }
  }
  report.valid = !report.errors.length
  if (report.repaired) {
    report.numRemovedCorruptRecords = 0
    report.numRemovedExtraIndexEntries ??= 0
    report.numInsertedMissingIndexEntries ??= 0
    report.numDocumentsMovedToLostAndFound = 0
    report.numOutdatedMissingIndexEntry = 0
  }
  return report
}

export async function validateCollection(
  access: Access,
  name: string,
  input: ValidateOptions,
  context: ValidationContext = { database: access.databaseName(), replicated: false },
) {
  check(!access.inTransaction(), 'Cannot validate a collection in a transaction', 263)
  const mode = options(input, context)
  const prefix = 'system.buckets.'
  function inspect(state: State, time?: Timestamp) {
    const start = now()
    const alias = name.startsWith(prefix) && state.get(name.slice(prefix.length))?.series
    const key = alias ? name.slice(prefix.length) : name
    const original = state.get(key)
    check(
      original,
      "Collection '" + context.database + '.' + name + "' does not exist to validate.",
      26,
    )
    check(!original.options.viewOn, 'Cannot validate a view', 166)
    const ns = context.database + '.' + (original.series ? prefix : '') + key
    const target = mode.adjust ? { ...original, indexes: new Map(original.indexes) } : original
    let report = validateTable(target, ns, mode, time)
    // Report the original damage if any part of the proposed repair failed.
    if (report.repaired && !report.valid) {
      const failed = report.errors.filter((e) => e.startsWith('Could not rebuild '))
      report = validateTable(original, ns, { ...mode, adjust: false, repair: false }, time)
      report.errors.push(...failed)
      report.valid = false
      report.warnings.push('Validation errors prevented publication of repairs')
    }
    if (report.repaired) state.set(key, target)
    original.metrics.commands.record(start)
    return report
  }
  if (mode.background) {
    const snapshot = context.checkpoint
    check(
      snapshot,
      "Collection '" + context.database + '.' + name + "' does not exist to validate.",
      26,
    )
    return inspect(snapshot.state, snapshot.time)
  }
  if (mode.adjust)
    return access.maintain((state) => {
      const value = inspect(state)
      return { value, changed: value.repaired }
    })
  return access.read((state) =>
    inspect(state, context.replicated ? access.operationTime() : undefined),
  )
}
