import { ObjectId } from '../bson/bson.js'
import type { Index, Table } from '../indexes/indexes.js'
import {
  analysisTable,
  liveSamples,
  type QueryAnalysis,
  type Sample,
} from '../query/query-sampling.js'
import {
  extract,
  fieldValue,
  initialChunks,
  intersects,
  validateKey,
  type Routing,
} from './shard-key.js'
import { sampleKeys, samplesPerChunk } from './shard-keys.js'
import {
  check,
  clone,
  compare,
  equal,
  key as encode,
  numeric,
  object,
  own,
  type Doc,
} from '../values.js'

export type ShardKeyPattern = Record<string, 1 | 'hashed'>
export interface AnalyzeShardKeyOptions {
  keyCharacteristics?: boolean
  readWriteDistribution?: boolean
  sampleSize?: number
  sampleRate?: number
}
interface Monotonicity {
  type: 'monotonic' | 'not monotonic' | 'unknown'
  recordIdCorrelationCoefficient?: number
}
export interface KeyCharacteristics {
  numDocsTotal: number
  numDocsSampled: number
  numDistinctValues: number
  numOrphanDocs?: number
  avgDocSizeBytes: number
  isUnique: boolean
  mostCommonValues: { value: Doc; frequency: number }[]
  monotonicity: Monotonicity
  note?: string
}
export interface AnalyzeShardKeyResult {
  keyCharacteristics?: KeyCharacteristics
  readDistribution?: {
    sampleSize: { total: number; find: number; count: number; distinct: number; aggregate: number }
    percentageOfSingleShardReads?: number
    percentageOfMultiShardReads?: number
    percentageOfScatterGatherReads?: number
    numReadsByRange?: number[]
  }
  writeDistribution?: {
    sampleSize: { total: number; update: number; delete: number; findAndModify: number }
    percentageOfSingleShardWrites?: number
    percentageOfMultiShardWrites?: number
    percentageOfScatterGatherWrites?: number
    percentageOfShardKeyUpdates?: number
    percentageOfSingleWritesWithoutShardKey?: number
    percentageOfMultiWritesWithoutShardKey?: number
    numWritesByRange?: number[]
  }
}
function supportingIndex(table: Table, fields: string[]) {
  let match: Index | undefined
  for (const index of table.indexes.values()) {
    const { spec } = index
    if (
      index.collation !== 'simple' ||
      spec.sparse ||
      spec.partialFilterExpression ||
      index.text ||
      index.geo ||
      index.wildcard
    )
      continue
    const names = Object.keys(spec.key)
    if (!fields.every((path, i) => names[i] === path)) continue
    if (
      !match ||
      (names.length === fields.length && spec.unique) ||
      (!(match.spec.unique && Object.keys(match.spec.key).length === fields.length) &&
        (match.spec.hidden ||
          Object.values(match.spec.key).includes('hashed') ||
          names.length < Object.keys(match.spec.key).length))
    )
      match = index
  }
  check(match, 'Shard key analysis requires a supporting index', 20)
  check(!match.spec.hidden, 'The supporting index is hidden')
  validateKey(match.spec.key, false)
  return match
}
const roundUp = (n: number) => Math.ceil(n * 1e10) / 1e10
function correlation(keys: { id: number; value: Doc }[], key: Doc, index: Index): Monotonicity {
  if (Object.values(key)[0] === 'hashed')
    return { type: 'not monotonic', recordIdCorrelationCoefficient: 0 }
  if (Object.values(key).includes('hashed') || Object.values(index.spec.key).includes('hashed'))
    return { type: 'unknown' }
  const n = keys.length
  check(n, 'Cannot analyze monotonicity with zero sampled records', 7826505)
  keys.sort((a, b) => compare(a.value, b.value) || a.id - b.id)
  let coefficient = 0
  if (n > 1 && !equal(keys[0].value, keys[n - 1].value)) {
    // Traverse in index order and correlate the record ids with their
    // ordinal positions. Record ids can have gaps after deletions.
    const xMean = (n - 1) / 2,
      yMean = keys.reduce((s, k) => s + k.id, 0) / n
    let xy = 0,
      yy = 0
    for (let i = 0; i < n; i++) {
      const dy = keys[i].id - yMean
      xy += (i - xMean) * dy
      yy += dy * dy
    }
    coefficient = roundUp(xy / Math.sqrt(((n * (n * n - 1)) / 12) * yy))
  }
  return {
    type: Math.abs(coefficient) >= 0.7 ? 'monotonic' : 'not monotonic',
    recordIdCorrelationCoefficient: coefficient,
  }
}
function characteristics(
  table: Table,
  key: Doc,
  options: AnalyzeShardKeyOptions,
  sharded: boolean,
): KeyCharacteristics {
  const fields = Object.keys(key),
    index = supportingIndex(table, fields)
  const numDocsTotal = table.docs.size,
    limit = Math.trunc(Number(options.sampleSize ?? 10000000))
  const rate = Number(options.sampleRate ?? Math.min(1, limit / numDocsTotal))
  const raw = Object.fromEntries(fields.map((k) => [k, 1]))
  const hashedIndex = Object.values(index.spec.key).includes('hashed')
  const isUnique =
    fields.length === Object.keys(index.spec.key).length &&
    (index.spec.name === '_id_' || !!index.spec.unique)
  const groups = new Map<string, { value: Doc; frequency: number }>()
  const keys: { id: number; value: Doc }[] = []
  for (const [id, row] of table.docs) {
    if (rate < 1 && Math.random() >= rate) continue
    if (options.sampleRate === undefined && keys.length >= limit) break
    for (const path of fields)
      check(!Array.isArray(fieldValue(row, path)), 'Shard key contains an array')
    const value = extract(raw, row)
    const k = encode(value),
      group = groups.get(k)
    if (group) group.frequency++
    else {
      if (hashedIndex)
        for (const field of fields) if (fieldValue(row, field) === undefined) delete value[field]
      groups.set(k, { value, frequency: 1 })
    }
    keys.push({ id, value: hashedIndex ? value : extract(index.spec.key, row) })
  }
  const monotonicity = correlation(keys, key, index)
  check(keys.length, 'Cannot analyze a sample containing zero records', 7826505)
  const mostCommonValues = [...groups.values()]
    .sort((a, b) => b.frequency - a.frequency)
    .slice(0, 5)
  return {
    numDocsTotal,
    avgDocSizeBytes: Math.floor(table.dataSize / numDocsTotal),
    numDocsSampled: keys.length,
    isUnique,
    numDistinctValues: groups.size,
    mostCommonValues: clone(mostCommonValues),
    monotonicity,
    ...(sharded && {
      numOrphanDocs: 0,
      note: 'Due to performance reasons, the analyzeShardKey command does not filter out orphan documents when calculating metrics about the characteristics of the shard key. Therefore, if "numOrphanDocs" is large relative to "numDocsTotal", you may want to rerun the command at some other time to get more accurate "numDistinctValues" and "mostCommonValues" metrics.',
    }),
  }
}

function virtualRanges(table: Table, key: Doc): Routing {
  const count = 100,
    values = sampleKeys(table, key, count)
  const [all] = initialChunks(key, '0', ['0'], false)
  const points = [all.min]
  for (let i = 0; i < values.length && points.length < count; i += samplesPerChunk) {
    const point = values[Math.min(i + samplesPerChunk, values.length) - 1]
    if (!equal(points.at(-1), point) && !equal(all.max, point)) points.push(point)
  }
  check(points.length === count, 'Insufficient shard key cardinality for 100 ranges', 4952606)
  const chunks = points.map((min, i) => ({
    _id: new ObjectId(),
    min,
    max: points[i + 1] ?? all.max,
    shard: String(i),
  }))
  return { _id: '', key, uuid: table.uuid, unique: false, chunks }
}
function exact(filter: Doc, path: string): boolean {
  if (Array.isArray(filter.$and) && filter.$and.some((f: Doc) => object(f) && exact(f, path)))
    return true
  const v = own(filter, path)
  return (
    v !== undefined &&
    (!object(v) || Object.hasOwn(v, '$eq') || !Object.keys(v).some((k) => k.startsWith('$')))
  )
}
function distribution(r: Routing, samples: Sample[]): AnalyzeShardKeyResult {
  const reads = { total: 0, find: 0, aggregate: 0, count: 0, distinct: 0 },
    writes = { total: 0, update: 0, delete: 0, findAndModify: 0 }
  const readCounts = r.chunks.map(() => 0),
    writeCounts = r.chunks.map(() => 0)
  let readSingle = 0,
    readScatter = 0,
    writeSingle = 0,
    writeScatter = 0,
    modified = 0,
    singleMissing = 0,
    multiMissing = 0
  const fields = Object.keys(r.key)
  for (const {
    query: { cmdName, cmd },
    updatedPaths,
  } of samples) {
    const statement = cmd.updates?.[0] ?? cmd.deletes?.[0]
    const filter = statement?.q ?? cmd.query ?? cmd.filter ?? {}
    const write = cmdName === 'update' || cmdName === 'delete' || cmdName === 'findAndModify'
    const counts = write ? writeCounts : readCounts
    let targets = 0
    for (const [i, chunk] of r.chunks.entries())
      if (intersects(r, chunk, filter)) {
        counts[i]++
        targets++
      }
    // MongoDB classifies exact shard-key matches separately from range
    // queries, even when a range currently fits inside one chunk.
    const single = fields.every((k) => exact(filter, k))
    if (write) {
      writes[cmdName]++
      writes.total++
      if (single) writeSingle++
      else if (targets === r.chunks.length) writeScatter++
      if (!single) {
        if (statement?.multi || statement?.limit === 0) multiMissing++
        else singleMissing++
      }
      if (
        updatedPaths?.some((p) =>
          fields.some((k) => p === k || p.startsWith(k + '.') || k.startsWith(p + '.')),
        )
      )
        modified++
    } else {
      reads[cmdName]++
      reads.total++
      if (single) readSingle++
      else if (targets === r.chunks.length) readScatter++
    }
  }
  const readPct = (n: number) => roundUp((100 * n) / reads.total),
    writePct = (n: number) => roundUp((100 * n) / writes.total)
  return {
    readDistribution: {
      sampleSize: reads,
      ...(reads.total > 0 && {
        percentageOfSingleShardReads: readPct(readSingle),
        percentageOfMultiShardReads: readPct(reads.total - readSingle - readScatter),
        percentageOfScatterGatherReads: readPct(readScatter),
        numReadsByRange: readCounts,
      }),
    },
    writeDistribution: {
      sampleSize: writes,
      ...(writes.total > 0 && {
        percentageOfSingleShardWrites: writePct(writeSingle),
        percentageOfMultiShardWrites: writePct(writes.total - writeSingle - writeScatter),
        percentageOfScatterGatherWrites: writePct(writeScatter),
        numWritesByRange: writeCounts,
        percentageOfShardKeyUpdates: writePct(modified),
        percentageOfSingleWritesWithoutShardKey: writePct(singleMissing),
        percentageOfMultiWritesWithoutShardKey: writePct(multiMissing),
      }),
    },
  }
}
export function analyzeKey(
  table: Table | undefined,
  key: unknown,
  options: AnalyzeShardKeyOptions,
  analysis?: QueryAnalysis,
  sharded = false,
): AnalyzeShardKeyResult {
  check(key !== undefined, 'Missing shard key', 40414)
  check(object(key), 'Expected shard key document', 14)
  validateKey(key, false)
  const {
    keyCharacteristics = true,
    readWriteDistribution = true,
    sampleRate,
    sampleSize,
  } = options
  check(
    typeof keyCharacteristics === 'boolean' && typeof readWriteDistribution === 'boolean',
    'Expected boolean metric options',
    14,
  )
  check(keyCharacteristics || readWriteDistribution, 'Cannot skip all metrics', 72)
  for (const value of [sampleRate, sampleSize])
    if (value !== undefined) {
      check(numeric(value), 'Expected a numeric sample option', 14)
      check(
        Number(value) > 0 && Number.isFinite(Number(value)),
        'Expected a positive sample option',
      )
    }
  check(sampleRate === undefined || Number(sampleRate) <= 1, 'Sample rate cannot exceed one')
  check(sampleRate === undefined || sampleSize === undefined, 'Specify one sample option', 72)
  check(
    !keyCharacteristics || sampleSize === undefined || Number(sampleSize) >= 5,
    'Sample size must be at least five',
    72,
  )
  analysisTable(table)
  check(table.docs.size, 'Cannot analyze an empty collection', 20)
  const result: AnalyzeShardKeyResult = {}
  if (keyCharacteristics) result.keyCharacteristics = characteristics(table, key, options, sharded)
  if (readWriteDistribution)
    Object.assign(
      result,
      distribution(
        virtualRanges(table, key),
        liveSamples(analysis).filter((s) => equal(s.query.collectionUuid, table.uuid)),
      ),
    )
  return result
}

export type { Monotonicity as ShardKeyMonotonicity }
