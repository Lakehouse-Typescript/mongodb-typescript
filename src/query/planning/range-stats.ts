import { naturalRows } from '../../catalog/clustered.js'
import { calculateObjectSize, Decimal128, MinKey, MaxKey } from '../../bson/bson.js'
import type { CappedLimit } from '../../catalog/capped.js'
import { decimalInteger, commandTimeout } from '../../expressions/convert-numeric.js'
import type { Access } from '../../database.js'
import { truth } from '../../expressions/expressions.js'
import {
  addIndex,
  table,
  store,
  type State,
  type Table,
  type Index,
} from '../../indexes/indexes.js'
import { tupleOrder } from '../../indexes/keys.js'
import { maxDocumentSize } from '../../limits.js'
import { now } from '../../metrics.js'
import { wireOperation, type ReadRequest, type Running } from '../../operations.js'
import { bucketSpec, dataBytes } from '../../aggregation/window/statistics.js'
import {
  check,
  clone,
  compare,
  equal,
  numeric,
  object,
  type Doc,
  type IndexKey,
} from '../../values.js'
import { bucketSource } from '../../catalog/views.js'

export const rangeCollection = Symbol('range statistics target')
interface KeyRange {
  maxTimeMS?: CappedLimit
  min?: Doc
  max?: Doc
}
export interface DataSizeOptions extends KeyRange {
  keyPattern?: IndexKey
  estimate?: boolean
  maxSize?: CappedLimit
  maxObjects?: CappedLimit
}
export interface DataSizeResult {
  size: number
  numObjects: number
  millis: number
  estimate?: boolean
  maxReached?: true
}
export interface SplitVectorOptions extends KeyRange {
  keyPattern: IndexKey
  force?: boolean
  maxChunkSize?: CappedLimit
  maxChunkSizeBytes?: CappedLimit
  maxChunkObjects?: CappedLimit
  maxSplitPoints?: CappedLimit
}
export interface SplitVectorResult {
  splitKeys: Doc[]
}

function requestFor(access: Access, name: string, command: string, options: KeyRange): ReadRequest {
  check(!access.snapshotSession, 'Range statistics require a non-snapshot session', 72)
  const op: Running | undefined = Reflect.get(options, wireOperation)
  const timeout = options.maxTimeMS === undefined ? 0 : commandTimeout(options.maxTimeMS)
  return {
    command: { [command]: access.databaseName() + '.' + name },
    options,
    deadline: timeout ? (op?.started ?? now()) + timeout : undefined,
  }
}
function checkTime(deadline?: number) {
  if (deadline !== undefined) check(now() < deadline, 'operation exceeded time limit', 50)
}
function limit(value: unknown) {
  if (value == null) return 0
  check(numeric(value), 'Expected a numeric limit', 14)
  if (value instanceof Decimal128 && Number.isFinite(Number(value)))
    return Number(decimalInteger(value, 'nearest', 2))
  return Math.trunc(Number(value)) || 0
}
function matchesKey(candidate: Doc, key: Doc) {
  const fields = Object.keys(candidate)
  return Object.keys(key).every((k, i) => fields[i] === k && equal(candidate[k], key[k]))
}
function eligible(index: Index) {
  const { spec } = index
  return (
    !spec.hidden &&
    !spec.sparse &&
    !spec.partialFilterExpression &&
    index.collation === 'simple' &&
    !index.text &&
    !index.geo &&
    !index.wildcard
  )
}
function multi(index: Index) {
  return index.multiKeyPaths.some((paths) => paths.length)
}
function select(t: Table, key: Doc, split: boolean) {
  let fallback: Index | undefined
  for (const index of t.indexes.values()) {
    if (!eligible(index) || !matchesKey(index.spec.key, key)) continue
    if (!multi(index)) return index
    if (split) fallback ??= index
  }
  check(
    fallback,
    split
      ? 'Could not find an index over the splitting key'
      : "Couldn't find valid index containing key pattern",
    split ? 27 : 96,
  )
  return fallback
}
// The time-series catalog indexes measurements. Physical bucket reads need
// keys from packed bucket documents, including their clustered _id.
function physical(source: Table, key: Doc, deadline?: number) {
  const result = table()
  for (const bucket of source.series!.pack(source.options.timeseries!, source.docs)) {
    checkTime(deadline)
    store(result, bucket, { insertMode: 'restore' })
  }
  for (const index of source.indexes.values()) {
    if (!eligible(index)) continue
    const { key: pattern, name } = bucketSpec(index)
    if (matchesKey(pattern, key)) addIndex(result, pattern, { name })
  }
  return result
}
function sourceTable(state: State, name: string) {
  const direct = state.get(name)
  check(!direct?.options.viewOn && !direct?.series, 'Namespace is a view', 166)
  return direct ?? bucketSource(state, name)
}
function locate(index: Index, min: Doc, max: Doc) {
  const { paths, directions } = index.pattern
  const order = tupleOrder(index.pattern)
  function extend(bound: Doc, upper: boolean) {
    const fields = Object.keys(bound)
    check(fields.length <= paths.length, 'Index key pattern is shorter than the bound', 349)
    check(
      fields.every((key, i) => paths[i] === key),
      'Bound fields do not match index key pattern',
      16634,
    )
    return paths.map((key, i) =>
      i < fields.length
        ? bound[key]
        : (directions[i] === 1) === upper
          ? new MaxKey()
          : new MinKey(),
    )
  }
  const low = extend(min, false),
    high = extend(max, !Object.keys(max).length)
  return (tuple: any[]) => (order(tuple, low) < 0 ? -1 : order(tuple, high) >= 0 ? 1 : 0)
}
function* rangeRows(t: Table, index: Index, position: (tuple: any[]) => number) {
  for (const [, ids] of index.buckets.range(position)) for (const [id] of ids) yield t.docs.get(id)!
}
export async function measureRange(
  access: Access,
  name: string,
  options: DataSizeOptions,
): Promise<DataSizeResult> {
  check(!access.inTransaction(), 'Cannot measure a range in a transaction', 263)
  check(object(options), 'Expected dataSize options', 14)
  for (const field of ['keyPattern', 'min', 'max'] as const)
    check(options[field] == null || object(options[field]), 'Expected a document for ' + field, 14)
  check(
    options.estimate == null || typeof options.estimate === 'boolean' || numeric(options.estimate),
    'Expected a boolean estimate',
    14,
  )
  const maxSize = limit(options.maxSize),
    maxObjects = limit(options.maxObjects)
  check((options.min == null) === (options.max == null), 'Supply both min and max')
  const request = requestFor(access, name, 'dataSize', options)
  const estimate = truth(options.estimate)
  const min = options.min ?? {},
    max = options.max ?? {}
  return access.read((state) => {
    const start = now()
    checkTime(request.deadline)
    const source = sourceTable(state, name)
    const count = source?.series?.buckets.size ?? source?.docs.size ?? 0
    const result: DataSizeResult = { size: 0, numObjects: 0, millis: 0 }
    function finish() {
      checkTime(request.deadline)
      result.millis = Math.max(0, Math.floor(now() - start))
      source?.metrics.commands.record(start)
      return result
    }
    if (!source || !count) return finish()
    result.estimate = estimate
    const bounded = !!Object.keys(min).length
    check(bounded === !!Object.keys(max).length, 'Only one of min or max specified')
    if (!bounded && estimate) {
      result.size = dataBytes(source)
      result.numObjects = count
      return finish()
    }
    let rows: Iterable<Doc>
    if (bounded) {
      const key =
        options.keyPattern && Object.keys(options.keyPattern).length
          ? options.keyPattern
          : Object.fromEntries(Object.keys(min).map((k) => [k, 1]))
      const t = source.series ? physical(source, key, request.deadline) : source
      const index = select(t, key, false),
        position = locate(index, min, max)
      if (estimate) {
        const average = Math.trunc(t.dataSize / count)
        const matched = index.buckets.rangeSize(position, true)
        // The server includes the first row that exceeds either limit.
        const stop = Math.min(
          maxObjects ? maxObjects + 1 : Infinity,
          maxSize ? Math.floor(maxSize / average) + 1 : Infinity,
        )
        result.numObjects = Math.min(matched, Math.max(1, stop))
        result.size = average * result.numObjects
        if (
          ((maxObjects && result.numObjects > maxObjects) || (maxSize && result.size > maxSize)) &&
          matched
        )
          result.maxReached = true
        return finish()
      }
      rows = rangeRows(t, index, position)
    } else
      rows = source.series
        ? source.series.pack(source.options.timeseries!, source.docs)
        : naturalRows(source)
    for (const row of rows) {
      if (!(result.numObjects % 128)) checkTime(request.deadline)
      result.size += calculateObjectSize(row)
      result.numObjects++
      if ((maxObjects && result.numObjects > maxObjects) || (maxSize && result.size > maxSize)) {
        result.maxReached = true
        break
      }
    }
    return finish()
  }, request)
}

function splitLimits(options: SplitVectorOptions) {
  const { maxChunkSize, maxChunkSizeBytes, maxChunkObjects, maxSplitPoints } = options
  const objects = numeric(maxChunkObjects) ? limit(maxChunkObjects) : 250000
  check(objects > 0, 'maxChunkObjects must be greater than 0', 72)
  const mb = 1024 * 1024
  const size = numeric(maxChunkSize)
    ? limit(maxChunkSize) * mb
    : numeric(maxChunkSizeBytes)
      ? limit(maxChunkSizeBytes)
      : undefined
  check(
    size === undefined || (size >= mb && size <= 1024 * mb),
    'Chunk size must be between 1 and 1024 MiB',
    72,
  )
  return {
    objects,
    size,
    points: numeric(maxSplitPoints) ? limit(maxSplitPoints) : 0,
    force: truth(options.force),
  }
}
function rankedKeys(
  index: Index,
  position: (key: any[]) => number,
  columns: number,
  interval: number | undefined,
  deadline?: number,
) {
  const { buckets } = index
  if (multi(index)) {
    // Consume only the prefix needed for the requested split points. A forced
    // median needs one counting pass first, with the same record deduplication.
    const seen = new Set<number>()
    function* distinct() {
      let visited = 0
      for (const [, ids] of buckets.range(position))
        for (const [id, tuple] of ids) {
          if (!(visited++ % 128)) checkTime(deadline)
          if (seen.has(id)) continue
          seen.add(id)
          yield tuple
        }
    }
    if (interval === undefined) {
      const counter = distinct()
      while (!counter.next().done) {}
      interval = Math.floor(seen.size / 2)
      seen.clear()
    }
    const rows = distinct()
    let rank = -1,
      current: any[] | undefined
    return {
      interval,
      at(i: number) {
        while (rank < i) {
          const row = rows.next()
          if (row.done) return
          current = row.value
          rank++
        }
        return current
      },
      next: (i: number) => i + 1,
    }
  }
  const start = buckets.rangeSize((tuple) => (position(tuple) < 0 ? 0 : 1), true)
  const length = buckets.rangeSize(position, true)
  return {
    interval: interval ?? Math.floor(length / 2),
    at(i: number) {
      if (i >= length) return
      const [ids, offset] = buckets.weightedAt(start + i)!
      return ids.at(offset)!
    },
    // Skip a whole run of equal prefixes even with a high-cardinality suffix.
    next(_i: number, prev: any[]) {
      return (
        buckets.rangeSize((tuple) => {
          for (let j = 0; j < columns; j++) {
            const c = compare(tuple[j], prev[j]) * index.pattern.directions[j]
            if (c) return c > 0 ? 1 : 0
          }
          return 0
        }, true) - start
      )
    },
  }
}
export function splitInputError(options: SplitVectorOptions) {
  if (!object(options.keyPattern) || !Object.keys(options.keyPattern).length)
    return 'no key pattern found in splitVector'
  const hasMin = object(options.min) && !!Object.keys(options.min).length
  const hasMax = object(options.max) && !!Object.keys(options.max).length
  if (hasMin !== hasMax) return 'either provide both min and max or leave both empty'
}
export async function planSplits(
  access: Access,
  name: string,
  options: SplitVectorOptions,
): Promise<SplitVectorResult> {
  check(!access.inTransaction(), 'Cannot plan splits in a transaction', 263)
  check(object(options), 'Expected splitVector options', 14)
  const error = splitInputError(options)
  check(!error, error ?? 'Invalid splitVector options')
  const request = requestFor(access, name, 'splitVector', options)
  const limits = splitLimits(options)
  const key = options.keyPattern,
    fields = Object.keys(key)
  const min = object(options.min) ? options.min : {},
    max = object(options.max) ? options.max : {}
  return access.read((state) => {
    const start = now()
    checkTime(request.deadline)
    const source = sourceTable(state, name)
    check(source, 'ns not found', 26)
    const t = source.series ? physical(source, key, request.deadline) : source
    const index = select(t, key, true)
    const position = locate(index, min, max)
    const size = limits.force ? t.dataSize : limits.size
    check(size && size > 0, 'Cannot split an empty collection or omit the chunk size', 72)
    const splitKeys: Doc[] = []
    if (t.dataSize >= size && t.docs.size) {
      const average = Math.floor(t.dataSize / t.docs.size)
      const target = limits.force
        ? undefined
        : Math.min(limits.objects, Math.floor(size / (2 * average)))
      const keys = rankedKeys(index, position, fields.length, target, request.deadline)
      const first = keys.at(0)
      check(first, 'Cannot scan an empty range', 96)
      let previous = first,
        bytes = 0
      for (let i = keys.interval; !limits.points || splitKeys.length < limits.points;) {
        checkTime(request.deadline)
        const tuple = keys.at(i)
        if (!tuple) break
        if (fields.every((_, j) => equal(tuple[j], previous[j]))) {
          i = keys.next(i, previous)
          continue
        }
        const point = Object.fromEntries(fields.map((field, j) => [field, tuple[j]]))
        bytes += calculateObjectSize(point) + 2
        if (bytes > maxDocumentSize) break
        splitKeys.push(clone(point))
        previous = tuple
        i += keys.interval + 1
      }
    }
    checkTime(request.deadline)
    source.metrics.commands.record(start)
    return { splitKeys }
  }, request)
}
