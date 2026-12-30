import { encodeColumn, decodeColumn } from '../bson/bson-column.js'
import { checkInternalSize, maxInternalSize } from '../limits.js'
import { Binary, calculateObjectSize, Long, ObjectId, serialize, hex } from '../bson/bson.js'
import { dateMillis, fromMillis } from '../bson/bson-date.js'
import { TreeMap } from '../storage/tree.js'
import { check, compare, family, numeric, object, own, put, type Doc } from '../values.js'
import type { Expiration } from '../catalog/ttl.js'

export interface TimeSeriesOptions {
  timeField: string
  metaField?: string
  granularity?: 'seconds' | 'minutes' | 'hours'
  bucketMaxSpanSeconds?: number
  bucketRoundingSeconds?: number
}
export type TimeSeriesModification = Omit<TimeSeriesOptions, 'timeField' | 'metaField'>
const spans = { seconds: 3600, minutes: 86400, hours: 2592000 }
const rounding = { seconds: 60, minutes: 3600, hours: 86400 }
function seconds(value: any) {
  if (value == null) return
  check(numeric(value), 'Expected a number of seconds', 14)
  const n = Math.trunc(Number(value))
  check(n >= 1 && n <= 31536000, 'Time-series interval out of range')
  return n
}

export function timeSeries(
  value: unknown,
  previous?: TimeSeriesOptions,
  source: 'create' | 'output' | 'restore' = 'create',
): TimeSeriesOptions {
  check(object(value), 'Expected time-series options', 14)
  const allowed = ['granularity', 'bucketMaxSpanSeconds', 'bucketRoundingSeconds']
  if (!previous) allowed.push('timeField', 'metaField')
  for (const k of Object.keys(value))
    check(allowed.includes(k), 'Unknown time-series option ' + k, 40415)
  const timeField = previous?.timeField ?? value.timeField
  const metaField = previous?.metaField ?? value.metaField ?? undefined
  check(timeField != null, 'Missing timeField', 40414)
  check(
    typeof timeField === 'string' && (metaField === undefined || typeof metaField === 'string'),
    'Expected a field name',
    14,
  )
  check(
    source !== 'create' ||
      previous ||
      (!timeField.includes('.') &&
        !metaField?.includes('.') &&
        metaField !== '_id' &&
        timeField !== metaField),
    'Invalid time-series field names',
    72,
  )
  if (source === 'output')
    check(!metaField?.includes('.'), 'Metadata requires one top-level field', 5545700)
  const granularity = value.granularity ?? undefined
  check(
    granularity === undefined || typeof granularity === 'string',
    'Expected a granularity string',
    14,
  )
  check(granularity === undefined || Object.hasOwn(spans, granularity), 'Invalid granularity')
  const span = seconds(value.bucketMaxSpanSeconds)
  const round = seconds(value.bucketRoundingSeconds)
  if (previous && !granularity && span === undefined && round === undefined) return previous
  const normalized: TimeSeriesOptions = { timeField }
  if (metaField !== undefined) normalized.metaField = metaField
  if (granularity !== undefined || (round === undefined && span === undefined)) {
    const g: keyof typeof spans = granularity ?? 'seconds'
    check(
      round === undefined && (span === undefined || (!previous && span === spans[g])),
      'Incompatible time-series granularity and intervals',
      72,
    )
    normalized.granularity = g
    normalized.bucketMaxSpanSeconds = spans[g]
  } else {
    check(round === span, 'Bucket rounding and span must be equal', 72)
    normalized.bucketRoundingSeconds = round
    normalized.bucketMaxSpanSeconds = span
  }
  check(
    !previous || normalized.bucketMaxSpanSeconds! >= previous.bucketMaxSpanSeconds!,
    'Cannot reduce the bucket span',
    72,
  )
  return normalized
}

export function seriesExpiration(value: Expiration | undefined) {
  if (value == null) return
  check(numeric(value), 'Expected an expiration in seconds', 14)
  const n = Math.trunc(Number(value))
  check(n >= 0 && n <= Date.now() / 1000, 'Invalid time-series expiration', 72)
  return Long.fromNumber(n)
}

export function metadataPath(path: string, meta: string | undefined) {
  return meta !== undefined && (path === meta || path.startsWith(meta + '.'))
}
export function metadataFilter(filter: Doc, meta: string | undefined): boolean {
  return (
    object(filter) &&
    Object.entries(filter).every(([key, value]) => {
      if (['$and', '$or', '$nor'].includes(key))
        return Array.isArray(value) && value.every((v) => metadataFilter(v, meta))
      return metadataPath(key, meta)
    })
  )
}
export function seriesUpdate(
  spec: TimeSeriesOptions,
  filter: Doc,
  update: Doc | Doc[],
  many: boolean,
  upsert?: boolean,
) {
  const meta = spec.metaField
  check(
    many && !upsert && meta !== undefined && !Array.isArray(update),
    'Time-series updates require a metadata-only multi update',
    72,
  )
  check(metadataFilter(filter, meta), 'Time-series updates can only filter on metadata', 72)
  for (const [op, changes] of Object.entries(update)) {
    check(object(changes), 'Expected update operators', 72)
    for (const [path, dest] of Object.entries(changes))
      check(
        metadataPath(path, meta) &&
          (op !== '$rename' || (typeof dest === 'string' && metadataPath(dest, meta))),
        'Time-series updates can only modify metadata',
        72,
      )
  }
}

function normalize(value: any): any {
  if (Array.isArray(value)) return value.map(normalize)
  if (!object(value)) return value
  return Object.fromEntries(
    Object.keys(value)
      .sort((a, b) => compare(a, b))
      .map((k) => [k, normalize(value[k])]),
  )
}
export function measurement(row: Doc, spec: TimeSeriesOptions) {
  const { timeField, metaField } = spec
  const date = own(row, timeField)
  check(date instanceof Date, 'Expected a BSON Date in ' + timeField)
  const result: Doc = { [timeField]: date }
  if (metaField !== undefined && Object.hasOwn(row, metaField))
    put(result, metaField, normalize(row[metaField]))
  for (const k of Object.keys(row)) if (k !== timeField && k !== metaField) put(result, k, row[k])
  return result
}

interface Bucket {
  id: ObjectId
  start: bigint
  meta: any
  group: string
  records: number[]
  bytes: number
  schema: Map<string, string>
}
interface Position {
  id: number
  bucket: string
  bytes: number
}
export interface StoredBucket {
  _id: ObjectId
  control: { version: number; min: Doc; max: Doc; count: number }
  meta?: any
  data: Doc
}
function startTime(time: bigint, spec: TimeSeriesOptions) {
  const step = BigInt(spec.bucketRoundingSeconds ?? rounding[spec.granularity!]) * 1000n
  const start = time - (((time % step) + step) % step)
  return start < Long.MIN_VALUE.toBigInt() ? Long.MIN_VALUE.toBigInt() : start
}
function newBucketId(start: bigint) {
  const id = new ObjectId()
  new DataView(id.id.buffer).setUint32(0, Number(start / 1000n))
  return id
}
function types(row: Doc, meta?: string) {
  const result = new Map<string, string>()
  function visit(v: any, path: string) {
    result.set(path, family(v))
    if (object(v) || Array.isArray(v))
      for (const k of Object.keys(v)) visit((v as Doc)[k], path + '\0' + k)
  }
  for (const k of Object.keys(row)) if (k !== meta) visit(row[k], k)
  return result
}
function fits(bucket: Bucket, bytes: number, shape: Map<string, string>) {
  if (
    bucket.records.length >= 1000 ||
    (bucket.records.length >= 10 && bucket.bytes + bytes > 125 * 1024)
  )
    return false
  for (const [key, type] of shape)
    if (bucket.schema.has(key) && bucket.schema.get(key) !== type) return false
  return true
}

// Control fields summarize each leaf independently, including array positions.
// Accumulate in fresh containers so a read can never modify an indexed measurement.
function bound(target: Doc, k: string, value: any, direction: number) {
  const current = own(target, k)
  if (object(value) || Array.isArray(value)) {
    if (current === undefined) put(target, k, Array.isArray(value) ? [] : {})
    for (const [key, v] of Object.entries(value)) bound(target[k], key, v, direction)
  } else if (current === undefined || compare(value, current) * direction < 0) put(target, k, value)
}
// A membership change always creates a new bucket, even across snapshot forks.
// Unchanged columns can be reused by durable writes and diagnostic reads.
const packedBuckets = new WeakMap<Bucket, StoredBucket>()
function packed(bucket: Bucket, spec: TimeSeriesOptions, get: (id: number) => Doc): StoredBucket {
  const existing = packedBuckets.get(bucket)
  if (existing) return existing
  const data: Doc = {},
    min: Doc = { [spec.timeField]: fromMillis(bucket.start) },
    max: Doc = {}
  let version = 2
  let last: bigint | undefined
  const rows = bucket.records.map(get)
  for (const row of rows) {
    const at = dateMillis(row[spec.timeField])
    if (last !== undefined && at < last) version = 3
    last = at
    for (const [k, v] of Object.entries(row)) {
      if (k === spec.metaField && k !== spec.timeField) continue
      bound(min, k, v, 1)
      bound(max, k, v, -1)
    }
  }
  // Materialize a single field at a time for wide, sparse measurements.
  for (const k of Object.keys(max)) put(data, k, encodeColumn(rows.map((row) => own(row, k))))
  const result = {
    _id: bucket.id,
    control: { version, min, max, count: bucket.records.length },
    ...(bucket.meta === undefined ? {} : { meta: bucket.meta }),
    data,
  }
  packedBuckets.set(bucket, result)
  return result
}
type OpenKey = [group: string, start: bigint]
function order(a: string | bigint, b: string | bigint) {
  return a < b ? -1 : a > b ? 1 : 0
}

// Rows are immutable and can share their record locator across snapshots.
// Each changed bucket gets its own membership list and schema.
export class BucketCatalog {
  constructor(
    readonly buckets = new TreeMap<string, Bucket>(order),
    private readonly open = new TreeMap<OpenKey, string>(
      (a, b) => order(a[0], b[0]) || order(a[1], b[1]),
    ),
    private readonly positions = new WeakMap<Doc, Position>(),
  ) {}
  get activeCount() {
    return this.open.size
  }
  fork() {
    return new BucketCatalog(this.buckets.fork(), this.open.fork(), this.positions)
  }
  position(row: Doc) {
    const pos = this.positions.get(row)
    check(pos, 'Missing time-series record')
    return pos
  }
  remove(row: Doc) {
    const { id, bucket, bytes } = this.position(row)
    const prev = this.buckets.get(bucket)!
    const records = prev.records.filter((v) => v !== id)
    if (records.length) this.buckets.set(bucket, { ...prev, records, bytes: prev.bytes - bytes })
    else {
      this.buckets.delete(bucket)
      const key: OpenKey = [prev.group, prev.start]
      if (this.open.get(key) === bucket) this.open.delete(key)
    }
  }
  private candidate(group: string, time: bigint, spec: TimeSeriesOptions) {
    const cutoff = time - 1000n * BigInt(spec.bucketMaxSpanSeconds!)
    const range = ([g, start]: OpenKey) =>
      order(g, group) || (start <= cutoff ? -1 : start > time ? 1 : 0)
    for (const [, key] of this.open.range(range, true)) return this.buckets.get(key)
  }
  add(
    spec: TimeSeriesOptions,
    id: number,
    row: Doc,
    bytes: number,
    docs: TreeMap<number, Doc>,
    previous?: Doc,
    restored?: StoredBucket,
  ) {
    const meta = spec.metaField === undefined ? undefined : own(row, spec.metaField)
    const group = meta === undefined ? '' : hex(serialize({ v: meta }))
    const time = dateMillis(row[spec.timeField])
    const schema = types(row, spec.metaField)
    const old = restored
      ? this.buckets.get(restored._id.toHexString())
      : this.candidate(group, time, spec)
    function fresh(): Bucket {
      const start = restored
        ? dateMillis(restored.control.min[spec.timeField])
        : startTime(time, spec)
      return {
        id: restored?._id ?? newBucketId(start),
        start,
        meta,
        group,
        records: [id],
        schema,
        bytes,
      }
    }
    let next: Bucket
    if (old && (restored || fits(old, bytes, schema))) {
      const existing =
        previous && this.position(previous).bucket === old.id.toHexString()
          ? this.position(previous)
          : undefined
      next = {
        ...old,
        records: existing ? old.records : [...old.records, id],
        bytes: old.bytes + bytes - (existing?.bytes ?? 0),
        schema: new Map([...old.schema, ...schema]),
      }
    } else next = fresh()
    // Large measurements can appear in the data, minimum and maximum at once.
    // Check before changing any index or bucket membership, including on bulk errors.
    if (!restored && next.bytes > maxInternalSize / 4) {
      const size = () =>
        calculateObjectSize(packed(next, spec, (n) => (n === id ? row : docs.get(n)!)))
      if (next.records.length > 1 && size() > maxInternalSize) next = fresh()
      checkInternalSize(size())
    }
    if (previous) this.remove(previous)
    const name = next.id.toHexString()
    this.buckets.set(name, next)
    this.open.set([group, next.start], name)
    this.positions.set(row, { id, bucket: name, bytes })
  }
  sortBatch(first: number, end: number, docs: TreeMap<number, Doc>, spec: TimeSeriesOptions) {
    const touched = new Set<string>()
    for (let id = first; id < end; id++) touched.add(this.position(docs.get(id)!).bucket)
    for (const key of touched) {
      const bucket = this.buckets.get(key)!
      const start = bucket.records.findIndex((id) => id >= first)
      const batch = bucket.records.slice(start)
      if (batch.length < 2) continue
      batch.sort((a, b) => compare(docs.get(a)![spec.timeField], docs.get(b)![spec.timeField]))
      this.buckets.set(key, { ...bucket, records: [...bucket.records.slice(0, start), ...batch] })
    }
  }
  *rows(docs: TreeMap<number, Doc>, reverse = false) {
    for (const [, bucket] of this.buckets.range(() => 0, reverse)) {
      for (const id of bucket.records) yield docs.get(id)!
    }
  }
  changes(
    previous: BucketCatalog | undefined,
    spec: TimeSeriesOptions,
    docs: TreeMap<number, Doc>,
    visit: (key: string, value: StoredBucket | undefined) => void,
  ) {
    this.buckets.changes(previous?.buckets, (key, bucket) =>
      visit(key, bucket && packed(bucket, spec, (id) => docs.get(id)!)),
    )
  }
  *pack(spec: TimeSeriesOptions, docs: TreeMap<number, Doc>): Generator<StoredBucket> {
    for (const [, bucket] of this.buckets) yield packed(bucket, spec, (id) => docs.get(id)!)
  }
}

export function* unpack(bucket: StoredBucket, spec: TimeSeriesOptions) {
  check(
    bucket._id instanceof ObjectId &&
      [1, 2, 3].includes(bucket.control?.version) &&
      bucket.control.min?.[spec.timeField] instanceof Date &&
      object(bucket.data),
    'Invalid time-series bucket',
    14,
  )
  const count = bucket.control.count
  check(Number.isInteger(count) && count > 0 && count <= 1000, 'Invalid bucket count', 14)
  yield* bucketRows(bucket, spec, () => true, count)
}

// The time column supplies row order. In the original object format ordinals
// can be sparse. Compressed streams carry an explicit skip at each gap.
export function bucketRows(
  bucket: Doc,
  spec: TimeSeriesOptions,
  included: (key: string) => boolean,
  expected?: number,
) {
  const { timeField, metaField } = spec
  const { data, control } = bucket
  check(Object.keys(bucket).length, 'Expected a bucket', 5346510)
  check(object(data) || Array.isArray(data), 'Expected bucket data', 10065)
  check(Object.keys(data).length, 'Empty bucket', 5346509)
  check(Object.hasOwn(data, timeField), 'Missing time column', 5346700)
  check(
    metaField !== undefined || !Object.hasOwn(bucket, 'meta'),
    'Unexpected bucket metadata',
    5369601,
  )
  check(object(control), 'Expected bucket control', 5857902)
  check(numeric(control.version), 'Missing bucket version', 5857903)
  const version = Number(control.version)
  check([1, 2, 3].includes(version), 'Invalid bucket version', 5857900)
  const times = own(data, timeField)
  const compressed = version !== 1
  function decode(value: any, n?: number) {
    check(
      value instanceof Binary && value.sub_type === Binary.SUBTYPE_COLUMN,
      'Expected compressed data',
      5857700,
    )
    return decodeColumn(value, n)
  }
  if (!compressed)
    check(object(times) || Array.isArray(times), 'Expected a time column object', 10065)
  const keys = compressed ? [] : Object.keys(times)
  const dates = compressed ? decode(times, expected) : keys.map((i) => times[i])
  check(dates.length && (!compressed || control.count !== 0), 'Empty time column', 5346509)
  check(expected === undefined || dates.length === expected, 'Incorrect time column length', 14)
  const includeTime = included(timeField)
  const includeMeta =
    metaField !== undefined && included(metaField) && Object.hasOwn(bucket, 'meta')
  const rows: Doc[] = dates.map((t) => {
    const row: Doc = {}
    if (includeTime) put(row, timeField, t)
    if (includeMeta) put(row, metaField!, bucket.meta)
    return row
  })
  for (const [k, column] of Object.entries(data)) {
    if (k === timeField || !included(k)) continue
    if (!compressed) check(object(column) || Array.isArray(column), 'Expected ordinal data', 10065)
    const values = compressed ? decode(column, dates.length) : keys.map((i) => own(column, i))
    for (let i = 0; i < rows.length; i++) if (values[i] !== undefined) put(rows[i], k, values[i])
  }
  return rows
}
