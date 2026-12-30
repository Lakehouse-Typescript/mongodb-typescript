import { Binary, Decimal128, Long, serialize, calculateObjectSize } from '../bson/bson.js'
import { now } from '../metrics.js'
import type { Plan, Table } from '../indexes/indexes.js'
import { check, clone, numeric, object, type Doc } from '../values.js'
import { debugShape, representativeShape, shapeLiteral, queryHash } from './query-shape.js'

export interface QueryStatsOptions {
  transformIdentifiers?: { algorithm: 'hmac-sha-256'; hmacKey: Binary }
}
export interface QueryStatsConfiguration {
  samplesPerSecond?: number
  cacheSize?: string
}
const measures = [
  'totalExecMicros',
  'firstResponseExecMicros',
  'docsReturned',
  'keysExamined',
  'docsExamined',
  'bytesRead',
  'readTimeMicros',
  'workingTimeMillis',
] as const
const flags = ['hasSortStage', 'usedDisk', 'fromMultiPlanner', 'fromPlanCache'] as const
type Measure = (typeof measures)[number]
type Flag = (typeof flags)[number]
interface Summary {
  sum: Long
  min: Long
  max: Long
  sumOfSquares: Decimal128
}
export type QueryStatsMetrics = Record<Measure, Summary> &
  Record<Flag, { true: Long; false: Long }> & {
    lastExecutionMicros: Long
    execCount: Long
    firstSeenTimestamp: Date
    latestSeenTimestamp: Date
  }
export interface QueryStatsEntry {
  key: Doc & { queryShape: Doc }
  keyHash: string
  queryShapeHash: string
  metrics: QueryStatsMetrics
  asOf: Date
}
export const queryStatsRouter = Symbol('query stats router')
export const shardScan = Symbol('shard scan')
export interface ShardScan {
  skipped?: boolean
  docsExamined: number
  keysExamined: number
}
const base64 = (bytes: ArrayBuffer) => btoa(String.fromCharCode(...new Uint8Array(bytes)))
const encoder = new TextEncoder()
export function statsOptions(value: unknown): QueryStatsOptions {
  check(object(value), 'Expected a $queryStats options document', 9)
  check(
    Object.keys(value).every((k) => k === 'transformIdentifiers'),
    'Unknown $queryStats option',
    40415,
  )
  if (!Object.hasOwn(value, 'transformIdentifiers')) return {}
  const spec = value.transformIdentifiers
  check(object(spec), 'Expected a transformIdentifiers document', 14)
  check(
    Object.keys(spec).every((k) => k === 'algorithm' || k === 'hmacKey'),
    'Unknown transformIdentifiers option',
    40415,
  )
  check(Object.hasOwn(spec, 'algorithm'), 'Missing algorithm', 40414)
  check(typeof spec.algorithm === 'string', 'Expected algorithm name', 14)
  check(spec.algorithm === 'hmac-sha-256' || spec.algorithm === 'none', 'Unknown algorithm')
  check(
    spec.algorithm !== 'none' && Object.hasOwn(spec, 'hmacKey'),
    'Specify an algorithm and hmacKey',
    9,
  )
  check(
    spec.hmacKey instanceof Binary && spec.hmacKey.sub_type === Binary.SUBTYPE_SENSITIVE,
    'Expected sensitive binary data',
    14,
  )
  check(spec.hmacKey.length() >= 32, 'Expected at least 32 bytes')
  return { transformIdentifiers: { algorithm: spec.algorithm, hmacKey: spec.hmacKey } }
}

// Identifier masking applies to namespaces and field paths, leaving the query
// operators, literal placeholders and the original shape hashes intact.
async function maskKeys(rows: QueryStatsEntry[], secret: Binary) {
  const key = await crypto.subtle.importKey(
    'raw',
    new Uint8Array(secret.buffer),
    { name: 'HMAC', hash: 'SHA-256' },
    false,
    ['sign'],
  )
  const cache = new Map<string, Promise<string>>()
  function name(raw: string) {
    let encoded = cache.get(raw)
    if (!encoded) {
      encoded = crypto.subtle.sign('HMAC', key, encoder.encode(raw)).then(base64)
      cache.set(raw, encoded)
    }
    return encoded
  }
  async function path(value: string) {
    const prefix = value.startsWith('$$') ? '$$' : value.startsWith('$') ? '$' : ''
    const parts = value.slice(prefix.length).split('.')
    return (
      prefix +
      (
        await Promise.all(
          parts.map((s, i) => (!i && prefix === '$$' && /^[A-Z]/.test(s) ? s : name(s))),
        )
      ).join('.')
    )
  }
  async function fields(v: any, stage = ''): Promise<any> {
    if (Array.isArray(v)) return Promise.all(v.map((x) => fields(x, stage)))
    if (typeof v === 'string' && v.startsWith('$')) return path(v)
    if (!object(v)) return v
    const result = await Promise.all(
      Object.entries(v).map(async ([k, arg]) => {
        if (stage === '$group' && k === '_id') return [k, await fields(arg)]
        if (k === '$hint' && typeof arg === 'string') return [k, await name(arg)]
        if (k === '$queryStats') return [k, arg]
        if (k === '$out' && object(arg)) {
          await ns(arg)
          if (arg.timeseries)
            for (const field of ['timeField', 'metaField'])
              if (arg.timeseries[field]) arg.timeseries[field] = await path(arg.timeseries[field])
          return [k, arg]
        }
        if (k === '$merge' && object(arg)) {
          await ns(arg.into)
          arg.on = Array.isArray(arg.on) ? await Promise.all(arg.on.map(path)) : await path(arg.on)
          if (arg.let) arg.let = await fields(arg.let)
          if (Array.isArray(arg.whenMatched)) arg.whenMatched = await fields(arg.whenMatched)
          return [k, arg]
        }
        if (k.startsWith('$')) return [k, await fields(arg, k)]
        if (
          ['$lookup', '$graphLookup', '$unionWith', '$unwind', '$replaceRoot', '$sample'].includes(
            stage,
          )
        ) {
          if (
            typeof arg === 'string' &&
            [
              'from',
              'coll',
              'as',
              'localField',
              'foreignField',
              'includeArrayIndex',
              'connectFromField',
              'connectToField',
            ].includes(k)
          )
            return [k, k === 'from' || k === 'coll' ? await name(arg) : await path(arg)]
          return [k, await fields(arg)]
        }
        return [await path(k), await fields(arg)]
      }),
    )
    return Object.fromEntries(result)
  }
  async function ns(n: Doc) {
    n.db = await name(n.db)
    n.coll = await name(n.coll)
  }
  for (const row of rows) {
    const { key } = row,
      shape = key.queryShape
    await ns(shape.cmdNs)
    for (const other of key.otherNss ?? []) await ns(other)
    for (const k of ['let', 'filter', 'projection', 'min', 'max', 'sort', 'pipeline'])
      if (shape[k]) shape[k] = await fields(shape[k])
    if (key.hint) key.hint = await fields(key.hint)
  }
}

function namespaces(steps: Doc[], db: string, out = new Set<string>()) {
  for (const s of steps) {
    const join = s.$lookup ?? s.$graphLookup ?? s.$unionWith
    const coll = typeof join === 'string' ? join : (join?.from ?? join?.coll)
    if (typeof coll === 'string') out.add(coll)
    if (Array.isArray(join?.pipeline)) namespaces(join.pipeline, db, out)
    if (object(s.$facet))
      for (const p of Object.values(s.$facet)) if (Array.isArray(p)) namespaces(p, db, out)
  }
  return [...out].map((coll) => ({ db, coll }))
}
function makeKey(cmd: Doc, client: Doc | undefined, table: Table | undefined, debug: boolean) {
  const aggregate = cmd.aggregate !== undefined
  const router = Reflect.get(cmd, queryStatsRouter)
  const key: QueryStatsEntry['key'] = {
    queryShape: debug ? debugShape(cmd) : representativeShape(cmd),
  }
  if (cmd.comment !== undefined) key.comment = shapeLiteral(cmd.comment, debug)
  for (const k of ['apiVersion', 'apiStrict', 'apiDeprecationErrors'])
    if (cmd[k] != null) key[k] = cmd[k]
  if (cmd.readConcern) key.readConcern = { ...cmd.readConcern }
  else if (router && !aggregate) key.readConcern = { level: 'local', provenance: 'implicitDefault' }
  if (cmd.$readPreference) key.$readPreference = cmd.$readPreference
  if (client) key.client = client
  if (!router)
    key.collectionType =
      cmd.aggregate === 1
        ? 'virtual'
        : !table
          ? 'nonExistent'
          : table.series
            ? 'timeseries'
            : table.options.viewOn
              ? 'view'
              : 'collection'
  if (cmd.hint != null) key.hint = typeof cmd.hint === 'string' ? { $hint: cmd.hint } : cmd.hint
  if (cmd.maxTimeMS != null) key.maxTimeMS = shapeLiteral(cmd.maxTimeMS, debug)
  if (aggregate) {
    const other = namespaces(cmd.pipeline, cmd.$db)
    const last = key.queryShape.pipeline.at(-1)
    const dest = last?.$out ?? last?.$merge?.into
    if (dest && !other.some((n) => n.db === dest.db && n.coll === dest.coll))
      other.push({ db: dest.db, coll: dest.coll })
    if (other.length) key.otherNss = other
    key.cursor = { batchSize: shapeLiteral(1, debug) }
    if (cmd.bypassDocumentValidation !== undefined)
      key.bypassDocumentValidation = cmd.bypassDocumentValidation
  } else {
    if (cmd.batchSize != null) key.batchSize = shapeLiteral(cmd.batchSize, debug)
    for (const k of ['allowPartialResults', 'noCursorTimeout']) if (cmd[k] != null) key[k] = cmd[k]
  }
  return key
}
interface Entry {
  key: QueryStatsEntry['key']
  keyHash: string
  queryShapeHash: string
  size: number
  first: Date
  last: Date
  count: bigint
  micros: number
  measures: Partial<Record<Measure, { sum: bigint; min: number; max: number; squares: bigint }>>
  flags: Partial<Record<Flag, bigint>>
}
function snapshot(e: Entry, asOf: Date): QueryStatsEntry {
  const metrics = {
    lastExecutionMicros: Long.fromNumber(e.micros),
    execCount: Long.fromBigInt(e.count),
    firstSeenTimestamp: new Date(e.first),
    latestSeenTimestamp: new Date(e.last),
  } as QueryStatsMetrics
  for (const k of measures) {
    const { sum, max, min, squares } = e.measures[k]!
    metrics[k] = {
      sum: Long.fromBigInt(sum),
      max: Long.fromNumber(max),
      min: Long.fromNumber(min),
      sumOfSquares: Decimal128.fromString(squares.toString()),
    }
  }
  for (const k of flags) {
    const yes = e.flags[k] ?? 0n
    metrics[k] = { true: Long.fromBigInt(yes), false: Long.fromBigInt(e.count - yes) }
  }
  return { key: clone(e.key), keyHash: e.keyHash, queryShapeHash: e.queryShapeHash, metrics, asOf }
}

export class QueryExecution {
  plan!: Plan
  #done = false
  #count = 0
  #micros = 0
  #first?: number
  constructor(
    private started: number,
    private publish: (plan: Plan, docs: number, elapsed: number, first: number) => void,
  ) {}
  resume() {
    this.started = now()
  }
  batch(n: number) {
    this.#count += n
    this.#micros += Math.max(0, Math.round(1000 * (now() - this.started)))
    this.#first ??= this.#micros
  }
  finish() {
    if (this.#done) return
    this.#done = true
    this.publish(this.plan, this.#count, this.#micros, this.#first ?? this.#micros)
  }
}

const MiB = 1024 * 1024
function byteLimit(size: unknown, memory: number) {
  check(typeof size === 'string', 'Expected query statistics cache size')
  const match = /^([0-9]+(?:\.[0-9]+)?)(MB|GB|%)$/i.exec(size)
  check(match, 'Invalid query statistics cache size', 6007012)
  const unit = match[2].toUpperCase()
  return Math.floor(
    Math.min(
      memory / 4,
      1024 * MiB,
      Number(match[1]) * (unit === '%' ? memory / 100 : unit === 'GB' ? 1024 * MiB : MiB),
    ),
  )
}
export class QueryStatsStore {
  #rate = 0
  #size = '1%'
  #memory = 1024 * MiB
  #limit = byteLimit(this.#size, this.#memory)
  #entries = new Map<string, Entry>()
  #bytes = 0
  #evicted = 0
  #errors = 0
  #hmacErrors = 0
  #limited = 0
  #window = 0
  #requests = 0
  get enabled() {
    return this.#rate !== 0 && this.#limit > 0
  }
  parameters() {
    return { internalQueryStatsRateLimit: this.#rate, internalQueryStatsCacheSize: this.#size }
  }
  status() {
    return {
      numEvicted: Long.fromNumber(this.#evicted),
      numHmacApplicationErrors: Long.fromNumber(this.#hmacErrors),
      numQueryStatsStoreWriteErrors: Long.fromNumber(this.#errors),
      numRateLimitedRequests: Long.fromNumber(this.#limited),
      queryStatsStoreSizeEstimateBytes: Long.fromNumber(this.#bytes),
    }
  }
  configure(
    { samplesPerSecond = this.#rate, cacheSize = this.#size }: QueryStatsConfiguration,
    memory = this.#memory,
  ) {
    check(
      numeric(samplesPerSecond) || typeof samplesPerSecond === 'boolean',
      'Expected a numeric query statistics rate',
    )
    const rate = Math.trunc(Number(samplesPerSecond))
    check(
      Number.isSafeInteger(rate) && rate >= -1 && rate <= 2147483647,
      'Invalid query statistics rate',
    )
    const limit = byteLimit(cacheSize, memory)
    if (this.#rate !== rate) this.#requests = 0
    this.#memory = memory
    this.#rate = rate
    this.#size = cacheSize
    this.#limit = limit
    this.#trim()
  }
  #trim() {
    while (this.#bytes > this.#limit && this.#entries.size) {
      const first = this.#entries.values().next().value!
      this.#entries.delete(first.keyHash)
      this.#bytes -= first.size
      this.#evicted++
    }
  }
  async list(options: QueryStatsOptions) {
    check(this.#limit, 'Enable the query statistics cache first', 6579000)
    const asOf = new Date()
    const rows = Array.from(this.#entries.values(), (entry) => snapshot(entry, asOf))
    if (options.transformIdentifiers) {
      try {
        await maskKeys(rows, options.transformIdentifiers.hmacKey)
      } catch (error) {
        this.#hmacErrors++
        throw error
      }
    }
    return rows
  }
  async begin(cmd: Doc, table: Table | undefined, client: Doc | undefined, started: number) {
    if (!this.enabled) return
    const time = Date.now()
    if (time - this.#window >= 1000) {
      this.#window = time
      this.#requests = 0
    }
    if (this.#rate > 0 && this.#requests++ >= this.#rate) {
      this.#limited++
      return
    }
    try {
      const key = clone(makeKey(cmd, client, table, true))
      const bytes = serialize(makeKey(cmd, client, table, false))
      const [keyHash, queryShapeHash] = await Promise.all([
        crypto.subtle.digest('SHA-256', new Uint8Array(bytes)).then(base64),
        queryHash(cmd),
      ])
      const size = calculateObjectSize(key) + 1024
      // A pushed-down predicate has already filtered the input mounted by
      // the router. The workers account for the actual collection scans.
      const scan: ShardScan | undefined = Reflect.get(cmd, shardScan)
      return new QueryExecution(started, (plan, docs, elapsed, first) => {
        if (!this.#limit) return
        const stamp = new Date()
        let entry = this.#entries.get(keyHash)
        if (entry) this.#entries.delete(keyHash)
        else {
          entry = {
            key,
            keyHash,
            queryShapeHash,
            size,
            first: stamp,
            last: stamp,
            count: 0n,
            micros: 0,
            measures: {},
            flags: {},
          }
          this.#bytes += size
        }
        this.#entries.set(keyHash, entry)
        entry.last = stamp
        entry.count++
        entry.micros = elapsed
        const values = {
          totalExecMicros: elapsed,
          firstResponseExecMicros: first,
          docsReturned: docs,
          keysExamined: scan?.keysExamined ?? plan.totalKeysExamined ?? 0,
          docsExamined: scan?.docsExamined ?? plan.totalDocsExamined,
          bytesRead: 0,
          readTimeMicros: 0,
          workingTimeMillis: Math.floor(elapsed / 1000),
        }
        const bool = {
          hasSortStage: !!plan.inMemorySort || !!plan.sortStats,
          usedDisk: !!plan.sortStats?.usedDisk,
          fromMultiPlanner: !!plan.rejectedPlans?.length && !plan.isCached,
          fromPlanCache: !!plan.isCached,
        }
        for (const k of measures) {
          const value = values[k],
            n = BigInt(value)
          const m = (entry.measures[k] ??= { sum: 0n, max: value, min: value, squares: 0n })
          m.sum += n
          m.squares += n * n
          m.min = Math.min(m.min, value)
          m.max = Math.max(m.max, value)
        }
        for (const k of flags) if (bool[k]) entry.flags[k] = (entry.flags[k] ?? 0n) + 1n
        this.#trim()
      })
    } catch {
      this.#errors++
      return
    }
  }
}
