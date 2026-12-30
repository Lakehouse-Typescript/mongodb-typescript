import { checkStreamLength } from '../aggregation/pipeline-limits.js'
import type { AggregationMemory } from '../aggregation/aggregation-memory.js'
import { RetryRegistry, replaceRetry, type RetryRecord } from '../write/retry-writes.js'
import {
  nextTime,
  SnapshotHistory,
  type SnapshotHistoryOptions,
} from '../replication/read-concern.js'
import type { State } from '../indexes/indexes.js'
import { Operations } from '../operations.js'
import type { QueryConfiguration } from '../query/query-settings.js'
import type { TransactionIdentity } from '../write/transaction-state.js'
import { describeUpdate, postImage } from '../write/update-diff.js'
import { fatalStreamError, splitEvent, splitStage, validateSplit } from './split-event.js'
import { maxInternalSize } from '../limits.js'
import { knownStage } from '../transform.js'
import type { Table } from '../indexes/indexes.js'
import { calculateObjectSize, ObjectId, Timestamp, type UUID } from '../bson/bson.js'
import { pipeline } from '../aggregation/pipeline.js'
import { MongoError, check, clone, equal, object, put, type Doc } from '../values.js'
import { constants, variables, type Collation } from '../query/options.js'

export interface ResumeToken {
  _data: string
}
export type SplitPipeline = [...Doc[], { $changeStreamSplitLargeEvent: Record<string, never> }]
export type ChangeStreamFragment<E extends Doc = ChangeEvent> = Partial<E> & {
  _id: ResumeToken
  splitEvent: { fragment: number; of: number }
}
export type SplitChangeEvent<E extends Doc = ChangeEvent> =
  (E & { splitEvent?: never }) | ChangeStreamFragment<E>

export interface ChangeStreamOptions {
  let?: Doc
  resumeAfter?: ResumeToken
  startAfter?: ResumeToken
  startAtOperationTime?: Timestamp
  fullDocument?: 'default' | 'updateLookup' | 'whenAvailable' | 'required'
  fullDocumentBeforeChange?: 'off' | 'whenAvailable' | 'required'
  collation?: Collation
  showExpandedEvents?: boolean
  showRawUpdateDescription?: boolean
}
// Options inside a $changeStream stage are distinct from aggregate command options.
export function streamOptions(
  stage: Doc,
  command: { let?: Doc; collation?: Collation },
): ChangeStreamOptions & { allChangesForCluster?: boolean } {
  check(Object.keys(stage).length === 1, 'Expected one pipeline stage', 40323)
  const arg = stage.$changeStream
  check(object(arg), '$changeStream requires an options document', 6188500)
  const options: Doc = { let: command.let, collation: command.collation }
  for (const [name, value] of Object.entries(arg)) {
    if (
      [
        'allChangesForCluster',
        'showExpandedEvents',
        'showSystemEvents',
        'showMigrationEvents',
        'showRawUpdateDescription',
        'allowToRunOnConfigDB',
      ].includes(name)
    ) {
      check(typeof value === 'boolean', 'Expected a boolean for ' + name, 14)
    } else {
      check(
        [
          'startAfter',
          'resumeAfter',
          'startAtOperationTime',
          'fullDocument',
          'fullDocumentBeforeChange',
        ].includes(name),
        'Unknown change stream option ' + name,
        40415,
      )
      if (value == null) continue
    }
    put(options, name, value)
  }
  return options
}

export interface RawUpdateDescription {
  $v: 2
  diff: Doc
}
export interface UpdateDescription {
  disambiguatedPaths?: Record<string, (string | number)[]>
  updatedFields: Doc
  removedFields: string[]
  truncatedArrays: { field: string; newSize: number }[]
}
export interface ChangeEvent<T extends Doc = Doc> extends Partial<TransactionIdentity> {
  _id: ResumeToken
  operationType:
    | 'insert'
    | 'update'
    | 'replace'
    | 'delete'
    | 'drop'
    | 'dropDatabase'
    | 'invalidate'
    | 'rename'
    | 'create'
    | 'modify'
    | 'createIndexes'
    | 'dropIndexes'
    | 'shardCollection'
    | 'refineCollectionShardKey'
    | 'reshardCollection'
  collectionUUID?: UUID
  nsType?: 'collection' | 'view' | 'timeseries'
  operationDescription?: Doc
  stateBeforeChange?: Doc
  to?: { db: string; coll: string }
  clusterTime: Timestamp
  wallTime: Date
  ns?: { db: string; coll?: string }
  documentKey?: Doc & { _id: T['_id'] }
  fullDocument?: T | null
  fullDocumentBeforeChange?: T | null
  updateDescription?: UpdateDescription
  rawUpdateDescription?: RawUpdateDescription
}
export interface Mutation extends Partial<TransactionIdentity> {
  internal?: boolean
  collectionUUID?: UUID
  nsType?: 'collection' | 'view' | 'timeseries'
  operationDescription?: Doc
  stateBeforeChange?: Doc
  to?: string
  db?: string
  coll?: string
  operationType: ChangeEvent['operationType']
  documentKey?: Doc & { _id: any }
  shard?: string
  relocation?: { shard: string; documentKey: Doc & { _id: any }; fullDocument: Doc }
  fullDocument?: Doc
  updateDescription?: UpdateDescription
  rawUpdateDescription?: RawUpdateDescription
  before?: Doc
  after?: Doc
}
export function created(coll: string, t: Table): Mutation {
  if (t.options.timeseries) {
    const { timeField, metaField, bucketMaxSpanSeconds } = t.options.timeseries
    return {
      coll,
      operationType: 'create',
      nsType: 'timeseries',
      operationDescription: {
        viewOn: 'system.buckets.' + coll,
        pipeline: [{ $_internalUnpackBucket: { timeField, metaField, bucketMaxSpanSeconds } }],
      },
    }
  }
  const view = !!t.options.viewOn
  return {
    coll,
    operationType: 'create',
    nsType: view ? 'view' : 'collection',
    collectionUUID: view ? undefined : t.uuid,
    operationDescription: view
      ? { ...t.options, pipeline: t.options.pipeline ?? [] }
      : {
          ...t.options,
          ...(!t.options.clusteredIndex && { idIndex: { v: 2, key: { _id: 1 }, name: '_id_' } }),
        },
  }
}
export interface Entry extends Mutation {
  clusterTime: Timestamp
  wallTime: Date
  bytes: number
}
export interface History {
  retries?: RetryRecord[]
  operationTime?: Timestamp
  querySettings?: QueryConfiguration[]
  queryAnalysis?: import('../query/query-sampling.js').QueryAnalysis
  id: string
  position: number
  entries: Entry[]
  bytes: number
  expiredThrough?: Timestamp
}
export interface HistoryOptions {
  maxEvents?: number
  maxBytes?: number
}

export const wireRead = Symbol('wireRead')
interface StreamReader {
  page(after: number, first: boolean): Promise<Entry[]>
  lookup(entry: Entry, first: boolean): Promise<Doc | null>
}
export class Journal {
  routing?: {
    batches(changes: Mutation[][]): Mutation[][]
    open(): StreamReader
  }
  readonly operations = new Operations()
  readonly retries = new RetryRegistry()
  readonly metrics = { largeEventsSplit: 0, largeEventsFailed: 0, showExpandedEvents: 0 }
  current: History = { id: new ObjectId().toHexString(), position: 0, entries: [], bytes: 0 }
  readonly snapshots: SnapshotHistory
  readonly #initialTime = new Timestamp({ t: Math.floor(Date.now() / 1000), i: 0 })
  get time() {
    return (
      this.current.operationTime ??
      this.current.entries.at(-1)?.clusterTime ??
      this.current.expiredThrough ??
      this.#initialTime
    )
  }
  // $currentDate can allocate several ticks before one commit. Keep them
  // separate from the published snapshot until the write becomes visible.
  #reserved?: Timestamp
  #afterReservations(time: Timestamp) {
    return this.#reserved && this.#reserved.compare(time) > 0 ? this.#reserved : time
  }
  readonly #reserve = () => {
    this.#reserved = nextTime(this.#afterReservations(this.time))
    return this.#reserved
  }
  clock(time = this.time): ReturnType<typeof constants> {
    return constants(time, this.memory, this.#reserve)
  }
  committedTime?: () => Timestamp
  committedState(name: string, state: State) {
    const at = this.committedTime?.()
    return at && at.compare(this.time) < 0
      ? this.snapshots.select(name, state, this.time, at)
      : state
  }
  readonly waiters = new Set<() => void>()
  closed = false
  readonly #limit: number
  readonly #bytes: number
  constructor(
    options: HistoryOptions = {},
    snapshotOptions?: SnapshotHistoryOptions,
    readonly memory?: AggregationMemory,
  ) {
    this.snapshots = new SnapshotHistory(this.time, snapshotOptions)
    this.#limit = options.maxEvents ?? 1024
    this.#bytes = options.maxBytes ?? 16 * 1024 * 1024
    check(
      Number.isSafeInteger(this.#limit) &&
        this.#limit > 0 &&
        Number.isSafeInteger(this.#bytes) &&
        this.#bytes > 0,
      'Expected positive change history limits',
    )
  }
  prepare(changes: Mutation[], base = this.current): History {
    return this.prepareBatches([changes], base)
  }
  prepareBatches(batches: Mutation[][], base = this.current): History {
    if (
      !batches.some((batch) => batch.length) &&
      base.entries.length <= this.#limit &&
      base.bytes <= this.#bytes
    )
      return base
    if (this.routing) batches = this.routing.batches(batches)
    const entries = base.entries.slice()
    let { position, bytes, expiredThrough } = base
    let start = 0
    function trim(limit: number, maxBytes: number) {
      // Always keep the most recent event, including one oversized document.
      while (entries.length - start > 1 && (entries.length - start > limit || bytes > maxBytes)) {
        const expired = entries[start++]
        expiredThrough = expired.clusterTime
        bytes -= expired.bytes
      }
    }
    trim(this.#limit, this.#bytes)
    let operationTime =
      base.operationTime ?? entries.at(-1)?.clusterTime ?? expiredThrough ?? this.#initialTime
    for (const changes of batches) {
      if (!changes.length) continue
      const wallTime = new Date()
      const clusterTime = nextTime(this.#afterReservations(operationTime), wallTime)
      operationTime = clusterTime
      for (const change of changes) {
        const size = calculateObjectSize(change) + 64
        entries.push({ ...change, clusterTime, wallTime, bytes: size })
        bytes += size
        position++
        trim(this.#limit, this.#bytes)
      }
    }
    return {
      ...base,
      operationTime,
      position,
      entries: entries.slice(start),
      bytes,
      expiredThrough,
    }
  }
  prepareCommit(batches: Mutation[][], retry?: RetryRecord) {
    let history = this.prepareBatches(batches)
    if (history === this.current)
      history = { ...history, operationTime: nextTime(this.#afterReservations(this.time)) }
    const row = retry ?? this.retries.transaction(batches[0]?.[0])
    if (row) history.retries = replaceRetry(this.current.retries, row)
    return history
  }
  publish(history: History, before?: Map<string, State>, after?: Map<string, State>) {
    if (this.current === history) return
    const previous = this.current
    this.current = history
    if (!before) this.retries.restore(history.retries)
    else if (history.retries !== previous.retries && history.retries?.length)
      this.retries.publish(history.retries.at(-1)!)
    if (before) {
      // Tree nodes are shared. Charge for changed records, root references and
      // data removed from the live catalog, including whole dropped tables.
      let bytes = 128
      for (const [db, state] of before) {
        const next = after?.get(db)
        for (const [name, t] of state)
          bytes += 64 + Math.max(0, t.dataSize - (next?.get(name)?.dataSize ?? 0))
      }
      const added = history.position - previous.position
      for (let i = Math.max(0, history.entries.length - added); i < history.entries.length; i++)
        bytes += history.entries[i].bytes
      this.snapshots.record(this.time, before, bytes)
    } else this.snapshots.reset(this.time)
    for (const wake of this.waiters) wake()
  }
  close() {
    this.closed = true
    this.snapshots.reset(this.time)
    for (const wake of this.waiters) wake()
  }
}

type Lookup = (collection: string, id: any, database: string) => Doc | undefined
const allowed = new Set([
  '$redact',
  '$match',
  '$project',
  '$set',
  '$addFields',
  '$unset',
  '$replaceRoot',
  '$replaceWith',
])
export class ChangeStream<T extends Doc = ChangeEvent> implements AsyncIterable<T> {
  #position: number
  #closed = false
  #busy = false
  #invalidate = false
  #wake?: () => void
  #buffer?: { rows: Doc[]; invalidate: boolean; split: boolean }
  readonly #split: boolean
  #resumeFragment = 0
  #fragmentToken?: string
  readonly #vars: Doc
  readonly #journal: Journal
  readonly #lookup: Lookup
  readonly #routing?: StreamReader
  constructor(
    journal: Journal,
    private readonly db: string,
    private readonly coll: string | undefined,
    private readonly stages: Doc[],
    private readonly options: ChangeStreamOptions,
    lookup: Lookup,
    private readonly cluster = false,
    private readonly ownerClosed = () => false,
    private readonly sourceName?: string,
    explain = false,
  ) {
    this.#journal = journal
    this.#lookup = lookup
    this.#routing = journal.routing?.open()
    const {
      resumeAfter,
      startAfter,
      startAtOperationTime,
      fullDocument,
      fullDocumentBeforeChange,
    } = options
    check(
      [resumeAfter, startAfter, startAtOperationTime].filter((v) => v !== undefined).length <= 1,
      'Specify one change stream starting point',
      40674,
    )
    check(
      fullDocument === undefined || typeof fullDocument === 'string',
      'Expected a fullDocument mode',
      14,
    )
    check(
      fullDocumentBeforeChange === undefined || typeof fullDocumentBeforeChange === 'string',
      'Expected a fullDocumentBeforeChange mode',
      14,
    )
    check(
      fullDocument === undefined ||
        ['default', 'updateLookup', 'whenAvailable', 'required'].includes(fullDocument),
      'Invalid fullDocument option',
    )
    check(
      fullDocumentBeforeChange === undefined ||
        ['off', 'whenAvailable', 'required'].includes(fullDocumentBeforeChange),
      'Invalid fullDocumentBeforeChange option',
    )
    check(
      options.showExpandedEvents === undefined || typeof options.showExpandedEvents === 'boolean',
      'Invalid showExpandedEvents option',
      14,
    )
    check(
      options.showRawUpdateDescription === undefined ||
        typeof options.showRawUpdateDescription === 'boolean',
      'Invalid showRawUpdateDescription option',
      14,
    )
    check(Array.isArray(stages), 'Expected change stream pipeline', 14)
    checkStreamLength(stages.length, options, journal.memory?.pipelineLengthLimit)
    let splitAt = -1
    for (const [index, stage] of stages.entries()) {
      check(object(stage) && Object.keys(stage).length === 1, 'Expected one pipeline stage', 40323)
      const op = Object.keys(stage)[0]
      if (op === splitStage) {
        validateSplit(stage[op])
        if (splitAt === -1) splitAt = index
        continue
      }
      check(op !== '$changeStream', '$changeStream must be first', 40602)
      if (op === '$facet' && object(stage[op])) {
        for (const branch of Object.values(stage[op])) {
          if (Array.isArray(branch))
            check(
              !branch.some((s) => object(s) && Object.hasOwn(s, splitStage)),
              'Invalid stage in $facet',
              40600,
            )
        }
      }
      check(allowed.has(op), 'Unsupported change stream stage', knownStage(op) ? 20 : 40324)
    }
    this.#split = splitAt !== -1
    if (this.#split) {
      check(splitAt === stages.length - 1, splitStage + ' must be last', 7182802)
      this.stages = stages.slice(0, splitAt)
    }
    this.#vars = variables(options, undefined, constants(journal.time, journal.memory))
    pipeline([], this.stages, () => [], this.#vars)
    const { id, position, entries, expiredThrough } = journal.current
    this.#position = position
    if (resumeAfter !== undefined || startAfter !== undefined) {
      const token = resumeAfter ?? startAfter
      check(object(token), 'Expected a resume token document', 14)
      check(typeof token._data === 'string', 'Expected a string in the resume token', 40647)
      check(
        /^[a-f0-9]{24}:(?:0|[1-9][0-9]*)(?::i)?(?::f[1-9][0-9]*)?$/.test(token._data),
        'Invalid resume token',
        260,
      )
      const [origin, n, kind, suffix] = token._data.split(':')
      const fragment = kind === 'i' ? suffix : kind
      if (fragment) {
        this.#resumeFragment = Number(fragment.slice(1))
        check(+n > 0 && Number.isSafeInteger(this.#resumeFragment), 'Invalid fragment token', 260)
        if (!this.#split) fatalStreamError('Resuming from a fragment requires ' + splitStage)
        this.#fragmentToken = token._data
      }
      // Recreate the event at the checkpoint and deliver only its remaining fragments.
      const completed = +n - Number(!!fragment)
      check(
        origin === id &&
          Number.isSafeInteger(+n) &&
          +n <= position &&
          completed >= position - entries.length,
        'Change stream history lost',
        286,
      )
      check(!resumeAfter || kind !== 'i', 'Use startAfter with an invalidate event', 260)
      this.#position = completed
      this.#invalidate = kind === 'i'
    } else if (startAtOperationTime !== undefined) {
      check(
        startAtOperationTime instanceof Timestamp,
        'Expected startAtOperationTime timestamp',
        14,
      )
      check(
        !expiredThrough || expiredThrough.compare(startAtOperationTime) < 0,
        'Change stream history lost',
        286,
      )
      const i = entries.findIndex((e) => e.clusterTime.compare(startAtOperationTime) >= 0)
      if (i >= 0) this.#position = position - entries.length + i
    }
    if (options.showExpandedEvents && !explain) journal.metrics.showExpandedEvents++
  }
  #token(position: number, invalidate = false): ResumeToken {
    return { _data: this.#journal.current.id + ':' + position + (invalidate ? ':i' : '') }
  }
  get resumeToken() {
    return this.#fragmentToken
      ? { _data: this.#fragmentToken }
      : this.#token(this.#position, this.#invalidate)
  }
  get closed() {
    return this.#closed || this.#journal.closed || this.ownerClosed()
  }
  #observes(entry: Entry) {
    if (
      !this.options.showExpandedEvents &&
      (entry.nsType === 'view' ||
        entry.nsType === 'timeseries' ||
        [
          'create',
          'modify',
          'createIndexes',
          'dropIndexes',
          'shardCollection',
          'refineCollectionShardKey',
          'reshardCollection',
        ].includes(entry.operationType))
    )
      return false
    if (this.sourceName !== undefined && entry.db !== undefined && this.sourceName !== entry.db)
      return false
    if (
      this.options.startAtOperationTime &&
      entry.clusterTime.compare(this.options.startAtOperationTime) < 0
    )
      return false
    if (this.cluster)
      return (
        entry.operationType !== 'invalidate' &&
        !['admin', 'local', 'config'].includes(entry.db ?? this.db) &&
        !entry.coll?.startsWith('system.')
      )
    if (entry.operationType === 'rename' && entry.to === this.coll) return true
    if (entry.operationType === 'invalidate') return this.coll === entry.coll
    return this.coll === undefined || this.coll === entry.coll
  }
  #read(entry: Entry, lookup?: Doc | null) {
    const {
      coll,
      operationType,
      clusterTime,
      wallTime,
      before,
      after,
      documentKey,
      fullDocument,
      rawUpdateDescription,
    } = entry
    const invalidate = operationType === 'invalidate'
    const db = this.sourceName !== undefined ? this.db : (entry.db ?? this.db)
    const token = this.#token(this.#position + 1, invalidate)
    const expanded = this.options.showExpandedEvents
    const event: ChangeEvent = {
      ...(entry.lsid ? { txnNumber: entry.txnNumber, lsid: entry.lsid } : {}),
      ...(entry.to ? { to: { db, coll: entry.to } } : {}),
      _id: token,
      operationType,
      clusterTime,
      ...(expanded && entry.collectionUUID ? { collectionUUID: entry.collectionUUID } : {}),
      wallTime,
    }
    const post = this.options.fullDocument,
      pre = this.options.fullDocumentBeforeChange
    if (fullDocument) event.fullDocument = fullDocument
    if (operationType === 'update' && post && post !== 'default') {
      if (post === 'updateLookup')
        event.fullDocument =
          lookup === undefined ? (this.#lookup(coll!, documentKey!._id, db) ?? null) : lookup
      else {
        const image =
          after ??
          (before && rawUpdateDescription ? postImage(before, rawUpdateDescription.diff) : null)
        check(post !== 'required' || image, 'Required post-image unavailable', 47)
        event.fullDocument = image
      }
    }
    if (!invalidate) event.ns = coll === undefined ? { db } : { db, coll }
    if (documentKey) event.documentKey = documentKey
    if (rawUpdateDescription || entry.updateDescription) {
      if (this.options.showRawUpdateDescription) {
        if (!rawUpdateDescription)
          fatalStreamError('Raw update details are unavailable for this older history entry')
        event.rawUpdateDescription = rawUpdateDescription
      } else {
        // Earlier snapshots stored only the public, flattened description.
        const { disambiguatedPaths, ...basic } = rawUpdateDescription
          ? describeUpdate(rawUpdateDescription)
          : entry.updateDescription!
        event.updateDescription = expanded
          ? { ...basic, disambiguatedPaths: disambiguatedPaths ?? {} }
          : basic
      }
    }
    if (expanded) {
      if (entry.operationDescription) event.operationDescription = entry.operationDescription
      if (entry.stateBeforeChange) event.stateBeforeChange = entry.stateBeforeChange
      if (event.to) event.operationDescription = { ...event.operationDescription, to: event.to }
      if (entry.nsType && operationType === 'create') event.nsType = entry.nsType
    }
    if (pre && pre !== 'off' && ['update', 'replace', 'delete'].includes(operationType)) {
      check(pre !== 'required' || before, 'Required pre-image unavailable', 47)
      event.fullDocumentBeforeChange = before ?? null
    }
    // Run filters and projections before checking the output size. Clone each
    // delivered row at the API boundary so large images need no combined buffer.
    const [row] = pipeline([event], this.stages, () => [], this.#vars)
    if (!row) return
    const bytes = calculateObjectSize(row)
    const fragments = this.#split ? splitEvent(row, bytes, token) : undefined
    if (fragments) {
      if (this.#resumeFragment > fragments.length)
        fatalStreamError('The resumed pipeline produced fewer fragments')
      this.#journal.metrics.largeEventsSplit++
      if (this.#resumeFragment === fragments.length) return
      return { rows: fragments.slice(this.#resumeFragment).reverse(), invalidate, split: true }
    }
    if (this.#resumeFragment)
      fatalStreamError('The resumed event is no longer large enough to split')
    if (!equal(row._id, token)) fatalStreamError('Change stream pipeline modified the resume token')
    if (bytes > maxInternalSize) {
      this.#journal.metrics.largeEventsFailed++
      throw new MongoError(10334, 'Change stream event exceeds the BSON size limit', {
        codeName: 'BSONObjectTooLarge',
      })
    }
    return { rows: [row], invalidate, split: false }
  }
  #page: Entry[] = []
  async #fill(timeout: number, first: boolean) {
    const routing = this.#routing
    const deadline = Date.now() + timeout
    while (!this.closed) {
      if (this.#buffer) return true
      const { position, entries } = this.#journal.current
      let index = this.#position - position + entries.length
      check(index >= 0, 'Change stream history lost', 286)
      const limit = this.#journal.committedTime?.()
      while (index < entries.length) {
        if (routing && !this.#page.length) {
          this.#page = (await routing.page(this.#position, first)).reverse()
          if (this.closed) return false
        }
        if (limit && entries[index].clusterTime.compare(limit) > 0) break
        const entry = routing ? this.#page.pop()! : entries[index]
        index++
        const observes = this.#observes(entry)
        const lookup =
          observes &&
          routing &&
          entry.operationType === 'update' &&
          this.options.fullDocument === 'updateLookup'
            ? await routing.lookup(entry, first)
            : undefined
        if (this.closed) return false
        this.#buffer = observes ? this.#read(entry, lookup) : undefined
        const resumed = this.#resumeFragment > 0
        this.#resumeFragment = 0
        if (this.#buffer) return true
        if (!resumed) this.#fragmentToken = undefined
        this.#position++
        this.#invalidate = false
        if (observes && entry.operationType === 'invalidate' && !resumed) {
          this.#closed = true
          return false
        }
      }
      const remaining = deadline - Date.now()
      if (remaining <= 0) return false
      if (routing && entries !== this.#journal.current.entries) continue
      // Register before yielding so publication cannot race the backlog check.
      await new Promise<void>((resolve) => {
        let timer: ReturnType<typeof setTimeout> | undefined
        const wake = () => {
          clearTimeout(timer)
          this.#journal.waiters.delete(wake)
          this.#wake = undefined
          resolve()
        }
        this.#wake = wake
        this.#journal.waiters.add(wake)
        if (Number.isFinite(remaining)) timer = setTimeout(wake, Math.min(remaining, 2147483647))
      })
    }
    return false
  }
  async #take(timeout: number, consume: boolean, maxBytes = Infinity, wire = false, first = false) {
    check(!this.#busy, 'Concurrent change stream read')
    this.#busy = true
    const registry = this.#journal.operations
    const op =
      !wire && timeout > 0
        ? registry.begin({
            aggregate: this.coll ?? 1,
            pipeline: [{ $changeStream: this.options }, ...this.stages],
            $db: this.cluster ? 'admin' : this.db,
          })
        : undefined
    if (op)
      op.interrupt = () => {
        void this.close()
      }
    try {
      const filled = await this.#fill(timeout, first)
      check(!op?.interrupted, 'Operation was interrupted', 11601)
      if (!filled || this.closed) return null
      const { rows, invalidate, split } = this.#buffer!
      const row = rows.at(-1)!
      if (maxBytes !== Infinity && calculateObjectSize(row) > maxBytes) return null
      if (!consume) return row as T
      const result = clone(row) as T
      rows.pop()
      this.#fragmentToken = split ? row._id._data : undefined
      if (!rows.length) {
        this.#position++
        this.#invalidate = invalidate
        this.#closed = invalidate
        this.#buffer = undefined
      }
      return result
    } catch (error) {
      this.#closed = true
      throw error
    } finally {
      if (op) registry.end(op)
      this.#busy = false
    }
  }
  [wireRead](timeout: number, maxBytes: number, first: boolean) {
    return this.#take(timeout, true, maxBytes, true, first)
  }
  next() {
    return this.#take(Infinity, true)
  }
  tryNext(timeout = 0, maxBytes = Infinity) {
    check(Number.isSafeInteger(timeout) && timeout >= 0, 'Invalid stream timeout')
    return this.#take(timeout, true, maxBytes)
  }
  async hasNext() {
    return (await this.#take(Infinity, false)) !== null
  }
  async close() {
    this.#closed = true
    this.#buffer = undefined
    this.#page.length = 0
    this.#wake?.()
  }
  async *[Symbol.asyncIterator]() {
    try {
      for (let row; (row = await this.next()) !== null;) yield row
    } finally {
      await this.close()
    }
  }
}
