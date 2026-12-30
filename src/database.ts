import {
  expectUUID,
  CollectionUUIDMismatch,
  uuidTarget,
  readByUUID,
  type CollectionIdentity,
} from './catalog/collection-uuid.js'
import {
  metadataCatalog,
  metadataOptions,
  validateMetadata,
  type ValidateDBMetadataOptions,
} from './commands/api-metadata.js'
import { naturalRows } from './catalog/clustered.js'
import { GridFSBucket, type GridFSBucketOptions } from './storage/gridfs.js'
import type {
  QueryStatsConfiguration,
  QueryStatsEntry,
  QueryStatsOptions,
} from './query/query-stats.js'
import {
  analyzeKey,
  type AnalyzeShardKeyOptions,
  type AnalyzeShardKeyResult,
  type ShardKeyPattern,
} from './sharding/analyze-shard-key.js'
import {
  analysisRouting,
  analysisCatalog,
  removeAnalyzers,
  analysisNamespace,
  configureAnalyzer,
  captureSamples,
  appendSamples,
  listSamples,
  type QueryAnalysis,
  type QueryAnalyzerOptions,
  type SampledQuery,
} from './query/query-sampling.js'
import {
  catalogRoots,
  type CatalogRoots,
  type ListClusterCatalogOptions,
  type ClusterCatalogEntry,
} from './cluster/cluster-catalog.js'
import { replicaCatalog, type ApplyReplica } from './replication/replication.js'
import { databaseHash, type DbHashOptions } from './storage/db-hash.js'
import { rangeCollection } from './query/planning/range-stats.js'
import {
  backupLock,
  type FsyncResult,
  type FsyncOptions,
  type FsyncLockResult,
} from './storage/backup.js'
import {
  validateCommand,
  validationSnapshot,
  validateCollection,
  type ValidationSnapshot,
  type ValidationContext,
  type ValidateOptions,
} from './catalog/validate.js'
import {
  aggregationMemory,
  AggregationMemory,
  type AggregationLimits,
} from './aggregation/aggregation-memory.js'
import {
  retryCollection,
  retryRegistry,
  type RetryBatch,
  type WriteKind,
} from './write/retry-writes.js'
import {
  readPoint,
  parseConcern,
  type ReadPoint,
  type SnapshotHistoryOptions,
} from './replication/read-concern.js'
import {
  operationRegistry,
  type CurrentOperation,
  type CurrentOpOptions,
  type ReadRequest,
  type Operations,
} from './operations.js'
import {
  identify,
  parseSettings,
  revise,
  type SettingsTarget,
  type QuerySettings,
  type QueryConfiguration,
} from './query/query-settings.js'
import { embeddedSession } from './write/embedded-session.js'
import {
  SessionCache,
  killFilter,
  sessionCache,
  sessionDatabase,
  ensureSessionCollection,
  timeoutMinutes,
  type SessionId,
  type SessionRecord,
} from './write/sessions.js'
import { checkBatch, continueBatch, type BatchSource } from './batch-source.js'
import {
  moveCollection,
  parseRename,
  renameLocal,
  renameWithin,
  type RenameOptions,
  type RenameRequest,
} from './catalog/rename.js'
import {
  listDatabases,
  listCollections,
  restoreViews,
  updateViews,
  type ListDatabasesOptions,
  type ListCollectionsOptions,
  type CollectionName,
  type CollectionInfo,
} from './catalog/catalog.js'
import {
  TransactionWrites,
  transactionIdentity,
  transactionReadConcern,
  type ClientTransactionOptions,
  type TransactionIdentity,
} from './write/transaction-state.js'
import {
  databaseStats,
  mountedDatabase,
  statsContext,
  type DatabaseStatsOptions,
} from './aggregation/window/statistics.js'
import { constants, variables } from './query/options.js'
import { now } from './metrics.js'
import { resizeCapped, type CappedLimit } from './catalog/capped.js'
import { timeSeries } from './timeseries/timeseries.js'
import {
  CommitQueue,
  openStorage,
  type StorageOptions,
  type SnapshotStorage,
} from './storage/persistence.js'
import { modifyIndex, type ModifyCollectionOptions } from './commands/collmod.js'
import { expired, hasTTL, interval, type TTLStats } from './catalog/ttl.js'
import {
  ChangeStream,
  created,
  Journal,
  type ChangeEvent,
  type SplitChangeEvent,
  type SplitPipeline,
  type ChangeStreamOptions,
  type History,
  type HistoryOptions,
  type Mutation,
} from './change-streams/changes.js'
import { bucketSource, documents } from './catalog/views.js'
import { aggregate, type AggregateOptions } from './aggregation/aggregate.js'
import type { Doc } from './values.js'
import { type Binary, Long, type ObjectId, type UUID } from './bson/bson.js'
import { Collection, CollectionReader, type CollectionOptions } from './catalog/collection.js'
import { Cursor } from './query/cursor.js'
import {
  type State,
  addIndex,
  findById,
  erase,
  store,
  select,
  table,
  copyTable,
  configure,
  type CreateOptions,
  type Table,
} from './indexes/indexes.js'
import { check, clone, equal, numeric } from './values.js'

export interface MemoryOptions {
  pipelineLengthLimit?: number
  maxBSONDepth?: number
  allowDiskUseByDefault?: boolean
  aggregationLimits?: AggregationLimits
  ttlMonitorIntervalMS?: number
  databaseName?: string
  changeHistory?: HistoryOptions
  snapshotHistory?: SnapshotHistoryOptions
}
export interface OpenOptions extends MemoryOptions, StorageOptions {}
interface SharedClient {
  readonly storage: SnapshotStorage
  databases: Map<string, MongoDB>
  memory: AggregationMemory
  sessions: SessionCache
  outputPrimary?: (name: string) => MongoDB
  writeEpoch(): number
  journal: Journal
  queue: CommitQueue
  db(name: string): MongoDB
  assertClientOpen(): void
  publish(
    prepared: Map<string, State>,
    batches: Mutation[][],
    settings?: QueryConfiguration[],
    retry?: RetryBatch,
    analysis?: QueryAnalysis,
  ): Promise<void>
}
function catalogChange(change: Mutation) {
  return [
    'create',
    'createIndexes',
    'dropIndexes',
    'modify',
    'drop',
    'rename',
    'dropDatabase',
  ].includes(change.operationType)
}
interface WriteOptions extends CollectionIdentity {
  createEmpty?: boolean
  dropIndexes?: boolean
}
type Maintenance<T> = { changed: boolean; value: T }
export interface Access {
  constants(): ReturnType<typeof constants>
  databaseName: () => string
  inTransaction: () => boolean
  waitForChange(
    name: string,
    expected: Table | undefined,
    timeout: number,
    signal: AbortSignal,
  ): Promise<void>
  watch<R extends Doc>(
    coll: string | undefined,
    stages: Doc[],
    options: ChangeStreamOptions,
    cluster?: boolean,
    explain?: boolean,
  ): ChangeStream<R>
  snapshotSession?: boolean
  session?: SessionId
  retry?: RetryBatch
  track?(cursor: Cursor): void
  operationTime(): import('./bson/bson.js').Timestamp
  operations(): Operations
  catalogRoots(): CatalogRoots
  querySettings(): readonly QueryConfiguration[]
  sampledQueries(ns?: string): SampledQuery[]
  sampling(coll: string): boolean
  sampleQueries(commands: Doc[], result: Doc): Promise<void> | undefined
  sessions(implicit: boolean, uids: Binary[], limit: number): SessionRecord[]
  read<T>(fn: (state: State) => T, request?: ReadRequest): Promise<T>
  maintain<T>(fn: (state: State) => Maintenance<T> | Promise<Maintenance<T>>): Promise<T>
  write<T>(
    name: string,
    fn: (target: Table, state: State) => T,
    options?: WriteOptions,
    retry?: RetryBatch,
  ): Promise<T>
  output<T>(
    db: string | undefined,
    explain: boolean,
    fn: (source: State, destination: State, changes?: Mutation[]) => T,
    request?: ReadRequest,
  ): Promise<T>
  rename(name: string, to: string, options: RenameOptions): Promise<void>
  drop(name: string, options?: CollectionIdentity): Promise<boolean>
}
function dropped(changes: Mutation[], coll: string, t: Table) {
  if (t.series) changes.push({ coll, operationType: 'drop', nsType: 'timeseries' })
  else if (t.options.viewOn) changes.push({ coll, operationType: 'drop', nsType: 'view' })
  else
    changes.push(
      { coll, operationType: 'drop', collectionUUID: t.uuid },
      { coll, operationType: 'invalidate' },
    )
}
export interface GroupTransaction {
  db(name?: string): MongoDB
  commit(): Promise<void>
  abort(): Promise<void>
}
export function checkDatabaseName(name: string) {
  check(
    typeof name === 'string' && name.length && !/[.\0\/ "$]/.test(name),
    'Invalid database name',
    73,
  )
}
export const beginSessionTransaction = Symbol('beginSessionTransaction')
export const createGroup = Symbol('createGroup')
export const databaseCatalog = Symbol('databaseCatalog')
export type DatabaseGroup = ReturnType<(typeof MongoDB)[typeof createGroup]>
export class MongoDB {
  #state: State = new Map()
  #publishing = 0
  #pending: Promise<void> = Promise.resolve()
  #closed = false
  readonly [aggregationMemory]: AggregationMemory
  readonly databaseName: string
  readonly #journal: Journal
  readonly #shared?: SharedClient
  readonly #queue: CommitQueue
  #staged?: Mutation[]
  #sessionBase?: State
  #groupWrite?: { writes: TransactionWrites; base: State; current: () => State }
  #interval: number
  #timer?: ReturnType<typeof setTimeout>
  #monitorBusy = false
  #ttl: TTLStats = { passes: 0, subPasses: 0, deletedDocuments: 0, failures: 0 }

  private constructor(
    private readonly storage?: SnapshotStorage,
    options: MemoryOptions = {},
    shared?: SharedClient,
  ) {
    this[aggregationMemory] =
      shared?.memory ??
      new AggregationMemory(
        options.aggregationLimits,
        options.allowDiskUseByDefault,
        options.pipelineLengthLimit,
        options.maxBSONDepth,
      )
    this.#interval = interval(options.ttlMonitorIntervalMS)
    this.databaseName = options.databaseName ?? 'test'
    this.#shared = shared
    this[sessionCache] = shared?.sessions ?? new SessionCache()
    this.#journal =
      shared?.journal ??
      new Journal(options.changeHistory, options.snapshotHistory, this[aggregationMemory])
    this.#queue = shared?.queue ?? new CommitQueue(this.#journal.operations)
    if (storage) this.#queue.backup.reserve = storage.reserve
  }
  static memory(options: MemoryOptions = {}) {
    return new MongoDB(undefined, options)
  }
  static [catalogRoots](databases: Map<string, MongoDB>): CatalogRoots {
    return new Map(Array.from(databases, ([name, db]) => [name, db.#state]))
  }
  static [databaseCatalog](databases: Map<string, MongoDB>, options: ListDatabasesOptions) {
    // Read all committed roots in the same turn. A pending save can only
    // publish before or after this snapshot of the catalog.
    return listDatabases(
      Array.from(databases, ([name, db]) => [name, db.#state]),
      options,
    )
  }
  static [createGroup](
    limits?: HistoryOptions,
    ttlMonitorIntervalMS?: number,
    snapshotOptions?: SnapshotHistoryOptions,
    aggregationLimits?: AggregationLimits,
    allowDiskUseByDefault?: boolean,
    pipelineLengthLimit?: number,
    maxBSONDepth?: number,
  ) {
    let delay = interval(ttlMonitorIntervalMS)
    const memory = new AggregationMemory(
      aggregationLimits,
      allowDiskUseByDefault,
      pipelineLengthLimit,
      maxBSONDepth,
    )
    const journal = new Journal(limits, snapshotOptions, memory)
    const databases = new Map<string, MongoDB>()
    const queue = new CommitQueue(journal.operations)
    let storage: SnapshotStorage
    let closing: Promise<void> | undefined
    function assertClientOpen() {
      check(!closing && !journal.closed, 'Client closed', 91)
    }
    function db(name: string) {
      assertClientOpen()
      return acquire(name)
    }
    function acquire(name: string): MongoDB {
      let instance = databases.get(name)
      if (!instance) {
        instance = new MongoDB(
          undefined,
          { databaseName: name, ttlMonitorIntervalMS: delay },
          shared,
        )
        databases.set(name, instance)
      }
      return instance
    }
    const followers = new Set<ApplyReplica>()
    let secondary = false
    let privateLocal = false
    let epoch = 0
    function subscribe(apply: ApplyReplica) {
      assertClientOpen()
      const roots = new Map([...databases].map(([name, root]) => [name, root.#state]))
      apply(roots, { ...journal.current, operationTime: journal.time }, true)
      followers.add(apply)
      return () => {
        followers.delete(apply)
      }
    }
    function monitor(value: number) {
      delay = secondary ? 0 : interval(value)
      for (const db of databases.values()) if (!db.#closed) db.ttlMonitorIntervalMS = delay
    }
    // Reject work that has not reached storage. A save already in progress
    // must publish to its followers before the new primary can take ownership.
    async function demote() {
      const intervalMS = delay
      epoch++
      secondary = true
      monitor(0)
      await queue.backup.close()
      await Promise.all([...active].map((abort) => abort()))
      await queue.pending
      return intervalMS
    }
    function detachStorage() {
      check(secondary, 'Demote the primary before transferring storage')
      const source = storage
      storage = undefined
      queue.backup.reserve = undefined
      return source
    }
    function promote(source: SnapshotStorage, intervalMS: number) {
      assertClientOpen()
      check(!storage, 'Target already owns storage')
      storage = source
      queue.backup.reserve = storage?.reserve
      shared.outputPrimary = undefined
      // A transferred checkpoint can include several sessions since the last publication.
      journal.retries.restore(journal.current.retries)
      secondary = false
      monitor(intervalMS)
    }
    const fork = replicaCatalog()
    function receiver(primary: (name: string) => MongoDB): ApplyReplica {
      assertClientOpen()
      secondary = true
      shared.outputPrimary = primary
      monitor(0)
      return (roots, history, initial) => {
        if (
          initial &&
          journal.current.id === history.id &&
          journal.time.equals(history.operationTime!)
        )
          return
        const before = new Map<string, State>()
        const after = new Map<string, State>()
        for (const [name, state] of roots) {
          if (name === 'local') continue
          const target = acquire(name)
          before.set(name, target.#state)
          const next = fork(state)
          after.set(name, next)
          target.#state = next
        }
        journal.publish(history, initial ? undefined : before, after)
      }
    }
    // A process replica decodes an entire client image before the commit
    // decision. Publication must also clear databases omitted by encodeClient.
    function prepareReplica(
      states: Map<string, State>,
      history: History,
      sharedTrees = false,
      rollback = false,
    ) {
      assertClientOpen()
      check(secondary, 'Expected a secondary', 95)
      for (const [name, state] of states) {
        checkDatabaseName(name)
        if (!sharedTrees) restoreViews(state, name)
      }
      const next = journal.prepare([], history)
      return () => {
        check(secondary, 'Expected a secondary', 95)
        const before = new Map<string, State>()
        for (const [name, root] of databases)
          if (name !== 'local' && root.#state !== states.get(name)) before.set(name, root.#state)
        for (const name of before.keys()) if (!states.has(name)) states.set(name, new Map())
        for (const [name, state] of states) {
          const root = acquire(name)
          if (root.#state === state) continue
          if (!before.has(name)) before.set(name, root.#state)
          // Disk images rebuild the indexes. Preserve local usage counters
          // only while the same collection and index definitions survive.
          for (const [key, table] of state) {
            const old = root.#state.get(key)
            if (!old || old === table || !equal(old.uuid, table.uuid)) continue
            table.metrics = old.metrics
            for (const [indexName, index] of table.indexes) {
              const previous = old.indexes.get(indexName)
              if (previous && equal(previous.spec, index.spec)) index.usage = previous.usage
            }
          }
          root.#state = state
        }
        // Checkpoints replace whole trees. Deltas retain unmodified nodes.
        journal.publish(next, rollback ? undefined : before, sharedTrees ? states : undefined)
      }
    }
    async function publish(
      prepared: Map<string, State>,
      batches: Mutation[][],
      settings?: QueryConfiguration[],
      retry?: RetryBatch,
      analysis?: QueryAnalysis,
    ) {
      check(!secondary, 'not primary', 10107)
      let history = journal.prepareCommit(
        batches.map((batch) =>
          batch.filter((change) => !change.internal && !(privateLocal && change.db === 'local')),
        ),
        retry?.record(),
      )
      if (settings) history = { ...history, querySettings: settings }
      if (analysis) history = { ...history, queryAnalysis: analysis }
      if (journal.routing && history.queryAnalysis) {
        const removed = new Set<string>()
        for (const batch of batches)
          for (const m of batch) {
            if (m.operationType === 'drop' || m.operationType === 'rename')
              removed.add(m.db + '.' + m.coll)
            if (m.operationType === 'dropDatabase')
              for (const a of history.queryAnalysis.analyzers)
                if (a._id.startsWith(m.db + '.')) removed.add(a._id)
          }
        if (removed.size) history.queryAnalysis = removeAnalyzers(history.queryAnalysis, removed)
      }
      let durabilityError
      if (storage) {
        const states = new Map([...databases].map(([name, root]) => [name, root.#state]))
        for (const [name, state] of prepared) states.set(name, state)
        durabilityError = await storage.save(states, history)
      }
      // Readers see all affected roots and their shared resume position in
      // the same turn, after the adapter has accepted the complete snapshot.
      const before = new Map<string, State>()
      for (const [name, state] of prepared) {
        const db = acquire(name)
        before.set(name, db.#state)
        db.#state = state
      }
      journal.publish(history, before, prepared)
      for (const apply of followers) apply(prepared, history, false)
      if (batches.some((batch) => batch.some(catalogChange)))
        for (const name of prepared.keys()) acquire(name).#refreshTTL()
      if (durabilityError && retry) retry.defer(journal.retries, durabilityError)
      else if (durabilityError) throw durabilityError
    }
    const shared: SharedClient = {
      get storage() {
        return storage
      },
      databases,
      memory,
      sessions: new SessionCache(),
      writeEpoch() {
        check(!secondary, 'not primary', 10107)
        return epoch
      },
      journal,
      queue,
      publish,
      db,
      assertClientOpen,
    }
    async function load(source: string | StorageOptions) {
      await loadStore(await openStorage(source, true))
    }
    async function loadStore(adapter: SnapshotStorage, localOnly = false) {
      storage = adapter
      privateLocal = localOnly
      queue.backup.reserve = storage?.reserve
      try {
        const image = await storage?.load()
        if (!image) return
        const { states, history } = image
        for (const [name, state] of states) {
          checkDatabaseName(name)
          restoreViews(state, name)
          acquire(name).#state = state
        }
        journal.publish(journal.prepare([], history))
        for (const root of databases.values()) root.#refreshTTL()
      } catch (error) {
        await close()
        throw error
      }
    }
    function close() {
      if (!closing)
        closing = (async () => {
          await queue.backup.close()
          await Promise.all([...active].map((abort) => abort()))
          await queue.pending
          journal.close()
          await Promise.all([...databases.values()].map((root) => root.close()))
          await storage?.close()
        })()
      return closing
    }
    const active = new Set<() => Promise<void>>()
    async function beginTransaction(
      options: ClientTransactionOptions = {},
      identity = transactionIdentity(),
    ): Promise<GroupTransaction> {
      const level = transactionReadConcern(options)
      assertClientOpen()
      check(!secondary, 'not primary', 10107)
      await (queue.backup.readable ?? queue.pending)
      assertClientOpen()
      check(!secondary, 'not primary', 10107)
      // Take every snapshot at one instant, including databases first read
      // much later in the transaction. Unopened namespaces start out empty.
      const time = journal.time
      const bases = new Map([...databases].map(([name, root]) => [name, root.#state]))
      const writes = new TransactionWrites(identity, level)
      const participants = new Map<string, MongoDB>()
      let ended = false
      function assertActive() {
        check(!ended && !writes.failed, 'Transaction ended', 251)
        assertClientOpen()
      }
      function open(name = 'test') {
        assertActive()
        checkDatabaseName(name)
        check(name !== 'local' && name !== 'config', 'Database unavailable in transaction', 263)
        let participant = participants.get(name)
        if (!participant) {
          const parent = databases.get(name)
          if (parent) parent.#assertOpen()
          const base = bases.get(name) ?? new Map()
          bases.set(name, base)
          participant = MongoDB.memory({ databaseName: name, ttlMonitorIntervalMS: 0 })
          participant.#state = base
          participant.#access.constants = () => journal.clock(time)
          participant.#access.operationTime = () => time
          participant.#access.querySettings = () => journal.current.querySettings ?? []
          participant.#staged = writes.changes
          participant.#groupWrite = {
            writes,
            base,
            current: () => {
              const live = databases.get(name)
              return live ? live.#state : base
            },
          }
          participants.set(name, participant)
        }
        return participant
      }
      async function finish() {
        ended = true
        active.delete(abort)
        await Promise.all([...participants.values()].map((participant) => participant.close()))
      }
      async function abort() {
        if (!ended) await finish()
      }
      async function commit() {
        check(!ended, 'Transaction ended', 251)
        assertClientOpen()
        const finished = finish()
        return queue.run(async () => {
          await finished
          check(!writes.failed, 'Transaction aborted', 251)
          if (!writes.changes.length) return
          const prepared = new Map<string, State>()
          for (const [name, participant] of participants) {
            const base = bases.get(name)!
            if (participant.#state === base) continue
            const parent = databases.get(name)
            check(!parent || !parent.#closed, 'Database closed', 91)
            prepared.set(
              name,
              writes.merge(name, base, parent ? parent.#state : base, participant.#state),
            )
          }
          await publish(prepared, [writes.changes])
        })
      }
      active.add(abort)
      return { db: open, commit, abort }
    }
    return {
      journal,
      beginTransaction,
      subscribe,
      receiver,
      prepareReplica,
      limitChangeStreams(time: () => import('./bson/bson.js').Timestamp) {
        journal.committedTime = time
        return () => {
          for (const wake of journal.waiters) wake()
        }
      },
      databases,
      async fsync(options: FsyncOptions) {
        assertClientOpen()
        return queue.backup.flush(shared, queue.pending, options)
      },
      async fsyncUnlock() {
        assertClientOpen()
        return queue.backup.unlock()
      },
      async renameCollection(request: RenameRequest) {
        assertClientOpen()
        const { from, to } = request
        if (from.db === to.db) return db(from.db)[renameLocal](request)
        return queue.run(async () => {
          const origin = databases.get(from.db),
            destination = databases.get(to.db)
          check(origin, 'Source collection does not exist', 26)
          check(!origin.#closed && (!destination || !destination.#closed), 'Database closed', 91)
          const left = new Map(origin.#state),
            right = new Map(destination ? destination.#state : undefined)
          const { batches, error } = moveCollection(left, right, request)
          const prepared: Map<string, State> = error
            ? new Map()
            : new Map([
                [from.db, left],
                [to.db, right],
              ])
          await publish(prepared, batches)
          if (error) throw error
        })
      },
      validateDBMetadata(input: ValidateDBMetadataOptions) {
        assertClientOpen()
        const options = metadataOptions(input)
        return validateMetadata(metadataCatalog(MongoDB[catalogRoots](databases), options), options)
      },
      listDatabases(options: ListDatabasesOptions) {
        assertClientOpen()
        return MongoDB[databaseCatalog](databases, options)
      },
      setIntervalMS: monitor,
      demote,
      detachStorage,
      promote,
      db,
      watch<R extends Doc = ChangeEvent>(stages: Doc[] = [], options: ChangeStreamOptions = {}) {
        assertClientOpen()
        return new ChangeStream<R>(
          journal,
          '',
          undefined,
          clone(stages),
          clone(options),
          (coll, id, name) => {
            const database = databases.get(name)
            return database
              ? select(journal.committedState(name, database.#state).get(coll), { _id: id }).rows[0]
              : undefined
          },
          true,
        )
      },
      load,
      loadStore,
      mountPartitions(states: Map<string, State>) {
        assertClientOpen()
        for (const [name, state] of states) {
          checkDatabaseName(name)
          restoreViews(state, name)
          acquire(name)
        }
        for (const [name, root] of databases) root.#state = states.get(name) ?? new Map()
      },
      close,
    }
  }
  static async open(source: string | OpenOptions = ':memory:'): Promise<MongoDB> {
    const storage = await openStorage(source)
    try {
      const db = new MongoDB(storage, typeof source === 'string' ? {} : source)
      const image = await storage?.load()
      if (image) {
        const { states, history } = image
        const state = new Map(states.get(''))
        const catalog = state.get('system.views')
        if (catalog) state.set('system.views', copyTable(catalog))
        restoreViews(state, db.databaseName)
        db.#state = state
        if (history) db.#journal.publish(db.#journal.prepare([], history))
      }
      db.#refreshTTL()
      return db
    } catch (e) {
      await storage?.close()
      throw e
    }
  }
  get operationTime() {
    return clone(this.#access.operationTime())
  }
  get changeStreamStats() {
    return { ...this.#journal.metrics }
  }
  get ttlStats(): Readonly<TTLStats> {
    return { ...this.#ttl }
  }
  get ttlMonitorIntervalMS() {
    return this.#interval
  }
  set ttlMonitorIntervalMS(value: number) {
    this.#assertOpen()
    this.#interval = interval(value)
    this.#refreshTTL(true)
  }
  #refreshTTL(reset = false) {
    const enabled = !this.#closed && !this.#staged && this.#interval > 0 && hasTTL(this.#state)
    if (this.#timer !== undefined && (reset || !enabled)) {
      clearTimeout(this.#timer)
      this.#timer = undefined
    }
    if (!enabled || this.#timer !== undefined || this.#monitorBusy) return
    this.#timer = setTimeout(async () => {
      this.#timer = undefined
      this.#monitorBusy = true
      try {
        await this.#expire(new Date(), true)
      } catch {
        // The public counters retain the error and the next pass retries it.
      } finally {
        this.#monitorBusy = false
        this.#refreshTTL()
      }
    }, this.#interval)
    this.#timer.unref?.()
  }
  async runTTLPass(now = new Date()) {
    return this.#expire(now, false)
  }
  async #expire(now: Date, automatic: boolean) {
    this.#assertOpen()
    check(!this.#staged, 'TTL cleanup runs outside transactions', 263)
    check(now instanceof Date && Number.isFinite(+now), 'Expected a valid TTL pass date')
    const time = +now
    let deletedCount = 0
    try {
      for (;;) {
        const batch = await this.#commit((state, changes) => {
          // A timer can queue behind a slow durable drop or a monitor shutdown.
          if (automatic && (this.#closed || !this.#interval || !hasTTL(state))) return
          let more = false
          for (const [coll, prev] of state) {
            let target: Table | undefined
            let count = 0
            let previousBucket: string | undefined
            for (const id of expired(prev, time)) {
              if (!target) {
                target = copyTable(prev)
                state.set(coll, target)
                target.record = (event) =>
                  changes.push({
                    ...event,
                    coll,
                    collectionUUID: prev.uuid,
                    internal: !!prev.series,
                  })
              }
              const row = target.docs.get(id)
              if (!row) continue
              // Bound work per collection so other writers can run between snapshots.
              const bucket = prev.series?.position(row).bucket
              if (count >= 4096 && (!bucket || bucket !== previousBucket)) {
                more = true
                break
              }
              previousBucket = bucket
              erase(target, row)
              count++
            }
            if (target) delete target.record
          }
          return { more, deleted: changes.length }
        })
        if (!batch) return { deletedCount }
        this.#ttl.deletedDocuments += batch.deleted
        this.#ttl.subPasses++
        deletedCount += batch.deleted
        if (!batch.more) break
        await new Promise<void>((resolve) => setTimeout(resolve, 0))
        if (this.#closed) return { deletedCount }
      }
      this.#ttl.passes++
      return { deletedCount }
    } catch (error) {
      this.#ttl.failures++
      this.#ttl.lastError = error instanceof Error ? error.message : String(error)
      throw error
    }
  }
  #assertOpen() {
    check(!this.#closed, 'Database closed', 91)
    this.#shared?.assertClientOpen()
    check(!this.#groupWrite?.writes.failed, 'Transaction aborted', 251)
  }
  #commit<T>(
    change: (next: State, changes: Mutation[]) => T | Promise<T>,
    retry?: RetryBatch,
  ): Promise<T> {
    this.#assertOpen()
    const epoch = this.#shared?.writeEpoch()
    const execute = async () => {
      check(epoch === this.#shared?.writeEpoch(), 'Primary changed during write', 10107)
      const next = new Map(this.#state)
      const changes: Mutation[] = []
      if (retry) await retry.begin(this.#journal.retries)
      const pending = change(next, changes)
      const value = pending instanceof Promise ? await pending : pending
      if (pending instanceof Promise)
        check(epoch === this.#shared?.writeEpoch(), 'Primary changed during write', 10107)
      if (!changes.length) return value
      updateViews(next, this.databaseName, changes)
      if (this.#staged) {
        if (this.#groupWrite) {
          const { writes, base, current } = this.#groupWrite
          writes.stage(this.databaseName, base, current(), changes)
        } else for (const mutation of changes) this.#staged.push(mutation)
        this.#state = next
        return value
      }
      if (this.#shared) {
        for (const change of changes) change.db = this.databaseName
        await this.#shared.publish(
          new Map([[this.databaseName, next]]),
          [changes],
          undefined,
          retry,
        )
        return value
      }
      const history = this.#journal.prepareCommit(
        [changes.filter((change) => !change.internal)],
        retry?.record(),
      )
      const durabilityError = this.storage
        ? await this.storage.save(new Map([['', next]]), history)
        : undefined
      const previous = this.#state
      this.#state = next
      this.#journal.publish(
        history,
        new Map([[this.databaseName, previous]]),
        new Map([[this.databaseName, next]]),
      )
      if (changes.some(catalogChange)) this.#refreshTTL()
      if (durabilityError && retry) retry.defer(this.#journal.retries, durabilityError)
      else if (durabilityError) throw durabilityError
      return value
    }
    return this.#enqueue(execute)
  }
  #enqueue<T>(execute: () => Promise<T>) {
    this.#publishing++
    const result = this.#queue.run(execute, (failed) => {
      this.#publishing--
      if (failed && this.#groupWrite) this.#groupWrite.writes.failed = true
    })
    // Readers and the following writer subscribe to the same promise, in order.
    this.#pending = this.#queue.pending
    return result
  }
  watch(
    stages: SplitPipeline,
    options?: ChangeStreamOptions,
  ): ChangeStream<SplitChangeEvent<ChangeEvent>>
  watch<R extends Doc = ChangeEvent>(stages?: Doc[], options?: ChangeStreamOptions): ChangeStream<R>
  watch<R extends Doc = ChangeEvent>(stages: Doc[] = [], options: ChangeStreamOptions = {}) {
    return this.watchNamespace<R>(undefined, stages, options)
  }
  watchNamespace<R extends Doc = ChangeEvent>(
    coll: string | undefined,
    stages: Doc[],
    options: ChangeStreamOptions = {},
    database = this.databaseName,
    cluster = false,
    explain = false,
  ) {
    this.#assertOpen()
    check(!this.#staged, 'Change streams cannot run inside a transaction', 263)
    if (coll !== undefined) {
      this.collection(coll)
      check(
        !this.#state.get(coll)?.options.viewOn && !this.#state.get(coll)?.series,
        'Cannot watch a view or time-series collection',
        166,
      )
    }
    return new ChangeStream<R>(
      this.#journal,
      database,
      coll,
      clone(stages),
      clone(options),
      (name, id, db) => {
        const source = cluster && this.#shared ? this.#shared.db(db) : this
        return select(
          source.#journal.committedState(source.databaseName, source.#state).get(name),
          { _id: id },
        ).rows[0]
      },
      cluster,
      () => this.#closed,
      cluster ? undefined : this.databaseName,
      explain,
    )
  }
  get [retryRegistry]() {
    return this.#journal.retries
  }
  get [operationRegistry]() {
    return this.#journal.operations
  }
  currentOperations(options: CurrentOpOptions = {}) {
    return this.aggregate<CurrentOperation>([{ $currentOp: options }], {
      [mountedDatabase]: 'admin',
    })
  }
  async currentOp(filter: Doc = {}) {
    this.#assertOpen()
    check(!this.#staged, 'Operation inspection requires a separate operation', 263)
    const registry = this[operationRegistry]
    const op = registry.begin({ currentOp: 1, ...filter, $db: 'admin' })
    try {
      return registry.current(op.cmd)
    } finally {
      registry.end(op)
    }
  }
  async killOp(opid: number | Long) {
    this.#assertOpen()
    check(!this.#staged, 'Operation cancellation requires a separate operation', 263)
    return this[operationRegistry].kill(opid)
  }
  async setQuerySettings(target: SettingsTarget, settings: QuerySettings) {
    const record = await this.#updateSettings(target, parseSettings(settings))
    return clone(record!)
  }
  async removeQuerySettings(target: SettingsTarget) {
    await this.#updateSettings(target)
  }
  async analyzeShardKey(
    collection: string,
    key: ShardKeyPattern,
    options: AnalyzeShardKeyOptions = {},
  ): Promise<AnalyzeShardKeyResult> {
    this.#assertOpen()
    check(!this.#staged, 'Shard key analysis requires a separate operation', 263)
    analysisNamespace(this.databaseName + '.' + collection)
    const sharded = !!Reflect.get(options, analysisRouting)
    return this.#access.read((state) =>
      analyzeKey(state.get(collection), key, options, this.#journal.current.queryAnalysis, sharded),
    )
  }
  configureQueryAnalyzer(collection: string, options: QueryAnalyzerOptions) {
    this.#assertOpen()
    check(!this.#staged, 'Configuring sampling requires a separate operation', 263)
    const ns = this.databaseName + '.' + collection
    analysisNamespace(ns)
    const input = clone(options)
    return this.#enqueue(async () => {
      const { analysis, result } = configureAnalyzer(
        this.#journal.current.queryAnalysis,
        ns,
        this.#state.get(collection),
        input,
      )
      if (analysis) await this.#saveAnalysis(analysis)
      return result
    })
  }
  configureQueryStats(options: QueryStatsConfiguration) {
    this.#assertOpen()
    check(!this.#staged, 'Configure query statistics outside a transaction', 263)
    this.#journal.operations.queryStats.configure(options)
  }
  queryStats(options: QueryStatsOptions = {}) {
    return this.aggregate<QueryStatsEntry>([{ $queryStats: options }], {
      [mountedDatabase]: 'admin',
    })
  }
  listSampledQueries(options: { namespace?: string } = {}) {
    return this.aggregate<SampledQuery>([{ $listSampledQueries: options }], {
      [mountedDatabase]: 'admin',
    })
  }
  async #saveAnalysis(analysis: QueryAnalysis) {
    if (this.#shared) return this.#shared.publish(new Map(), [], undefined, undefined, analysis)
    const history = { ...this.#journal.prepareCommit([]), queryAnalysis: analysis }
    const error = await this.storage?.save(new Map([['', this.#state]]), history)
    this.#journal.publish(history, new Map())
    if (error) throw error
  }
  #sample(commands: Doc[], result: Doc) {
    const current = this.#journal.current.queryAnalysis
    if (!current || this.#staged || this.#journal.routing || this.#queue.backup.gate) return
    const batch = commands.flatMap((cmd) =>
      captureSamples(
        current,
        cmd,
        this.databaseName,
        this.#state.get(cmd[Object.keys(cmd)[0]]),
        result,
      ),
    )
    if (!batch.length) return
    // Sampling is best effort. The user operation has already succeeded.
    return this.#enqueue(async () => {
      const next = appendSamples(this.#journal.current.queryAnalysis, batch)
      if (next) await this.#saveAnalysis(next)
    }).catch(() => {})
  }
  listClusterCatalog(options: ListClusterCatalogOptions = {}) {
    return this.aggregate<ClusterCatalogEntry>([{ $listClusterCatalog: options }])
  }
  querySettings(options: { showDebugQueryShape?: boolean } = {}) {
    return this.aggregate<QueryConfiguration>([{ $querySettings: options }])
  }
  #updateSettings(target: SettingsTarget, patch?: ReturnType<typeof parseSettings>) {
    this.#assertOpen()
    check(!this.#staged, 'Query settings require a separate operation', 263)
    const input = clone(target)
    return this.#enqueue(async () => {
      const current = this.#journal.current
      const { rows, record } = revise(
        current.querySettings ?? [],
        await identify(input, !patch, this.#access.constants()),
        patch,
      )
      if (!patch && rows.length === (current.querySettings?.length ?? 0)) return
      // Metadata shares the snapshot's commit boundary and leaves resume positions intact.
      if (this.#shared) await this.#shared.publish(new Map(), [], rows)
      else {
        const history = { ...this.#journal.prepareCommit([]), querySettings: rows }
        const error = await this.storage?.save(new Map([['', this.#state]]), history)
        this.#journal.publish(history, new Map())
        if (error) throw error
      }
      return record
    })
  }
  [analysisCatalog](name: string) {
    const db = MongoDB.memory({ databaseName: 'config', ttlMonitorIntervalMS: 0 })
    const metadata = this.#journal.current.queryAnalysis
    if (metadata) {
      const t = table()
      const rows = name === 'queryAnalyzers' ? metadata.analyzers : listSamples(metadata)
      for (const row of rows) store(t, row)
      db.#state.set(name, t)
    }
    return db
  }
  readonly [sessionCache]: SessionCache
  #config?: MongoDB;
  [sessionDatabase](): MongoDB {
    if (this.databaseName === 'config') return this
    return (
      this.#shared?.db('config') ??
      (this.#config ??= MongoDB.memory({
        databaseName: 'config',
        aggregationLimits: this[aggregationMemory].current,
        allowDiskUseByDefault: this[aggregationMemory].allowDiskUseByDefault,
        pipelineLengthLimit: this[aggregationMemory].pipelineLengthLimit,
        maxBSONDepth: this[aggregationMemory].maxBSONDepth,
      }))
    )
  }
  #checkSessions() {
    this.#assertOpen()
    check(!this.#staged, 'Session management is unavailable in transactions', 263)
  }
  startSession(options: import('./write/embedded-session.js').SessionOptions = {}) {
    this.#checkSessions()
    return embeddedSession(
      this[sessionCache],
      this.#access,
      (name, options, access) => this.#collection(name, options, access),
      (identity) => this[beginSessionTransaction](identity),
      options,
    )
  }
  async killSessions(ids: readonly SessionId[]) {
    this.#checkSessions()
    await this[sessionCache].kill(await killFilter('killSessions', ids))
  }
  refreshSessions(ids: readonly SessionId[]) {
    this.#checkSessions()
    this[sessionCache].apply(ids, false)
  }
  endSessions(ids: readonly SessionId[]) {
    this.#checkSessions()
    this[sessionCache].apply(ids, true)
  }
  refreshLogicalSessionCache() {
    this.#checkSessions()
    return this[sessionCache].refresh((active, ended) =>
      this[sessionDatabase]().#writeSessions(active, ended),
    )
  }
  async [ensureSessionCollection]() {
    if (!this.#state.has('system.sessions')) await this.#writeSessions([], [])
  }
  #writeSessions(active: SessionRecord[], ended: Required<SessionId>[]) {
    return this.#commit((state, changes) => {
      const name = 'system.sessions'
      const existing = state.get(name)
      const target = existing ? copyTable(existing) : table()
      check(
        !target.options.viewOn && !target.series && !target.options.capped,
        'Invalid session collection',
        72,
      )
      let changed = false
      if (!target.indexes.has('lsidTTLIndex')) {
        addIndex(
          target,
          { lastUse: 1 },
          { name: 'lsidTTLIndex', expireAfterSeconds: timeoutMinutes * 60 },
        )
        changes.push({ operationType: 'createIndexes', internal: true })
      }
      for (const row of active) {
        store(target, row, { previous: findById(target, row._id) })
        changed = true
      }
      for (const id of ended) {
        const row = findById(target, id)
        if (row) {
          erase(target, row)
          changed = true
        }
      }
      if (changed) changes.push({ operationType: 'update', internal: true })
      state.set(name, target)
      return (id: Required<SessionId>) => !!findById(target, id)
    })
  }
  #access: Access = {
    constants: () => this.#journal.clock(),
    databaseName: () => this.databaseName,
    inTransaction: () => !!this.#staged,
    waitForChange: (name, expected, timeout, signal) =>
      new Promise<void>((resolve) => {
        const finish = () => {
          clearTimeout(timer)
          this.#journal.waiters.delete(wake)
          signal.removeEventListener('abort', finish)
          resolve()
        }
        const wake = () => {
          if (
            this.#closed ||
            this.#journal.closed ||
            (expected && this.#state.get(name) !== expected)
          )
            finish()
        }
        const timer = setTimeout(finish, Math.min(timeout, 0x7fffffff))
        this.#journal.waiters.add(wake)
        signal.addEventListener('abort', finish, { once: true })
        // A commit may have landed between reading the snapshot and subscribing.
        if (signal.aborted) finish()
        else wake()
      }),
    watch: (coll, stages, options, cluster, explain) =>
      this.watchNamespace(coll, stages, options, this.databaseName, cluster, explain),
    operationTime: () => this.#journal.time,
    operations: () => this.#journal.operations,
    catalogRoots: () =>
      this.#shared
        ? MongoDB[catalogRoots](this.#shared.databases)
        : new Map([[this.databaseName, this.#state]]),
    querySettings: () => this.#journal.current.querySettings ?? [],
    sampledQueries: (ns) => listSamples(this.#journal.current.queryAnalysis, ns),
    sampling: (coll) =>
      !this.#journal.routing &&
      !!this.#journal.current.queryAnalysis?.analyzers.some(
        (a) => a.mode === 'full' && a._id === this.databaseName + '.' + coll,
      ),
    sampleQueries: (commands, result) => this.#sample(commands, result),
    sessions: (implicit, uids, limit) => this[sessionCache].list(implicit, uids, limit),
    read: async (fn, request) => {
      this.#assertOpen()
      // Inspection reads the last committed snapshot, including while a save is pending.
      const run = () => {
        if (!request) return fn(this.#state)
        const point: ReadPoint | undefined =
          request.snapshot ?? Reflect.get(request.options, readPoint)
        const input = Reflect.get(request.options, 'readConcern')
        if (!point && input == null && !request.after) return fn(this.#state)
        const concern = parseConcern(input)
        const current = this.#access.operationTime()
        check(
          !request.command.count || concern.level !== 'snapshot',
          'Count requires a non-snapshot read concern',
          72,
        )
        check(
          !request.snapshot ||
            (!concern.afterClusterTime && (!concern.level || concern.level === 'snapshot')),
          'Incompatible snapshot session read concern',
          72,
        )
        check(
          !request.after || request.after.compare(current) <= 0,
          'Session time is newer than the current cluster time',
          72,
        )
        const after = concern.afterClusterTime
        check(
          !after || after.compare(current) <= 0,
          'Read timestamp is newer than the current cluster time',
          72,
        )
        if (!point && concern.level !== 'snapshot') return fn(this.#state)
        if (this.#staged) return fn(this.#state)
        const at = point?.time ?? concern.atClusterTime ?? current
        const state = this.#journal.snapshots.select(this.databaseName, this.#state, current, at)
        if (point) {
          point.time = at
          point.missing =
            typeof request.command.find === 'string' &&
            !state.has(request.command.find) &&
            !bucketSource(state, request.command.find)
        }
        return fn(state)
      }
      if (request?.inspect) return run()
      const observe =
        request && this.#journal.current.queryAnalysis && !this.#journal.routing
          ? async () => {
              const result = await run()
              await this.#sample([{ ...request.command, ...request.options }], {})
              return result
            }
          : run
      const readable = this.#queue.backup.readable ?? this.#pending
      if (request && this.#publishing)
        return this.#journal.operations.readAfter(readable, this.databaseName, request, () =>
          observe(),
        )
      await readable
      return observe()
    },
    maintain: (fn) =>
      this.#commit(async (state, changes) => {
        const { value, changed } = await fn(state)
        if (changed) changes.push({ internal: true, operationType: 'update' })
        return value
      }),
    write: async (name, fn, { createEmpty, collectionUUID, dropIndexes } = {}, retry) =>
      this.#commit((state, changes) => {
        if (collectionUUID != null) {
          const coll = dropIndexes && state.get(name)?.series ? 'system.buckets.' + name : name
          expectUUID(state, { db: this.databaseName, coll }, collectionUUID)
        }
        check(name !== 'system.views', 'Use view commands to update system.views', 20)
        check(!name.startsWith('system.buckets.'), 'Bucket storage is read-only', 20)
        if (createEmpty && this.#groupWrite)
          check(
            this.#groupWrite.writes.level === 'local',
            'Index creation requires local read concern',
            72,
          )
        const existing = state.get(name)
        check(!existing?.options.viewOn, 'Cannot write to a view', 166)
        const target = existing ? copyTable(existing) : table()
        state.set(name, target)
        if (this.#staged && (target.series || target.options.capped)) target.inTransaction = true

        target.record = (mutation, row) => {
          const entry = target.series
            ? { operationType: mutation.operationType, internal: true }
            : { ...mutation, coll: name, collectionUUID: target.uuid }
          if (row && this.#groupWrite) this.#groupWrite.writes.rows.set(entry, row)
          changes.push(entry)
        }
        try {
          const start = now()
          const value = fn(target, state)
          const base = this.#groupWrite?.base ?? this.#sessionBase
          if (base && changes.some((change) => change.operationType === 'createIndexes')) {
            check(
              !base.has(name) && !target.docs.size,
              'Transaction indexes require a new, empty collection',
              263,
            )
          }
          const command = createEmpty || changes[0]?.operationType === 'dropIndexes'
          target.metrics[command ? 'commands' : 'writes'].record(start)
          if (!existing && (createEmpty || changes.length)) changes.unshift(created(name, target))
          return value
        } finally {
          delete target.record
          delete target.inTransaction
        }
      }, retry),
    output: async (name, explain, fn, request) => {
      check(!this.#staged, 'Aggregation writes cannot run in a transaction', 263)
      const dest =
        !explain && this.#shared?.outputPrimary
          ? this.#shared.outputPrimary(name || this.databaseName)
          : !name || name === this.databaseName
            ? this
            : this.#shared?.db(name)
      check(dest, 'Database unavailable in this connection', 26)
      // Snapshot the source before joining a different database's write queue.
      const source =
        dest === this && !request ? undefined : await this.#access.read((state) => state, request)
      if (explain) return dest.#access.read((state) => fn(source ?? state, state))
      return dest.#commit((state, changes) => fn(source ?? state, state, changes))
    },
    rename: async (name, to, options) => {
      check(typeof to === 'string', 'Expected destination collection name', 14)
      await this[renameLocal](
        parseRename(this.databaseName + '.' + name, this.databaseName + '.' + to, options),
      )
    },
    drop: async (name, { collectionUUID } = {}) =>
      this.#commit((state, changes) => {
        const t = state.get(name)
        if (collectionUUID != null) {
          const coll = t?.series && !this.#journal.routing ? 'system.buckets.' + name : name
          expectUUID(state, { db: this.databaseName, coll }, collectionUUID)
          check(
            !t?.series,
            'Cannot specify collectionUUID when dropping a time-series collection',
            72,
          )
        }
        if (!t) return false
        if (name === 'system.views') {
          for (const [coll, view] of state) {
            check(!view.series, 'Cannot drop system.views while time-series collections exist', 125)
            if (view.options.viewOn) state.delete(coll)
          }
        }
        state.delete(name)
        dropped(changes, name, t)
        return true
      }),
  }
  async [renameLocal](request: RenameRequest) {
    await this.#commit((state, changes) => renameWithin(state, request, changes))
  }
  [rangeCollection](name: string) {
    this.#assertOpen()
    return new Collection(name, this.#access)
  }
  [validateCommand](name: string, options: ValidateOptions, context: ValidationContext) {
    return validateCollection(this.#access, name, options, context)
  }
  [validationSnapshot](): ValidationSnapshot {
    return { state: this.#state, time: this.operationTime }
  }
  get [backupLock]() {
    return this.#queue
  }
  fsync(options: FsyncOptions & { lock: true }): Promise<FsyncLockResult>
  fsync(options?: FsyncOptions & { lock?: false }): Promise<{ numFiles: number }>
  fsync(options: FsyncOptions): Promise<FsyncResult>
  async fsync(options: FsyncOptions = {}): Promise<FsyncResult> {
    this.#assertOpen()
    check(!this.#staged, 'Cannot fsync in a transaction', 263)
    return this.#queue.backup.flush(this, this.#queue.pending, options)
  }
  async fsyncUnlock() {
    this.#assertOpen()
    check(!this.#staged, 'Cannot unlock in a transaction', 263)
    return this.#queue.backup.unlock()
  }
  [continueBatch](source: BatchSource) {
    return source.pending.shift()!(source.pinned ?? this.#state)
  }
  [checkBatch](source: BatchSource) {
    source.validate(source.pinned ?? this.#state)
  }
  gridFSBucket<Id = ObjectId>(options?: GridFSBucketOptions) {
    return new GridFSBucket<Id>(this, options)
  }
  collectionByUUID<T extends Doc = Doc>(id: UUID) {
    return this[readByUUID]<T>(id)
  }
  [readByUUID]<T extends Doc = Doc>(id: UUID, resolved?: (name: string) => void) {
    this.#assertOpen()
    return new CollectionReader<T>(uuidTarget(id, resolved), this.#access)
  }
  collection<T extends Record<string, any> = Record<string, any>>(
    name: string,
    options: CollectionOptions = {},
  ): Collection<T> {
    return this.#collection(name, options, this.#access)
  }
  [retryCollection](
    name: string,
    retry: RetryBatch,
    statement?: { index: number; kind: WriteKind },
  ) {
    const access: Access = {
      ...this.#access,
      retry,
      write: <T>(coll: string, fn: (target: Table, state: State) => T, options?: WriteOptions) =>
        this.#access
          .write(
            coll,
            (t, state) =>
              statement
                ? (retry.run(
                    statement.index,
                    statement.kind,
                    () => fn(t, state) as Doc,
                    statement.kind !== 'insert' || !t.series,
                  ) as T)
                : fn(t, state),
            options,
            retry,
          )
          .catch((error) => {
            // Replayed statements return their committed result even after a rename.
            if (statement && error instanceof CollectionUUIDMismatch) {
              const saved = retry.lookup(statement.index, statement.kind)
              if (saved) return saved as T
            }
            throw error
          }),
    }
    return this.#collection<Doc>(name, {}, access)
  }
  #collection<T extends Doc>(
    name: string,
    options: CollectionOptions,
    access: Access,
  ): Collection<T> {
    this.#assertOpen()
    check(
      typeof name === 'string' &&
        name.length &&
        !name.includes('\0') &&
        !name.includes('$') &&
        !name.startsWith('.'),
      'Invalid collection name',
      73,
    )
    return new Collection<T>(name, access, options)
  }
  async createCollection<T extends Record<string, any> = Record<string, any>>(
    name: string,
    options: CreateOptions = {},
  ) {
    const collection = this.collection<T>(name)
    await this.#commit((state, changes) => {
      check(!name.startsWith('system.buckets.'), 'Bucket storage is read-only', 20)
      check(
        !this.#groupWrite || this.#groupWrite.writes.level === 'local',
        'Collection creation requires local read concern',
        72,
      )
      check(!this.#staged || !options.viewOn, 'Cannot create a view in a transaction', 263)
      check(!this.#staged || !options.timeseries, 'Cannot create time series in a transaction', 263)
      check(
        name !== 'system.views' || (!options.viewOn && !options.timeseries && !options.capped),
        'Invalid view catalog',
        73,
      )
      check(!state.has(name), 'Collection already exists', 48)
      const start = now()
      const t = table(options)
      state.set(name, t)
      changes.push(created(name, t))
      if (options.viewOn)
        documents(
          state,
          name,
          [],
          variables({ collation: t.options.collation }, undefined, this.#access.constants()),
          true,
          statsContext(this.#access),
        )
      t.metrics.commands.record(start)
    })
    return collection
  }
  async convertToCapped(name: string, size: CappedLimit) {
    return this.#copyCapped(name, name, size, true)
  }
  async cloneCollectionAsCapped(name: string, toCollection: string, size: CappedLimit) {
    return this.#copyCapped(name, toCollection, size, false)
  }
  async #copyCapped(name: string, to: string, size: CappedLimit, replace: boolean) {
    check(!this.#staged, 'Capped conversion requires a separate operation', 263)
    check(typeof to === 'string', 'Expected a destination collection name', 14)
    check(numeric(size) && Number(size) >= 1, 'Capped size must be positive', 72)
    const collection = this.collection(to)
    check(to !== 'system.views', 'Reserved view catalog namespace', 73)
    check(!to.startsWith('system.buckets.'), 'Bucket storage is read-only', 20)
    await this.#commit((state, changes) => {
      const source = state.get(name)
      check(source, 'Source collection does not exist', 26)
      check(!source.options.viewOn && !source.series, 'Cannot convert a view', 166)
      check(replace || !state.has(to), 'Destination already exists', 48)
      const target = table({ ...source.options, capped: true, size })
      const coll = replace
        ? 'tmp' + crypto.randomUUID().slice(0, 5) + '.convertToCapped.' + name
        : to
      const event = created(coll, target)
      if (replace) event.operationDescription = { ...event.operationDescription, temp: true }
      changes.push(event)
      target.record = (m) => {
        if (m.operationType === 'delete') changes.push({ ...m, coll, collectionUUID: target.uuid })
      }
      for (const row of naturalRows(source)) store(target, row, { bypass: true })
      delete target.record
      state.set(to, target)
      if (replace)
        changes.push(
          {
            coll,
            operationType: 'rename',
            to,
            collectionUUID: target.uuid,
            operationDescription: { dropTarget: source.uuid },
          },
          { coll, operationType: 'invalidate' },
          { coll: to, operationType: 'invalidate' },
        )
    })
    return collection
  }
  async modifyCollection(name: string, { collectionUUID, ...options }: ModifyCollectionOptions) {
    return this.#commit((state, changes) => {
      if (collectionUUID != null)
        expectUUID(state, { db: this.databaseName, coll: name }, collectionUUID)
      const start = now()
      const prev = state.get(name)
      check(name !== 'system.views', 'Reserved view catalog namespace', 73)
      check(prev, 'Collection not found', 26)
      check(options.collation === undefined, 'Collection collation is fixed at creation', 40415)
      const t = copyTable(prev)
      const { result, previousIndex, indexChange, dryRun } = modifyIndex(t, options)
      if (dryRun) return result
      check(
        !!prev.options.viewOn === !!(options.viewOn ?? prev.options.viewOn),
        'Cannot convert collection to view',
        166,
      )
      check(
        !Object.hasOwn(options, 'clusteredIndex'),
        'Clustered index is fixed at creation',
        40415,
      )
      if (options.timeseries != null || options.expireAfterSeconds != null)
        check(
          prev.series || (prev.options.clusteredIndex && options.timeseries == null),
          'Expected a time-series or clustered collection',
          72,
        )
      if (typeof options.expireAfterSeconds === 'string')
        check(options.expireAfterSeconds === 'off', 'Invalid expiration option', 72)
      const updated: CreateOptions = {
        ...prev.options,
        ...options,
        ...resizeCapped(prev.options, options),
        timeseries:
          options.timeseries == null
            ? prev.options.timeseries
            : timeSeries(options.timeseries, prev.options.timeseries),
        expireAfterSeconds:
          options.expireAfterSeconds === 'off'
            ? undefined
            : (options.expireAfterSeconds ?? prev.options.expireAfterSeconds),
      }
      const modifiesValidation =
        options.validator != null ||
        options.validationLevel != null ||
        options.validationAction != null
      updated.validator = options.validator ?? prev.options.validator
      updated.validationLevel =
        options.validationLevel ??
        prev.options.validationLevel ??
        (modifiesValidation ? 'strict' : undefined)
      updated.validationAction =
        options.validationAction ??
        prev.options.validationAction ??
        (modifiesValidation ? 'error' : undefined)
      configure(t, updated, 'restore')
      state.set(name, t)
      const description = Object.fromEntries(
        Object.entries(t.options).filter(([k]) => Object.hasOwn(options, k)),
      )
      if (options.cappedSize != null)
        description.cappedSize = Long.fromNumber(Number(t.options.size))
      if (options.cappedMax != null) description.cappedMax = Long.fromNumber(Number(t.options.max))
      if (indexChange) description.index = indexChange
      changes.push({
        coll: name,
        operationType: 'modify',
        internal: !!t.series,
        collectionUUID: t.options.viewOn ? undefined : t.uuid,
        nsType: t.options.viewOn ? 'view' : 'collection',
        operationDescription: description,
        stateBeforeChange: {
          collectionOptions: { uuid: t.uuid, ...prev.options },
          ...(indexChange ? { indexOptions: previousIndex } : {}),
        },
      })
      if (t.options.viewOn)
        documents(
          state,
          name,
          [],
          variables({ collation: t.options.collation }, undefined, this.#access.constants()),
          true,
          statsContext(this.#access),
        )
      t.metrics.commands.record(start)
      return result
    })
  }
  aggregate<R extends Doc = Doc>(stages: Doc[], options: AggregateOptions = {}) {
    return aggregate<R>(this.#access, undefined, stages, options)
  }
  async validateDBMetadata(input: Omit<ValidateDBMetadataOptions, 'db'>) {
    check(!this.#staged, 'Metadata validation is unavailable in a transaction', 263)
    const options = metadataOptions(input)
    check(options.db === undefined, 'Use an embedded client to select a database', 40415)
    return this.#access.read((state) =>
      validateMetadata(metadataCatalog([[this.databaseName, state]], options), options),
    )
  }
  dbHash(options: DbHashOptions = {}) {
    return databaseHash(this.#access, options)
  }
  async stats(options: DatabaseStatsOptions = {}) {
    check(!this.#staged, 'Statistics are unavailable in a transaction', 263)
    const stats = await this.#access.read((state) =>
      databaseStats(state, Reflect.get(options, mountedDatabase) ?? this.databaseName, options),
    )
    const store = this.storage ?? this.#shared?.storage
    const usage =
      store?.filesystemUsage && stats.collections.toNumber()
        ? await store.filesystemUsage(Math.abs(stats.scaleFactor.toNumber()))
        : { fsUsedSize: 0, fsTotalSize: 0 }
    return { ...stats, ...usage }
  }
  listCollections(
    filter: Doc | undefined,
    options: ListCollectionsOptions & { nameOnly: true },
  ): Cursor<CollectionName>
  listCollections(
    filter?: Doc,
    options?: ListCollectionsOptions & { nameOnly?: false },
  ): Cursor<CollectionInfo>
  listCollections(
    filter?: Doc,
    options?: ListCollectionsOptions,
  ): Cursor<CollectionName | CollectionInfo>
  listCollections(
    filter: Doc = {},
    options: ListCollectionsOptions = {},
  ): Cursor<CollectionName | CollectionInfo> {
    return new Cursor<CollectionName | CollectionInfo>(() =>
      this.#access.read((state) => listCollections(state, filter, options)),
    )
  }
  async dropCollection(name: string, options: CollectionIdentity = {}) {
    return this.#access.drop(name, options)
  }
  async dropDatabase() {
    return this.#commit((state, changes) => {
      if (state.size) {
        for (const [coll, t] of state) if (coll !== 'system.views') dropped(changes, coll, t)
        changes.push({ operationType: 'dropDatabase' }, { operationType: 'invalidate' })
      }
      state.clear()
      return true
    })
  }
  async beginTransaction() {
    return this[beginSessionTransaction]()
  }
  async [beginSessionTransaction](identity?: TransactionIdentity) {
    check(!this.#staged, 'Nested transactions are unavailable', 263)
    const epoch = this.#shared?.writeEpoch()
    const [base, time] = await this.#access.read((state) => [state, this.#journal.time] as const)
    const db = MongoDB.memory({ databaseName: this.databaseName })
    db.#access.constants = () => this.#journal.clock(time)
    db.#access.operationTime = () => time
    db.#access.querySettings = this.#access.querySettings
    if (identity) db.#sessionBase = base
    const session = identity ?? transactionIdentity()
    db.#staged = []
    db.#state = base
    let ended = false
    const abort = async () => {
      ended = true
      await db.close()
    }
    const commit = async () => {
      check(!ended, 'Transaction ended', 251)
      ended = true
      await db.close()
      check(this.#shared?.writeEpoch() === epoch, 'Transaction interrupted by step-down', 251)
      if (db.#state === base) return
      await this.#commit((state, changes) => {
        check(this.#state === base, 'Concurrent transaction conflict', 112)
        state.clear()
        for (const [name, t] of db.#state) state.set(name, t)
        for (const mutation of db.#staged!) changes.push({ ...mutation, ...session })
      })
    }
    return { db, commit, abort }
  }
  async transaction<R>(body: (tx: MongoDB) => Promise<R> | R): Promise<R> {
    const handle = await this.beginTransaction()
    try {
      const result = await body(handle.db)
      await handle.commit()
      return result
    } catch (e) {
      await handle.abort()
      throw e
    }
  }
  async close() {
    if (this.#closed) return this.#pending
    this.#closed = true
    const released = this.#queue.backup.close(this.#shared ? this : undefined)
    this.#refreshTTL()
    this.#pending = this.#pending.then(async () => {
      await released
      await this.#config?.close()
      if (this.#shared) {
        for (const wake of this.#journal.waiters) wake()
      } else this.#journal.close()
      return this.storage?.close()
    })
    return this.#pending
  }
}
