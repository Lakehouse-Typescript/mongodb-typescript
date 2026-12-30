import { strictApi } from './api-index.js'
import {
  CollectionUUIDMismatch,
  parseCollectionUUID,
  readByUUID,
  authorizeUUID,
  uuidReads,
} from '../catalog/collection-uuid.js'
import {
  metadataCatalog,
  metadataOptions,
  routedMetadata,
  validateMetadata,
} from './api-metadata.js'
import { listCommands } from './command-catalog.js'
import { apiParameters, matchApi } from '../network/stable-api.js'
import { totalmem } from 'node:os'
import { queryStatsRouter, type QueryExecution } from '../query/query-stats.js'
import {
  sampleOptions,
  analysisCatalog,
  analysisNamespace,
  type QueryAnalyzerOptions,
} from '../query/query-sampling.js'
import { catalogRoots } from '../cluster/cluster-catalog.js'
import { defaultWrite, describeDefaults } from '../replication/peer-defaults.js'
import { Member, Topology } from '../replication/topology.js'
import { HelloMonitor } from '../replication/awaitable-hello.js'
import { commandTimeout } from '../expressions/convert-numeric.js'
import {
  rangeCollection,
  splitInputError,
  type SplitVectorOptions,
} from '../query/planning/range-stats.js'
import { byteLength } from '../bson/utf8.js'
import { backupLock } from '../storage/backup.js'
import { truth } from '../expressions/expressions.js'
import {
  validationSnapshot,
  validateCommand,
  type ValidationSnapshot,
} from '../catalog/validate.js'
import { aggregationMemory } from '../aggregation/aggregation-memory.js'
import {
  retryCollection,
  retryCommand,
  retryRegistry,
  type RetryBatch,
} from '../write/retry-writes.js'
import { checkReadCommand, readPoint } from '../replication/read-concern.js'
import { CursorMetrics } from '../metrics.js'
import {
  operationRegistry,
  wireOperation,
  idleCursor,
  type Connection,
  type Running,
  type CursorActivity,
  type CurrentOpOptions,
  type CurrentOperation,
} from '../operations.js'
import type { SettingsTarget, QuerySettings } from '../query/query-settings.js'
import type { IndexFilter } from '../query/planning/plan-cache.js'
import type { PlanCacheShape } from '../query/planning/plan-shape.js'
import {
  sessionCache,
  sessionDatabase,
  ensureSessionCollection,
  sessionId,
  killFilter,
  timeoutMinutes,
  maxSessions,
  refreshInterval,
  type SessionFilter,
} from '../write/sessions.js'
import { findBatch } from '../query/cursor.js'
import { batchSource, BatchSource, checkBatch, continueBatch } from '../batch-source.js'
import { parseRename, renameLocal } from '../catalog/rename.js'
import { catalogCommand, validateCommandOptions } from '../catalog/catalog.js'
import { maxDocumentSize, checkInternalSize, resultDepth, copyResult } from '../limits.js'
import { DistinctArray } from '../expressions/expression-array.js'
import { explain } from '../query/explain.js'
import { openTail, type TailableScan } from '../query/tailable.js'
import {
  mountedDatabase,
  statisticsHost,
  routedStatistics,
} from '../aggregation/window/statistics.js'
import { streamOptions, wireRead, type ChangeStream } from '../change-streams/changes.js'
import { FileCommitError } from '../storage/file.js'
import { Transactions, commitConcern } from '../write/transactions.js'
import { bulkCommand } from './bulk-command.js'
import { Binary, Double, Long, Timestamp, calculateObjectSize } from '../bson/bson.js'
import { explainWrite, writeOperations, writeErrorDetails } from './write-command.js'
import { modifyCommand } from './modify-command.js'
import { BulkWriteError, buildIndexes } from '../catalog/collection.js'
import {
  beginSessionTransaction,
  checkDatabaseName,
  type GroupTransaction,
  MongoDB,
  databaseCatalog,
  type DatabaseGroup,
} from '../database.js'
import { transactionIdentity } from '../write/transaction-state.js'
import { MongoError, check, clone, fail, object, numeric, type Doc } from '../values.js'
import { maxMessage } from '../network/protocol.js'
const identityCommands = new Set([
  'find',
  'aggregate',
  'insert',
  'update',
  'delete',
  'createIndexes',
  'dropIndexes',
  'collMod',
  'drop',
])
const noIdentity = new Set([
  'create',
  'distinct',
  'count',
  'findAndModify',
  'findandmodify',
  'listIndexes',
  'collStats',
  'collstats',
  'dataSize',
  'bulkWrite',
  'explain',
])

const nameOnlyCommands = new Set([
  'aggregate',
  'insert',
  'update',
  'delete',
  'findAndModify',
  'findandmodify',
  'create',
  'drop',
  'createIndexes',
  'dropIndexes',
  'collMod',
  'collStats',
  'collstats',
  'listSearchIndexes',
  'createSearchIndexes',
  'updateSearchIndex',
  'dropSearchIndex',
])
const namespaceCommands = new Set([
  'reIndex',
  'convertToCapped',
  'cloneCollectionAsCapped',
  'planCacheClear',
  'planCacheClearFilters',
  'planCacheSetFilter',
  'planCacheListFilters',
])

function validateReadTarget(cmd: Doc, router: boolean, explain = false) {
  const op = Object.keys(cmd)[0],
    target = cmd[op]
  if (typeof target === 'string') return
  const uuid = target instanceof Binary && target.sub_type === 4
  if (uuidReads.has(op)) {
    // Some commands validate a namespace before they decode the binary subtype.
    const namespaceFirst = router
      ? op !== 'listIndexes' && !(explain && op === 'count')
      : explain && (op === 'count' || op === 'distinct')
    if (namespaceFirst) fail(73, 'Expected a collection name')
    check(
      uuid,
      'Expected a collection name or BSON UUID',
      !router && (op === 'count' || op === 'distinct') ? 73 : 14,
    )
    parseCollectionUUID(target)
    if (explain && op === 'listIndexes') fail(20, 'Cannot explain listIndexes')
    if (router) fail(op === 'listIndexes' ? 2 : 73, 'The router requires a collection name')
    check(!explain, 'Providing collection UUID for explain is forbidden', 73)
    check(
      op !== 'find' || cmd.collectionUUID == null,
      'A UUID target already identifies the collection',
      72,
    )
  } else if (nameOnlyCommands.has(op)) {
    if (op === 'aggregate' && numeric(target)) {
      check(Number(target) === 1, 'Expected a collection name or 1', 2)
      return
    }
    if (router && ['findAndModify', 'findandmodify', 'collStats', 'collstats'].includes(op))
      fail(73, 'Expected a collection name')
    check(uuid, 'Expected a collection name', 14)
    fail(2, 'This command requires a collection name')
  } else if (namespaceCommands.has(op)) fail(73, 'Expected a collection name')
}

function validateTimestampOption(cmd: Doc, router: boolean) {
  if (!Object.hasOwn(cmd, 'bypassEmptyTsReplacement')) return
  const op = Object.keys(cmd)[0]
  check(op !== 'aggregate', 'Unknown aggregate option bypassEmptyTsReplacement', 40415)
  if (!['insert', 'update', 'delete', 'findAndModify', 'findandmodify', 'bulkWrite'].includes(op))
    return
  const strict = cmd.apiStrict || Reflect.has(cmd, strictApi)
  // A router validates the type first, then forwards strict API errors as
  // individual write results for batches. Explain returns a command error.
  const message = op + '.bypassEmptyTsReplacement is outside API version 1'
  if (strict && !router) fail(323, message)
  check(
    typeof cmd.bypassEmptyTsReplacement === 'boolean',
    'Expected boolean bypassEmptyTsReplacement',
    14,
  )
  if (strict && (Reflect.has(cmd, strictApi) || op === 'findAndModify' || op === 'findandmodify'))
    fail(323, message)
}

function validateIdentity(cmd: Doc, router: boolean) {
  if (!Object.hasOwn(cmd, 'collectionUUID')) return
  const op = Object.keys(cmd)[0]
  check(!noIdentity.has(op), 'Unknown field ' + op + '.collectionUUID', 40415)
  if (!identityCommands.has(op)) return
  const id = parseCollectionUUID(cmd.collectionUUID)
  if (id && op === 'aggregate') {
    check(
      !Object.hasOwn(cmd.pipeline?.[0] ?? {}, '$changeStream'),
      'collectionUUID is not supported for a change stream',
      4928900,
    )
    check(
      cmd.aggregate !== 1,
      'collectionUUID is not supported for a collectionless aggregation',
      4928901,
    )
  }
  if (
    id &&
    (cmd.apiStrict || Reflect.has(cmd, strictApi)) &&
    !(router && ['insert', 'update', 'delete'].includes(op))
  )
    fail(323, op + '.collectionUUID is outside API version 1')
}

// Only errors raised while processing a live cursor carry a server retry label.
const resumable = new Set([
  6, 7, 63, 89, 91, 133, 150, 189, 234, 262, 9001, 10107, 11600, 11602, 13435, 13436,
])
// Catalog cursors retain the parsed catalog request. Ordinary reads retain the
// wire command, excluding internal symbols attached during planning.
function cursorOrigin(cmd: Doc): Doc {
  if (cmd.listCollections !== undefined)
    return {
      listCollections: 1,
      cursor: cmd.cursor ?? {},
      ...(cmd.filter && { filter: cmd.filter }),
      nameOnly: !!cmd.nameOnly,
      authorizedCollections: !!cmd.authorizedCollections,
      ...(cmd.includePendingDrops != null && { includePendingDrops: cmd.includePendingDrops }),
    }
  if (cmd.listIndexes !== undefined)
    return { listIndexes: cmd.listIndexes, cursor: cmd.cursor ?? {} }
  return Object.fromEntries(Object.entries(cmd))
}
interface Batch {
  execution?: QueryExecution
  session?: string
  source?: BatchSource
  ns: string
  transaction?: GroupTransaction
  rows: Doc[]
  position: number
  expires: number
}
interface TailCursor {
  killed?: boolean
  session?: string
  ns: string
  scan: TailableScan
  noCursorTimeout?: boolean
  expires: number
}
interface StreamCursor {
  killed?: boolean
  session?: string
  ns: string
  stream: ChangeStream
  expires: number
  busy: boolean
}
// Wait before dispatch so a cancelled batch never starts its first statement.
const exclusive = new Set([
  'insert',
  'update',
  'delete',
  'bulkWrite',
  'findAndModify',
  'findandmodify',
  'create',
  'drop',
  'dropDatabase',
  'createIndexes',
  'dropIndexes',
  'collMod',
  'renameCollection',
  'convertToCapped',
  'cloneCollectionAsCapped',
  'commitTransaction',
  'configureQueryAnalyzer',
  'setQuerySettings',
  'setDefaultRWConcern',
  'removeQuerySettings',
  'refreshLogicalSessionCacheNow',
])
function needsWriteLock(cmd: Doc) {
  const name = Object.keys(cmd)[0]
  if (name === 'validate') return !truth(cmd.background)
  if (name === 'aggregate') {
    const last = Array.isArray(cmd.pipeline) && cmd.pipeline.at(-1)
    return !cmd.explain && object(last) && ('$out' in last || '$merge' in last)
  }
  return exclusive.has(name)
}
const getMoreFields = new Set([
  'getMore',
  'readConcern',
  'collection',
  'batchSize',
  'maxTimeMS',
  'comment',
  'lsid',
  'txnNumber',
  'autocommit',
  'apiVersion',
  'apiStrict',
  'apiDeprecationErrors',
  'term',
  'lastKnownCommittedOpTime',
  'includeQueryStatsMetrics',
])
function validateGetMore(cmd: Doc) {
  check(cmd.getMore instanceof Long, 'Expected a long cursor id', 14)
  check(Object.hasOwn(cmd, 'collection'), 'Missing collection', 40414)
  check(typeof cmd.collection === 'string', 'Expected a collection name', 14)
  for (const field of Object.keys(cmd))
    check(
      field.startsWith('$') || getMoreFields.has(field),
      'Unknown getMore field ' + field,
      40415,
    )
}
function checkSession(cursor: { session?: string }, current?: string) {
  if (cursor.session === current) return
  const code = cursor.session === undefined ? 50736 : current === undefined ? 50737 : 50738
  throw new MongoError(code, 'Cursor belongs to a different session', {
    codeName: 'Location' + code,
  })
}
function emptyFind(filter: Doc): boolean {
  return Object.entries(filter).some(([field, value]) => {
    if (field === '$and') return value.some(emptyFind)
    if (field === '$or') return value.every(emptyFind)
    return !field.startsWith('$') && object(value) && Array.isArray(value.$in) && !value.$in.length
  })
}
function findSize(value: unknown, field: string) {
  if (value == null) return undefined
  check(numeric(value), 'Expected a number for ' + field, 14)
  const n = Math.trunc(Number(value)) || 0
  check(n >= 0, 'Expected a nonnegative ' + field)
  return Math.min(n, Number.MAX_SAFE_INTEGER)
}
function statsOptions(cmd: Doc, db: boolean) {
  check(!cmd.apiStrict, 'Statistics are outside API version 1', 323)
  check(!Object.hasOwn(cmd, 'writeConcern'), 'Statistics do not accept write concern', 72)
  const options = db ? ['freeStorage'] : ['verbose', 'numericOnly', 'waitForLock']
  for (const key of Object.keys(cmd).slice(1)) {
    if (
      key.startsWith('$') ||
      [
        'scale',
        'lsid',
        'readConcern',
        'maxTimeMS',
        'comment',
        'apiVersion',
        'apiStrict',
        'apiDeprecationErrors',
      ].includes(key)
    )
      continue
    check(options.includes(key), 'Unknown statistics option ' + key, 40415)
    if (!db) check(typeof cmd[key] === 'boolean', 'Expected a boolean ' + key, 14)
  }
}

export function validateWriteConcern(value: unknown, replica = false) {
  check(object(value), 'Expected a writeConcern document', 14)
  for (const key of Object.keys(value))
    check(
      ['w', 'wtimeout', 'j', 'fsync'].includes(key),
      'Unknown writeConcern option ' + key,
      40415,
    )
  for (const key of ['j', 'fsync']) {
    const flag = value[key]
    check(
      flag == null || typeof flag === 'boolean' || numeric(flag),
      'Invalid writeConcern flag',
      14,
    )
  }
  check(!(Number(value.j) && Number(value.fsync)), 'Cannot combine fsync and j', 9)
  if (!Object.hasOwn(value, 'w')) return
  const w = value.w
  if (numeric(w)) {
    const n = Math.trunc(Number(w))
    check(n >= 0 && n <= 50, 'Invalid acknowledgement count', 9)
    check(replica || n <= 1, 'A standalone server can acknowledge one write')
  } else if (object(w)) {
    check(Object.keys(w).length, 'tagged write concern requires tags', 9)
    for (const count of Object.values(w))
      check(numeric(count) && Number.isFinite(Number(count)), 'Invalid acknowledgement count', 9)
  } else {
    check(w == null || typeof w === 'string', 'Invalid write concern mode', 9)
    check(replica || w === 'majority', 'Unknown standalone write concern mode')
  }
}

function sessionUser(op: Running) {
  const p = op.connection?.principal
  return p && p.user + '@' + p.db
}
export class Commands {
  host = 'embedded'
  readonly member?: Member
  readonly monitor: HelloMonitor
  #tails = new Map<string, TailCursor>()
  #streams = new Map<string, StreamCursor>()
  #batches = new Map<string, Batch>()
  #transactions = new Transactions(
    (tx) => {
      for (const [id, cursor] of this.#batches)
        if (cursor.transaction === tx) this.#release(this.#batches, id)
    },
    (session, id) => this.#root[retryRegistry].wasCommitted(session, id),
  )
  #cursorMetrics = new CursorMetrics()
  #connectionsMade = 0
  connect(client: string) {
    this.#connectionsMade++
    return this.#root[operationRegistry].connect(this.host, client)
  }
  #release<T extends Batch | TailCursor | StreamCursor>(
    pool: Map<string, T>,
    key: string,
    reason: 'closed' | 'timeout' | 'final' = 'closed',
  ) {
    const cursor = pool.get(key)
    if (!cursor) return
    pool.delete(key)
    if ('execution' in cursor) cursor.execution?.finish()
    const activity = this.#activity.get(cursor)
    if (activity) {
      this.#cursorMetrics.close(activity.info, reason)
      this.#activity.delete(cursor)
    }
  }
  #activity = new WeakMap<Batch | TailCursor | StreamCursor, CursorActivity>()
  #observe = (options: CurrentOpOptions): CurrentOperation[] => {
    const rows: CurrentOperation[] = []
    if (options.idleCursors) {
      const add = (cursor: Batch | TailCursor | StreamCursor) => {
        const activity = this.#activity.get(cursor)
        if (activity && cursor.expires >= Date.now())
          rows.push(idleCursor(this.host, cursor.ns, activity, options.truncateOps))
      }
      for (const cursor of this.#batches.values()) add(cursor)
      for (const cursor of this.#tails.values()) if (!cursor.scan.busy) add(cursor)
      for (const cursor of this.#streams.values()) if (!cursor.busy) add(cursor)
    }
    if (options.idleSessions !== false) rows.push(...this.#transactions.idle(this.host))
    return rows
  }
  #checkContinuation(cursor: Batch | TailCursor | StreamCursor, cmd: Doc, session?: string) {
    checkSession(cursor, session)
    const activity = this.#activity.get(cursor)
    if (!activity) return
    try {
      matchApi(cmd, activity.api, 'the cursor-creating command')
    } catch (error) {
      // A router discards the pinned cursor on a failed API check. A direct server keeps it.
      if (this.router) {
        const id = String(cmd.getMore)
        if ('stream' in cursor) {
          this.#release(this.#streams, id)
          void cursor.stream.close()
        } else if ('scan' in cursor) {
          this.#release(this.#tails, id)
          cursor.scan.close()
        } else this.#release(this.#batches, id)
      }
      throw error
    }
    return activity
  }
  #recordBatch(op: Running, response: Doc) {
    const id = response.id.toString()
    const cursor = this.#batches.get(id) ?? this.#streams.get(id) ?? this.#tails.get(id)
    if (!cursor) return
    const date = new Date()
    const cmd = op.cmd
    let activity = this.#activity.get(cursor)
    if (!activity) {
      const stream = 'stream' in cursor
      const summary =
        op.planSummary ??
        (stream || cmd.find ? 'COLLSCAN' : cmd.aggregate === 1 ? '' : 'QUEUED_DATA')
      activity = {
        api: apiParameters(cmd),
        owner: op.connection?.uid,
        atClusterTime: response.atClusterTime,
        lsid: cmd.lsid ? sessionId(cmd.lsid) : undefined,
        planSummary: summary,
        info: {
          cursorId: response.id,
          createdDate: date,
          lastAccessDate: date,
          nDocsReturned: Long.ZERO,
          nBatchesReturned: Long.ZERO,
          noCursorTimeout: !!cmd.noCursorTimeout,
          tailable: stream || !!cmd.tailable,
          awaitData: stream || !!cmd.awaitData,
          originatingCommand: cursorOrigin(cmd),
        },
      }
      this.#cursorMetrics.open(activity.info.noCursorTimeout)
      this.#activity.set(cursor, activity)
    }
    const info = activity.info
    info.lastAccessDate = date
    info.nDocsReturned = Long.fromBigInt(
      info.nDocsReturned.toBigInt() + BigInt((response.firstBatch ?? response.nextBatch).length),
    )
    info.nBatchesReturned = Long.fromBigInt(info.nBatchesReturned.toBigInt() + 1n)
  }
  #root: MongoDB
  #checkpoints = new Map<string, ValidationSnapshot>()
  #checkpointTimer?: ReturnType<typeof setInterval>
  #checkpoint() {
    this.#checkpoints.clear()
    for (const [name, db] of this.dbs) this.#checkpoints.set(name, db[validationSnapshot]())
  }
  #timer?: ReturnType<typeof setInterval>
  #refresh?: Promise<void>
  #kill = async (matches: SessionFilter, all = false) => {
    let closed = 0
    const pending: Promise<unknown>[] = []
    for (const [id, c] of this.#batches)
      if (all || (c.session && matches(c.session))) {
        this.#release(this.#batches, id)
        closed++
      }
    for (const [id, c] of this.#tails)
      if (all || (c.session && matches(c.session))) {
        this.#release(this.#tails, id)
        c.killed = true
        c.scan.close()
        closed++
      }
    for (const [id, c] of this.#streams)
      if (all || (c.session && matches(c.session))) {
        this.#release(this.#streams, id)
        c.killed = true
        pending.push(c.stream.close())
        closed++
      }
    pending.push(this.#transactions.kill(matches))
    await Promise.all(pending)
    return closed
  }
  async close() {
    clearInterval(this.#timer)
    clearInterval(this.#checkpointTimer)
    this.#checkpoints.clear()
    await this.#root[backupLock].backup.close(this)
    await this.#refresh
    this.#root[operationRegistry].sources.delete(this.#observe)
    this.#root[sessionCache].listeners.delete(this.#kill)
    await this.reset()
  }
  async reset() {
    for (const { stream } of this.#streams.values()) await stream.close()
    for (const { scan } of this.#tails.values()) scan.close()
    this.#tails.clear()
    this.#streams.clear()
    this.#batches.clear()
    await this.#transactions.close()
  }
  constructor(
    private readonly dbs: Map<string, MongoDB>,
    private readonly group: DatabaseGroup | undefined,
    private readonly allowTransactions: boolean,
    private readonly afterCheckout?: () => void,
    private readonly logicalSessionRefreshMillis = refreshInterval,
    retryWrites = allowTransactions,
    topology?: Topology,
    private readonly router = false,
  ) {
    this.#root = dbs.values().next().value!
    this.#root[operationRegistry].queryStats.configure({}, totalmem())
    if (retryWrites)
      this.member =
        topology?.local ?? new Member(topology ?? new Topology('rs0'), this.#root, () => this.host)
    if (topology?.local)
      topology.executeOutput = (cmd) => {
        check(this.member && !this.member.secondary, 'not primary', 10107)
        check(
          Object.keys(cmd)[0] === 'aggregate' && needsWriteLock(cmd),
          'Expected a writing aggregation',
          14,
        )
        return this.execute(cmd)
      }
    this.monitor = this.member ?? new HelloMonitor()
    if (allowTransactions) {
      this.#checkpoint()
      this.#checkpointTimer = setInterval(() => this.#checkpoint(), 60000)
      this.#checkpointTimer.unref()
    }
    this.#ttlInterval = this.#root.ttlMonitorIntervalMS || 60000
    this.#root[operationRegistry].sources.add(this.#observe)
    this.#root[sessionCache].listeners.add(this.#kill)
    if (this.member) {
      this.member.retire = () => this.#transactions.close()
      this.member.rollback = async () => {
        await this.#kill(() => true, true)
      }
    }
    if (this.router) return
    this.#timer = setInterval(() => {
      if (this.member?.secondary) return
      if (this.#refresh || this.#root[backupLock].backup.gate) return
      this.#refresh = Promise.resolve()
        .then(() => this.#root.refreshLogicalSessionCache())
        .catch(() => {
          // The cache restores the unsaved generation for the next scheduled refresh.
        })
        .finally(() => {
          this.#refresh = undefined
        })
    }, logicalSessionRefreshMillis)
    this.#timer.unref()
  }
  #ttlInterval: number
  #parameters(cmd: Doc, write: boolean) {
    check(cmd.$db === 'admin', 'Server parameters require the admin database', 13)
    const first = this.dbs.values().next().value!
    const enabled = first.ttlMonitorIntervalMS > 0
    const delay = first.ttlMonitorIntervalMS || this.#ttlInterval
    const startup = {
      maxBSONDepth: first[aggregationMemory].maxBSONDepth,
      internalPipelineLengthLimit: first[aggregationMemory].pipelineLengthLimit,
      logicalSessionRefreshMillis: this.logicalSessionRefreshMillis,
      localLogicalSessionTimeoutMinutes: timeoutMinutes,
      maxSessions,
    }
    if (write)
      check(
        !Object.keys(startup).some((k) => Object.hasOwn(cmd, k)),
        Object.hasOwn(cmd, 'maxBSONDepth')
          ? 'not allowed to change [maxBSONDepth] at runtime'
          : Object.hasOwn(cmd, 'internalPipelineLengthLimit')
            ? 'not allowed to change [internalPipelineLengthLimit] at runtime'
            : 'Session parameters are set at startup',
        20,
      )
    const memory = first[aggregationMemory]
    const current = {
      ...startup,
      ...memory.parameters(),
      ...this.#root[operationRegistry].queryStats.parameters(),
      ttlMonitorEnabled: enabled,
      ttlMonitorSleepSecs: delay / 1000,
    }
    if (!write) {
      const entries = Object.entries(current).filter(
        ([key]) => cmd.getParameter === '*' || Object.hasOwn(cmd, key),
      )
      check(entries.length, 'No matching server parameter', 72)
      return Object.fromEntries(entries)
    }
    const keys = Object.keys(cmd).filter(
      (k) =>
        !k.startsWith('$') &&
        ![
          'setParameter',
          'lsid',
          'comment',
          'maxTimeMS',
          'apiVersion',
          'apiStrict',
          'apiDeprecationErrors',
        ].includes(k),
    )
    check(
      keys.length && keys.every((k) => Object.hasOwn(current, k)),
      'Unknown server parameter',
      72,
    )
    let next = delay
    if (Object.hasOwn(cmd, 'ttlMonitorSleepSecs')) {
      const seconds = Math.trunc(Number(cmd.ttlMonitorSleepSecs))
      check(
        numeric(cmd.ttlMonitorSleepSecs) && seconds > 0 && seconds * 1000 <= 2147483647,
        'Invalid ttlMonitorSleepSecs',
      )
      next = seconds * 1000
    }
    const flag = cmd.ttlMonitorEnabled
    const active = Object.hasOwn(cmd, 'ttlMonitorEnabled')
      ? flag != null && flag !== false && (!numeric(flag) || Number(flag) !== 0)
      : enabled
    const stats = this.#root[operationRegistry].queryStats
    stats.configure({
      samplesPerSecond: cmd.internalQueryStatsRateLimit,
      cacheSize: cmd.internalQueryStatsCacheSize,
    })
    memory.update(cmd)
    if (!Object.hasOwn(cmd, 'ttlMonitorEnabled') && !Object.hasOwn(cmd, 'ttlMonitorSleepSecs'))
      return { was: current[keys[0] as keyof typeof current] }
    this.#ttlInterval = next
    if (this.group) this.group.setIntervalMS(active ? next : 0)
    else first.ttlMonitorIntervalMS = active ? next : 0
    return { was: current[keys[0] as keyof typeof current] }
  }
  #database(name: string) {
    checkDatabaseName(name)
    if (this.group) return this.group.db(name)
    const db = this.dbs.get(name)
    check(db, 'Unknown database ' + name, 26)
    return db
  }
  #batch(
    session: string | undefined,
    ns: string,
    rows: Doc[],
    size?: number,
    single = false,
    source?: BatchSource,
    execution?: QueryExecution,
  ) {
    const cursor = { session, ns, rows, position: 0, expires: 0, source, execution }
    return this.#take(cursor, size ?? 101, true, single)
  }
  #take(cursor: Batch, size: number, first: boolean, single: boolean, id = Long.ZERO) {
    check(Number.isSafeInteger(size) && size >= 0, 'Invalid batch size')
    const batch: Doc[] = []
    if (!first) cursor.execution?.resume()
    const reader = cursor.source?.reader
    const depth = resultDepth(this.#root[aggregationMemory].maxBSONDepth)
    // MongoDB 8.0 checks the next BSON document against the partially built
    // reply. The firstBatch header takes one more byte than nextBatch.
    let bytes = reader ? (first ? 58 : 57) : 0
    while (batch.length < size) {
      if (!reader && cursor.position === cursor.rows.length) {
        if (!cursor.source?.pending.length) break
        cursor.rows = cursor.source.db[continueBatch](cursor.source)
        cursor.position = 0
        continue
      }
      const doc = reader ? reader.peek() : cursor.rows[cursor.position]
      if (doc === undefined) break
      bytes += calculateObjectSize(doc, {}, depth) + (reader ? 0 : 16)
      if (batch.length && bytes > maxDocumentSize) break
      // Each array element adds a BSON type byte and a terminated numeric key.
      if (reader) bytes += 2 + String(batch.length).length
      batch.push(doc)
      if (reader) reader.next()
      else cursor.position++
    }
    if (batch.length && cursor.source?.buffered) {
      cursor.source.name = undefined
      if (!reader && !cursor.source.pending.length) cursor.source = undefined
    }
    const more = reader
      ? !reader.done
      : cursor.position < cursor.rows.length || cursor.source?.pending.length
    cursor.execution?.batch(batch.length)
    if (!single && more) {
      if (cursor.source?.live) reader?.suspend()
      if (id.isZero()) id = this.#root[operationRegistry].cursorId()
      cursor.expires = cursor.source?.noCursorTimeout ? Infinity : Date.now() + 600000
      this.#batches.set(id.toString(), cursor)
    } else {
      cursor.execution?.finish()
      this.#release(this.#batches, id.toString(), 'final')
      id = Long.ZERO
    }
    return { cursor: { id, ns: cursor.ns, [first ? 'firstBatch' : 'nextBatch']: batch } }
  }
  async #readTail(c: TailCursor, id: Long, first: boolean, cmd: Doc) {
    const { scan } = c
    const key = id.toString()
    check(first || cmd.maxTimeMS == null || scan.awaitData, 'getMore maxTimeMS requires awaitData')
    check(cmd.batchSize == null || numeric(cmd.batchSize), 'Expected a numeric batch size', 14)
    check(cmd.maxTimeMS == null || numeric(cmd.maxTimeMS), 'Expected a numeric timeout', 14)
    const timeout = first || !scan.awaitData ? 0 : Number(cmd.maxTimeMS ?? 1000)
    const size = Number(cmd.batchSize ?? (first ? 101 : Number.MAX_SAFE_INTEGER))
    check(Number.isSafeInteger(timeout) && timeout >= 0, 'Invalid maxTimeMS')
    check(Number.isSafeInteger(size) && size >= 0, 'Invalid batch size')
    try {
      const rows = await scan.batch(!first && size === 0 ? Number.MAX_SAFE_INTEGER : size, timeout)
      check(!c.killed, 'Operation was interrupted', 11601)
      check(first || !scan.closed, 'Cursor was killed', 237)
      if (scan.closed) {
        this.#release(this.#tails, key, 'final')
        id = Long.ZERO
      } else {
        c.expires = c.noCursorTimeout ? Infinity : Date.now() + 600000
        this.#tails.set(key, c)
      }
      return { cursor: { id, ns: c.ns, [first ? 'firstBatch' : 'nextBatch']: rows } }
    } catch (error) {
      this.#release(this.#tails, key)
      scan.close()
      throw error
    }
  }
  async #readStream(c: StreamCursor, id: Long, first: boolean, size: number, timeout: number) {
    c.busy = true
    const key = id.toString()
    try {
      if (!first) this.afterCheckout?.()
      check(Number.isSafeInteger(size) && size >= 0, 'Invalid batch size')
      check(Number.isSafeInteger(timeout) && timeout >= 0, 'Invalid maxTimeMS')
      const batch: Doc[] = []
      let remaining = maxDocumentSize
      while (batch.length < size && !c.stream.closed) {
        const row = await c.stream[wireRead](
          batch.length ? 0 : timeout,
          batch.length ? remaining : Infinity,
          first,
        )
        if (!row) break
        const bytes = calculateObjectSize(row)
        if (bytes > maxDocumentSize) {
          checkInternalSize(
            calculateObjectSize({
              ok: 1,
              cursor: {
                id,
                ns: c.ns,
                [first ? 'firstBatch' : 'nextBatch']: [row],
                postBatchResumeToken: c.stream.resumeToken,
              },
            }),
          )
        }
        batch.push(row)
        remaining -= bytes + 16
        if (remaining <= 0) break
      }
      check(!c.killed, 'Operation was interrupted', 11601)
      if (c.stream.closed) {
        id = Long.ZERO
        this.#release(this.#streams, key, 'final')
      } else {
        c.expires = Date.now() + 600000
        this.#streams.set(key, c)
      }
      return {
        cursor: {
          ns: c.ns,
          id,
          [first ? 'firstBatch' : 'nextBatch']: batch,
          postBatchResumeToken: c.stream.resumeToken,
        },
      }
    } catch (error) {
      this.#release(this.#streams, key)
      await c.stream.close()
      if (error instanceof MongoError && resumable.has(error.code))
        error.details.errorLabels = ['ResumableChangeStreamError']
      throw error
    } finally {
      c.busy = false
    }
  }
  async execute(cmd: Doc, connection?: Connection): Promise<Doc> {
    const registry = this.#root[operationRegistry]
    const command = Object.keys(cmd)[0]
    const key = command.toLowerCase()
    if (
      command === 'reIndex' ||
      (command === 'explain' && object(cmd.explain) && Object.keys(cmd.explain)[0] === 'reIndex')
    ) {
      check(!this.router, 'Unknown command reIndex', 59)
      check(command !== 'explain', 'Cannot explain reIndex', 20)
      check(!Object.hasOwn(cmd, 'writeConcern'), 'Command does not support writeConcern', 72)
      if (cmd.maxTimeMS !== undefined) commandTimeout(cmd.maxTimeMS)
    }
    if (
      connection &&
      (key === 'hello' || key === 'ismaster') &&
      object(cmd.client) &&
      !connection.clientMetadata
    )
      connection.clientMetadata = cmd.client
    if (connection?.uid && (key === 'getmore' || key === 'killcursors')) {
      const ids = key === 'getmore' ? [cmd.getMore] : cmd.cursors
      check(Array.isArray(ids), 'Expected cursor ids', 14)
      for (const id of ids) {
        const k = String(id)
        const cursor = this.#batches.get(k) ?? this.#streams.get(k) ?? this.#tails.get(k)
        if (cursor)
          check(
            this.#activity.get(cursor)?.owner === connection.uid,
            'Cursor belongs to a different user',
            13,
          )
      }
    }
    const op = registry.begin(cmd, connection)
    try {
      if (key === 'hello' || key === 'ismaster') await this.monitor.awaitHello(cmd, op)
      const member = this.member
      const write = key !== 'validate' && needsWriteLock(cmd)
      if (member?.secondary) {
        if (member.arbiter && write && key !== 'aggregate')
          throw new MongoError(10107, 'not primary')
        if (member.initialSync || member.removed || member.arbiter)
          check(
            [
              'hello',
              'ismaster',
              'ping',
              'buildinfo',
              'listcommands',
              'connectionstatus',
              'serverstatus',
              'endsessions',
              'getdefaultrwconcern',
              'getcmdlineopts',
              'getparameter',
            ].includes(key) || key.startsWith('replset'),
            member.removed
              ? 'Member is outside the replica configuration'
              : member.arbiter
                ? 'node is not in primary or recovering state'
                : 'Member is performing initial sync',
            13436,
          )
        check(
          (!write || key === 'aggregate') && cmd.autocommit === undefined && !cmd.startTransaction,
          'not primary',
          10107,
        )
        check(!(key === 'fsync' && truth(cmd.lock)), 'Lock the primary for a backup', 10107)
        if (['find', 'aggregate', 'count', 'distinct', 'explain'].includes(key)) {
          check(
            ['secondary', 'secondaryPreferred', 'primaryPreferred', 'nearest'].includes(
              cmd.$readPreference?.mode,
            ),
            'not primary and secondaryOk=false',
            13435,
          )
          check(
            cmd.readConcern?.level !== 'linearizable',
            'Linearizable reads require the primary',
            10107,
          )
          const requested = cmd.readConcern?.afterClusterTime ?? cmd.readConcern?.atClusterTime
          if (
            requested instanceof Timestamp &&
            requested.compare(member.time) > 0 &&
            (requested.compare(member.set.latest.time) <= 0 ||
              (member.receivedTime && requested.compare(member.receivedTime()) <= 0))
          ) {
            check(
              await member.set.wait(
                () => member.removed || requested.compare(member.time) <= 0,
                commandTimeout(cmd.maxTimeMS ?? 0),
                op,
              ),
              'operation exceeded time limit',
              50,
            )
            check(!member.removed, 'Member is outside the replica configuration', 13436)
          }
        }
      }
      if (member && write && Object.hasOwn(cmd, 'writeConcern')) {
        validateWriteConcern(cmd.writeConcern, true)
        const timeout = cmd.writeConcern.wtimeout
        check(
          timeout === undefined ||
            (numeric(timeout) && Number(timeout) >= 0 && Number(timeout) <= 2147483647),
          'Invalid write concern timeout',
          9,
        )
      }
      if (write && key === 'aggregate' && member?.secondary && member.set.output)
        return member.set.output(cmd)
      const config = member?.set.membership
      const ordinaryRead =
        !write &&
        ['find', 'aggregate', 'count', 'distinct'].includes(key) &&
        !cmd.pipeline?.[0]?.$changeStream &&
        cmd.autocommit === undefined
      if (ordinaryRead && config?.defaults?.read && cmd.readConcern == null)
        cmd.readConcern = { level: config.defaults.read }
      if (cmd.readConcern?.level === 'linearizable') await member?.set.readBarrier?.()
      const point =
        cmd.readConcern == null
          ? undefined
          : checkReadCommand(cmd, this.allowTransactions, this.#root.operationTime)
      if (
        ordinaryRead &&
        member &&
        config?.members.some((m) => m.arbiter) &&
        ['majority', 'snapshot', 'linearizable'].includes(cmd.readConcern?.level)
      ) {
        const linear = cmd.readConcern.level === 'linearizable'
        const minimum = linear
          ? member.time
          : (cmd.readConcern.atClusterTime ?? cmd.readConcern.afterClusterTime)
        const available = () => {
          const committed = member.set.committed
          return !committed.isZero() && (!minimum || committed.compare(minimum) >= 0)
        }
        if (!available()) {
          check(
            await member.set.wait(
              () => available() || member.removed || (linear && member.secondary),
              commandTimeout(cmd.maxTimeMS ?? 0),
              op,
            ),
            'operation exceeded time limit',
            50,
          )
          check(!member.removed && !(linear && member.secondary), 'not primary', 10107)
        }
        const committed = member.set.committed
        const time = committed.compare(member.time) < 0 ? committed : member.time
        if (point) point.time ??= time
        else Reflect.set(cmd, readPoint, { time })
      }
      // A final getMore removes its cursor during dispatch.
      const id =
        key === 'getmore' && cmd.getMore instanceof Long ? cmd.getMore.toString() : undefined
      const cursor = id ? (this.#batches.get(id) ?? this.#tails.get(id)) : undefined
      const prior = cursor && this.#activity.get(cursor)?.atClusterTime
      const locks = this.#root[backupLock].backup
      if (locks.gate && (needsWriteLock(cmd) || (command === 'reIndex' && !this.allowTransactions)))
        await locks.waitForUnlock(op)
      const result = await this.#dispatch(cmd, op)
      const concern = cmd.writeConcern ?? (config && defaultWrite(config))
      if (
        member &&
        write &&
        concern?.w !== undefined &&
        !result.writeConcernError &&
        (cmd.autocommit !== false || key === 'committransaction')
      ) {
        const provenance = cmd.writeConcern
          ? 'clientSupplied'
          : config?.defaults?.write
            ? 'customDefault'
            : 'implicitDefault'
        const error = await member.acknowledge(concern, op, provenance)
        if (error) result.writeConcernError = error
      }
      const at = point && !point.missing ? (point.time ?? this.#root.operationTime) : prior
      if (at) {
        if (result.cursor) result.cursor.atClusterTime = at
        else if (key === 'distinct') result.atClusterTime = at
      }
      if (result.cursor?.id && !result.cursor.id.isZero()) this.#recordBatch(op, result.cursor)
      if (connection && (key === 'hello' || key === 'ismaster'))
        result.connectionId = connection.connectionId
      return result
    } finally {
      registry.end(op)
    }
  }
  async #dispatch(cmd: Doc, operation: Running): Promise<Doc> {
    this.#transactions.expire()
    const session =
      cmd.lsid == null
        ? undefined
        : this.#root[sessionCache].touch(sessionId(cmd.lsid), sessionUser(operation))
    if (cmd.autocommit !== undefined || cmd.startTransaction) {
      check(this.allowTransactions, 'Enable local transactions on the server', 20)
      if (session && cmd.startTransaction && cmd.txnNumber != null)
        this.#root[retryRegistry].observe(session, Long.fromValue(cmd.txnNumber), true)
      return this.#transactions.run(
        cmd,
        async () => {
          const identity = transactionIdentity(
            cmd.lsid.id,
            cmd.txnNumber,
            cmd.lsid.uid ?? undefined,
          )
          if (this.group) return this.group.beginTransaction(cmd, identity)
          const [name, root] = this.dbs.entries().next().value!
          const handle = await root[beginSessionTransaction](identity)
          return {
            db(database = name) {
              check(database === name, 'Database unavailable in mounted transaction', 263)
              return handle.db
            },
            commit: handle.commit,
            abort: handle.abort,
          }
        },
        async (transaction) => {
          const result = await this.#execute(cmd, operation, session, transaction)
          const cursor = result.cursor && this.#batches.get(String(result.cursor.id))
          if (cursor) cursor.transaction = transaction
          return result
        },
        operation.connection,
      )
    }
    const retry = retryCommand(cmd, session, this.allowTransactions)
    if (retry) this.#root[retryRegistry].observe(retry.session, retry.txn)
    const result = await this.#execute(cmd, operation, session, undefined, retry)
    retry?.describe(result)
    if (retry?.durabilityError) Object.assign(result, commitConcern(retry.durabilityError))
    return result
  }
  async #execute(
    cmd: Doc,
    operation: Running,
    session?: string,
    transaction?: GroupTransaction,
    retry?: RetryBatch,
  ): Promise<Doc> {
    const op = Object.keys(cmd)[0],
      name = cmd[op],
      database = cmd.$db
    if (this.router) validateReadTarget(cmd, true)
    validateTimestampOption(cmd, this.router)
    validateIdentity(cmd, this.router)
    if (!this.router) validateReadTarget(cmd, false)
    if (op === 'explain' && object(name)) {
      validateTimestampOption(name, this.router)
      validateIdentity(name, this.router)
      validateReadTarget(name, this.router, true)
    }
    for (const [id, cursor] of this.#batches)
      if (cursor.expires < Date.now()) this.#release(this.#batches, id, 'timeout')
    for (const [id, c] of this.#tails)
      if (!c.scan.busy && c.expires < Date.now()) {
        this.#release(this.#tails, id, 'timeout')
        c.scan.close()
      }
    for (const [id, c] of this.#streams)
      if (!c.busy && c.expires < Date.now()) {
        this.#release(this.#streams, id, 'timeout')
        await c.stream.close()
      }
    if (op === 'fsync' || op === 'fsyncUnlock') {
      check(database === 'admin', op + ' may only be run against the admin database.', 13)
      check(!transaction, op + ' is unavailable in a transaction', 263)
      check(!cmd.apiStrict, op + ' is outside API version 1', 323)
      check(!Object.hasOwn(cmd, 'writeConcern'), 'Command does not support writeConcern', 72)
      const queue = this.#root[backupLock]
      const result =
        op === 'fsyncUnlock'
          ? await queue.backup.unlock(operation)
          : await queue.backup.flush(
              this,
              queue.pending,
              { lock: truth(cmd.lock), maxTimeMS: cmd.maxTimeMS },
              operation,
            )
      if (op === 'fsync' && this.allowTransactions) this.#checkpoint()
      return {
        ...result,
        ...('lockCount' in result && { lockCount: Long.fromNumber(result.lockCount) }),
        ok: new Double(1),
      }
    }
    if (op === 'currentOp' || op === 'killOp') {
      check(database === 'admin', op + ' requires the admin database', 13)
      check(!cmd.apiStrict, op + ' is outside API version 1', 323)
      check(!Object.hasOwn(cmd, 'writeConcern'), 'Command does not support writeConcern', 72)
      check(
        cmd.readConcern?.level == null || cmd.readConcern.level === 'local',
        'Command requires local read concern',
        72,
      )
      const registry = this.#root[operationRegistry]
      if (op === 'currentOp') return registry.current(cmd)
      check(Object.hasOwn(cmd, 'op'), 'Missing field op', 4)
      return registry.kill(cmd.op)
    }
    switch (op.toLowerCase()) {
      case 'hello':
      case 'ismaster':
        return {
          ...(this.member?.hello() ?? {
            isWritablePrimary: true,
            topologyVersion: this.monitor.version,
          }),
          ismaster: !this.member?.secondary,
          helloOk: true,
          minWireVersion: 0,
          maxWireVersion: 25,
          maxBsonObjectSize: 16777216,
          maxMessageSizeBytes: maxMessage,
          maxWriteBatchSize: 100000,
          localTime: new Date(),
          logicalSessionTimeoutMinutes: timeoutMinutes,
          readOnly: false,
        }
      case 'getdefaultrwconcern':
      case 'setdefaultrwconcern': {
        check(
          op === 'getDefaultRWConcern' || op === 'setDefaultRWConcern',
          'Unknown command ' + op,
          59,
        )
        check(database === 'admin', op + ' may only be run against the admin database.', 13)
        check(!cmd.apiStrict, op + ' is outside API version 1', 323)
        check(!transaction, op + ' is unavailable in a transaction', 263)
        const set = this.member?.set
        check(
          set?.membership && set.reconfigure,
          'Cluster defaults require independent replica members',
          115,
        )
        if (op === 'getDefaultRWConcern') {
          check(!Object.hasOwn(cmd, 'writeConcern'), 'Command does not support writeConcern', 72)
          check(
            cmd.inMemory === undefined || typeof cmd.inMemory === 'boolean',
            'Expected a boolean inMemory',
            14,
          )
          const config = this.member?.arbiter
            ? { ...set.membership, defaults: undefined }
            : set.membership
          return describeDefaults(config, cmd.inMemory)
        }
        if (cmd.defaultWriteConcern !== undefined)
          validateWriteConcern(cmd.defaultWriteConcern, true)
        return set.reconfigure(cmd, operation)
      }
      case 'replsetreconfig':
      case 'replsetstepdown':
      case 'replsetstepup':
      case 'replsetfreeze':
      case 'replsetgetconfig':
      case 'replsetgetstatus':
      case 'replsetgetrbid': {
        check(
          [
            'replSetReconfig',
            'replSetStepDown',
            'replSetStepUp',
            'replSetFreeze',
            'replSetGetConfig',
            'replSetGetStatus',
            'replSetGetRBID',
          ].includes(op),
          'Unknown command ' + op,
          59,
        )
        check(database === 'admin', op + ' may only be run against the admin database.', 13)
        check(!cmd.apiStrict, op + ' is outside API version 1', 323)
        check(!transaction, op + ' is unavailable in a transaction', 263)
        check(!Object.hasOwn(cmd, 'writeConcern'), 'Command does not support writeConcern', 72)
        check(this.member, 'not running with --replSet', 76)
        if (op === 'replSetReconfig') {
          check(
            this.member.set.reconfigure,
            'Reconfiguration requires independent replica members',
            115,
          )
          return this.member.set.reconfigure(cmd, operation)
        }
        if (op === 'replSetStepDown' || op === 'replSetStepUp' || op === 'replSetFreeze')
          return this.member.set.command(this.member, cmd, operation)
        return {
          ok: new Double(1),
          ...(op === 'replSetGetConfig'
            ? this.member.config(cmd)
            : op === 'replSetGetStatus'
              ? this.member.status()
              : { rbid: this.member.rbid }),
        }
      }
      case 'ping':
        return {}
      case 'startsession':
      case 'refreshsessions':
      case 'endsessions':
      case 'killsessions':
      case 'killallsessions':
      case 'killallsessionsbypattern':
        check(!Object.hasOwn(cmd, 'writeConcern'), 'Command does not support writeConcern', 72)
        check(
          cmd.readConcern?.level == null || cmd.readConcern.level === 'local',
          'Command requires local read concern',
          72,
        )
        if (cmd.apiStrict)
          check(
            op === 'refreshSessions' || op === 'endSessions',
            'Command outside API version 1',
            323,
          )
        if (op === 'startSession')
          return this.#root[sessionCache].start(operation.connection?.uid, sessionUser(operation))
        if (op === 'refreshSessions' || op === 'endSessions') {
          validateCommandOptions(cmd, [], false)
          this.#root[sessionCache].apply(name ?? [], op === 'endSessions', sessionUser(operation))
        } else {
          check(
            ['killSessions', 'killAllSessions', 'killAllSessionsByPattern'].includes(op),
            'Unknown session command',
            59,
          )
          await this.#root[sessionCache].kill(await killFilter(op, name))
        }
        return {}
      case 'getparameter':
      case 'setparameter':
        check(!transaction, 'Server parameters are unavailable in a transaction', 263)
        return this.#parameters(cmd, op.toLowerCase() === 'setparameter')
      case 'serverstatus': {
        const ttl = {
          deletedDocuments: 0,
          passes: 0,
          subPasses: 0,
          collSubpassesIncreasedPriority: 0,
        }
        for (const db of this.dbs.values()) {
          const stats = db.ttlStats
          ttl.deletedDocuments += stats.deletedDocuments
          ttl.passes += stats.passes
          ttl.subPasses += stats.subPasses
        }
        // Databases in one server group share a single change journal.
        const changeStreams = this.dbs.values().next().value!.changeStreamStats
        let pinned = 0
        for (const c of this.#tails.values()) if (c.scan.busy) pinned++
        for (const c of this.#streams.values()) if (c.busy) pinned++
        const cursor = this.#cursorMetrics.snapshot(
          this.#batches.size + this.#tails.size + this.#streams.size,
          pinned,
        )
        return {
          ...(this.member &&
            cmd.repl !== false &&
            cmd.repl !== 0 && { repl: { ...this.member.hello(), rbid: this.member.rbid } }),
          connections: this.#root[operationRegistry].connections(this.host, this.#connectionsMade),
          logicalSessionRecordCache: this.#root[sessionCache].status,
          localTime: new Date(),
          version: '8.0.0-embedded',
          metrics: {
            ttl,
            changeStreams,
            cursor,
            queryStats: this.#root[operationRegistry].queryStats.status(),
          },
        }
      }
      case 'listcommands':
        return listCommands(cmd, this.router)
      case 'buildinfo':
        return {
          version: '8.0.0-embedded',
          versionArray: [8, 0, 0, 0],
          bits: 64,
          maxBsonObjectSize: 16777216,
        }
      case 'validatedbmetadata': {
        check(op === 'validateDBMetadata', 'Unknown command ' + op, 59)
        validateCommandOptions(cmd, ['apiParameters', 'db', 'collection'], false)
        const options = metadataOptions({
          apiParameters: cmd.apiParameters,
          db: cmd.db,
          collection: cmd.collection,
        })
        const routed = Reflect.get(cmd, routedMetadata)
        if (routed) return routed(options)
        return validateMetadata(metadataCatalog(MongoDB[catalogRoots](this.dbs), options), options)
      }
      case 'listdatabases': {
        check(op === 'listDatabases', 'Unknown command ' + op, 59)
        check(database === 'admin', 'listDatabases requires the admin database', 13)
        catalogCommand(cmd, true)
        const routed = Reflect.get(cmd, routedStatistics)
        const result = routed
          ? await routed()
          : this.group
            ? this.group.listDatabases(cmd)
            : MongoDB[databaseCatalog](this.dbs, cmd)
        return { ...result, ok: new Double(1) }
      }
    }
    if (op === 'analyzeShardKey' || op === 'configureQueryAnalyzer') {
      check(database === 'admin', op + ' requires the admin database', 13)
      check(!transaction, 'Analysis requires a separate operation', 263)
      check(!cmd.apiStrict, op + ' is outside API version 1', 323)
      check(this.member || this.router, op + ' requires a replica set or router', 20)
      check(
        !Object.hasOwn(cmd, 'writeConcern') &&
          (!cmd.readConcern?.level || cmd.readConcern.level === 'local'),
        'Unsupported read or write concern',
        72,
      )
      const target = analysisNamespace(name)
      const db = this.#database(target.db)
      return op === 'analyzeShardKey'
        ? db.analyzeShardKey(target.coll, cmd.key, cmd)
        : db.configureQueryAnalyzer(target.coll, cmd as QueryAnalyzerOptions)
    }
    if (
      (op === 'aggregate' || op === 'explain') &&
      Object.hasOwn((op === 'explain' ? name : cmd)?.pipeline?.[0] ?? {}, '$listSampledQueries')
    )
      check(this.member || this.router, '$listSampledQueries requires a replica set or router', 20)
    if (op === 'setQuerySettings' || op === 'removeQuerySettings') {
      check(database === 'admin', op + ' requires the admin database', 13)
      check(!transaction, 'Query settings cannot change inside a transaction', 263)
      check(!cmd.apiStrict, op + ' is outside API version 1', 323)
      validateCommandOptions(cmd, op === 'setQuerySettings' ? ['settings'] : [], false)
      check(this.allowTransactions, op + ' requires a replica set', 20)
      if (op === 'setQuerySettings')
        return this.#root.setQuerySettings(name as SettingsTarget, cmd.settings as QuerySettings)
      await this.#root.removeQuerySettings(name as SettingsTarget)
      return {}
    }
    if (op === 'renameCollection') {
      check(database === 'admin', 'renameCollection requires the admin database', 13)
      validateCommandOptions(cmd, ['to', 'dropTarget', 'stayTemp', 'collectionUUID'], true)
      check(!cmd.apiStrict, 'renameCollection is outside API version 1', 323)
      if (Object.hasOwn(cmd, 'writeConcern'))
        validateWriteConcern(cmd.writeConcern, !!this.member || this.router)
      const request = parseRename(name, cmd.to, cmd)
      try {
        if (this.group) await this.group.renameCollection(request)
        else {
          check(request.from.db === request.to.db, 'Database unavailable in this connection', 26)
          await this.#database(request.from.db)[renameLocal](request)
        }
      } catch (error) {
        if (error instanceof FileCommitError) return commitConcern(error)
        throw error
      }
      return {}
    }
    if (op === 'dataSize' || op === 'datasize' || op === 'splitVector') {
      const split = op === 'splitVector'
      check(!Object.hasOwn(cmd, 'writeConcern'), 'Command does not support writeConcern', 72)
      // splitVector accepts extra command fields, dataSize has a strict schema.
      validateCommandOptions(
        cmd,
        split
          ? Object.keys(cmd)
          : ['keyPattern', 'min', 'max', 'maxSize', 'maxObjects', 'estimate'],
        false,
      )
      check(!cmd.apiStrict, op + ' is outside API version 1', 323)
      Reflect.set(cmd, wireOperation, operation)
      check(
        typeof name === 'string',
        'Expected a fully qualified namespace',
        split ? 2 : name == null ? 40414 : 14,
      )
      const dot = name.indexOf('.')
      const dbName = dot < 0 ? name : name.slice(0, dot)
      const coll = dot < 0 ? '' : name.slice(dot + 1)
      check(dbName.length, 'Expected a database name', split ? 73 : 28539)
      check(!/[\\/ "]/.test(dbName), 'Invalid database name', split ? 73 : 13280)
      check(
        coll.length && !coll.startsWith('.') && !name.includes('\0') && byteLength(dbName) <= 63,
        'Invalid namespace',
        73,
      )
      const target = this.#database(dbName)[rangeCollection](coll)
      if (split) {
        const options = cmd as SplitVectorOptions
        const errmsg = splitInputError(options)
        if (errmsg) return { ok: new Double(0), errmsg }
        return { ...(await target.splitVector(options)), ok: new Double(1) }
      }
      const result = await target.dataSize(cmd)
      return {
        ...result,
        size: Long.fromNumber(result.size),
        numObjects: Long.fromNumber(result.numObjects),
        millis: Long.fromNumber(result.millis),
        ok: new Double(1),
      }
    }
    if (op === 'bulkWrite') {
      const { rows, counts } = await bulkCommand(
        transaction ? { ...cmd, ordered: true } : cmd,
        transaction?.db ?? ((name) => this.#database(name)),
        retry,
        this.router,
      )
      return {
        ...counts,
        ...this.#batch(session, 'admin.$cmd.bulkWrite', rows, cmd.cursor?.batchSize),
      }
    }
    const cluster =
      op === 'aggregate' && cmd.pipeline?.[0]?.$changeStream?.allChangesForCluster === true
    if (cluster)
      check(
        !transaction && name === 1 && database === 'admin',
        'Cluster streams must run on the admin database',
        72,
      )
    const adminCatalog =
      database === 'admin' &&
      !this.group &&
      ((op === 'aggregate' && Object.hasOwn(cmd.pipeline?.[0] ?? {}, '$listClusterCatalog')) ||
        (op === 'explain' &&
          name?.aggregate !== undefined &&
          Object.hasOwn(name.pipeline?.[0] ?? {}, '$listClusterCatalog')))
    check(!adminCatalog || !transaction, 'Catalog listing requires a separate operation', 263)
    const adminStream =
      database === 'admin' &&
      (cluster ||
        op === 'getMore' ||
        op === 'killCursors' ||
        (!this.group &&
          (adminCatalog ||
            Object.hasOwn(cmd.pipeline?.[0] ?? {}, '$currentOp') ||
            Object.hasOwn(name?.pipeline?.[0] ?? {}, '$currentOp') ||
            cmd.pipeline?.[0]?.$listLocalSessions ||
            name?.pipeline?.[0]?.$listLocalSessions ||
            Object.hasOwn(cmd.pipeline?.[0] ?? {}, '$shardedDataDistribution') ||
            Object.hasOwn(name?.pipeline?.[0] ?? {}, '$shardedDataDistribution') ||
            Object.hasOwn(cmd.pipeline?.[0] ?? {}, '$queryStats') ||
            Object.hasOwn(name?.pipeline?.[0] ?? {}, '$queryStats') ||
            Object.hasOwn(cmd.pipeline?.[0] ?? {}, '$listSampledQueries') ||
            Object.hasOwn(name?.pipeline?.[0] ?? {}, '$listSampledQueries') ||
            Object.hasOwn(cmd.pipeline?.[0] ?? {}, '$querySettings') ||
            Object.hasOwn(name?.pipeline?.[0] ?? {}, '$querySettings'))))

    const storedSessions =
      database === 'config' &&
      (name === 'system.sessions' ||
        cmd.collection === 'system.sessions' ||
        name?.aggregate === 'system.sessions' ||
        name?.find === 'system.sessions')
    check(!storedSessions || !transaction, 'Session collection unavailable in transaction', 263)
    const analysisName =
      op === 'getMore' ? cmd.collection : op === 'explain' ? (name?.find ?? name?.aggregate) : name
    const analysisRead =
      this.member &&
      database === 'config' &&
      ['sampledQueries', 'queryAnalyzers'].includes(analysisName) &&
      [
        'find',
        'aggregate',
        'explain',
        'count',
        'distinct',
        'listIndexes',
        'getMore',
        'killCursors',
      ].includes(op)
    const db = analysisRead
      ? this.#root[analysisCatalog](analysisName)
      : storedSessions && !this.group && !this.dbs.has(database)
        ? this.#root[sessionDatabase]()
        : adminStream
          ? this.dbs.values().next().value!
          : (transaction?.db(database) ?? this.#database(database))
    if (
      storedSessions &&
      !this.member?.secondary &&
      ['aggregate', 'find', 'listIndexes', 'explain'].includes(op)
    )
      await db[ensureSessionCollection]()
    if (['aggregate', 'find', 'distinct', 'count', 'explain'].includes(op)) {
      const read = op === 'explain' && object(name) ? name : cmd
      Reflect.set(read, wireOperation, operation)
      if (this.router) Reflect.set(read, queryStatsRouter, true)
      Reflect.set(read, statisticsHost, this.host)
      if (!this.group) {
        Reflect.set(read, mountedDatabase, database)
        if (adminCatalog) Reflect.set(read, catalogRoots, () => MongoDB[catalogRoots](this.dbs))
      }
    }
    let ns = database + '.' + name
    switch (op) {
      case 'dbHash':
      case 'dbhash': {
        validateCommandOptions(cmd, Object.keys(cmd), false)
        check(!cmd.apiStrict, op + ' is outside API version 1', 323)
        check(!transaction, op + ' is unavailable in a transaction', 263)
        check(name !== '', 'Expected a non-empty dbHash command', 73)
        check(
          !Object.hasOwn(cmd, '$_internalReadAtClusterTime'),
          'Test timestamps are unavailable',
          72,
        )
        Reflect.set(cmd, wireOperation, operation)
        Reflect.set(cmd, statisticsHost, this.host)
        Reflect.set(cmd, mountedDatabase, database)
        return { ...(await db.dbHash(cmd)), ok: new Double(1) }
      }
      case 'dbstats':
      case 'dbStats': {
        statsOptions(cmd, true)
        check(!transaction, 'Statistics are unavailable in a transaction', 263)
        const routed = Reflect.get(cmd, routedStatistics)
        if (routed) return routed()
        Reflect.set(cmd, mountedDatabase, database)
        const stats = await db.stats(cmd)
        return Object.fromEntries(
          Object.entries(stats).map(([key, value]) => [
            key,
            typeof value === 'number' ? new Double(value) : value,
          ]),
        )
      }
      case 'dropDatabase':
        await db.dropDatabase()
        return { dropped: database }
      case 'listCollections': {
        const batchSize = catalogCommand(cmd, false)
        const rows = await db
          .listCollections(cmd.filter, {
            nameOnly: cmd.nameOnly,
            authorizedCollections: cmd.authorizedCollections,
          })
          .toArray()
        return this.#batch(session, database + '.$cmd.listCollections', rows, batchSize)
      }
      case 'getMore': {
        validateGetMore(cmd)
        const tail = this.#tails.get(String(name))
        if (tail) {
          check(!transaction && tail.ns === database + '.' + cmd.collection, 'Cursor not found', 43)
          check(!tail.scan.busy, 'Cursor already in use', 143)
          operation.cursor = this.#checkContinuation(tail, cmd, session)
          operation.interrupt = () => {
            tail.killed = true
            tail.scan.close()
          }
          return this.#readTail(tail, Long.fromValue(name), false, cmd)
        }
        const live = this.#streams.get(String(name))
        if (live) {
          check(!transaction && live.ns === database + '.' + cmd.collection, 'Cursor not found', 43)
          check(!live.busy, 'Cursor already in use', 143)
          operation.cursor = this.#checkContinuation(live, cmd, session)
          operation.interrupt = () => {
            live.killed = true
            void live.stream.close()
          }
          return this.#readStream(
            live,
            Long.fromValue(name),
            false,
            cmd.batchSize || Number.MAX_SAFE_INTEGER,
            Number(cmd.maxTimeMS ?? 1000),
          )
        }
        const size = findSize(cmd.batchSize, 'batchSize')
        const c = this.#batches.get(String(name))
        if (c?.source?.reader && c.ns !== database + '.' + cmd.collection)
          throw new MongoError(13, 'Cursor belongs to a different namespace', {
            codeName: 'Unauthorized',
          })
        if (!c || c.transaction !== transaction || c.ns !== database + '.' + cmd.collection)
          throw new MongoError(43, 'Cursor not found', { codeName: 'CursorNotFound' })
        if (Object.hasOwn(cmd, 'maxTimeMS')) {
          check(
            cmd.maxTimeMS == null || numeric(cmd.maxTimeMS),
            'Expected a number for maxTimeMS',
            14,
          )
          fail(2, 'getMore maxTimeMS requires awaitData')
        }
        this.#checkContinuation(c, cmd, session)
        try {
          if (c.source) c.source.db[checkBatch](c.source)
          return this.#take(c, size || Number.MAX_SAFE_INTEGER, false, false, Long.fromValue(name))
        } catch (error) {
          this.#release(this.#batches, String(name))
          throw error
        }
      }
      case 'killCursors': {
        const cursorsKilled = [],
          cursorsNotFound = []
        for (const id of cmd.cursors) {
          const tail = this.#tails.get(String(id))
          if (tail && tail.ns === ns && !transaction) {
            tail.scan.close()
            this.#release(this.#tails, String(id))
            cursorsKilled.push(id)
            continue
          }
          const live = this.#streams.get(String(id))
          if (live && live.ns === ns && !transaction) {
            await live.stream.close()
            this.#release(this.#streams, String(id))
            cursorsKilled.push(id)
            continue
          }
          if (
            this.#batches.get(String(id))?.ns === ns &&
            this.#batches.get(String(id))?.transaction === transaction
          ) {
            this.#release(this.#batches, String(id))
            cursorsKilled.push(id)
          } else cursorsNotFound.push(id)
        }
        return { cursorsKilled, cursorsNotFound, cursorsAlive: [], cursorsUnknown: [] }
      }
      case 'explain': {
        const operation = Object.keys(name)[0]
        if (
          name.collectionUUID != null &&
          ['insert', 'createIndexes', 'dropIndexes', 'collMod', 'drop'].includes(operation)
        )
          fail(20, 'Command cannot be explained')
        if (operation === 'update' || operation === 'delete')
          return explainWrite(
            db.collection(name[operation]),
            name,
            cmd.verbosity ?? 'allPlansExecution',
          )
        const modify = name.findAndModify ?? name.findandmodify
        if (modify !== undefined)
          return modifyCommand(
            db.collection(modify),
            name,
            false,
            cmd.verbosity ?? 'allPlansExecution',
          )
        if (name.count !== undefined)
          return explain(
            await db.collection(name.count).explainCount(name.query, name),
            name,
            cmd.verbosity,
          )
        if (name.distinct !== undefined) {
          const plan = await db
            .collection(name.distinct)
            .explainDistinct(name.key, name.query, name)
          return explain(plan, name, cmd.verbosity)
        }
        const cursor =
          name.aggregate !== undefined
            ? name.aggregate === 1
              ? db.aggregate(name.pipeline, name)
              : db.collection(name.aggregate).aggregate(name.pipeline, name)
            : // A find explain parses the UUID but does not open the guarded cursor.
              db
                .collection(name.find)
                .find(
                  name.filter,
                  name.collectionUUID == null ? name : { ...name, collectionUUID: undefined },
                )
        const plan = await cursor.explain(cmd.verbosity ?? 'executionStats')
        const description = explain(plan, name, cmd.verbosity)
        if (this.router && plan.stage === 'QUERY_STATS')
          return {
            splitPipeline: null,
            mongos: { host: this.host, stages: Reflect.get(description, 'stages') },
            command: name,
          }
        return description
      }
    }
    if (
      op === 'aggregate' &&
      cmd.pipeline?.[0] &&
      Object.hasOwn(cmd.pipeline[0], '$changeStream')
    ) {
      if (cmd.explain)
        return this.#execute({ explain: cmd, $db: database }, operation, session, transaction)
      check(
        cluster || !['admin', 'local', 'config'].includes(database),
        'Change streams require an application database',
        73,
      )
      const settings = streamOptions(cmd.pipeline[0], cmd)
      const stream =
        cluster && this.group
          ? this.group.watch(cmd.pipeline.slice(1), settings)
          : db.watchNamespace(
              name === 1 ? undefined : name,
              cmd.pipeline.slice(1),
              settings,
              cluster ? this.dbs.keys().next().value! : database,
              cluster,
            )
      return this.#readStream(
        {
          session,
          ns: name === 1 ? database + '.$cmd.aggregate' : ns,
          stream,
          expires: 0,
          busy: false,
        },
        this.#root[operationRegistry].cursorId(),
        true,
        cmd.cursor?.batchSize ?? 101,
        0,
      )
    }
    if (op === 'aggregate' && cmd.explain)
      return this.#execute({ explain: cmd, $db: database }, operation, session, transaction)
    if (op === 'aggregate' && name === 1)
      return this.#batch(
        session,
        database + '.$cmd.aggregate',
        await db.aggregate(cmd.pipeline, cmd).toArray(),
        cmd.cursor?.batchSize,
      )
    if (op === 'reIndex') {
      check(
        name.length && !name.startsWith('.') && !name.includes('\0'),
        'Invalid collection name',
        73,
      )
      check(!this.allowTransactions, 'reIndex requires a standalone server', 20)
      check(!name.includes('$'), 'Collection does not exist', 26)
      const options = { maxTimeMS: cmd.maxTimeMS, [wireOperation]: operation }
      return db.collection(name).reIndex(options)
    }
    if (op === 'validate') {
      check(!cmd.apiStrict, 'validate is outside API version 1', 323)
      check(!Object.hasOwn(cmd, 'writeConcern'), 'Command does not support writeConcern', 72)
      check(
        typeof name === 'string' && name.length && !name.includes('\0') && !name.startsWith('.'),
        'Invalid collection name',
        73,
      )
      const report = await db[validateCommand](name, cmd, {
        database,
        replicated: this.allowTransactions,
        checkpoint: this.#checkpoints.get(database),
      })
      return { ...report, ok: new Double(1) }
    }
    if (uuidReads.has(op) || op === 'aggregate') {
      const named = typeof name === 'string' ? db.collection(name) : undefined
      const c =
        named ??
        db[readByUUID](name, (coll) => {
          Reflect.get(cmd, authorizeUUID)?.(coll)
          ns = database + '.' + coll
          cmd[op] = coll
        })
      switch (op) {
        case 'listIndexes': {
          const indexes = await c.indexes()
          return this.#batch(
            session,
            ns,
            indexes.map((x) => ({ v: 2, ...x })),
            cmd.cursor?.batchSize,
          )
        }
        case 'find':
        case 'aggregate': {
          const find = op === 'find'
          if (find) {
            for (const field of ['filter', 'projection', 'sort'])
              check(
                cmd[field] === undefined || object(cmd[field]),
                'Expected a document for ' + field,
                14,
              )
            for (const field of ['skip', 'limit', 'batchSize'])
              if (Object.hasOwn(cmd, field)) cmd[field] = findSize(cmd[field], field)
            if (cmd.sort && !Object.keys(cmd.sort).length) delete cmd.sort
            for (const field of [
              'tailable',
              'awaitData',
              'singleBatch',
              'noCursorTimeout',
              'allowDiskUse',
            ])
              check(
                cmd[field] === undefined || typeof cmd[field] === 'boolean',
                'Expected a boolean ' + field,
                14,
              )
            if (cmd.tailable)
              return this.#readTail(
                {
                  get ns() {
                    return ns
                  },
                  session,
                  scan: c[openTail](cmd.filter, cmd),
                  noCursorTimeout: cmd.noCursorTimeout,
                  expires: 0,
                },
                this.#root[operationRegistry].cursorId(),
                true,
                cmd,
              )
          }
          const source = new BatchSource(db, this.router)
          Reflect.set(cmd, batchSource, source)
          const cursor = find ? c.find(cmd.filter, cmd) : named!.aggregate(cmd.pipeline, cmd)
          const { reader, plan, rows, execution } = await cursor[findBatch]()
          const key = plan.keyPattern
          operation.planSummary = key
            ? 'IXSCAN { ' +
              Object.entries(key)
                .map(([name, value]) => name + ': ' + value)
                .join(', ') +
              ' }'
            : plan.stage
          if (reader) {
            source.reader = reader
            // A transaction owns an isolated database that includes its staged writes.
            source.live = !!transaction || (!this.router && !Reflect.has(cmd, readPoint))
            source.noCursorTimeout = cmd.noCursorTimeout
          }
          const depth = resultDepth(this.#root[aggregationMemory].maxBSONDepth)
          const closed =
            find &&
            (cmd.singleBatch ||
              !source.name ||
              plan.stage === 'EOF' ||
              (cmd.batchSize === 0 && emptyFind(cmd.filter ?? {})))
          return this.#batch(
            session,
            ns,
            find ? rows.map(clone) : rows.map((row) => copyResult(row, depth)),
            find ? cmd.batchSize : cmd.cursor?.batchSize,
            closed,
            source,
            execution,
          )
        }
        case 'count':
          return { n: await c.count(cmd.query, cmd) }
        case 'distinct': {
          const values = await c.distinct(cmd.key, cmd.query, cmd)
          return {
            values: values.length && values[0] === undefined ? DistinctArray.from(values) : values,
          }
        }
      }
    }
    check(typeof name === 'string', 'Unknown command ' + op, 59)
    const c = retry ? db[retryCollection](name, retry) : db.collection(name)

    switch (op) {
      case 'create':
        await db.createCollection(name, cmd)
        return {}
      case 'collstats':
      case 'collStats':
        statsOptions(cmd, false)
        return (
          Reflect.get(cmd, routedStatistics) ?? { ...(await c.stats({ scale: cmd.scale })), ns }
        )
      case 'convertToCapped':
        await db.convertToCapped(name, cmd.size)
        return {}
      case 'cloneCollectionAsCapped':
        await db.cloneCollectionAsCapped(name, cmd.toCollection, cmd.size)
        return {}
      case 'collMod':
        return db.modifyCollection(name, cmd)
      case 'drop':
        check(await db.dropCollection(name, cmd), 'Namespace not found', 26)
        return { ns }
      case 'insert':
      case 'update':
      case 'delete': {
        const operations =
          op === 'insert'
            ? cmd.documents.map((document: Doc) => ({ insertOne: { document } }))
            : writeOperations(cmd, !!transaction)
        let result, writeErrors
        const excluded =
          cmd.collectionUUID != null
            ? 'collectionUUID'
            : Object.hasOwn(cmd, 'bypassEmptyTsReplacement')
              ? 'bypassEmptyTsReplacement'
              : undefined
        try {
          if (this.router && cmd.apiStrict && excluded)
            fail(323, op + '.' + excluded + ' is outside API version 1')
          result = await c.bulkWrite(operations, {
            collectionUUID: cmd.collectionUUID,
            ...sampleOptions(cmd),
            ordered: cmd.ordered,
            let: cmd.let,
            bypassDocumentValidation: cmd.bypassDocumentValidation,
            bypassEmptyTsReplacement: cmd.bypassEmptyTsReplacement,
          })
        } catch (e) {
          if (
            this.router &&
            ((e instanceof CollectionUUIDMismatch && e.timeSeries) ||
              (e instanceof MongoError && e.code === 323 && excluded))
          ) {
            const count = cmd.ordered === false ? operations.length : 1
            return {
              n: 0,
              ...(op === 'update' && { nModified: 0 }),
              writeErrors: Array.from({ length: count }, (_, index) => ({
                index,
                code: e.code,
                errmsg: e.message,
                ...writeErrorDetails(e.code, e.details),
              })),
            }
          }
          if (!(e instanceof BulkWriteError)) throw e
          result = e.result
          writeErrors = e.writeErrors.map(({ details, ...error }) => ({
            ...error,
            ...writeErrorDetails(error.code, details),
          }))
        }
        const response: Doc = {
          n:
            result.insertedCount + result.matchedCount + result.upsertedCount + result.deletedCount,
        }
        if (writeErrors) response.writeErrors = writeErrors
        if (op === 'update') response.nModified = result.modifiedCount
        if (result.upsertedCount)
          response.upserted = Object.entries(result.upsertedIds).map(([index, _id]) => ({
            index: Number(index),
            _id,
          }))
        return response
      }
      case 'findAndModify':
      case 'findandmodify':
        if (Object.hasOwn(cmd, 'writeConcern'))
          validateWriteConcern(cmd.writeConcern, !!this.member || this.router)
        return modifyCommand(c, cmd, !!transaction)
      case 'planCacheClear':
      case 'planCacheSetFilter':
      case 'planCacheListFilters':
      case 'planCacheClearFilters': {
        check(!cmd.apiStrict, 'Plan cache commands are outside API version 1', 323)
        check(!Object.hasOwn(cmd, 'writeConcern'), 'Command does not accept writeConcern', 72)
        if (op === 'planCacheListFilters') return { filters: await c.planCacheListFilters() }
        if (op === 'planCacheSetFilter') await c.planCacheSetFilter(cmd as IndexFilter)
        else if (op === 'planCacheClear') await c.planCacheClear(cmd as PlanCacheShape)
        else await c.planCacheClearFilters(cmd as PlanCacheShape)
        return {}
      }
      case 'createIndexes': {
        const { numIndexesBefore, numIndexesAfter } = await c[buildIndexes](cmd.indexes, cmd)
        return { numIndexesBefore, numIndexesAfter }
      }
      case 'dropIndexes':
        if (cmd.index === '*') await c.dropIndexes(cmd)
        else await c.dropIndex(cmd.index, cmd)
        return {}
      default:
        fail(59, 'Unknown command ' + op)
    }
  }
}
