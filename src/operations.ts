import { QueryStatsStore } from './query/query-stats.js'
import { Binary, calculateObjectSize, hex, Long, ObjectId, Timestamp, UUID } from './bson/bson.js'
import { now } from './metrics.js'
import { queryInteger } from './expressions/numeric-predicates.js'
import { compile } from './query/query.js'
import { sessionId, type SessionId } from './write/sessions.js'
import { MongoError, check, clone, numeric, object, type Doc } from './values.js'

export const operationRegistry = Symbol('operationRegistry')
export const wireOperation = Symbol('wireOperation')
export interface ReadRequest {
  snapshot?: import('./replication/read-concern.js').ReadPoint
  after?: Timestamp
  command: Doc
  options: object
  session?: SessionId
  inspect?: boolean
  deadline?: number
}
export interface CurrentOpOptions {
  allUsers?: boolean
  idleConnections?: boolean
  idleCursors?: boolean
  idleSessions?: boolean
  localOps?: boolean
  truncateOps?: boolean
  backtrace?: boolean
  targetAllNodes?: boolean
}
export interface CursorInfo {
  cursorId: Long
  createdDate: Date
  lastAccessDate: Date
  nDocsReturned: Long
  nBatchesReturned: Long
  noCursorTimeout: boolean
  tailable: boolean
  awaitData: boolean
  originatingCommand: Doc
  operationUsingCursorId?: Long
}
export interface CurrentOperation extends Doc {
  type: 'op' | 'idleCursor' | 'idleSession'
  host: string
  opid?: number
  active?: boolean
  ns?: string
  op?: string
  command?: Doc
  lsid?: SessionId
  cursor?: CursorInfo
}
export interface Connection {
  uid?: Binary
  principal?: { user: string; db: string }
  host: string
  client: string
  connectionId: number
  clientMetadata?: Doc
}
export interface CursorActivity {
  api: import('./network/stable-api.js').ApiParameters
  owner?: Binary
  atClusterTime?: Timestamp
  info: CursorInfo
  planSummary?: string
  lsid?: SessionId
}
export interface Running {
  id: number
  started: number
  cmd: Doc
  host: string
  connection?: Connection
  cursor?: CursorActivity
  interrupt?: () => void
  interrupted?: boolean
  waitingForLock?: boolean
  backupWorker?: boolean
  planSummary?: string
}
export function opOptions(input: unknown): CurrentOpOptions {
  check(object(input), '$currentOp requires an options document', 14)
  for (const [key, v] of Object.entries(input)) {
    check(
      [
        'allUsers',
        'idleConnections',
        'idleCursors',
        'idleSessions',
        'localOps',
        'truncateOps',
        'backtrace',
        'targetAllNodes',
      ].includes(key),
      'Unknown $currentOp option ' + key,
      40415,
    )
    check(typeof v === 'boolean', 'Expected a boolean ' + key, 14)
  }
  check(!input.targetAllNodes, 'targetAllNodes requires a sharded cluster', 9)
  return input
}
const generic = new Set([
  'currentOp',
  '$all',
  '$ownOps',
  '$db',
  '$readPreference',
  '$clusterTime',
  'lsid',
  'comment',
  'maxTimeMS',
  'apiVersion',
  'apiStrict',
  'apiDeprecationErrors',
  'readConcern',
  'operationTime',
  'clientOperationKey',
])
function namespace(cmd: Doc) {
  const name = Object.keys(cmd)[0]
  if ((name === 'dataSize' || name === 'datasize') && typeof cmd[name] === 'string')
    return cmd[name]
  if (name === 'splitVector' || name === 'dbHash' || name === 'dbhash')
    return (cmd.$db ?? 'admin') + '.$cmd'
  const coll =
    name === 'getMore'
      ? cmd.collection
      : name === 'currentOp' || (name === 'aggregate' && cmd.aggregate === 1)
        ? '$cmd.aggregate'
        : typeof cmd[name] === 'string'
          ? cmd[name]
          : '$cmd'
  return (cmd.$db ?? 'admin') + '.' + coll
}
function connectionFields(connection: Connection) {
  const { connectionId, client, clientMetadata } = connection
  const appName = clientMetadata?.application?.name
  return {
    desc: 'conn' + connectionId,
    ...(connection.principal && { effectiveUsers: [connection.principal] }),
    connectionId,
    client,
    ...(appName && { appName }),
    ...(clientMetadata && { clientMetadata }),
  }
}
// Bound the diagnostic preview independently of the stored command. A comment
// remains searchable even when the rest of the command is truncated.
function preview(v: any): string {
  if (typeof v === 'string') return JSON.stringify(v.length > 150 ? v.slice(0, 150) + '...' : v)
  if (v instanceof UUID) return 'UUID("' + v.toString() + '")'
  if (v instanceof ObjectId) return "ObjectId('" + v.toString() + "')"
  if (v instanceof Timestamp) return 'Timestamp(' + (v.high >>> 0) + ', ' + (v.low >>> 0) + ')'
  if (v instanceof Binary)
    return 'BinData(' + v.sub_type + ', ' + hex(v.buffer.subarray(0, 500)).toUpperCase() + ')'
  if (!object(v) && !Array.isArray(v)) return String(v).slice(0, 1000)
  const array = Array.isArray(v)
  let result = array ? '[' : '{'
  for (const key of Object.keys(v)) {
    result += result.length > 1 ? ', ' : ' '
    if (!array) result += key + ': '
    result += preview(Reflect.get(v, key))
    if (result.length > 1000) return result.slice(0, 997) + '...'
  }
  if (result.length > 1) result += ' '
  return result + (array ? ']' : '}')
}
function commandDocument(command: Doc, truncate?: boolean): Doc {
  const stats = command.pipeline?.[0]?.$queryStats
  if (stats?.transformIdentifiers?.hmacKey) {
    const transformIdentifiers = { ...stats.transformIdentifiers, hmacKey: '###' }
    command = {
      ...command,
      pipeline: [{ $queryStats: { ...stats, transformIdentifiers } }, ...command.pipeline.slice(1)],
    }
  }
  if (!truncate || calculateObjectSize(command) <= 1000) return command
  const { comment, ...rest } = command
  return {
    $truncated: preview(rest),
    ...(Object.hasOwn(command, 'comment') && { comment }),
  }
}
function cursorDocument(info: CursorInfo, truncate?: boolean, opid?: number): CursorInfo {
  return {
    ...info,
    originatingCommand: commandDocument(info.originatingCommand, truncate),
    ...(opid !== undefined && { operationUsingCursorId: Long.fromNumber(opid) }),
  }
}
export function idleCursor(
  host: string,
  ns: string,
  activity: CursorActivity,
  truncate?: boolean,
): CurrentOperation {
  const { lsid, planSummary, info } = activity
  return {
    type: 'idleCursor',
    host,
    ns,
    ...(lsid && { lsid }),
    ...(planSummary !== undefined && { planSummary }),
    cursor: cursorDocument(info, truncate),
  }
}
function activeRow(op: Running, time: string, truncate?: boolean): CurrentOperation {
  const elapsed = Math.max(0, Math.floor((now() - op.started) * 1000))
  const { host, connection, cmd, cursor, id } = op
  if (op.backupWorker)
    return {
      type: 'op',
      host,
      desc: 'fsyncLockWorker',
      active: true,
      currentOpTime: time,
      isFromUserConnection: false,
      opid: id,
      secs_running: Long.fromNumber(Math.floor(elapsed / 1e6)),
      microsecs_running: Long.fromNumber(elapsed),
      op: 'none',
      ns: '',
      command: {},
      waitingForLock: false,
      locks: {
        MultiDocumentTransactionsBarrier: 'R',
        ReplicationStateTransition: 'w',
        Global: 'R',
      },
    }
  const name = Object.keys(cmd)[0]
  const command = { ...cmd }
  if (
    cursor &&
    command.comment === undefined &&
    cursor.info.originatingCommand.comment !== undefined
  )
    command.comment = cursor.info.originatingCommand.comment
  const lsid = cmd.lsid ? sessionId(cmd.lsid) : cursor?.lsid
  const summary = cursor?.planSummary ?? op.planSummary
  return {
    type: 'op',
    host,
    ...(connection ? connectionFields(connection) : { desc: 'embedded' }),
    active: true,
    currentOpTime: time,
    isFromUserConnection: true,
    threaded: !!connection,
    opid: id,
    ...(lsid && { lsid }),
    secs_running: Long.fromNumber(Math.floor(elapsed / 1e6)),
    microsecs_running: Long.fromNumber(elapsed),
    op:
      name === 'getMore'
        ? 'getmore'
        : name === 'find'
          ? 'query'
          : name === 'delete'
            ? 'remove'
            : name === 'insert' || name === 'update'
              ? name
              : 'command',
    ns: namespace(cmd),
    redacted: false,
    command: commandDocument(command, truncate),
    queryFramework: 'classic',
    ...(summary && { planSummary: summary }),
    ...(cursor && { cursor: cursorDocument(cursor.info, truncate, id) }),
    ...(op.interrupted && { killPending: true }),
    numYields: 0,
    locks: op.waitingForLock ? { ReplicationStateTransition: 'w', Global: 'w' } : {},
    waitingForLock: !!op.waitingForLock,
    lockStats: {},
    waitingForFlowControl: false,
    flowControlStats: {},
  }
}
export class Operations {
  readonly queryStats = new QueryStatsStore()
  profile(cmd: Doc, table: import('./indexes/indexes.js').Table | undefined, started: number) {
    const op: Running | undefined = Reflect.get(cmd, wireOperation)
    return this.queryStats.begin(cmd, table, op?.connection?.clientMetadata, started)
  }
  #next = 0
  #connection = 0
  // Listeners sharing a client use one cursor namespace. Keep IDs above
  // the driver's automatic number promotion range.
  #cursorId = 1n << 56n
  cursorId() {
    return Long.fromBigInt(++this.#cursorId)
  }
  #active = new Map<number, Running>()
  #connections = new Set<Connection>()
  readonly sources = new Set<(options: CurrentOpOptions) => Iterable<CurrentOperation>>()
  connect(host: string, client: string) {
    const connection: Connection = { host, client, connectionId: ++this.#connection }
    this.#connections.add(connection)
    return connection
  }
  connections(host: string, totalCreated: number) {
    let current = 0,
      active = 0
    for (const connection of this.#connections) if (connection.host === host) current++
    for (const op of this.#active.values()) if (op.connection?.host === host) active++
    return { current, totalCreated, active, threaded: current }
  }
  disconnect(connection: Connection) {
    this.#connections.delete(connection)
    for (const op of this.#active.values()) if (op.connection === connection) op.interrupt?.()
  }
  begin(cmd: Doc, connection?: Connection): Running {
    do {
      this.#next = (this.#next % 2147483647) + 1
    } while (this.#active.has(this.#next))
    const op: Running = {
      id: this.#next,
      started: now(),
      cmd,
      host: connection?.host ?? 'embedded',
      connection,
    }
    this.#active.set(op.id, op)
    return op
  }
  // Waiting readers own no state yet. Cancelling this wait leaves the pending
  // publication, and every other reader waiting on it, untouched.
  readAfter<T>(pending: Promise<void>, db: string, request: ReadRequest, read: () => T) {
    const wire: Running | undefined = Reflect.get(request.options, wireOperation)
    const op =
      wire ??
      this.begin({
        ...request.command,
        ...request.options,
        ...(request.session && { lsid: request.session }),
        $db: db,
      })
    return new Promise<T>((resolve, reject) => {
      const timer =
        request.deadline === undefined
          ? undefined
          : setTimeout(
              () => {
                finish()
                reject(new MongoError(50, 'operation exceeded time limit'))
              },
              Math.max(0, Math.ceil(request.deadline - now())),
            )
      const finish = () => {
        if (timer) clearTimeout(timer)
        op.interrupt = undefined
        if (!wire) this.end(op)
      }
      op.interrupt = () => {
        finish()
        reject(new MongoError(11601, 'Operation was interrupted'))
      }
      // Capture the snapshot inside the queue callback. Yielding before read()
      // could expose a later write that was queued behind this reader.
      pending
        .then(() => {
          if (!op.interrupt) return
          finish()
          resolve(read())
        })
        .catch((error) => {
          finish()
          reject(error)
        })
    })
  }
  end(op: Running) {
    this.#active.delete(op.id)
  }
  kill(value: unknown) {
    check(numeric(value), 'Expected numeric operation ID', 14)
    const n = queryInteger(value)
    check(n !== undefined, 'Expected integer operation ID')
    check(n >= -2147483648n && n <= 2147483647n, 'Operation ID must fit in 32 bits', 26823)
    const op = this.#active.get(Number(n))
    if (op?.interrupt && !op.interrupted) {
      op.interrupted = true
      op.interrupt()
    }
    return { info: 'attempting to kill op' }
  }
  list(options: CurrentOpOptions): CurrentOperation[] {
    const time = new Date().toISOString()
    const busy = new Set<Connection>()
    const rows: CurrentOperation[] = []
    for (const op of this.#active.values()) {
      if (op.connection) busy.add(op.connection)
      rows.push(activeRow(op, time, options.truncateOps))
    }
    if (options.idleConnections)
      for (const c of this.#connections)
        if (!busy.has(c))
          rows.push({
            type: 'op',
            host: c.host,
            ...connectionFields(c),
            active: false,
            currentOpTime: time,
            isFromUserConnection: true,
            threaded: true,
          })
    if (options.idleCursors || options.idleSessions !== false)
      for (const source of this.sources) for (const row of source(options)) rows.push(row)
    return rows.map(clone)
  }
  current(cmd: Doc) {
    const match = compile(
      Object.fromEntries(Object.entries(cmd).filter(([key]) => !generic.has(key))),
    )
    const rows = this.list({ idleConnections: !!cmd.$all, truncateOps: true })
    return {
      inprog: rows.filter(match),
      ...(rows.some((row) => row.desc === 'fsyncLockWorker') && {
        fsyncLock: true,
        info: 'use db.fsyncUnlock() to terminate the fsync write/snapshot lock',
      }),
    }
  }
}
