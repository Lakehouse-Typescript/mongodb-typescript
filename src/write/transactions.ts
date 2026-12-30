import { apiParameters, matchApi, type ApiParameters } from '../network/stable-api.js'
import { Long, Timestamp } from '../bson/bson.js'
import { now } from '../metrics.js'
import type { Connection, CurrentOperation } from '../operations.js'
import { sessionId, sessionKey, type SessionId, type SessionFilter } from './sessions.js'
import { transactionReadConcern } from './transaction-state.js'
import { FileCommitError } from '../storage/file.js'
import type { GroupTransaction } from '../database.js'
import { check, MongoError, type Doc } from '../values.js'

type SessionTransaction = {
  api: ApiParameters
  id: string
  expires: number
  level: string
  lsid: SessionId
  readConcern?: Doc
  connection?: Connection
  busy: number
  activeMicros: number
  transaction: Promise<GroupTransaction>
}
type CompletedTransaction = {
  id: string
  expires: number
  pending?: FileCommitError
}
export function commitConcern(error: FileCommitError) {
  return {
    writeConcernError: {
      code: error.code,
      codeName: 'WriteConcernFailed',
      errmsg: error.message,
      errInfo: error.details,
    },
  }
}
const sessionLifetime = 30 * 60 * 1000
export class Transactions {
  constructor(
    private readonly onEnd: (transaction: GroupTransaction) => void,
    private readonly wasCommitted?: (session: string, id: string) => boolean,
  ) {}
  #active = new Map<string, SessionTransaction>()
  #completed = new Map<string, CompletedTransaction>()
  #committing = new Map<string, { id: string; result: Promise<Doc> }>()
  async run(
    cmd: Doc,
    begin: () => Promise<GroupTransaction>,
    execute: (transaction: GroupTransaction) => Promise<Doc>,
    connection?: Connection,
  ) {
    try {
      return await this.#run(cmd, begin, execute, connection)
    } catch (error) {
      if (error instanceof MongoError && [112, 251].includes(error.code)) {
        if (!error.details.errInfo?.reopenRequired)
          error.details.errorLabels = ['TransientTransactionError']
        error.details.codeName = error.code === 112 ? 'WriteConflict' : 'NoSuchTransaction'
      }
      throw error
    }
  }
  async #run(
    cmd: Doc,
    begin: () => Promise<GroupTransaction>,
    execute: (transaction: GroupTransaction) => Promise<Doc>,
    connection?: Connection,
  ) {
    check(
      cmd.lsid?.id && cmd.txnNumber != null && cmd.autocommit === false,
      'Invalid transaction request',
      9,
    )
    const session = sessionKey(cmd.lsid)
    const id = String(cmd.txnNumber)
    const op = Object.keys(cmd)[0]
    const active = this.#active.get(session)
    if (active?.id === id && !cmd.startTransaction)
      matchApi(cmd, active.api, 'the first transaction command')
    const inflight = this.#committing.get(session)
    if (inflight) {
      check(op === 'commitTransaction' && inflight.id === id, 'Session commit in progress', 50911)
      return inflight.result
    }
    if (op === 'commitTransaction') {
      const result = this.#commit(session, id)
      this.#committing.set(session, { id, result })
      try {
        return await result
      } finally {
        this.#committing.delete(session)
      }
    }
    this.expire()
    let tx = this.#active.get(session)
    if (cmd.startTransaction) {
      check(
        !tx && this.#completed.get(session)?.id !== id && !this.wasCommitted?.(session, id),
        'Transaction already started',
        50911,
      )
      tx = {
        api: apiParameters(cmd),
        id,
        expires: Date.now() + 60000,
        level: transactionReadConcern(cmd),
        lsid: sessionId(cmd.lsid),
        readConcern: cmd.readConcern,
        connection,
        busy: 0,
        activeMicros: 0,
        transaction: begin(),
      }
      this.#active.set(session, tx)
    }
    check(tx && tx.id === id, 'No such transaction', 251)
    tx.busy++
    tx.connection = connection
    const started = now()
    let handle: GroupTransaction
    try {
      handle = await tx.transaction
    } catch (error) {
      if (this.#active.get(session) === tx) this.#active.delete(session)
      throw error
    }
    if (op === 'abortTransaction') {
      await this.abort(session)
      return {}
    }
    try {
      check(
        [
          'bulkWrite',
          'find',
          'create',
          'createIndexes',
          'aggregate',
          'distinct',
          'insert',
          'update',
          'delete',
          'findAndModify',
          'findandmodify',
          'getMore',
          'killCursors',
        ].includes(op),
        'Command unavailable in transaction',
        263,
      )
      if (op === 'create' || op === 'createIndexes')
        check(tx.level === 'local', 'Creation requires local read concern', 72)
      const response = await execute(handle)
      if (response.writeErrors?.length || response.nErrors) await this.abort(session)
      return response
    } catch (e) {
      await this.abort(session)
      throw e
    } finally {
      tx.busy--
      tx.activeMicros += Math.floor((now() - started) * 1000)
    }
  }
  idle(host: string): CurrentOperation[] {
    const rows: CurrentOperation[] = []
    for (const tx of this.#active.values()) {
      if (tx.busy || tx.expires <= Date.now()) continue
      const started = tx.expires - 60000
      const elapsed = Math.max(tx.activeMicros, 1000 * (Date.now() - started))
      const { client, clientMetadata, connectionId } = tx.connection ?? {}
      rows.push({
        type: 'idleSession',
        host,
        desc: 'inactive transaction',
        lsid: tx.lsid,
        client,
        connectionId,
        clientMetadata,
        appName: clientMetadata?.application?.name ?? '',
        active: false,
        transaction: {
          parameters: {
            txnNumber: Long.fromBigInt(BigInt(tx.id)),
            txnRetryCounter: 0,
            autocommit: false,
            readConcern:
              tx.readConcern && Object.keys(tx.readConcern).length
                ? { ...tx.readConcern, provenance: 'clientSupplied' }
                : { level: tx.level, provenance: 'implicitDefault' },
          },
          readTimestamp: new Timestamp(0n),
          startWallClockTime: new Date(started).toISOString(),
          expiryTime: new Date(tx.expires).toISOString(),
          timeOpenMicros: Long.fromNumber(elapsed),
          timeActiveMicros: Long.fromNumber(tx.activeMicros),
          timeInactiveMicros: Long.fromNumber(elapsed - tx.activeMicros),
        },
        waitingForLock: false,
        locks: {},
        lockStats: {},
      })
    }
    return rows
  }
  async #commit(session: string, id: string): Promise<Doc> {
    this.expire()
    const completed = this.#completed.get(session)
    if (completed?.id === id) {
      completed.expires = Date.now() + sessionLifetime
      if (completed.pending) {
        // The snapshot is already visible. Only the directory flush is outstanding.
        try {
          await completed.pending.retrySync()
          completed.pending = undefined
        } catch (e) {
          if (!(e instanceof FileCommitError)) throw e
          return commitConcern(e)
        }
      }
      return {}
    }
    const tx = this.#active.get(session)
    // Only a published transaction can be acknowledged again after election.
    if (!tx && this.wasCommitted?.(session, id)) return {}
    check(tx && tx.id === id, 'No such transaction', 251)
    this.#active.delete(session)
    const handle = await tx.transaction
    this.onEnd(handle)
    let pending: FileCommitError | undefined
    try {
      await handle.commit()
    } catch (e) {
      if (!(e instanceof FileCommitError)) throw e
      pending = e
    }
    this.#completed.set(session, { id, expires: Date.now() + sessionLifetime, pending })
    return pending ? commitConcern(pending) : {}
  }
  expire() {
    const now = Date.now()
    for (const [k, tx] of this.#active) if (tx.expires <= now) void this.abort(k)
    for (const [k, tx] of this.#completed) if (tx.expires <= now) this.#completed.delete(k)
  }
  async kill(matches: SessionFilter) {
    await Promise.all([...this.#active.keys()].filter(matches).map((key) => this.abort(key)))
  }
  async abort(session: string) {
    const tx = this.#active.get(session)
    this.#active.delete(session)
    if (tx) {
      const handle = await tx.transaction
      this.onEnd(handle)
      await handle.abort()
    }
  }
  async close() {
    await Promise.allSettled([...this.#committing.values()].map((entry) => entry.result))
    this.#completed.clear()
    await Promise.all([...this.#active.keys()].map((k) => this.abort(k)))
  }
}
