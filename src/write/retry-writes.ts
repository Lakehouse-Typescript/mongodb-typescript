import { FileCommitError } from '../storage/file.js'
import { Long, Timestamp } from '../bson/bson.js'
import { sessionKey, timeoutMinutes } from './sessions.js'
import { check, clone, type Doc, type as bsonType } from '../values.js'
import type { Mutation } from '../change-streams/changes.js'

export const retryCollection = Symbol('retryCollection')
export const retryRegistry = Symbol('retryRegistry')
export type WriteKind = 'insert' | 'update' | 'delete' | 'findAndModify'
interface Statement {
  id: number
  kind: WriteKind
  result: Doc
}
export interface RetryRecord {
  session: string
  txn: Long
  expires: number
  transaction: boolean
  statements: Statement[]
}
const lifetime = timeoutMinutes * 60000
const expires = () => Date.now() + lifetime
function validateNumber(value: unknown): asserts value is Long {
  check(
    value instanceof Long && !(value instanceof Timestamp),
    'Expected a long transaction number',
    14,
  )
  check(value.toBigInt() >= 0n, 'Transaction number cannot be negative', 72)
}
export function statementIds(cmd: Doc, count: number) {
  const { stmtIds, stmtId } = cmd
  if (stmtId != null) check(bsonType(stmtId) === 'int', 'Expected an integer statement id', 14)
  if (stmtIds != null) {
    check(
      Array.isArray(stmtIds) && stmtIds.every((v) => bsonType(v) === 'int'),
      'Expected integer statement ids',
      14,
    )
    check(stmtIds.length === count, 'Statement count mismatch', 16)
    check(stmtId == null, 'Specify either stmtId or stmtIds', 72)
  }
  return stmtIds as number[] | undefined
}
export function retryCommand(cmd: Doc, session: string | undefined, enabled: boolean) {
  if (cmd.txnNumber == null) return
  validateNumber(cmd.txnNumber)
  check(session, 'Transaction number requires a session', 20)
  check(enabled, 'Transaction numbers require a replica set', 20)
  const op = Object.keys(cmd)[0]
  const writes =
    op === 'insert'
      ? cmd.documents
      : op === 'delete'
        ? cmd.deletes
        : op === 'update'
          ? cmd.updates
          : op === 'bulkWrite'
            ? cmd.ops
            : undefined
  const image = op === 'findAndModify' || op === 'findandmodify'
  check(
    image || ['insert', 'delete', 'update', 'bulkWrite'].includes(op),
    'Expected a retryable write command',
    50768,
  )
  const ids = statementIds(cmd, image ? 1 : (writes?.length ?? 0))
  return new RetryBatch(session, cmd.txnNumber, cmd.stmtId ?? 0, ids, image)
}
function currentRecord(current: RetryRecord | undefined, txn: Long, transaction: boolean) {
  if (!current || current.expires <= Date.now()) return
  const order = txn.compare(current.txn)
  check(order >= 0, 'A newer transaction number has already been used on this session', 225)
  if (order !== 0) return
  check(
    current.transaction === transaction,
    'Transaction number already used for another operation',
    transaction ? 117 : 217,
  )
  return current
}
// All listeners attached to one journal observe the same session ordering.
// Even an operation matching zero documents advances the in-memory high water mark.
export class RetryRegistry {
  #heads = new Map<string, RetryRecord>()
  #committed = new WeakSet<RetryRecord>()
  wasCommitted(session: string, id: string) {
    const row = this.#heads.get(session)
    return (
      !!row &&
      row.transaction &&
      row.txn.toString() === id &&
      row.expires > Date.now() &&
      this.#committed.has(row)
    )
  }
  #sweep = 0
  readonly pending = new WeakMap<RetryRecord, FileCommitError>()
  restore(records: RetryRecord[] = []) {
    this.#heads.clear()
    for (const row of records) if (row.expires > Date.now()) this.publish(row)
  }
  observe(session: string, txn: Long, transaction = false) {
    const now = Date.now()
    if (now >= this.#sweep) {
      for (const [key, row] of this.#heads) if (row.expires <= now) this.#heads.delete(key)
      this.#sweep = now + 60000
    }
    const old = currentRecord(this.#heads.get(session), txn, transaction)
    if (old) return old
    const row = { session, txn, transaction, expires: expires(), statements: [] }
    this.#heads.set(session, row)
    return row
  }
  transaction(first?: Mutation) {
    if (!first?.lsid || !first.txnNumber) return
    const session = sessionKey(first.lsid)
    const head = this.#heads.get(session)
    if (!head) return
    return currentRecord(head, first.txnNumber, true)
  }
  publish(record: RetryRecord) {
    if (record.transaction) this.#committed.add(record)
    const head = this.#heads.get(record.session)
    if (!head || head.txn.compare(record.txn) <= 0) this.#heads.set(record.session, record)
  }
}
export function replaceRetry(records: RetryRecord[] | undefined, row: RetryRecord) {
  // Use the publication time during replay, including across the expiry boundary.
  const now = row.expires - lifetime
  const next = (records ?? []).filter((old) => old.session !== row.session && old.expires > now)
  next.push(row)
  return next
}
// Prepare results inside the same commit queue as the table mutation. Failed
// persistence abandons the draft, so a subsequent retry can still do the work.
export class RetryBatch {
  #prior!: RetryRecord
  #draft?: RetryRecord
  #completed = new Map<number, Statement>()
  #pending: Statement[] = []
  readonly replayed: number[] = []
  durabilityError?: FileCommitError
  constructor(
    readonly session: string,
    readonly txn: Long,
    private base: number,
    private ids: number[] | undefined,
    private image: boolean,
  ) {}
  async begin(registry: RetryRegistry) {
    const current = registry.observe(this.session, this.txn)
    // A client bulk command commits one model at a time. Reuse its lookup
    // table only if the previous draft was published or was a pure replay.
    if (current !== this.#draft && (current !== this.#prior || this.#pending.length)) {
      this.#completed = new Map(current.statements.map((s) => [s.id, s]))
    }
    this.#prior = current
    this.#pending = []
    this.#draft = undefined
    // The commit queue serializes flush attempts even across listeners.
    const pending = registry.pending.get(this.#prior)
    if (pending && !this.durabilityError) {
      try {
        await pending.retrySync()
        registry.pending.delete(this.#prior)
      } catch (error) {
        if (!(error instanceof FileCommitError)) throw error
        this.defer(registry, error)
      }
    }
  }
  defer(registry: RetryRegistry, error: FileCommitError) {
    this.durabilityError = error
    registry.pending.set(registry.observe(this.session, this.txn), error)
  }
  #id(index: number) {
    return this.ids?.[index] ?? (this.base + index) | 0
  }
  lookup(index: number, kind: WriteKind, report = true): Doc | undefined {
    const id = this.#id(index)
    const saved = this.#completed.get(id)
    if (!saved) return
    check(
      saved.kind === kind,
      'Previous write has an incompatible result',
      kind === 'findAndModify' ? 40611 : 217,
    )
    // Time-series inserts count replayed measurements without exposing bucket statement IDs.
    if (report) this.replayed.push(id)
    return clone(saved.result)
  }
  save(index: number, kind: WriteKind, result: Doc) {
    const id = this.#id(index)
    if (id === -1) return
    const statement = { id, kind, result: clone(result) }
    this.#pending.push(statement)
    this.#completed.set(id, statement)
  }
  run<T extends Doc>(index: number, kind: WriteKind, execute: () => T, report = true): T {
    const prior = this.lookup(index, kind, report)
    if (prior) return prior as T
    const result = execute()
    if (kind === 'insert' || result.modifiedCount || result.upsertedCount || result.deletedCount)
      this.save(index, kind, result)
    return result
  }
  record() {
    if (!this.#pending.length) return
    this.#draft = {
      ...this.#prior,
      expires: expires(),
      statements: this.#prior.statements.concat(this.#pending),
    }
    return this.#draft
  }
  describe(result: Doc) {
    if (!this.replayed.length) return
    if (this.image) result.retriedStmtId = this.replayed[0]
    else result.retriedStmtIds = this.replayed
  }
}
