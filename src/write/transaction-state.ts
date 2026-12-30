import { anonymous } from './sessions.js'
import { Long, UUID } from '../bson/bson.js'
import type { Mutation } from '../change-streams/changes.js'
import { copyTable, erase, store, findById, type State, type Table } from '../indexes/indexes.js'
import { check, MongoError, type Doc } from '../values.js'

export function transactionIdentity(
  id = new UUID(),
  number: Long | number = Long.ONE,
  uid = anonymous,
) {
  return { txnNumber: Long.fromValue(number), lsid: { id, uid } }
}
export type TransactionIdentity = ReturnType<typeof transactionIdentity>

function conflict(): never {
  throw new MongoError(112, 'Concurrent transaction conflict', {
    codeName: 'WriteConflict',
    errorLabels: ['TransientTransactionError'],
  })
}

function compatible(base: Table, live: Table) {
  if (
    base.options !== live.options ||
    base.uuid !== live.uuid ||
    base.indexes.size !== live.indexes.size
  )
    return false
  for (const [name, index] of base.indexes)
    if (index.spec !== live.indexes.get(name)?.spec) return false
  return true
}

export interface ClientTransactionOptions {
  readConcern?: { level: 'local' | 'majority' | 'snapshot' }
}
export function transactionReadConcern(options: ClientTransactionOptions) {
  const level = options.readConcern?.level ?? 'local'
  check(
    ['local', 'majority', 'snapshot'].includes(level),
    'Invalid read concern for transaction',
    72,
  )
  return level
}

export class TransactionWrites {
  readonly changes: Mutation[] = []
  readonly rows = new WeakMap<Mutation, Doc>()
  readonly #writes = new Map<string, Map<string, Mutation[]>>()
  failed = false

  constructor(
    readonly identity: TransactionIdentity,
    readonly level: string,
  ) {}

  stage(name: string, base: State, live: State, changes: Mutation[]) {
    let writes = this.#writes.get(name)
    if (!writes) this.#writes.set(name, (writes = new Map()))
    for (const change of changes) {
      check(
        ['create', 'createIndexes', 'insert', 'update', 'replace', 'delete'].includes(
          change.operationType,
        ),
        'Operation unavailable in transaction',
        263,
      )
      if (change.coll) {
        const before = base.get(change.coll),
          current = live.get(change.coll)
        if (before !== current) {
          if (!before || !current || !change.documentKey || !compatible(before, current)) conflict()
          const id = change.documentKey._id
          if (findById(before, id) !== findById(current, id)) conflict()
        }
        let entries = writes.get(change.coll)
        if (!entries) writes.set(change.coll, (entries = []))
        entries.push(change)
      }
      Object.assign(change, this.identity, { db: name })
      this.changes.push(change)
    }
  }

  // Reuse a staged table if its parent is unchanged. Otherwise replay the
  // already-evaluated writes in order onto a private fork. This preserves
  // generated identifiers, field order, index constraints and non-deterministic
  // expression results without executing user expressions a second time.
  merge(name: string, base: State, live: State, staged: State): State {
    if (base === live) return staged
    const next = new Map(live)
    const writes = this.#writes.get(name)!
    for (const [coll, records] of writes) {
      const before = base.get(coll),
        current = live.get(coll),
        after = staged.get(coll)
      if (before === after) continue
      if (before === current) {
        if (after) next.set(coll, after)
        else next.delete(coll)
        continue
      }
      if (
        !before ||
        !after ||
        !current ||
        !compatible(before, current) ||
        !compatible(before, after)
      )
        conflict()
      const target = copyTable(current)
      for (const change of records) {
        if (!change.documentKey) conflict()
        const id = change.documentKey._id
        if (findById(before, id) !== findById(current, id)) conflict()
        const previous = findById(target, id)
        if (change.operationType === 'delete') {
          if (!previous) conflict()
          erase(target, previous)
        } else {
          const row = this.rows.get(change)
          const inserting = change.operationType === 'insert'
          if (!row || (inserting ? !!previous : !previous)) conflict()
          try {
            store(target, row, { previous, bypass: true })
          } catch (error) {
            // The staged write already passed unique checks. A new collision
            // means a concurrent writer claimed the same index key.
            if (error instanceof MongoError && error.code === 11000) conflict()
            throw error
          }
        }
      }
      next.set(coll, target)
    }
    return next
  }
}
