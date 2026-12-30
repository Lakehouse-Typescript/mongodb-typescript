import { uuidTarget } from '../catalog/collection-uuid.js'
import { databaseHash, type DbHashOptions, type DbHashResult } from '../storage/db-hash.js'
import type { Access, MongoDB } from '../database.js'
import { CollectionReader, type Collection, type CollectionOptions } from '../catalog/collection.js'
import type { Cursor } from '../query/cursor.js'
import { aggregate as runAggregate, type AggregateOptions } from '../aggregation/aggregate.js'
import type { ReadPoint } from '../replication/read-concern.js'
import { Long, Timestamp, type UUID } from '../bson/bson.js'
import {
  sessionId,
  sessionKey,
  type SessionCache,
  type SessionId,
  type SessionFilter,
} from './sessions.js'
import { transactionIdentity, type TransactionIdentity } from './transaction-state.js'
import { check, clone, object, type Doc } from '../values.js'

export interface SessionOptions {
  snapshot?: boolean
  causalConsistency?: boolean
}
export interface EmbeddedSession {
  dbHash(options?: DbHashOptions): Promise<DbHashResult>
  readonly snapshotTime?: Timestamp
  readonly operationTime?: Timestamp
  advanceOperationTime(time: Timestamp): void
  readonly id: SessionId
  readonly timeoutMinutes: number
  readonly hasEnded: boolean
  collection<T extends Doc = Doc>(name: string, options?: CollectionOptions): Collection<T>
  collectionByUUID<T extends Doc = Doc>(id: UUID): CollectionReader<T>
  aggregate<T extends Doc = Doc>(stages: Doc[], options?: AggregateOptions): Cursor<T>
  withTransaction<T>(body: (tx: MongoDB) => Promise<T> | T): Promise<T>
  endSession(): Promise<void>
}

export function embeddedSession(
  cache: SessionCache,
  access: Access,
  open: <T extends Doc>(name: string, options: CollectionOptions, access: Access) => Collection<T>,
  begin: (identity: TransactionIdentity) => ReturnType<MongoDB['beginTransaction']>,
  options: SessionOptions = {},
): EmbeddedSession {
  check(object(options), 'Expected session options', 14)
  for (const name of ['snapshot', 'causalConsistency'] as const)
    check(
      options[name] === undefined || typeof options[name] === 'boolean',
      'Expected a boolean ' + name,
      14,
    )
  check(
    !options.snapshot || !options.causalConsistency,
    'Snapshot and causal sessions are mutually exclusive',
    72,
  )
  const snapshot = options.snapshot
  const causal = options.causalConsistency ?? !snapshot
  let snapshotTime: Timestamp | undefined
  let operationTime: Timestamp | undefined
  function advanceOperationTime(time: Timestamp) {
    check(time instanceof Timestamp, 'Expected an operation timestamp', 14)
    if (!operationTime || time.compare(operationTime) > 0) operationTime = clone(time)
  }
  function advance() {
    if (causal) advanceOperationTime(access.operationTime())
  }
  function writable() {
    touch()
    check(!snapshot, 'Snapshot sessions support read operations only', 72)
  }
  const { id, timeoutMinutes } = cache.start()
  const identity = sessionId(id)
  const key = sessionKey(identity)
  let ended = false,
    number = 0n
  let busy = false
  let active: ReturnType<typeof begin> | undefined
  function touch() {
    check(!ended, 'Session has ended', 206)
    check(!busy, 'Use the transaction handle inside withTransaction', 251)
    cache.touch(identity)
  }
  // Touch on execution so lazy cursors use the time of their first read.
  const bound: Access = {
    ...access,
    snapshotSession: snapshot,
    session: identity,
    track: (cursor) => cache.track(key, cursor),
    sessions: (_, uids, limit) => cache.list(false, uids, limit),
    async read(fn, request) {
      touch()
      check(
        !snapshot || (request && !request.command.count && !request.inspect),
        'Expected a snapshot-compatible read',
        72,
      )
      const point: ReadPoint | undefined = snapshot ? { time: snapshotTime } : undefined
      const result = await access.read(
        fn,
        request && {
          ...request,
          session: identity,
          snapshot: point,
          after: causal ? operationTime : undefined,
        },
      )
      if (point?.time && !point.missing) snapshotTime ??= clone(point.time)
      advance()
      return result
    },
    async maintain(fn) {
      writable()
      const result = await access.maintain(fn)
      advance()
      return result
    },
    async write(name, fn, options) {
      writable()
      const result = await access.write(name, fn, options)
      advance()
      return result
    },
    async output(name, explain, fn, request) {
      writable()
      const result = await access.output(name, explain, fn, request)
      advance()
      return result
    },
    async drop(name, options) {
      writable()
      const result = await access.drop(name, options)
      advance()
      return result
    },
    async rename(name, to, options) {
      writable()
      const result = await access.rename(name, to, options)
      advance()
      return result
    },
    watch<R extends Doc>(...args: Parameters<Access['watch']>) {
      writable()
      const stream = access.watch<R>(...args)
      cache.track(key, stream)
      return stream
    },
  }
  async function interrupt(matches: SessionFilter) {
    if (active && matches(key)) {
      const tx = active
      active = undefined
      await (await tx).abort()
    }
    return 0
  }
  return {
    get snapshotTime() {
      return snapshotTime && clone(snapshotTime)
    },
    get operationTime() {
      return operationTime && clone(operationTime)
    },
    advanceOperationTime,
    get id() {
      return clone(id)
    },
    timeoutMinutes,
    get hasEnded() {
      return ended
    },
    dbHash(options = {}) {
      return databaseHash(bound, options, identity)
    },
    collectionByUUID<T extends Doc = Doc>(id: UUID) {
      return new CollectionReader<T>(uuidTarget(id), bound)
    },
    collection(name, options = {}) {
      return open(name, options, bound)
    },
    aggregate<T extends Doc>(stages: Doc[], options: AggregateOptions = {}) {
      const cursor = runAggregate<T>(bound, undefined, stages, options)
      cache.track(key, cursor)
      return cursor
    },
    async withTransaction(body) {
      writable()
      check(
        !causal || !operationTime || operationTime.compare(access.operationTime()) <= 0,
        'Transaction time is newer than the current cluster time',
        72,
      )
      const pending = begin(
        transactionIdentity(identity.id, Long.fromBigInt(++number), identity.uid),
      )
      busy = true
      active = pending
      cache.listeners.add(interrupt)
      try {
        const tx = await pending
        check(active === pending, 'Transaction interrupted', 251)
        try {
          const result = await body(tx.db)
          check(active === pending, 'Transaction interrupted', 251)
          active = undefined
          await tx.commit()
          advance()
          return result
        } catch (error) {
          if (active === pending) await tx.abort()
          throw error
        }
      } finally {
        if (active === pending) active = undefined
        busy = false
        cache.listeners.delete(interrupt)
      }
    },
    async endSession() {
      if (ended) return
      ended = true
      cache.apply([id], true)
      await cache.kill((candidate) => candidate === key)
    },
  }
}
