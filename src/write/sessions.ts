import { Binary, fromHex, hex, Long, UUID } from '../bson/bson.js'
import { check, clone, object, type Doc } from '../values.js'

export const sessionCache = Symbol('sessionCache')
export const ensureSessionCollection = Symbol('ensureSessionCollection')
export const sessionDatabase = Symbol('sessionDatabase')
export const timeoutMinutes = 30
export const maxSessions = 1000000
export const refreshInterval = 300000
// MongoDB identifies the unauthenticated principal by the digest of the empty string.
export const anonymous = new Binary(
  fromHex('e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855'),
)
export interface SessionId {
  id: UUID
  uid?: Binary
}
export interface SessionRecord {
  _id: Required<SessionId>
  lastUse: Date
  user?: string
}
export function sessionKey(id: SessionId) {
  return id.id.toHexString() + ':' + hex((id.uid ?? anonymous).buffer)
}
function fields(value: unknown, allowed: string[]): asserts value is Doc {
  check(object(value), 'Expected a session document', 14)
  for (const name of Object.keys(value))
    check(allowed.includes(name), 'Unknown session field ' + name, 40415)
}
function digest(value: unknown): asserts value is Binary {
  check(value instanceof Binary && value.sub_type === 0, 'Expected a binary session uid', 14)
  check(value.length() === 32, 'Expected 32 bytes for session uid', 12)
}
export function sessionId(
  value: unknown,
  mode: 'touch' | 'parent' | 'pattern' = 'touch',
): Required<SessionId> {
  fields(value, ['id', 'uid', 'txnNumber', 'txnUUID'])
  check(
    value.id != null && (mode !== 'pattern' || value.uid != null),
    'Missing session identifier',
    40414,
  )
  check(value.id instanceof UUID, 'Expected a UUID for session id', 14)
  if (value.uid != null) digest(value.uid)
  if (value.txnUUID != null) check(value.txnUUID instanceof UUID, 'Expected a transaction UUID', 14)
  if (value.txnNumber != null) {
    check(value.txnNumber instanceof Long, 'Expected a long transaction number', 14)
    check(
      mode === 'pattern' || value.txnUUID != null,
      'A transaction number requires a transaction UUID',
      72,
    )
  }
  check(mode === 'touch' || value.txnUUID == null, 'Expected a parent session identifier', 72)
  // Session records are keyed by the parent of an internal transaction.
  return { id: value.id, uid: value.uid ?? anonymous }
}
function array(value: unknown): asserts value is unknown[] {
  check(value != null, 'Missing session array', 40414)
  check(Array.isArray(value), 'Expected an array', 14)
}
function principals(value: unknown, field = 'user') {
  array(value)
  return value.map((entry) => {
    fields(entry, [field, 'db'])
    check(entry[field] != null && entry.db != null, 'Missing ' + field + ' or db', 40414)
    check(typeof entry[field] === 'string' && typeof entry.db === 'string', 'Expected a string', 14)
    return { user: entry[field] as string, db: entry.db as string }
  })
}
export async function userDigest({ user, db }: { user: string; db: string }) {
  if (!user && !db) return anonymous
  const bytes = new TextEncoder().encode(user + '@' + db)
  return new Binary(new Uint8Array(await crypto.subtle.digest('SHA-256', bytes)))
}
export async function sessionSource(steps: Doc[], db: string, name?: string) {
  let source
  for (const [i, step] of steps.entries()) {
    if (!object(step)) continue
    const local = Object.hasOwn(step, '$listLocalSessions')
    if (!local && !Object.hasOwn(step, '$listSessions')) continue
    check(Object.keys(step).length === 1, 'Expected one pipeline stage', 40323)
    const spec = local ? step.$listLocalSessions : step.$listSessions
    fields(spec, ['users', 'allUsers'])
    const allUsers = spec.allUsers ?? false
    check(typeof allUsers === 'boolean', 'Expected boolean allUsers', 14)
    const users = principals(spec.users ?? [])
    check(!allUsers || !users.length, 'Choose users or allUsers', 12)
    check(!name || !steps[0]?.$documents, '$documents requires a database pipeline', 73)
    if (local)
      check(
        !name && (!i || steps[0]?.$documents || steps[0]?.$listLocalSessions),
        '$listLocalSessions requires a database pipeline',
        73,
      )
    else
      check(
        db === 'config' && name === 'system.sessions',
        '$listSessions requires config.system.sessions',
        73,
      )
    check(!i, 'Session listing must be the first stage', 40602)
    if (!allUsers && !users.length) users.push({ user: '', db: '' })
    const uids = await Promise.all(users.map(userDigest))
    source = { local, spec: { allUsers, ...(!allUsers && { users }) }, uids }
  }
  return source
}

export type SessionFilter = (key: string) => boolean
export async function killFilter(op: string, value: unknown): Promise<SessionFilter> {
  array(value)
  if (!value.length) return () => true
  const ids = new Set<string>(),
    uids = new Set<string>()
  let all = false
  if (op === 'killSessions') {
    for (const entry of value) ids.add(sessionKey(sessionId(entry, 'parent')))
  } else if (op === 'killAllSessions') {
    for (const uid of await Promise.all(principals(value).map(userDigest)))
      uids.add(hex(uid.buffer))
  } else {
    for (const entry of value) {
      fields(entry, ['lsid', 'uid', 'users', 'roles'])
      if (entry.users != null) principals(entry.users)
      if (entry.roles != null) principals(entry.roles, 'role')
      const id = entry.lsid == null ? undefined : sessionId(entry.lsid, 'pattern')
      if (entry.uid != null) {
        digest(entry.uid)
        uids.add(hex(entry.uid.buffer))
      } else if (id) ids.add(sessionKey(id))
      else all = true
    }
  }
  return (key) => all || ids.has(key) || uids.has(key.slice(key.indexOf(':') + 1))
}

type SaveSessions = (
  active: SessionRecord[],
  ended: Required<SessionId>[],
) => Promise<(id: Required<SessionId>) => boolean>
interface Resource {
  readonly closed: boolean
  close(): Promise<void>
}
type Owned = { key: string; ref: WeakRef<Resource> }
export class SessionCache {
  #owned = new Set<Owned>()
  #released?: FinalizationRegistry<Owned>
  track(key: string, cursor: Resource) {
    // A session can outlive many short reads. The cache must not retain their snapshots.
    this.#released ??= new FinalizationRegistry((entry) => this.#owned.delete(entry))
    const entry = { key, ref: new WeakRef(cursor) }
    this.#owned.add(entry)
    this.#released.register(cursor, entry, entry)
  }
  #active = new Map<string, SessionRecord>()
  #ending = new Map<string, Required<SessionId>>()
  #refreshing?: Promise<void>
  #implicit = new UUID()
  readonly listeners = new Set<(filter: SessionFilter) => Promise<number>>()
  #stats = {
    sessionsCollectionJobCount: 0,
    lastSessionsCollectionJobDurationMillis: 0,
    lastSessionsCollectionJobTimestamp: new Date(0),
    lastSessionsCollectionJobEntriesRefreshed: 0,
    lastSessionsCollectionJobEntriesEnded: 0,
    lastSessionsCollectionJobCursorsClosed: 0,
  }
  async kill(filter: SessionFilter) {
    const closing: Promise<number>[] = []
    for (const entry of this.#owned) {
      const cursor = entry.ref.deref()
      if (cursor && !cursor.closed) {
        if (!filter(entry.key)) continue
        closing.push(cursor.close().then(() => 1))
      }
      this.#owned.delete(entry)
      this.#released?.unregister(entry)
    }
    const counts = await Promise.all([
      ...closing,
      ...[...this.listeners].map((notify) => notify(filter)),
    ])
    return counts.reduce((n, count) => n + count, 0)
  }
  get status() {
    return { activeSessionsCount: this.#active.size, ...this.#stats }
  }
  start(uid = anonymous, user?: string) {
    const id = { id: new UUID() }
    this.touch({ ...id, uid }, user)
    return { id, timeoutMinutes }
  }
  touch(id: Required<SessionId>, user?: string) {
    const key = sessionKey(id)
    const current = this.#active.get(key)
    if (current) current.lastUse = new Date()
    else {
      check(this.#active.size < maxSessions, 'Too many logical sessions', 261)
      this.#active.set(key, { _id: clone(id), lastUse: new Date(), ...(user && { user }) })
    }
    return key
  }
  apply(input: unknown, end: boolean, user?: string) {
    array(input)
    const ids = input.map((id) => sessionId(id, end ? 'parent' : 'touch'))
    for (const id of ids) {
      if (end) this.#ending.set(sessionKey(id), clone(id))
      else this.touch(id, user)
    }
  }
  list(implicit: boolean, uids: Binary[], limit: number) {
    if (implicit) this.touch({ id: this.#implicit, uid: anonymous })
    const filter = new Set(uids.map((uid) => hex(uid.buffer)))
    const rows: SessionRecord[] = []
    for (const row of this.#active.values()) {
      if (rows.length >= limit) break
      if (!filter.size || filter.has(hex(row._id.uid.buffer))) rows.push(clone(row))
    }
    return rows
  }
  refresh(save: SaveSessions) {
    if (!this.#refreshing)
      this.#refreshing = this.#flush(save).finally(() => {
        this.#refreshing = undefined
      })
    return this.#refreshing
  }
  async #flush(save: SaveSessions) {
    const start = new Date()
    const active = this.#active,
      ending = this.#ending
    this.#active = new Map()
    this.#ending = new Map()
    // Keep new activity in a separate generation while the snapshot is written.
    const rows = Array.from(active)
      .filter(([key]) => !ending.has(key))
      .map(([, row]) => ({ ...row, lastUse: start }))
    let exists: Awaited<ReturnType<SaveSessions>>
    try {
      exists = await save(rows, [...ending.values()])
    } catch (error) {
      for (const [key, row] of active) if (!this.#active.has(key)) this.#active.set(key, row)
      for (const [key, id] of ending) this.#ending.set(key, id)
      throw error
    }
    // An idle cursor can outlive its TTL record, even with noCursorTimeout.
    const stale = (key: string) => {
      if (ending.has(key)) return true
      if (active.has(key) || this.#active.has(key)) return false
      const [id, uid] = key.split(':')
      return !exists({ id: new UUID(id), uid: new Binary(fromHex(uid)) })
    }
    const closed = await this.kill(stale)
    this.#stats = {
      sessionsCollectionJobCount: this.#stats.sessionsCollectionJobCount + 1,
      lastSessionsCollectionJobDurationMillis: Math.max(0, Date.now() - Number(start)),
      lastSessionsCollectionJobTimestamp: start,
      lastSessionsCollectionJobEntriesRefreshed: rows.length,
      lastSessionsCollectionJobEntriesEnded: ending.size,
      lastSessionsCollectionJobCursorsClosed: closed,
    }
  }
}
