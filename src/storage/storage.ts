import { primaryName } from '../catalog/clustered.js'
import { unpack, type StoredBucket } from '../timeseries/timeseries.js'
import type { History } from '../change-streams/changes.js'
import { deserialize, serialize } from '../bson/bson.js'
import {
  addIndex,
  store,
  table,
  type State,
  type Table,
  type IndexSpec,
  type CreateOptions,
} from '../indexes/indexes.js'
import { check, fail, type Doc } from '../values.js'
export interface Storage {
  acquireBackup?(
    previous: Uint8Array | undefined,
    manifest?: { scope: string; parts: readonly string[] },
  ): Promise<() => Promise<void>>
  load(): Promise<Uint8Array | undefined>
  save(data: Uint8Array, previous: Uint8Array | undefined): Promise<void>
  close?(): Promise<void>
}
export interface Publication {
  scope: string
  part?: { id: string; bytes: Uint8Array }
  obsolete: string[]
  retained: string[]
}
export interface PartStorage extends Storage {
  filesystemUsage?(scale: number): Promise<{ fsUsedSize: number; fsTotalSize: number }>
  loadPart(id: string, scope: string): Promise<Uint8Array | undefined>
  save(data: Uint8Array, previous: Uint8Array | undefined, publication?: Publication): Promise<void>
}
export function sameRevision(a?: Uint8Array, b?: Uint8Array) {
  const message = 'Database changed since open. Reopen before writing.'
  check(a?.length === b?.length, message, 112)
  // A torn or externally modified snapshot can still have the old header.
  if (a && b) for (let i = 0; i < a.length; i++) if (a[i] !== b[i]) fail(112, message)
}
export function storedWildcardMetadata(t: Table) {
  const entries = [...t.indexes]
    .filter(([, i]) => i.wildcardMetadata)
    .map(([name, i]) => [name, i.wildcardMetadata])
  return entries.length ? Object.fromEntries(entries) : undefined
}
export function tables(state: State) {
  return Array.from(state, ([name, t]) => ({
    name,
    uuid: t.uuid,
    options: t.options,
    rows: t.series ? undefined : [...t.docs.values()],
    // Contiguous record IDs are implicit in the original snapshot format.
    ...(!t.series &&
      t.nextId !== t.docs.size + 1 && {
        recordIds: Array.from(t.docs, ([id]) => id),
        nextId: t.nextId,
      }),
    buckets: t.series ? [...t.series.pack(t.options.timeseries!, t.docs)] : undefined,
    indexes: Array.from(t.indexes.values(), (x) => x.spec),
    multiKeyPaths: Array.from(t.indexes.values(), (x) => x.multiKeyPaths),
    wildcardMetadata: storedWildcardMetadata(t),
  }))
}

export async function snapshot(document: Doc) {
  const payload = serialize(document)
  const data = new Uint8Array(32 + payload.length)
  data.set(payload, 32)
  data.set(new Uint8Array(await crypto.subtle.digest('SHA-256', data.subarray(32))))
  return data
}
export async function verifySnapshot(data: Uint8Array) {
  const payload = new Uint8Array(data.subarray(32))
  const hash = new Uint8Array(await crypto.subtle.digest('SHA-256', payload))
  check(
    hash.every((x, i) => x === data[i]),
    'Database checksum mismatch',
    14,
  )
  return payload
}
export async function readSnapshot(data: Uint8Array) {
  return deserialize(await verifySnapshot(data), {
    promoteLongs: false,
    preserveDoubles: 'integral',
  })
}

export function restore(tables: unknown) {
  check(Array.isArray(tables), 'Invalid stored tables', 14)
  const state: State = new Map()
  for (const item of tables as {
    name: string
    uuid?: import('../bson/bson.js').UUID
    options?: CreateOptions
    rows: Doc[]
    recordIds?: number[]
    nextId?: number
    buckets?: StoredBucket[]
    indexes: IndexSpec[]
    multiKeyPaths?: string[][][]
    wildcardMetadata?: Record<string, string[]>
  }[]) {
    check(
      typeof item?.name === 'string' && item.name.length > 0 && !state.has(item.name),
      'Invalid stored collection',
      14,
    )
    const t = table(item.options, 'restore')
    if (item.uuid) t.uuid = item.uuid
    // Rebuild prepared indexes over their original rows before enforcing new writes.
    if (t.series) {
      check(Array.isArray(item.buckets), 'Missing time-series buckets', 14)
      for (const bucket of item.buckets)
        for (const row of unpack(bucket, t.options.timeseries!))
          store(t, row, { bypass: true, insertMode: 'restore', restoredBucket: bucket })
    } else {
      const ids = item.recordIds
      if (ids !== undefined)
        check(
          Array.isArray(ids) && ids.length === item.rows.length,
          'Invalid stored record IDs',
          14,
        )
      for (const [i, row] of item.rows.entries()) {
        if (ids) {
          const id = Number(ids[i])
          check(Number.isSafeInteger(id) && id >= t.nextId, 'Invalid stored record ID', 14)
          t.nextId = id
        }
        store(t, row, { bypass: true, insertMode: 'restore' })
      }
      if (ids) {
        const next = Number(item.nextId)
        check(Number.isSafeInteger(next) && next >= t.nextId, 'Invalid next record ID', 14)
        t.nextId = next
      }
    }
    for (const [i, spec] of item.indexes.entries()) {
      const name =
        !t.series && spec.name === primaryName(t) ? spec.name : addIndex(t, spec.key, spec, true)
      if (item.wildcardMetadata && Object.hasOwn(item.wildcardMetadata, name)) {
        const index = t.indexes.get(name)!
        const metadata = item.wildcardMetadata[name]
        check(
          index.wildcard && Array.isArray(metadata) && metadata.every((x) => typeof x === 'string'),
          'Invalid stored wildcard metadata',
          14,
        )
        index.wildcardMetadata = metadata
      }
      const paths = item.multiKeyPaths?.[i]
      if (paths) {
        const index = t.indexes.get(name)!
        check(
          Array.isArray(paths) &&
            paths.length === index.pattern.paths.length &&
            paths.every(
              (path, j) =>
                Array.isArray(path) &&
                path.every(
                  (part) =>
                    typeof part === 'string' &&
                    ((index.wildcard && j === index.wildcard.column + 1) ||
                      (index.pattern.paths[j] + '.').startsWith(part + '.')),
                ),
            ),
          'Invalid stored index metadata',
          14,
        )
        index.multiKeyPaths = paths.map((parts, i) => [
          ...new Set([...parts, ...index.multiKeyPaths[i]]),
        ])
      }
    }
    state.set(item.name, t)
  }
  return state
}

export function encode(state: State, history: History) {
  return snapshot({ format: 'mdbts-1', history, tables: tables(state) })
}
export async function decode(data: Uint8Array): Promise<{ state: State; history?: History }> {
  return restoreDatabase(await readSnapshot(data))
}
export function restoreDatabase(file: Doc) {
  check(file.format !== 'mdbts-client-1', 'Open a client snapshot with EmbeddedClient.open()', 14)
  check(file.format === 'mdbts-1', 'Invalid database format', 14)
  return { state: restore(file.tables), history: file.history }
}

// A client has one revision, including its global resume position. Databases
// with no collections have no catalog entry, even if their events remain.
export function encodeClient(states: Map<string, State>, history: History) {
  const databases = []
  for (const [name, state] of states)
    if (state.size) databases.push({ name, tables: tables(state) })
  return snapshot({ format: 'mdbts-client-1', history, databases })
}
export async function decodeClient(
  data: Uint8Array,
): Promise<{ states: Map<string, State>; history: History }> {
  return restoreClient(await readSnapshot(data))
}
export function restoreClient(file: Doc) {
  check(file.format !== 'mdbts-1', 'Open a single database snapshot with MongoDB.open()', 14)
  check(
    file.format === 'mdbts-client-1' && Array.isArray(file.databases),
    'Invalid client format',
    14,
  )
  const { history } = file
  check(
    typeof history?.id === 'string' &&
      Array.isArray(history.entries) &&
      Number.isSafeInteger(history.position) &&
      history.position >= history.entries.length &&
      Number.isSafeInteger(history.bytes) &&
      history.bytes >= 0,
    'Invalid client history',
    14,
  )
  const states = new Map<string, State>()
  for (const db of file.databases) {
    check(typeof db?.name === 'string' && !states.has(db.name), 'Invalid stored database', 14)
    states.set(db.name, restore(db.tables))
  }
  return { states, history }
}

const localBackups = new Set<string>()
export async function indexedDBStorage(name: string): Promise<PartStorage> {
  const resource = 'mongodb-typescript:' + name
  // Share normal publications. An exclusive backup covers other browser tabs
  // and workers on this origin. A local registry also serves headless adapters.
  async function access(mode: 'shared' | 'exclusive', fn: () => Promise<void>) {
    const message = 'Database reserved by another writer or backup'
    const manager = globalThis.navigator?.locks
    if (manager) {
      return manager.request(resource, { mode, ifAvailable: true }, async (lock) => {
        check(lock, message, 112)
        await fn()
      })
    }
    check(!localBackups.has(resource), message, 112)
    if (mode === 'exclusive') localBackups.add(resource)
    try {
      await fn()
    } finally {
      if (mode === 'exclusive') localBackups.delete(resource)
    }
  }
  const db = await new Promise<IDBDatabase>((resolve, reject) => {
    const open = indexedDB.open('mongodb-typescript:' + name, 1)
    open.onupgradeneeded = () => open.result.createObjectStore('snapshots')
    open.onerror = () => reject(open.error)
    open.onsuccess = () => resolve(open.result)
  })
  db.onversionchange = () => db.close()
  function get(key: string) {
    return new Promise<Uint8Array | undefined>((resolve, reject) => {
      const req = db.transaction('snapshots').objectStore('snapshots').get(key)
      req.onsuccess = () => resolve(req.result)
      req.onerror = () => reject(req.error)
    })
  }
  return {
    load: () => get('state'),
    loadPart: (id) => get('part:' + id),
    acquireBackup(previous, manifest) {
      return new Promise<() => Promise<void>>((resolve, reject) => {
        const held = access('exclusive', async () => {
          sameRevision(await get('state'), previous)
          if (manifest) {
            const ids = await new Promise<Set<IDBValidKey>>((resolve, reject) => {
              const req = db.transaction('snapshots').objectStore('snapshots').getAllKeys()
              req.onsuccess = () => resolve(new Set(req.result))
              req.onerror = () => reject(req.error)
            })
            check(
              manifest.parts.every((id) => ids.has('part:' + id)),
              'Database segment changed since open. Reopen before backup.',
              112,
            )
          }
          await new Promise<void>((release) =>
            resolve(async () => {
              release()
              await held
            }),
          )
        })
        held.catch(reject)
      })
    },
    async save(data, previous, publication) {
      return access(
        'shared',
        () =>
          new Promise<void>((resolve, reject) => {
            const tx = db.transaction('snapshots', 'readwrite')
            const bucket = tx.objectStore('snapshots')
            const read = bucket.get('state')
            const keys = publication ? bucket.getAllKeys() : undefined
            // Both reads and the publication run in one IndexedDB transaction.
            // Inspect just the keys to catch an externally removed segment.
            const publish = () => {
              try {
                sameRevision(read.result, previous)
                if (publication && keys) {
                  const ids = new Set(keys.result)
                  for (const id of [...publication.obsolete, ...publication.retained]) {
                    if (id !== publication.part?.id)
                      check(
                        ids.has('part:' + id),
                        'Database segment changed since open. Reopen before writing.',
                        112,
                      )
                  }
                  if (publication.part)
                    bucket.add(publication.part.bytes, 'part:' + publication.part.id)
                  for (const id of publication.obsolete) bucket.delete('part:' + id)
                }
                bucket.put(data, 'state')
              } catch (e) {
                tx.abort()
                reject(e)
              }
            }
            if (keys) keys.onsuccess = publish
            else read.onsuccess = publish
            tx.oncomplete = () => resolve()
            tx.onabort = () => reject(tx.error)
          }),
      )
    },
    async close() {
      db.close()
    },
  }
}
