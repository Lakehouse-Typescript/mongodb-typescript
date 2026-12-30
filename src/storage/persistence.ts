import { BackupLock } from './backup.js'
import type { Operations } from '../operations.js'
import { FileCommitError, fileStorage } from './file.js'
import {
  indexedDBStorage,
  sameRevision,
  readSnapshot,
  restoreClient,
  restoreDatabase,
  encode,
  encodeClient,
  type Storage,
  type PartStorage,
  type Publication,
} from './storage.js'
import {
  interval,
  manifestFormat,
  prepare,
  replay,
  type IncrementalOptions,
  type Image,
  type Revision,
} from '../aggregation/incremental.js'
import type { State } from '../indexes/indexes.js'
import type { History } from '../change-streams/changes.js'
import { check, MongoError } from '../values.js'

export interface StorageOptions {
  path?: string
  indexedDB?: string
  storage?: Storage
  incremental?: boolean | IncrementalOptions
}

export async function openStorage(source: string | StorageOptions, client = false) {
  check(
    typeof source === 'string' ||
      (source !== null && typeof source === 'object' && !Array.isArray(source)),
    'Expected a path or storage options',
  )
  const { path, indexedDB, storage, incremental } =
    typeof source === 'string' ? { path: source } : source
  check(
    [storage, indexedDB, path].filter((v) => v !== undefined).length <= 1,
    'Choose one storage adapter',
  )
  if (path !== undefined)
    check(typeof path === 'string' && path.length > 0, 'Expected database path')
  if (indexedDB !== undefined)
    check(typeof indexedDB === 'string' && indexedDB.length > 0, 'Expected IndexedDB name')
  if (storage !== undefined)
    check(
      typeof storage?.load === 'function' &&
        typeof storage?.save === 'function' &&
        (storage.close === undefined || typeof storage.close === 'function') &&
        (storage.acquireBackup === undefined || typeof storage.acquireBackup === 'function'),
      'Invalid storage adapter',
    )
  const override = interval(incremental)
  check(
    !incremental || indexedDB !== undefined || (path && path !== ':memory:'),
    'Incremental storage requires a file path or IndexedDB name',
  )
  const parts: PartStorage | undefined =
    indexedDB !== undefined
      ? await indexedDBStorage(indexedDB)
      : path && path !== ':memory:'
        ? await fileStorage(path)
        : undefined
  const adapter = storage ?? parts
  if (!adapter) return
  let revision: Uint8Array | undefined, last: Revision | undefined
  return {
    ...(parts?.filesystemUsage && { filesystemUsage: parts.filesystemUsage }),
    reserve: adapter.acquireBackup
      ? () => adapter.acquireBackup!(revision, last && { scope: last.scope, parts: last.parts })
      : undefined,
    async load(): Promise<{ states: Map<string, State>; history?: History } | undefined> {
      for (let attempt = 0; ; attempt++) {
        revision = await adapter.load()
        check(
          revision === undefined || revision instanceof Uint8Array,
          'Expected snapshot bytes from storage',
          14,
        )
        if (!revision) return
        const file = await readSnapshot(revision)
        if (file.format !== manifestFormat) {
          if (client) return restoreClient(file)
          const { state, history } = restoreDatabase(file)
          return { states: new Map([['', state]]), history }
        }
        check(parts, 'Incremental storage requires a built-in adapter', 14)
        try {
          last = await replay(file, parts, client)
          return last
        } catch (error) {
          // A concurrent checkpoint may have reclaimed an older generation
          // while this reader was loading it. Retry only on a new manifest.
          if (attempt >= 7) throw error
          try {
            sameRevision(await adapter.load(), revision)
          } catch (conflict) {
            if (conflict instanceof MongoError && conflict.code === 112) continue
            throw conflict
          }
          throw error
        }
      }
    },
    async save(states: Map<string, State>, history: History) {
      const image: Image = { states, history }
      const active = incremental === undefined ? !!last : !!incremental
      let data: Uint8Array, publication: Publication | undefined, next: Revision | undefined
      if (active) {
        const commit = await prepare(image, client, override ?? last?.interval ?? 64, last)
        data = commit.data
        publication = commit.publication
        next = commit.revision
      } else {
        data = client ? await encodeClient(states, history) : await encode(states.get('')!, history)
        if (last) publication = { scope: last.scope, obsolete: last.parts, retained: [] }
      }
      let durabilityError: FileCommitError | undefined
      try {
        if (publication) await parts!.save(data, revision, publication)
        else await adapter.save(data, revision)
      } catch (error) {
        // Retrying a transaction on the same open store reuses the stale
        // revision. A fresh handle must load the other writer's snapshot.
        if (error instanceof MongoError && error.code === 112)
          throw new MongoError(error.code, error.message, {
            ...error.details,
            errInfo: { ...error.details.errInfo, reopenRequired: true },
          })
        if (!(error instanceof FileCommitError)) throw error
        // Rename made the new revision visible. Only the directory flush is
        // outstanding, so the next comparison must use the published bytes.
        durabilityError = error
      }
      last = next
      revision = data
      return durabilityError
    },
    close: () => adapter.close?.(),
  }
}
export type SnapshotStorage = Awaited<ReturnType<typeof openStorage>>

// Writers in the same client share one sequence of storage revisions. A
// failed write leaves the queue usable for the next independent operation.
export class CommitQueue {
  readonly backup: BackupLock
  constructor(operations?: Operations) {
    this.backup = new BackupLock(operations)
  }
  pending = Promise.resolve()
  run<T>(work: () => Promise<T>, settled?: (failed: boolean) => void): Promise<T> {
    // Capture the gate at enqueue time. A later lock must drain this write.
    const gate = this.backup.gate
    const result = gate ? this.pending.then(() => gate).then(work) : this.pending.then(work)
    this.pending = result.then(
      () => {
        settled?.(false)
      },
      () => {
        settled?.(true)
      },
    )
    return result
  }
}
