import type { LocalCopy } from './replica-channel.js'
import { readdir } from 'node:fs/promises'
import { join } from 'node:path'
import { ObjectId, Timestamp } from '../bson/bson.js'
import { fileStorage, FileCommitError } from '../storage/file.js'
import { interval as checkpoint, type IncrementalOptions } from '../aggregation/incremental.js'
import { digest, parseManifest, readSegment, replicaManifest } from './replica-segments.js'
import { encodeClient, readSnapshot, snapshot } from '../storage/storage.js'
import { check, MongoError } from '../values.js'

const format = 'mdbts-replica-1'
const memberPath = (directory: string, id: number) => join(directory, 'member-' + id)

// A single atomic decision picks one of the two durable slots on every
// member. A failed or interrupted prepare never overwrites the active slot.
export async function openDirectory(
  directory: string,
  name: string,
  count: number,
  accounts?: string,
  incremental?: boolean | IncrementalOptions,
) {
  const override = checkpoint(incremental)
  let interval = 64
  const control = await fileStorage(join(directory, 'replica.bson'))
  let revision = await control.load()
  let id = new ObjectId().toHexString()
  let generation = 0
  let term = 1
  let time = new Timestamp({ t: Math.floor(Date.now() / 1000), i: 0 })
  const empty = () =>
    encodeClient(new Map(), {
      id,
      position: 0,
      entries: [],
      bytes: 0,
      operationTime: time,
    })
  let data: Uint8Array | undefined
  let local: LocalCopy[] = Array(count).fill(null)
  let retrySync: (() => Promise<void>) | undefined
  if (revision) {
    const saved = await readSnapshot(revision)
    check(
      saved.format === format &&
        saved.name === name &&
        saved.count === count &&
        saved.accounts === accounts,
      'Replica set configuration differs from the data directory',
    )
    check(
      typeof saved.id === 'string' &&
        /^[a-f0-9]{24}$/.test(saved.id) &&
        Number.isSafeInteger(saved.generation) &&
        saved.generation >= 0 &&
        Number.isSafeInteger(saved.term) &&
        saved.term > 0 &&
        saved.time instanceof Timestamp,
      'Invalid replica set metadata',
      14,
    )
    check(
      Array.isArray(saved.local) &&
        saved.local.length === count &&
        saved.local.every(
          (p: LocalCopy) =>
            p === null ||
            (p &&
              [0, 1].includes(p.slot) &&
              typeof p.digest === 'string' &&
              /^[a-f0-9]{64}$/.test(p.digest)),
        ),
      'Invalid member-local snapshot metadata',
      14,
    )
    // Directories created by the snapshot-only implementation omit interval.
    interval =
      saved.interval === undefined || saved.interval === 0
        ? 0
        : checkpoint({ checkpointInterval: saved.interval })!
    local = saved.local
    id = saved.id
    generation = saved.generation
    term = saved.term + 1
    time = saved.time
    for (let i = 0; i < count; i++) {
      try {
        const store = await fileStorage(
          join(memberPath(directory, i), 'snapshot-' + (generation % 2) + '.bson'),
        )
        const candidate = await store.load()
        if (!candidate || digest(candidate) !== saved.digest) continue
        const image = await readSnapshot(candidate)
        if (
          (image.format === 'mdbts-client-1' && image.history.operationTime.equals(time)) ||
          (image.format === replicaManifest && parseManifest(image).time.equals(time))
        ) {
          data = candidate
          break
        }
      } catch {
        /* Try another member's independently flushed copy. */
      }
    }
    // A supervisor may exit between first creating the metadata file
    // and launching the children. Only the empty generation is reproducible.
    if (!data && generation === 0) {
      const initial = await empty()
      if (digest(initial) === saved.digest) data = initial
    }
    check(data, 'No intact copy of the committed replica snapshot', 14)
  } else {
    const entries = await readdir(directory)
    check(
      !entries.some((e) => /^member-\d+$/.test(e)),
      'Replica metadata missing from an existing data directory',
      14,
    )
    data = await empty()
  }
  if (incremental !== undefined) interval = incremental ? (override ?? (interval || 64)) : 0
  let current = data
  let cached: Map<string, string> | undefined
  async function fetch(part: string) {
    if (!cached) {
      const header = parseManifest(await readSnapshot(current))
      cached = new Map(header.parts.map((id, i) => [id, header.hashes[i]]))
    }
    const expected = cached.get(part)
    check(expected, 'Unknown replica segment', 14)
    for (let i = 0; i < count; i++) {
      try {
        return await readSegment(memberPath(directory, i), id, part, expected)
      } catch {
        /* A different member may still have this exact segment. */
      }
    }
    throw new MongoError(14, 'No intact copy of committed replica segment ' + part)
  }
  async function commit(
    bytes: Uint8Array,
    nextTime: Timestamp,
    nextGeneration: number,
    nextTerm: number,
    nextLocal = local,
  ) {
    const next = await snapshot({
      format,
      name,
      count,
      id,
      accounts,
      local: nextLocal,
      interval,
      generation: nextGeneration,
      term: nextTerm,
      time: nextTime,
      digest: digest(bytes),
    })
    let warning = false
    try {
      await control.save(next, revision)
    } catch (e) {
      if (!(e instanceof FileCommitError)) throw e
      try {
        await e.retrySync()
      } catch {
        warning = true
        retrySync = e.retrySync
      }
    }
    revision = next
    if (!warning) retrySync = undefined
    local = nextLocal
    cached = undefined
    current = bytes
    time = nextTime
    generation = nextGeneration
    term = nextTerm
    return warning
  }
  check(!(await commit(data, time, generation, term)), 'Replica metadata flush failed', 64)
  return {
    id,
    interval,
    fetch,
    commit,
    get local() {
      return local
    },
    async sync() {
      const retry = retrySync
      await retry?.()
      if (retrySync === retry) retrySync = undefined
    },
    get generation() {
      return generation
    },
    get time() {
      return time
    },
    get data() {
      return current
    },
    get term() {
      return term
    },
    path: (i: number) => memberPath(directory, i),
  }
}
