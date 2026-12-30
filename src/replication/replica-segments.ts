import { lstat, readdir, unlink } from 'node:fs/promises'
import { join } from 'node:path'
import { Timestamp } from '../bson/bson.js'
import { fileStorage } from '../storage/file.js'
import {
  manifest,
  prepareSegment,
  replay,
  type Revision,
  type Image,
} from '../aggregation/incremental.js'
import { advance } from './replica-delta.js'
import type { ReplicaWrite } from './replica-channel.js'
import {
  decodeClient,
  encodeClient,
  readSnapshot,
  restoreClient,
  snapshot,
  verifySnapshot,
} from '../storage/storage.js'
import { check, type Doc } from '../values.js'

export const replicaManifest = 'mdbts-replica-manifest-1'
export const digest = (data: Uint8Array) => Buffer.from(data.subarray(0, 32)).toString('hex')
export const segmentFilename =
  /^segment-([a-f0-9]{24})-([0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12})\.bson$/
export const segmentPath = (dir: string, setId: string, id: string) =>
  join(dir, 'segment-' + setId + '-' + id + '.bson')

export function parseManifest(doc: Doc) {
  check(
    doc.format === replicaManifest && doc.time instanceof Timestamp,
    'Invalid replica manifest',
    14,
  )
  const header = manifest(doc, true)
  const hashes = doc.hashes
  check(
    Array.isArray(hashes) &&
      hashes.length === header.parts.length &&
      hashes.every((h) => typeof h === 'string' && /^[a-f0-9]{64}$/.test(h)),
    'Invalid replica segment checksums',
    14,
  )
  return { ...header, hashes: hashes as string[], time: doc.time }
}
type Header = ReturnType<typeof parseManifest>

export async function stamp(path: string) {
  const s = await lstat(path, { bigint: true })
  check(s.isFile(), 'Expected a regular replica segment', 14)
  return [s.dev, s.ino, s.size, s.mtimeNs, s.ctimeNs].join(':')
}
export async function readSegment(dir: string, setId: string, id: string, expected: string) {
  const store = await fileStorage(segmentPath(dir, setId, id))
  const bytes = await store.load()
  check(bytes && digest(bytes) === expected, 'Missing replica segment ' + id, 14)
  await verifySnapshot(bytes)
  return bytes
}

export async function prepareReplicaWrite(
  image: Image,
  interval: number,
  revision?: Revision,
  header?: Header,
  previousImage?: Doc,
) {
  const next = await prepareSegment(image, true, interval, revision, previousImage)
  const segment = next.publication.part!.bytes
  const { parts, scope } = next.revision
  const hashes = [...(parts.length > 1 ? header!.hashes : []), digest(segment)]
  const time = image.history.operationTime!
  const manifest = { scope, parts, interval, hashes, time }
  const data = await snapshot({ format: replicaManifest, client: true, ...manifest })
  return { header: manifest, revision: next.revision, change: { data, segment } }
}

interface Staged {
  header?: Header
  revision?: Revision
  change: ReplicaWrite
}

// The two generation slots contain either a complete client or an ordered
// manifest. Segments are immutable and remain live until the new decision
// has been flushed. Restart fetches just the missing or damaged pieces.
export async function memberStorage(
  directory: string,
  setId: string,
  generation: number,
  data: Uint8Array,
  interval: number,
  fetch: (id: string) => Promise<Uint8Array>,
) {
  const stores = await Promise.all(
    [0, 1].map((slot) => fileStorage(join(directory, 'snapshot-' + slot + '.bson'))),
  )
  const slots = await Promise.all(stores.map((s) => s.load()))
  const known = new Map<string, string>()
  const garbage = new Set<string>()
  let revision: Revision | undefined, header: Header | undefined, staged: Staged | undefined
  async function persist(generation: number, bytes: Uint8Array) {
    const slot = generation % 2
    if (
      Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength).equals(
        slots[slot] ?? new Uint8Array(),
      )
    )
      return
    await stores[slot].save(bytes, slots[slot])
    slots[slot] = bytes
  }
  async function writeSegment(id: string, bytes: Uint8Array, repair = false) {
    const path = segmentPath(directory, setId, id)
    const store = await fileStorage(path)
    await store.save(bytes, repair ? await store.load() : undefined)
    known.set(id, await stamp(path))
    garbage.add(id)
  }
  async function collect() {
    if (!garbage.size) return
    const keep = new Set(header?.parts)
    for (const id of garbage) {
      if (!keep.has(id)) {
        try {
          await unlink(segmentPath(directory, setId, id))
        } catch {
          continue
        }
        known.delete(id)
      }
      garbage.delete(id)
    }
  }
  async function load(): Promise<Image> {
    const file = await readSnapshot(data)
    let image: Image
    if (file.format === replicaManifest) {
      const current = (header = parseManifest(file))
      const hashes = new Map(current.parts.map((id, i) => [id, current.hashes[i]]))
      revision = await replay(
        file,
        {
          async loadPart(id) {
            const expected = hashes.get(id)!
            try {
              const path = segmentPath(directory, setId, id)
              const before = await stamp(path)
              const bytes = await readSegment(directory, setId, id, expected)
              check(before === (await stamp(path)), 'Replica segment changed during recovery', 112)
              known.set(id, before)
              return bytes
            } catch {
              const bytes = await fetch(id)
              check(digest(bytes) === expected, 'Unexpected replica segment checksum', 14)
              await verifySnapshot(bytes)
              await writeSegment(id, bytes, true)
              return bytes
            }
          },
        },
        true,
      )
      check(revision.history.operationTime?.equals(current.time), 'Replica timestamp mismatch', 14)
      // The group installs its private local database separately.
      image = { states: new Map(revision.states), history: revision.history }
    } else image = restoreClient(file)
    await persist(generation, data)
    for (const name of await readdir(directory)) {
      const match = segmentFilename.exec(name)
      if (match && match[1] === setId) garbage.add(match[2])
    }
    await collect()
    return image
  }
  async function propose(image: Image) {
    if (!interval) {
      staged = { change: { data: await encodeClient(image.states, image.history) } }
      return staged.change
    }
    const result = await prepareReplicaWrite(image, interval, revision, header)
    staged = result
    return result.change
  }
  async function receive(change: ReplicaWrite): Promise<Staged> {
    if (!change.segment) return { change }
    const next = parseManifest(await readSnapshot(change.data))
    check(
      next.interval === interval && digest(change.segment) === next.hashes.at(-1),
      'Invalid replica segment',
      14,
    )
    let image: Revision
    if (next.parts.length === 1) {
      image = await replay(
        { ...next, client: true },
        { loadPart: async () => change.segment },
        true,
      )
    } else {
      check(
        revision &&
          header &&
          next.scope === header.scope &&
          next.parts.length === header.parts.length + 1 &&
          header.parts.every(
            (id, i) => next.parts[i] === id && next.hashes[i] === header!.hashes[i],
          ),
        'Replica segment parent mismatch',
        14,
      )
      const part = await readSnapshot(change.segment)
      check(part.id === next.parts.at(-1), 'Unexpected replica segment identifier', 14)
      image = advance(revision, part, next.interval)
    }
    check(image.history.operationTime?.equals(next.time), 'Replica timestamp mismatch', 14)
    return { change, header: next, revision: image }
  }
  async function stage(generation: number, change?: ReplicaWrite) {
    if (change) staged = await receive(change)
    check(staged, 'Missing proposed snapshot')
    const next = staged.header
    if (next) {
      const retained = next.parts.slice(0, -1)
      for (let offset = 0; offset < retained.length; offset += 32)
        await Promise.all(
          retained.slice(offset, offset + 32).map(async (id) => {
            check(
              known.get(id) === (await stamp(segmentPath(directory, setId, id))),
              'Replica segment changed since open',
              112,
            )
          }),
        )
      await writeSegment(next.parts.at(-1)!, staged.change.segment!)
    }
    await persist(generation, staged.change.data)
    if (change) {
      const image = staged.revision ?? (await decodeClient(change.data))
      return {
        states: new Map(image.states),
        history: image.history,
        shared: (next?.parts.length ?? 0) > 1,
      }
    }
  }
  async function publish(durable: boolean) {
    check(staged, 'Missing staged commit')
    if (header && (!staged.header || staged.header.parts.length === 1))
      for (const id of header.parts) garbage.add(id)
    header = staged.header
    revision = staged.revision
    staged = undefined
    if (header) garbage.delete(header.parts.at(-1)!)
    if (durable) await collect()
  }
  return { load, propose, stage, publish }
}
