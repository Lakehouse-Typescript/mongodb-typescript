import {
  dueFrame,
  extendWindow,
  maxDelay,
  needsDelay,
  recoverWindow,
  retainedParts,
  sameData,
  type Frame,
  type Window,
} from './peer-delay.js'
import { validMembership, type Membership } from './peer-membership.js'
import { readdir, unlink } from 'node:fs/promises'
import { join } from 'node:path'
import { Binary, Timestamp } from '../bson/bson.js'
import { fileStorage } from '../storage/file.js'
import type { State } from '../indexes/indexes.js'
import { replay, type Image, type Revision } from '../aggregation/incremental.js'
import type { LocalCopy } from './replica-channel.js'
import { advance } from './replica-delta.js'
import {
  digest,
  parseManifest,
  prepareReplicaWrite,
  readSegment,
  segmentFilename,
  segmentPath,
  stamp,
} from './replica-segments.js'
import {
  decode,
  encode,
  encodeClient,
  readSnapshot,
  snapshot,
  verifySnapshot,
} from '../storage/storage.js'
import { check } from '../values.js'

interface TermEnd {
  recovery?: number
  term: number
  index: number
}
export interface Point {
  ends?: TermEnd[]
  written?: TermEnd
  term: number
  index: number
  data?: Binary
  membership?: Membership
  window?: Window
}
interface Version {
  frames?: Frame[]
  retained?: Map<string, string>
  point: Point
  image: Image
  revision?: Revision
  header?: ReturnType<typeof parseManifest>
  shared?: boolean
}
export function samePoint(a: Point, b: Point) {
  return (
    a.term === b.term && a.index === b.index && a.membership?.recovery === b.membership?.recovery
  )
}
function beforeWrite(first: TermEnd, next: TermEnd) {
  return (
    (first.recovery ?? 0) < (next.recovery ?? 0) ||
    (first.recovery === next.recovery && first.term < next.term)
  )
}
function validPoint(p: Point) {
  return (
    p &&
    Number.isSafeInteger(p.index) &&
    Number.isSafeInteger(p.term) &&
    (p.written === undefined ||
      (p.data instanceof Binary &&
        Number.isSafeInteger(p.written?.term) &&
        p.written.term > 0 &&
        (p.written.recovery === undefined ||
          (Number.isSafeInteger(p.written.recovery) &&
            p.written.recovery > 0 &&
            p.written.recovery <= (p.membership?.recovery ?? 0))) &&
        p.written.term <= p.term &&
        Number.isSafeInteger(p.written.index) &&
        p.written.index > 0 &&
        p.written.index <= p.index)) &&
    (p.ends === undefined ||
      (Array.isArray(p.ends) &&
        p.ends.every(
          (end, i) =>
            Number.isSafeInteger(end?.term) &&
            end.term > 0 &&
            (end.recovery === undefined ||
              (Number.isSafeInteger(end.recovery) && end.recovery > 0)) &&
            (!i || beforeWrite(p.ends![i - 1], end)) &&
            beforeWrite(end, p.written ?? p) &&
            Number.isSafeInteger(end.index) &&
            end.index > (p.ends![i - 1]?.index ?? 0) &&
            end.index < (p.written?.index ?? p.index),
        ))) &&
    p.term >= 0 &&
    p.index >= 0 &&
    (p.term === 0) === (p.index === 0) &&
    (p.data === undefined || p.data instanceof Binary)
  )
}
type Fetch = (part: string) => Promise<Uint8Array>
type Publish = (image: Image, shared: boolean) => void
const recoveryFormat = 'mdbts-peer-5'
const defaultsFormat = 'mdbts-peer-4'
const delayFormat = 'mdbts-peer-3'
function delayed(point: Point) {
  return !!point.window || needsDelay(point.membership)
}
function sameMetadata(a: Point, b: Point) {
  return (
    JSON.stringify(a.window) === JSON.stringify(b.window) &&
    JSON.stringify(a.ends) === JSON.stringify(b.ends) &&
    JSON.stringify(a.written) === JSON.stringify(b.written)
  )
}
const legacyFormat = 'mdbts-peer-1'
const format = 'mdbts-peer-2'
// Each point identifies a complete state. Keep the accepted tail even when the
// primary disappears before announcing a decision. The applied image can lag
// behind the committed image without delaying elections or configuration.
export async function peerStore(
  directory: string,
  setId: string,
  identity: string,
  interval: number,
  count: number,
  initial: Membership,
  memberId: number,
  arbiter = -1,
) {
  const control = await fileStorage(join(directory, 'peer.bson'))
  const owner = await fileStorage(join(directory, 'identity.bson'))
  const localStore = (slot: number) => fileStorage(join(directory, 'private-' + slot + '.bson'))
  const genesis: Version = {
    point: { term: 0, index: 0 },
    image: {
      states: new Map(),
      history: {
        id: setId,
        position: 0,
        entries: [],
        bytes: 0,
        operationTime: new Timestamp({ t: 1, i: 1 }),
      },
    },
  }
  let applied = genesis,
    committed = genesis,
    tail = genesis,
    term = 0,
    vote = -1,
    local: LocalCopy = null,
    prior: State | undefined
  let removed: Membership | undefined
  let forced: Membership | undefined
  let rbid = 1
  // Forced recovery or an election with an arbiter can replace visible writes.
  // Check the last data-bearing term as well as completed terms. An election
  // can carry newer data from the same history before the first new write.
  function newBranch(before: Point, next: Point) {
    return (
      memberId !== arbiter &&
      ((arbiter >= 0 && next.term > before.term) ||
        (next.membership?.recovery ?? 0) > (before.membership?.recovery ?? 0)) &&
      (next.membership?.version ?? 1) >= (before.membership?.version ?? 1)
    )
  }
  function diverges(before: Point, next: Point) {
    if (!newBranch(before, next) || !before.data || sameData(before.data, next.data)) return false
    const last: TermEnd = before.written ?? before
    const covers = (end: TermEnd) =>
      end.term === last.term && end.recovery === last.recovery && end.index >= last.index
    return !(next.written && covers(next.written)) && !next.ends?.some(covers)
  }
  const garbage = new Set<string>()
  // A slow voter can fetch earlier parts of a manifest while the next
  // checkpoint commits. Retain only headers, not the old database trees.
  const transfers = new Map<
    NonNullable<Version['header']>,
    { count: number; retained?: Map<string, string> }
  >()
  let released = false
  function retain() {
    const { header } = tail
    if (!header) return () => {}
    const transfer = transfers.get(header) ?? { count: 0, retained: tail.retained }
    transfer.count++
    transfers.set(header, transfer)
    return () => {
      if (--transfer.count === 0) {
        transfers.delete(header)
        if (
          transfer.retained !== tail.retained ||
          (header !== tail.header && header !== committed.header)
        )
          released = true
      }
    }
  }
  const stamps = new Map<string, string>()
  async function verifyParts(next: Version) {
    const parts = next.header?.parts ?? []
    for (let offset = 0; offset < parts.length; offset += 32) {
      await Promise.all(
        parts.slice(offset, offset + 32).map(async (id) => {
          check(
            stamps.get(id) === (await stamp(segmentPath(directory, setId, id))),
            'Replica segment changed since open',
            112,
          )
        }),
      )
    }
  }
  let bytes = await control.load()
  let failed = false
  async function persist(
    nextTerm = term,
    nextVote = vote,
    next = tail,
    visible = committed,
    copy = local,
    notice = removed,
    readable = applied,
    override = forced,
  ) {
    check(!failed, 'Reopen failed replica storage', 91)
    if (notice && (visible.point.membership?.version ?? 1) > notice.version) notice = undefined
    if (
      override &&
      Math.max(visible.point.membership?.version ?? 1, notice?.version ?? 0) >= override.version
    )
      override = undefined
    const nextRbid = diverges(committed.point, visible.point) ? rbid + 1 : rbid
    const data = await snapshot({
      rbid: nextRbid === 1 ? undefined : nextRbid,
      removed: notice,
      forced: override,
      // Older runtimes must reject directories that require dynamic voting.
      format:
        override ||
        next.point.membership?.recovery ||
        visible.point.membership?.recovery ||
        notice?.recovery
          ? recoveryFormat
          : next.point.membership?.defaults ||
              visible.point.membership?.defaults ||
              notice?.defaults
            ? defaultsFormat
            : delayed(next.point) || delayed(visible.point) || needsDelay(notice)
              ? delayFormat
              : next.point.membership || visible.point.membership || notice
                ? format
                : legacyFormat,
      appliedIndex: visible.frames ? readable.point.index : undefined,
      identity,
      term: nextTerm,
      vote: nextVote,
      tail: next.point,
      committed: visible.point,
      local: copy,
    })
    try {
      await verifyParts(next)
      if (nextRbid !== rbid) {
        // The old image must be independently readable before its segments
        // become eligible for collection. A crash can replay this exact save.
        const archive = await fileStorage(join(directory, 'rollback-' + nextRbid + '.bson'))
        const previous = await archive.load()
        const image = await encodeClient(committed.image.states, committed.image.history)
        if (previous)
          check(Buffer.from(previous).equals(image), 'Conflicting rollback archive', 112)
        else await archive.save(image, undefined)
      }
      await control.save(data, bytes)
    } catch (error) {
      failed = true
      throw error
    }
    bytes = data
    rbid = nextRbid
    term = nextTerm
    vote = nextVote
    local = copy
    removed = notice
    forced = override
    tail = next
    committed = visible
    applied = readable
  }
  async function collect() {
    released = false
    const keep = new Set([...(tail.header?.parts ?? []), ...(committed.header?.parts ?? [])])
    for (const header of transfers.keys()) for (const part of header.parts) keep.add(part)
    for (const source of [tail, committed, ...transfers.values()])
      if (source.retained) for (const id of source.retained.keys()) keep.add(id)
    for (const part of garbage) {
      if (keep.has(part)) continue
      try {
        await unlink(segmentPath(directory, setId, part))
        garbage.delete(part)
        stamps.delete(part)
      } catch {}
    }
  }
  async function install(id: string, data: Uint8Array) {
    const file = await fileStorage(segmentPath(directory, setId, id))
    const previous = await file.load()
    if (!previous || !Buffer.from(previous).equals(data)) await file.save(data, previous)
    stamps.set(id, await stamp(segmentPath(directory, setId, id)))
    garbage.add(id)
  }
  async function loadPart(
    header: NonNullable<Version['header']>,
    id: string,
    fetch?: Fetch,
    last?: Binary,
  ) {
    const hash = header.hashes[header.parts.indexOf(id)]
    let data = last && id === header.parts.at(-1) ? last.buffer : undefined
    if (!data) {
      try {
        const path = segmentPath(directory, setId, id)
        const before = await stamp(path)
        const bytes = await readSegment(directory, setId, id, hash)
        check(before === (await stamp(path)), 'Replica segment changed during recovery', 112)
        stamps.set(id, before)
        return bytes
      } catch (error) {
        if (!fetch) throw error
        data = await fetch(id)
      }
    }
    check(data && digest(data) === hash, 'Replica segment checksum mismatch', 14)
    await verifySnapshot(data)
    await install(id, data)
    return data
  }
  async function materialize(
    point: Point,
    fetch?: Fetch,
    last?: Binary,
    previous = committed,
  ): Promise<Version> {
    check(
      point.membership === undefined || validMembership(point.membership, count, arbiter),
      'Invalid durable membership',
      14,
    )
    check(
      memberId !== arbiter || (!point.data && !point.window && !point.ends && !point.written),
      'Unexpected arbiter data',
      14,
    )
    if (!point.data) return { ...genesis, point }
    const file = await readSnapshot(point.data.buffer)
    const header = parseManifest(file)
    check(header.interval === interval, 'Replica checkpoint interval mismatch', 14)
    for (const known of [tail, committed])
      if (sameData(known.point.data, point.data))
        return {
          image: known.image,
          revision: known.revision,
          header: known.header,
          point,
          shared: false,
        }
    const load = (id: string) => loadPart(header, id, fetch, last)
    const base = previous.header
    let revision: Revision,
      shared = false
    if (
      base &&
      previous.revision &&
      base.scope === header.scope &&
      header.parts.length === base.parts.length + 1 &&
      base.parts.every((id, i) => id === header.parts[i] && base.hashes[i] === header.hashes[i])
    ) {
      const id = header.parts.at(-1)!
      const part = await readSnapshot(await load(id))
      check(part.id === id, 'Replica segment identifier mismatch', 14)
      revision = advance(previous.revision, part, interval)
      shared = true
    } else revision = await replay(file, { loadPart: load }, true)
    check(
      revision.history.operationTime?.equals(header.time) &&
        revision.history.id === setId &&
        !revision.states.has('local'),
      'Invalid replica image',
      14,
    )
    return { point, header, revision, image: revision, shared }
  }
  async function restoreVersion(point: Point, fetch?: Fetch, last?: Binary) {
    const version = await materialize(point, fetch, last)
    if (!point.window) return version
    check(
      version.header && point.data && maxDelay(point.membership) > 0,
      'Unexpected replica delay history',
      14,
    )
    const frames = await recoverWindow(
      point.window,
      point.index,
      point.data,
      version.header,
      committed.frames,
      // The incoming last segment was checked and installed by materialize.
      (header, id) =>
        last &&
        header === version.header &&
        id === header.parts.at(-1) &&
        digest(last.buffer) === header.hashes.at(-1)
          ? Promise.resolve(last.buffer)
          : loadPart(header, id, fetch),
    )
    version.frames = frames
    version.retained = retainedParts(frames)
    return version
  }
  async function readableVersion(version: Version, minimum: number) {
    const delay = version.point.membership?.members.find((m) => m.id === memberId)?.delay
    if (!delay || !version.frames) return version
    const frame = dueFrame(version.frames, delay, minimum)
    if (frame === version.frames.at(-1)) return version
    if (frame.index === applied.point.index && sameData(frame.data, applied.point.data))
      return applied
    return materialize({ index: frame.index, term: version.point.term, data: frame.data })
  }
  // A heartbeat can release many operations at once. Publish the intervening
  // versions before the final one so snapshot reads see each commit boundary.
  async function publishBetween(before: Version, prior: Frame[] | undefined, publish: Publish) {
    if (before.image === applied.image || before.point.index + 1 >= applied.point.index) return
    let previous = before
    try {
      for (const history of prior === committed.frames ? [prior] : [prior, committed.frames]) {
        if (!history) continue
        const end = history.findLastIndex((f) => f.index < applied.point.index)
        let start = end
        while (start >= 0 && history[start].index > previous.point.index) start--
        for (let i = start + 1; i <= end; i++) {
          const frame = history[i]
          if (sameData(frame.data, applied.point.data) || sameData(frame.data, previous.point.data))
            continue
          previous = await materialize(
            { index: frame.index, term: committed.point.term, data: frame.data },
            undefined,
            undefined,
            previous,
          )
          publish(previous.image, !!previous.shared)
        }
      }
    } catch (error) {
      failed = true
      throw error
    }
  }
  const marker = await owner.load()
  const names = await readdir(directory)
  if (!bytes) {
    check(
      !marker && names.every((name) => name === 'peer-owner.lock'),
      'Expected an empty member directory or an existing peer snapshot',
      14,
    )
    await persist()
  } else {
    const state = await readSnapshot(bytes)
    check(
      (state.format === recoveryFormat ||
        state.format === defaultsFormat ||
        state.format === delayFormat ||
        (state.format === format &&
          !delayed(state.tail ?? {}) &&
          !delayed(state.committed ?? {}) &&
          !needsDelay(state.removed)) ||
        (state.format === legacyFormat &&
          !state.tail?.window &&
          !state.committed?.window &&
          !state.tail?.membership &&
          !state.committed?.membership &&
          !state.removed)) &&
        state.identity === identity,
      'Member configuration differs from the data directory',
    )
    forced = state.forced
    check(
      forced === undefined ||
        (state.format === recoveryFormat &&
          validMembership(forced, count, arbiter) &&
          !forced.previous &&
          forced.recovery === forced.version &&
          forced.members.some((m) => m.id === memberId) &&
          forced.version > (state.committed?.membership?.version ?? 1)),
      'Invalid recovery configuration',
      14,
    )
    removed = state.removed
    check(
      removed === undefined || (validMembership(removed, count, arbiter) && !removed.previous),
      'Invalid removal record',
      14,
    )
    rbid = state.rbid ?? 1
    check(
      Number.isSafeInteger(rbid) && rbid >= 1 && (memberId !== arbiter || !state.local),
      'Invalid member metadata',
      14,
    )
    term = state.term
    vote = state.vote
    check(
      Number.isSafeInteger(term) &&
        Number.isInteger(vote) &&
        vote >= -1 &&
        vote < count &&
        validPoint(state.committed) &&
        validPoint(state.tail) &&
        term >= state.tail.term &&
        state.tail.term >= state.committed.term &&
        (state.tail.index >= state.committed.index || newBranch(state.committed, state.tail)),
      'Invalid durable election state',
      14,
    )
    check(
      state.committed.index !== state.tail.index ||
        newBranch(state.committed, state.tail) ||
        (samePoint(state.committed, state.tail) &&
          sameMetadata(state.committed, state.tail) &&
          JSON.stringify(state.committed.membership) === JSON.stringify(state.tail.membership) &&
          Buffer.from(state.committed.data?.buffer ?? []).equals(
            state.tail.data?.buffer ?? new Uint8Array(),
          )),
      'Inconsistent committed replica state',
      14,
    )
    committed = await restoreVersion(state.committed)
    tail = samePoint(state.committed, state.tail) ? committed : await restoreVersion(state.tail)
    if (committed.frames)
      check(
        state.appliedIndex === committed.point.index ||
          committed.frames.some((f) => f.index === state.appliedIndex),
        'Invalid applied replica position',
        14,
      )
    applied = await readableVersion(committed, state.appliedIndex ?? 0)
    local = state.local
    if (local) {
      check([0, 1].includes(local.slot), 'Invalid private database slot', 14)
      const data = await (await localStore(local.slot)).load()
      check(data && digest(data) === local.digest, 'Missing private database snapshot', 14)
      prior = (await decode(data)).state
    }
  }
  if (marker)
    check((await readSnapshot(marker)).identity === identity, 'Member identity mismatch', 14)
  else await owner.save(await snapshot({ identity }), undefined)
  for (const name of names) {
    const match = segmentFilename.exec(name)
    if (match?.[1] === setId) garbage.add(match[2])
  }
  await collect()
  return {
    retain,
    get rbid() {
      return rbid
    },
    get reverting() {
      return diverges(committed.point, tail.point)
    },
    async sweep(publish: Publish) {
      if (released) await collect()
      if (applied === committed) return false
      const next = await readableVersion(committed, applied.point.index)
      if (next === applied) return false
      next.shared = false
      const before = applied
      await persist(term, vote, tail, committed, local, removed, next)
      await publishBetween(before, committed.frames, publish)
      return true
    },
    get applied() {
      return applied
    },
    get failed() {
      return failed
    },
    get term() {
      return term
    },
    get vote() {
      return vote
    },
    get voting() {
      const accepted = tail.point.membership ?? initial
      return forced && forced.version > accepted.version ? forced : accepted
    },
    get membership() {
      const stable = forced ?? committed.point.membership ?? initial
      return removed && removed.version >= stable.version ? removed : stable
    },
    async force(config: Membership) {
      check(
        validMembership(config, count, arbiter) &&
          !config.previous &&
          config.recovery === config.version &&
          config.members.some((m) => m.id === memberId),
        'Invalid recovery configuration',
        93,
      )
      await persist(term, vote, tail, committed, local, undefined, applied, config)
    },
    async remove(config: Membership) {
      check(
        validMembership(config, count, arbiter) && !config.previous,
        'Invalid retirement notice',
        14,
      )
      if ((removed?.version ?? 0) >= config.version) return
      await persist(term, vote, tail, committed, local, config)
    },
    get point() {
      return tail.point
    },
    get committed() {
      return committed
    },
    load() {
      const states = new Map(applied.image.states)
      if (prior) states.set('local', prior)
      return { states, history: applied.image.history }
    },
    ballot(next: number, choice: number) {
      check(
        next > term || (next === term && (vote === -1 || vote === choice)),
        'Already voted in this term',
        125,
      )
      return persist(next, choice)
    },
    async read(id: string) {
      for (const header of [tail.header, committed.header, ...transfers.keys()]) {
        const index = header?.parts.indexOf(id) ?? -1
        if (header && index >= 0) return readSegment(directory, setId, id, header.hashes[index])
      }
      for (const source of [tail, committed, ...transfers.values()]) {
        const hash = source.retained?.get(id)
        if (hash) return readSegment(directory, setId, id, hash)
      }
      throw new Error('Unknown replica segment')
    },
    async propose(image?: Image, membership?: Membership) {
      const point: Point = { ...tail.point, term, index: tail.point.index + 1 }
      check(memberId !== arbiter || !image, 'Arbiters cannot store data', 14)
      // Election barriers move the log position without changing the data.
      // Record only terms that wrote data so repeated elections stay cheap.
      if (membership) point.membership = membership
      else if (forced && forced.version > (point.membership?.version ?? 1))
        point.membership = forced
      if (image) {
        const last: TermEnd = tail.point.written ?? tail.point
        const recovery = point.membership?.recovery
        if (tail.point.data && (last.term < term || last.recovery !== recovery))
          point.ends = [
            ...(tail.point.ends ?? []),
            { term: last.term, index: last.index, recovery: last.recovery },
          ]
        point.written = { term, index: point.index, recovery }
      }
      if (!image) {
        const next = { ...tail, point }
        if (!maxDelay(point.membership)) {
          delete point.window
          delete next.frames
          delete next.retained
        }
        await persist(term, vote, next)
        return
      }
      check(samePoint(tail.point, committed.point), 'Previous proposal is undecided', 10107)
      const delay = maxDelay(point.membership)
      const history = delay ? extendWindow(tail.frames, tail, point.index, delay) : undefined
      const { revision, header, change } = await prepareReplicaWrite(
        image,
        interval,
        tail.revision,
        tail.header,
        history?.previous,
      )
      await install(header.parts.at(-1)!, change.segment)
      point.data = new Binary(change.data)
      const frames = history?.append(point.data, header)
      if (history) point.window = history.window
      await persist(term, vote, {
        point,
        header,
        revision,
        image,
        frames,
        retained: frames ? retainedParts(frames) : undefined,
      })
      return new Binary(change.segment)
    },
    async witness(config: Membership | undefined) {
      check(memberId === arbiter, 'Expected an arbiter', 14)
      // The arbiter's local index counts terms and configuration changes only.
      if (
        tail.point.term === term &&
        JSON.stringify(config) === JSON.stringify(tail.point.membership)
      )
        return
      const point = { term, index: tail.point.index + 1, membership: config }
      await persist(term, vote, { ...genesis, point })
    },
    async accept(point: Point, fetch: Fetch, part?: Binary) {
      check(
        validPoint(point) &&
          point.term === term &&
          memberId !== arbiter &&
          (tail.point.term < term ||
            point.index >= tail.point.index ||
            newBranch(tail.point, point)),
        'Stale replica update',
        125,
      )
      if (samePoint(point, tail.point)) {
        check(
          sameMetadata(point, tail.point) &&
            JSON.stringify(point.membership) === JSON.stringify(tail.point.membership) &&
            Buffer.from(point.data?.buffer ?? []).equals(
              tail.point.data?.buffer ?? new Uint8Array(),
            ),
          'Conflicting replica entry',
          14,
        )
        return
      }
      const rollback = diverges(committed.point, point)
      check(
        newBranch(committed.point, point) || point.index > committed.point.index,
        'Cannot replace a committed entry',
        125,
      )
      const next = await restoreVersion(point, fetch, part)
      check(
        rollback ||
          next.image.history.operationTime!.compare(committed.image.history.operationTime!) >= 0,
        'Stale replica snapshot',
        125,
      )
      await persist(term, vote, next)
      await collect()
    },
    async commit(state?: State, publish?: Publish) {
      let copy = local
      if (state && state !== prior && (prior || state.size)) {
        const slot = local?.slot === 0 ? 1 : 0
        const file = await localStore(slot)
        const data = await encode(state, { id: setId, position: 0, bytes: 0, entries: [] })
        await file.save(data, await file.load())
        copy = { slot, digest: digest(data) }
      }
      const rollback = diverges(committed.point, tail.point)
      const readable = await readableVersion(tail, rollback ? 0 : applied.point.index)
      if (readable === tail && committed.image !== applied.image) readable.shared = false
      const before = applied,
        frames = committed.frames
      await persist(term, vote, tail, tail, copy, removed, readable)
      if (publish && !rollback) await publishBetween(before, frames, publish)
      if (state) prior = state
      await collect()
    },
  }
}
export type PeerStore = Awaited<ReturnType<typeof peerStore>>
