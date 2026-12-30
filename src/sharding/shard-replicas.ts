import type { RouterTurn } from './router-turn.js'
import type { NetworkIdentity, ShardNetwork } from './shard-network.js'
import { validTags, type Tags } from '../replication/peer-membership.js'
import { verifySnapshot } from '../storage/storage.js'
import { join } from 'node:path'
import { shardHost } from './shard-host.js'
import type { ShardRequest } from './shard-engine.js'
import { check, MongoError, type Doc } from '../values.js'

// Only admission can retry. Once user commands start running, every
// operation stays on its original generation or reports an error.
export class SnapshotUnavailable extends Error {}

export interface ShardReadPreference {
  tags?: Tags[]
  mode: 'primary' | 'secondary' | 'primaryPreferred' | 'secondaryPreferred' | 'nearest'
}
export function readPreference(command: Doc): ShardReadPreference {
  const op = Object.keys(command)[0]
  if (
    command.autocommit === false ||
    ![
      'find',
      'count',
      'distinct',
      'aggregate',
      'explain',
      'collStats',
      'collstats',
      'dbStats',
      'dbstats',
      'listDatabases',
    ].includes(op)
  )
    return { mode: 'primary' }
  const last = command.pipeline?.at?.(-1)
  if (last?.$merge || last?.$out) return { mode: 'primary' }
  const mode = command.$readPreference?.mode ?? 'primary'
  check(
    ['primary', 'secondary', 'primaryPreferred', 'secondaryPreferred', 'nearest'].includes(mode),
    'Unknown read preference',
    2,
  )
  const tags = command.$readPreference?.tags
  check(
    tags === undefined || (Array.isArray(tags) && tags.every(validTags)),
    'Expected an array of tag documents',
    2,
  )
  check(mode !== 'primary' || !tags?.length, 'Primary reads use the primary member', 2)
  return { mode, tags }
}

export function shardReplicas(
  id: string,
  directory: string,
  tags: Tags[],
  afterLoss: (work: () => Promise<void>) => void,
  remote?: {
    network: ShardNetwork
    identity: NetworkIdentity
    turn?: () => RouterTurn | undefined
  },
) {
  let lastDecision: Uint8Array | undefined
  let generation = '',
    revision = 0,
    term = 0,
    leader: number | undefined,
    rotation = 0,
    closed = true,
    pinned = false,
    paused = false
  const count = tags.length
  const majority = Math.floor(count / 2) + 1
  const members = Array.from({ length: count }, (_, index) => {
    const path = count === 1 ? directory : join(directory, 'member-' + index)
    const host = shardHost(
      id,
      path,
      () =>
        afterLoss(async () => {
          if (closed || host.pid || remote?.turn) return
          await elect()
        }),
      remote && { ...remote, shard: id, index },
    )
    return {
      id: index,
      paused: false,
      tags: Object.freeze({ ...tags[index] }),
      host,
      applied: -1,
      confirmed: -1,
      reads: 0,
      ballot: { term: 0, candidate: -1 },
    }
  })
  type Member = (typeof members)[number]
  const online = (m: Member) => !!m.host.pid && m.applied === revision
  const active = () => members.filter(online)
  function primary() {
    if (leader === undefined || !online(members[leader]) || active().length < majority) return
    return members[leader]
  }
  async function vote(m: Member, candidate: number) {
    if (count === 1) return true
    try {
      return await m.host.call<boolean>({ action: 'vote', generation, candidate, term })
    } catch {
      await m.host.stop()
      return false
    }
  }
  async function elect(exclude?: number) {
    if (pinned || (primary() && exclude === undefined)) return
    leader = undefined
    const voters = active()
    if (voters.length < majority) return
    for (const candidate of voters) {
      if (candidate.id === exclude || !online(candidate)) continue
      term++
      const votes = await Promise.all(voters.map((m) => vote(m, candidate.id)))
      const granted = voters.filter((m, i) => votes[i] && online(m))
      if (granted.length >= majority && granted.includes(candidate)) {
        leader = candidate.id
        return
      }
    }
  }
  async function launch(m: Member) {
    m.applied = m.confirmed = -1
    const member = count === 1 ? undefined : m.id
    const result = pinned
      ? await m.host.pin(generation, member)
      : await m.host.open(generation, member, remote?.turn?.())
    if (pinned && !result.current)
      throw new SnapshotUnavailable('Shard generation changed during admission')
    m.ballot = result
    if (result.term > term) {
      term = result.term
      leader = undefined
    }
    if (result.current) m.applied = revision
  }
  async function synchronize(m: Member) {
    if (online(m)) return
    // Only a copy matching the catalog checksum can repair a missing generation.
    for (const source of active()) {
      let data: Uint8Array
      try {
        data = await source.host.call<Uint8Array>({ action: 'read', generation })
        await verifySnapshot(data)
        check(
          Buffer.from(data.subarray(0, 32)).toString('hex') === generation,
          'Incorrect shard generation',
          14,
        )
      } catch {
        await source.host.stop()
        continue
      }
      await m.host.call({ action: 'install', generation, data })
      m.applied = revision
      return
    }
    throw new MongoError(14, 'No verified copy of the committed shard generation for ' + id)
  }
  async function stop() {
    closed = true
    leader = undefined
    await Promise.all(members.map((m) => m.host.stop()))
  }
  async function unpin() {
    if (!pinned) return
    pinned = false
    await Promise.all(members.map((m) => m.host.unpin()))
  }
  async function open(committed: string, refreshTurn = false, snapshotRead = false) {
    pinned = snapshotRead
    if (!refreshTurn) paused = false
    if (!refreshTurn && !closed && !remote?.turn) await stop()
    if (!refreshTurn) for (const m of members) m.paused = false
    if (refreshTurn && committed !== generation) revision++
    generation = committed
    if (remote?.turn && count > 1) leader = undefined
    try {
      const launched = await Promise.allSettled(
        members.map((m) => (m.paused ? Promise.resolve() : launch(m))),
      )
      for (const [i, result] of launched.entries()) {
        if (result.status === 'fulfilled') continue
        await members[i].host.stop()
        const error = result.reason
        if (pinned && error instanceof MongoError && [14, 59].includes(error.code))
          throw new SnapshotUnavailable('Snapshot needs exclusive verification')
        if (
          !remote ||
          !committed ||
          !(error instanceof MongoError) ||
          ![6, 91, 50].includes(error.code)
        )
          throw error
      }
      if (pinned) {
        // A read can observe a durable election but must never cast a vote,
        // repair a returning copy or publish an uncommitted generation.
        const voters = active()
        if (count === 1) leader = voters[0]?.id
        else {
          leader = voters.find(
            (c) =>
              voters.filter((m) => m.ballot.term === term && m.ballot.candidate === c.id).length >=
              majority,
          )?.id
          if (voters.length >= majority && leader === undefined)
            throw new SnapshotUnavailable('Shard needs an election')
        }
        for (const m of voters) m.confirmed = revision
        closed = false
        return
      }
      for (const m of members) if (m.host.pid) await synchronize(m)
      if (remote?.turn && count > 1) {
        // Reuse the durable election across routers. Bring a returning
        // minority up to the same term before it can acknowledge prepares.
        const voters = active()
        const chosen = voters.find(
          (c) =>
            voters.filter((m) => m.ballot.term === term && m.ballot.candidate === c.id).length >=
            majority,
        )
        if (chosen) {
          const granted = await Promise.all(
            voters.map((m) =>
              m.ballot.term === term && m.ballot.candidate === chosen.id
                ? true
                : vote(m, chosen.id),
            ),
          )
          if (granted.every(Boolean)) leader = chosen.id
        }
      }
      await elect()
      if (!refreshTurn) check(primary(), 'No writable majority for shard ' + id, 133)
      if (lastDecision) await decide(lastDecision)
      for (const voter of active()) voter.confirmed = revision
      closed = false
    } catch (e) {
      if (!pinned) await stop()
      throw e
    }
  }
  async function restartMember(index: number, attached = false) {
    const member = members[index]
    member.paused = false
    if (leader === index) leader = undefined
    try {
      if (!attached && !remote?.turn) await member.host.stop()
      await launch(member)
      await synchronize(member)
      closed = false
      if (leader !== undefined && !(await vote(member, leader))) leader = undefined
      await elect()
      if (lastDecision && primary()) await decide(lastDecision)
      // A restored snapshot can participate in an election before the
      // corresponding decision has been installed. Only then satisfy w.
      if (!lastDecision || primary()) for (const voter of active()) voter.confirmed = revision
      if (generation) await member.host.call({ action: 'collect', generation })
    } catch (error) {
      await member.host.stop()
      await elect()
      throw error
    }
  }
  // Connect outside the commit queue. A slow TLS handshake on an absent
  // voter must not hold up writes to the surviving majority.
  async function refresh(schedule: (work: () => Promise<void>) => Promise<void>) {
    if (!remote || closed) return
    await Promise.all(
      members.map(async (m) => {
        if (m.paused) return
        try {
          if (m.host.pid) return await m.host.heartbeat!()
          await m.host.attach!()
          await schedule(async () => {
            if (!closed && !m.paused && !m.host.pid) await restartMember(m.id, true)
          })
        } catch (error) {
          if (!(error instanceof MongoError) || ![6, 50, 91, 133, 112].includes(error.code))
            throw error
        }
      }),
    )
  }
  async function stopMember(index: number) {
    members[index].paused = true
    await members[index].host.stop()
    await elect()
  }
  async function stepDown() {
    const previous = primary()
    check(previous && active().length >= 2, 'No eligible secondary for stepdown', 189)
    await elect(previous.id)
    check(primary(), 'Shard election did not reach a majority', 133)
  }
  async function choose({ mode, tags }: ShardReadPreference = { mode: 'primary' }) {
    await elect()
    const first = primary()
    const any = active()
    const secondary = any.filter((m) => m !== first)
    function pick(pool: Member[]) {
      // An empty document is a wildcard at its position in the ordered tag list.
      for (const filter of tags?.length ? tags : [{}]) {
        const eligible = pool.filter((m) =>
          Object.entries(filter).every(
            ([key, value]) => Object.hasOwn(m.tags, key) && m.tags[key] === value,
          ),
        )
        if (eligible.length) return eligible[rotation++ % eligible.length]
      }
    }
    const m =
      mode === 'primary'
        ? first
        : mode === 'secondary'
          ? pick(secondary)
          : mode === 'primaryPreferred'
            ? (first ?? pick(secondary))
            : mode === 'secondaryPreferred'
              ? (pick(secondary) ?? first)
              : pick(any)
    check(m, 'No ' + mode + ' member is available for shard ' + id, count === 1 && !first ? 6 : 133)
    return m
  }
  async function call<T = void>(request: ShardRequest, preference?: ShardReadPreference) {
    for (let attempt = 0; ; attempt++) {
      const m = await choose(preference)
      try {
        if (request.action === 'stats' && request.detail)
          request.host = m.host.address ?? id + '/' + m.id
        const result = await m.host.call<T>(request)
        if (
          (request.action === 'stats' && request.detail) ||
          ['read', 'query', 'catalog', 'explain', 'events', 'lookup', 'watch'].includes(
            request.action,
          )
        )
          m.reads++
        return result
      } catch (error) {
        if (
          count === 1 ||
          attempt >= count - 1 ||
          (m.host.pid && (!(error instanceof MongoError) || ![91, 6].includes(error.code)))
        )
          throw error
        await m.host.stop()
      }
    }
  }
  async function collect() {
    if (!generation) return
    await Promise.allSettled(active().map((m) => m.host.call({ action: 'collect', generation })))
  }

  // Only the catalog publication makes a prepared generation visible. The
  // previous generation remains readable until all participating shards agree.
  async function prepare(next: string, data: Uint8Array) {
    const candidate = await choose()
    const proposal = {
      action: 'prepare',
      generation: next,
      data,
      term,
      candidate: candidate.id,
    } as const
    const voters = active()
    const results = await Promise.allSettled(voters.map((m) => m.host.call(proposal)))
    const accepted = voters.filter((m, i) => results[i].status === 'fulfilled' && online(m))
    if (!accepted.includes(candidate) || accepted.length < majority) {
      const failed = results.find((r) => r.status === 'rejected')
      if (failed?.status === 'rejected' && count === 1) throw failed.reason
      throw new MongoError(10107, 'Shard ' + id + ' lost its voting majority during prepare')
    }
    return {
      verify() {
        check(
          primary() === candidate && accepted.filter(online).length >= majority,
          'Shard primary changed before publication',
          10107,
        )
      },
      commit() {
        generation = next
        revision++
        for (const m of accepted) if (m.host.pid) m.applied = m.confirmed = revision
        for (const m of voters) if (!accepted.includes(m)) void m.host.stop()
      },
    }
  }
  async function decide(data: Uint8Array) {
    const candidate = primary()
    check(candidate, 'No writable primary for shard ' + id, 133)
    const request = { action: 'decision', data, candidate: candidate.id, term } as const
    const voters = active()
    const results = await Promise.allSettled(voters.map((m) => m.host.call(request)))
    for (const [i, result] of results.entries())
      if (result.status === 'rejected') await voters[i].host.stop()
    check(
      results.filter((r) => r.status === 'fulfilled').length >= majority,
      'Could not confirm the shard decision on a majority',
      91,
    )
    lastDecision = data
  }
  function stats(index: number) {
    const m = members[index]
    check(online(m), 'Replica member unavailable', 6)
    return m.host.call<{ ns: string; count: number; bytes: number }[]>({
      action: 'stats',
      generation,
    })
  }
  return {
    id,
    directory,
    open,
    unpin,
    admit(committed: string, snapshotRead: boolean) {
      if (!paused) return open(committed, true, snapshotRead)
    },
    resume(index?: number) {
      paused = false
      for (const m of members) if (index === undefined || m.id === index) m.paused = false
    },
    pause() {
      paused = true
      return stop()
    },
    stop,
    stepDown,
    stopMember,
    refresh,
    restartMember,
    stats,
    call,
    prepare,
    decide,
    collect,
    online,
    members,
    primary,
    get pid() {
      return primary()?.host.pid
    },
    get term() {
      return term
    },
    get revision() {
      return revision
    },
    get majority() {
      return majority
    },
  }
}
