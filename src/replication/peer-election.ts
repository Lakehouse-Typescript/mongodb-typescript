import { describeDefaults, updateDefaults } from './peer-defaults.js'
import { commandTimeout } from '../expressions/convert-numeric.js'
import {
  proposal,
  includesMember,
  quorum,
  validMembership,
  type Membership,
} from './peer-membership.js'
import { deliveries } from './peer-delivery.js'
import { grants } from '../security/auth.js'
import { Binary, Timestamp } from '../bson/bson.js'
import { truth } from '../expressions/expressions.js'
import type { Image } from '../aggregation/incremental.js'
import { CommitQueue } from '../storage/persistence.js'
import { samePoint, type PeerStore } from './peer-store.js'
import type { CallPeer } from './peer-transport.js'
import type { Topology } from './topology.js'
import { check, MongoError, numeric, type Doc } from '../values.js'

const now = () => performance.now()
const seconds = (value: unknown, fallback = 0) =>
  numeric(value) ? Math.trunc(Number(value)) : fallback
export function elections(
  set: Topology,
  store: PeerStore,
  hooks: {
    call: CallPeer
    promote(): void
    demote(): Promise<unknown>
    apply(image: Image, shared: boolean, rollback?: boolean): void
    failed(error: unknown): void
  },
) {
  const local = set.local!,
    id = local.id,
    timeout = set.electionMS
  const peers = set.members.filter((m) => m !== local)
  local.rbid = store.rbid
  local.initialSync = !local.arbiter && store.committed.point.index === 0
  set.configure(store.membership)
  local.receivedTime = () => store.committed.image.history.operationTime!
  const joining = new Set<number>()
  const retired = new Map<number, number>()
  const eligible = () =>
    store.voting.version >= store.membership.version &&
    store.voting.members.some((m) => m.id === id && m.priority > 0)
  const queue = new CommitQueue()
  // Whitelist metadata on the shared delivery path, including join preflight.
  const outgoing = deliveries((target, msg) => {
    if (!set.members[target].arbiter || msg.action !== 'append') return hooks.call(target, msg)
    const { action, term, committed, election, online, times } = msg
    return hooks.call(target, {
      action,
      term,
      committed,
      election,
      online,
      times,
      witness: true,
      point: { term, membership: msg.point.membership },
    })
  }, store.retain)
  let leader: number | undefined,
    deadline = 0,
    lastContact = -Infinity,
    confirmed = -Infinity
  let draining = false,
    busy = false,
    stopped = false
  let clock: ReturnType<typeof setInterval> | undefined
  const reset = () => {
    const priority = store.voting.members.find((m) => m.id === id)?.priority ?? 0
    const higher = store.voting.members.filter((m) => m.priority > priority).length
    deadline = now() + timeout * (1 + Math.random() + Math.min(higher, 2))
  }
  const writable = () => !stopped && !store.failed && leader === id && now() - confirmed < timeout
  const update = () => {
    const view = set.view()
    set.follow({ ...view, leader, term: store.term, source: leader ?? id })
  }
  let pendingTakeover: { primary: number; version: number; at: number } | undefined
  function fence() {
    pendingTakeover = undefined
    outgoing.clear()
    if (leader === id) {
      // Demotion fences new writes immediately. A save may already be queued
      // behind this RPC, so drain it outside the election queue.
      draining = true
      void Promise.all([hooks.demote(), local.retire?.()]).then(() => {
        draining = false
      }, hooks.failed)
    }
    leader = undefined
    lastContact = -Infinity
    reset()
    update()
  }
  function run<T>(work: () => Promise<T>) {
    return queue.run(async () => {
      check(!stopped && !store.failed, 'Replica member closed', 91)
      try {
        return await work()
      } catch (error) {
        if (store.failed) hooks.failed(error)
        throw error
      }
    })
  }
  async function observe(term: number) {
    if (term <= store.term) return
    fence()
    await store.ballot(term, -1)
    update()
  }
  function fresh(message: Doc) {
    if (local.arbiter) return true
    const { index, term } = store.point
    const recovery = store.point.membership?.recovery ?? 0
    const candidate = message.lastRecovery ?? 0
    if (candidate !== recovery) return candidate > recovery
    return (
      (set.arbiterId >= 0 || message.index >= store.committed.point.index) &&
      (message.lastTerm > term || (message.lastTerm === term && message.index >= index))
    )
  }
  // An unavailable voter must not hold up a majority. Late replies still
  // update applied times and force a step-down on discovery of a higher term.
  let round = 0
  const seen = set.members.map(() => 0)
  function majority(message: Doc, required?: number, requireData = false) {
    const seq = ++round
    const sent = now()
    const config = store.voting
    const targets = peers.filter((p) => includesMember(config, p.id))
    const possible = new Set([id, ...targets.map((p) => p.id)])
    const yes = new Set([id])
    return new Promise<boolean>((resolve) => {
      const finish = () => {
        if ((required === undefined || yes.has(required)) && quorum(config, yes, requireData))
          resolve(true)
        else if (
          (required !== undefined && !possible.has(required)) ||
          !quorum(config, possible, requireData)
        )
          resolve(false)
      }
      finish()
      for (const peer of targets) {
        void outgoing
          .send(peer.id, message)
          .then(
            (reply) => {
              if (!reply || stopped) return
              if (reply.term > store.term) {
                void run(() => observe(reply.term)).catch(() => {})
                resolve(false)
              }
              if (seq >= seen[peer.id]) {
                seen[peer.id] = seq
                if (!peer.online) peer.since = Date.now()
                peer.online = true
                // A vote can come from a divergent branch. Only an accepted
                // append certifies an applied timestamp on this primary's log.
                if (
                  reply.time instanceof Timestamp &&
                  ((set.arbiterId < 0 && !store.membership.recovery) ||
                    (message.action === 'append' &&
                      reply.ok &&
                      reply.term === message.term &&
                      message.term === store.term))
                )
                  peer.remoteTime = reply.time
                set.notify()
              }
              if (
                reply.ok &&
                now() - sent < timeout &&
                (message.action === 'preVote' || reply.term === message.term)
              )
                yes.add(peer.id)
            },
            () => {
              if (seq >= seen[peer.id]) {
                seen[peer.id] = seq
                peer.online = false
                set.notify()
              }
            },
          )
          .finally(() => {
            if (!yes.has(peer.id)) possible.delete(peer.id)
            finish()
          })
      }
    })
  }
  function appendMessage(committed: boolean, segment?: Binary) {
    return {
      action: 'append',
      term: store.term,
      point: store.point,
      committed,
      segment,
      election: set.electionTime,
      online: set.members.map((m) => m.online),
      times: set.members.map((m) =>
        m === local ? store.committed.image.history.operationTime : m.time,
      ),
    }
  }
  function replicate(committed: boolean, segment?: Binary, requireData = false) {
    const config = store.membership
    if (committed && !config.previous && config.version > 1) {
      for (const peer of peers) {
        if (includesMember(config, peer.id) || retired.get(peer.id) === config.version) continue
        retired.set(peer.id, config.version)
        const retry = () => {
          if (retired.get(peer.id) === config.version) retired.delete(peer.id)
        }
        void hooks
          .call(peer.id, { action: 'removed', term: store.term, membership: config })
          .then((result) => {
            if (!result.ok) retry()
          }, retry)
      }
    }
    return majority(appendMessage(committed, segment), undefined, requireData)
  }
  // A surviving secondary can install a configuration before a primary exists.
  // Exchange only configuration metadata here. The winner sends the data after
  // the new voters have compared their accepted histories.
  const informed = new Map<number, number>()
  function announceRecovery() {
    const config = store.membership
    if (local.removed || config.recovery !== config.version || config.previous) return
    for (const peer of peers) {
      if (informed.get(peer.id) === config.version) continue
      informed.set(peer.id, config.version)
      const retry = () => {
        if (informed.get(peer.id) === config.version) informed.delete(peer.id)
      }
      void hooks
        .call(peer.id, { action: 'recovery', term: Math.max(1, store.term), membership: config })
        .then((result) => {
          if (!result.ok) retry()
          if (!stopped && result.term > store.term && store.membership.version === config.version)
            void run(() => observe(result.term)).catch(() => {})
        }, retry)
    }
  }
  async function recover(config: Membership) {
    const included = includesMember(config, id)
    const keepPrimary = writable() && config.members.some((m) => m.id === id && m.priority > 0)
    // A recovery notice can reach the followers before the primary has
    // persisted it. Keep the existing heartbeat deadline for a retained leader.
    const following =
      included &&
      leader !== undefined &&
      leader !== id &&
      now() - lastContact < timeout &&
      config.members.some((m) => m.id === leader && m.priority > 0)
    if (keepPrimary || following) outgoing.clear()
    else fence()
    if (included) await store.force(config)
    else await store.remove(config)
    for (const peer of peers) {
      peer.remoteTime = new Timestamp(0n)
      seen[peer.id] = round + 1
    }
    set.configure(store.membership)
    if (keepPrimary) {
      // A current primary owns its term. Give the new config its own position.
      await store.propose(undefined, config)
      await store.commit()
      void replicate(true)
    } else if (!following && included && eligible()) deadline = 0
    update()
    announceRecovery()
  }
  async function heartbeat() {
    const start = now()
    if (await replicate(true)) confirmed = start
    if (!writable()) fence()
    return confirmed === start && writable()
  }
  function apply() {
    const rollback = local.rbid !== store.rbid
    local.rbid = store.rbid
    const { image, shared } = store.applied
    try {
      hooks.apply(image, !!shared, rollback)
      if (local.initialSync) {
        local.initialSync = false
        local.changed()
      }
    } catch (error) {
      hooks.failed(error)
      throw error
    }
    set.notify()
  }
  // The joint entry is committed by both voting sets. Its successor can
  // use the new set alone, including after a restart between these steps.
  async function change(config: Membership) {
    await store.propose(undefined, config)
    const start = now()
    check(await replicate(false, undefined, true), 'Could not commit replica configuration', 10107)
    await store.commit()
    set.configure(store.membership)
    confirmed = start
    void replicate(true)
  }
  async function finalize() {
    const { previous, ...stable } = store.voting
    if (previous) await change(stable)
  }
  async function propose(image?: Image) {
    const privateState = image?.states.get('local')
    image?.states.delete('local')
    try {
      const segment = await store.propose(image)
      const start = now()
      check(await replicate(false, segment), 'Could not reach a voting majority', 10107)
      if (store.reverting) await local.rollback?.()
      await store.commit(privateState)
      confirmed = start
      if (!image) {
        set.configure(store.membership)
        await finalize()
        apply()
        check(!stopped && now() - start < timeout, 'Election timed out', 125)
        hooks.promote()
        leader = id
        update()
      }
      void replicate(true)
    } catch (error) {
      fence()
      throw error
    }
  }
  async function campaign(force = false, takeover?: number) {
    if (leader === id || draining || !eligible() || local.frozenUntil > Date.now()) return
    reset()
    const ballot = {
      term: store.term + 1,
      index: store.point.index,
      lastTerm: store.point.term,
      lastRecovery: store.point.membership?.recovery,
      version: store.voting.version,
    }
    if (!force && !(await majority({ ...ballot, action: 'preVote', takeover }, takeover))) return
    fence()
    if (set.arbiterId >= 0 || store.voting.recovery)
      for (const peer of peers) peer.remoteTime = new Timestamp(0n)
    await store.ballot(ballot.term, id)
    update()
    if (!(await majority({ ...ballot, action: 'vote' })) || stopped) {
      // A slow round can consume the entire randomized election delay.
      // Give simultaneous candidates fresh deadlines before they retry.
      if (!stopped && now() >= deadline) reset()
      return
    }
    // Confirm the new term with a voting majority before taking writes.
    // Data-bearing peers also install the winning candidate's accepted prefix.
    set.electionTime = new Timestamp({ t: Math.floor(Date.now() / 1000), i: store.term })
    await propose()
  }
  async function considerTakeover(primary: number) {
    const config = store.membership
    const priority = local.priority ?? 0
    if (
      config.previous ||
      local.initialSync ||
      local.frozenUntil > Date.now() ||
      priority <= (set.members[primary].priority ?? 0) ||
      now() - lastContact >= timeout
    ) {
      pendingTakeover = undefined
      return
    }
    if (pendingTakeover?.primary !== primary || pendingTakeover.version !== config.version) {
      const rank = config.members.filter((m) => m.priority > priority).length
      pendingTakeover = {
        primary,
        version: config.version,
        at: now() + timeout * (1 + rank + Math.random() / 4),
      }
      return
    }
    if (now() < pendingTakeover.at || !samePoint(store.point, store.committed.point)) return
    pendingTakeover = undefined
    await campaign(false, primary)
  }
  async function receive(from: number, msg: Doc): Promise<Doc> {
    check(!stopped && !store.failed, 'Peer unavailable', 91)
    check(
      !set.members[from].arbiter || msg.action === 'recovery',
      'Arbiters cannot request data or lead elections',
      93,
    )
    if (msg.action === 'fetch') {
      check(
        includesMember(store.voting, from) || joining.has(from),
        'Member is outside the replica configuration',
        93,
      )
      return { part: new Binary(await store.read(msg.part)) }
    }
    if (msg.action === 'output') {
      check(
        writable() && msg.term === store.term && includesMember(store.membership, from),
        'not primary',
        10107,
      )
      return grants.run(msg.roles, () => set.executeOutput!(msg.cmd))
    }
    check(Number.isSafeInteger(msg.term) && msg.term > 0, 'Invalid election term')
    const reply = (ok: boolean) => ({
      term: store.term,
      ok,
      time: store.reverting ? new Timestamp(0n) : local.time,
    })
    if (msg.action === 'recovery')
      return run(async () => {
        const next: Membership = msg.membership
        check(
          validMembership(next, set.members.length, set.arbiterId) &&
            !next.previous &&
            next.recovery === next.version &&
            includesMember(next, from),
          'Invalid recovery notice',
          93,
        )
        if (next.version <= Math.max(store.membership.version, store.voting.version))
          return reply(
            next.version === store.membership.version &&
              next.recovery === store.membership.recovery,
          )
        await recover(next)
        return reply(true)
      })
    if (msg.action === 'removed')
      return run(async () => {
        const next: Membership = msg.membership
        check(
          validMembership(next, set.members.length, set.arbiterId) &&
            !next.previous &&
            !includesMember(next, id) &&
            next.members.some((m) => m.id === from && m.priority > 0),
          'Invalid removal notice',
          93,
        )
        if (next.version < store.membership.version || next.version < store.voting.version)
          return reply(false)
        if (next.version === store.membership.version && !store.membership.previous)
          return reply(local.removed)
        fence()
        await store.remove(next)
        set.configure(store.membership)
        return reply(true)
      })
    const canVote = () => {
      const version = msg.version ?? 1
      const config = store.membership
      return (
        version > config.version ||
        (version === config.version && config.members.some((m) => m.id === from && m.priority > 0))
      )
    }
    if (msg.action === 'preVote') {
      if (!canVote() || msg.term <= store.term || !fresh(msg)) return reply(false)
      if (msg.takeover === undefined) return reply(leader !== id && now() - lastContact >= timeout)
      // A priority election needs the current primary's consent and the
      // candidate must have its full accepted prefix before disturbing it.
      return reply(
        leader !== undefined &&
          msg.takeover === leader &&
          msg.term === store.term + 1 &&
          msg.version === store.membership.version &&
          !store.membership.previous &&
          set.members[from].priority! > set.members[leader].priority! &&
          (leader !== id ||
            (writable() && !changing && samePoint(store.point, store.committed.point))),
      )
    }
    check(msg.action === 'vote' || msg.action === 'append', 'Unknown peer request')
    // A durable vote cannot change in this term. Reject a conflicting vote
    // before queueing behind our own campaign, which may be waiting on it.
    if (
      msg.action === 'vote' &&
      msg.term === store.term &&
      store.vote !== -1 &&
      store.vote !== from
    )
      return reply(false)
    return run(async () => {
      if (msg.term < store.term) return reply(false)
      if (msg.action === 'vote' && !canVote()) return reply(false)
      if (msg.action === 'append') {
        check(
          local.arbiter === (msg.witness === true) &&
            (!local.arbiter ||
              (!msg.segment &&
                !msg.point?.data &&
                !msg.point?.window &&
                !msg.point?.ends &&
                !msg.point?.written)),
          'Unexpected arbiter payload',
          93,
        )
        const config: Membership | undefined = msg.point?.membership
        if ((config?.version ?? 1) < store.membership.version) return reply(false)
        if (config)
          check(
            validMembership(config, set.members.length, set.arbiterId) &&
              config.members.some((m) => m.id === from && m.priority > 0),
            'Invalid primary configuration',
            93,
          )
        else if (!store.membership.members.some((m) => m.id === from && m.priority > 0))
          return reply(false)
      }
      await observe(msg.term)
      if (msg.action === 'vote') {
        if ((store.vote !== -1 && store.vote !== from) || !fresh(msg)) return reply(false)
        if (store.vote === -1) await store.ballot(msg.term, from)
        reset()
        return reply(true)
      }
      if (draining || (leader !== undefined && leader !== from)) return reply(false)
      check(
        msg.point?.term === store.term && msg.election instanceof Timestamp,
        'Invalid peer heartbeat',
      )
      lastContact = now()
      reset()
      if (local.arbiter) await store.witness(msg.point.membership)
      else
        await store.accept(
          msg.point,
          async (part) => (await hooks.call(from, { action: 'fetch', part })).part.buffer,
          msg.segment,
        )
      if (msg.committed && !samePoint(store.committed.point, store.point)) {
        const prior = store.applied.image
        if (store.reverting) await local.rollback?.()
        await store.commit(undefined, hooks.apply)
        set.configure(store.membership)
        if (
          !local.arbiter &&
          (prior !== store.applied.image || local.initialSync || local.rbid !== store.rbid)
        )
          apply()
      }
      for (const peer of peers) {
        peer.online = peer.id === from || !!msg.online[peer.id]
        peer.remoteTime = msg.times[peer.id]
      }
      leader = local.removed ? undefined : from
      set.electionTime = msg.election
      update()
      return reply(true)
    })
  }
  set.readBarrier = () =>
    run(async () => {
      check(
        writable() && (await heartbeat()),
        'Could not confirm the primary with a majority',
        10107,
      )
    })
  set.output = async (cmd) => {
    check(leader !== undefined && leader !== id, 'No primary', 10107)
    return hooks.call(leader, {
      action: 'output',
      cmd,
      term: store.term,
      roles: grants.getStore() ?? [],
    })
  }
  let changing = false
  set.reconfigure = async (cmd, op) => {
    const forced = Object.keys(cmd)[0] === 'replSetReconfig' && truth(cmd.force)
    check(forced || writable(), 'not primary', 10107)
    check(!changing, 'A reconfiguration is already in progress', 117)
    const term = store.term
    const ms = commandTimeout(cmd.maxTimeMS ?? 0)
    const deadline = ms ? now() + ms : Infinity
    let expired = false
    let timer: ReturnType<typeof setTimeout> | undefined
    changing = true
    const work = run(async () => {
      check(forced || (writable() && store.term === term), 'not primary', 10107)
      const defaults = Object.keys(cmd)[0] === 'setDefaultRWConcern'
      const next = defaults
        ? updateDefaults(store.membership, cmd, local.time)
        : proposal(set, { ...cmd, force: forced }, store.membership)
      check(now() < deadline && !expired, 'operation exceeded time limit', 50)
      if (forced) {
        check(next.version > store.voting.version, 'Configuration version must increase', 103)
        await recover(next)
        return {}
      }
      check(await heartbeat(), 'Could not confirm the current voting majority', 10107)
      if (set.arbiterId >= 0)
        check(await replicate(true, undefined, true), 'Could not reach a data-bearing majority', 74)
      for (const member of next.members) {
        const old = store.membership.members.find((m) => m.id === member.id)
        if (old && old.votes >= member.votes) continue
        joining.add(member.id)
        try {
          const response = await outgoing.send(member.id, appendMessage(true))
          if (response && response.term > store.term) await observe(response.term)
          check(response?.ok && response.term === term, 'Peer did not finish initial sync', 74)
        } catch {
          throw new MongoError(74, 'Could not synchronize the new member')
        } finally {
          joining.delete(member.id)
        }
      }
      check(writable() && store.term === term, 'not primary', 10107)
      check(now() < deadline && !expired, 'operation exceeded time limit', 50)
      try {
        await change(next)
        await finalize()
        return defaults ? describeDefaults(store.membership) : {}
      } catch (error) {
        fence()
        throw error
      }
    }).finally(() => {
      changing = false
    })
    const cancelled = new Promise<never>((_, reject) => {
      op.interrupt = () => {
        expired = true
        reject(new MongoError(11601, 'Operation was interrupted'))
      }
      if (ms)
        timer = setTimeout(() => {
          expired = true
          reject(new MongoError(50, 'operation exceeded time limit'))
        }, ms)
    })
    try {
      return await Promise.race([work, cancelled])
    } finally {
      clearTimeout(timer)
      op.interrupt = undefined
    }
  }
  const control = (cmd: Doc) =>
    run(async (): Promise<Doc> => {
      const name = Object.keys(cmd)[0]
      if (name === 'replSetFreeze') {
        check(leader !== id, 'Cannot freeze the primary', 95)
        const duration = seconds(cmd.replSetFreeze)
        pendingTakeover = undefined
        local.frozenUntil = duration ? Math.max(local.frozenUntil, Date.now() + 1000 * duration) : 0
        return duration === 0
          ? { info: 'unfreezing' }
          : duration === 1
            ? { warning: 'you really want to freeze for only 1 second?' }
            : {}
      }
      if (name === 'replSetStepUp') {
        await campaign(true)
        check(writable(), 'Election failed.', 125)
        return {}
      }
      const duration = seconds(cmd.replSetStepDown, 60),
        force = truth(cmd.force)
      const catchup = seconds(cmd.secondaryCatchUpPeriodSecs, force ? 0 : 10)
      check(
        duration > 0 && catchup >= 0 && duration >= catchup,
        'Invalid step-down or catch-up period',
      )
      check(writable(), 'not primary', 10107)
      if (!force)
        check(
          peers.length &&
            (await heartbeat()) &&
            peers.some((p) => p.electable && p.online && p.time.compare(local.time) >= 0),
          'No electable secondaries caught up',
          262,
        )
      local.frozenUntil = Date.now() + duration * 1000
      fence()
      return {}
    })
  set.forward = control
  for (const peer of peers) {
    peer.online = false
    peer.remoteTime = new Timestamp(0n)
  }
  update()
  return {
    receive,
    control,
    write(image: Image, validate?: () => void) {
      const term = store.term
      return run(async () => {
        check(writable() && store.term === term, 'not primary', 10107)
        validate?.()
        await propose(image)
      })
    },
    start() {
      reset()
      if (!peers.length || (store.membership.recovery && set.voters.length === 1)) deadline = 0
      clock = setInterval(() => {
        if (busy || stopped) return
        busy = true
        void run(async () => {
          announceRecovery()
          if (await store.sweep(hooks.apply)) apply()
          if (leader === id) {
            if (!writable()) fence()
            else await heartbeat()
          } else if (now() >= deadline) {
            if (leader !== undefined) {
              leader = undefined
              update()
            }
            await campaign()
          } else if (leader !== undefined) await considerTakeover(leader)
        })
          .catch((error) => {
            if (!stopped && !(error instanceof MongoError && [10107, 125].includes(error.code)))
              hooks.failed(error)
          })
          .finally(() => {
            busy = false
          })
      }, set.heartbeatMS)
      clock.unref()
    },
    async stop() {
      stopped = true
      outgoing.clear()
      clearInterval(clock)
      set.close()
      await queue.pending
    },
  }
}
