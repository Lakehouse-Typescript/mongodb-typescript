import type { Membership, Tags, Pattern } from './peer-membership.js'
import { Double, Long, ObjectId, Timestamp } from '../bson/bson.js'
import type { MongoDB } from '../database.js'
import type { Running } from '../operations.js'
import { check, MongoError, numeric, object, own, type Doc } from '../values.js'
import { HelloMonitor } from './awaitable-hello.js'
import { truth } from '../expressions/expressions.js'
import { commandTimeout } from '../expressions/convert-numeric.js'
const seconds = (value: unknown, fallback = 0) =>
  numeric(value) ? Math.trunc(Number(value)) : fallback
const date = (time: Timestamp) => new Date(time.t * 1000)
const interval = 2000

export class Topology {
  constructor(
    readonly name: string,
    readonly elections = false,
    readonly id = new ObjectId(),
  ) {}
  heartbeatMS = interval
  electionMS = 10000
  readBarrier?: () => Promise<void>
  reconfigure?: (cmd: Doc, op: Running) => Promise<Doc>
  membership?: Membership
  get active() {
    return this.membership?.members.map((m) => this.members[m.id]) ?? this.members
  }
  get arbiterId() {
    return this.members.findIndex((m) => m.arbiter)
  }
  get dataMembers() {
    return this.active.filter((m) => !m.arbiter)
  }
  get dataVoters() {
    return this.dataMembers.filter((m) => m.votes)
  }
  get writeMajority() {
    return Math.min(this.majority, this.dataVoters.length)
  }
  get voters() {
    return this.active.filter((m) => m.votes)
  }
  configure(next: Membership) {
    if (this.membership === next) return
    const changed =
      this.membership?.version !== next.version || !!this.membership?.previous !== !!next.previous
    this.membership = next
    for (const member of this.members) {
      const seat = next.members.find((m) => m.id === member.id)
      member.removed = !seat
      member.votes = seat?.votes ?? 0
      member.hidden = seat?.hidden ?? false
      member.tags = seat?.tags ?? {}
      member.delay = seat?.delay ?? 0
      member.priority = seat?.priority ?? 0
    }
    if (changed) this.local?.changed()
    this.notify()
  }
  local?: Member
  afterElection?: () => Promise<void>
  output?: (cmd: Doc) => Promise<Doc>
  executeOutput?: (cmd: Doc) => Promise<Doc>
  forward?: (cmd: Doc, op: Running) => Promise<Doc>
  view() {
    return {
      leader: this.#leader,
      source: this.#source,
      term: this.term,
      electionTime: this.electionTime.toBigInt(),
      members: this.members.map((m) => ({
        host: m.address(),
        online: m.online,
        since: m.since,
        time: m.time.toBigInt(),
      })),
    }
  }
  follow(view: ReturnType<Topology['view']>) {
    const changed = this.#leader !== view.leader || this.term !== view.term
    this.#leader = view.leader
    this.#source = view.source
    this.term = view.term
    this.electionTime = new Timestamp(view.electionTime)
    for (const [id, p] of view.members.entries()) {
      const member = this.members[id]
      member.online = p.online
      member.since = p.since
      member.address = () => p.host
      if (member !== this.local) member.remoteTime = new Timestamp(p.time)
    }
    if (changed) this.local?.changed()
    this.notify()
  }
  readonly members: Member[] = []
  readonly started = new Date()
  electionTime = new Timestamp({ t: Math.floor(this.started.getTime() / 1000), i: 1 })
  readonly waiting = new Set<() => void>()
  closed = false
  term = 1
  #leader: number | undefined = 0
  #source = 0
  #timer?: ReturnType<typeof setTimeout>
  #pending: Promise<void> = Promise.resolve()
  get primary(): Member | undefined {
    return this.#leader === undefined ? undefined : this.members[this.#leader]
  }
  get latest() {
    return this.members[this.#source]
  }
  get electionId() {
    return new ObjectId('7fffffff' + this.term.toString(16).padStart(16, '0'))
  }
  get quorum() {
    return this.voters.filter((m) => m.online && !m.paused).length >= this.majority
  }
  get pending() {
    return this.#pending
  }
  fence?: () => Promise<void>
  promote?: (next: Member) => void
  attach?: (member: Member) => void
  detach?: (member: Member) => void
  #serialize<T>(fn: () => Promise<T>) {
    const result = this.#pending.then(() => {
      check(!this.closed, 'Replica set closed', 91)
      return fn()
    })
    this.#pending = result.then(
      () => {},
      () => {},
    )
    return result
  }
  #eligible(m: Member) {
    return (
      m.online &&
      !m.paused &&
      m.electable &&
      m.frozenUntil <= Date.now() &&
      m.time.compare(this.latest.time) >= 0
    )
  }
  #candidate(exclude?: Member) {
    return this.quorum ? this.members.find((m) => m !== exclude && this.#eligible(m)) : undefined
  }
  #schedule() {
    clearTimeout(this.#timer)
    const now = Date.now()
    const expiry = Math.min(
      ...this.members.filter((m) => m.online && m.frozenUntil > now).map((m) => m.frozenUntil),
    )
    if (!Number.isFinite(expiry) || this.closed) return
    this.#timer = setTimeout(
      () => {
        if (this.closed) return
        this.notify()
        void this.#serialize(() => this.#elect()).catch(() => {})
      },
      Math.min(2147483647, Math.max(1, expiry - now)),
    )
    this.#timer.unref()
  }
  async #elect(preferred?: Member) {
    const previous = this.primary
    if (
      previous &&
      this.quorum &&
      this.#eligible(previous) &&
      (!preferred || preferred === previous)
    ) {
      if (this.afterElection) await this.afterElection()
      this.#schedule()
      this.notify()
      return
    }
    if (previous) {
      this.#leader = undefined
      await Promise.all([this.fence?.(), previous.retire?.()])
    }
    // Recheck freshness after draining storage. A commit already past the
    // write fence can advance the applied timestamp while we wait.
    const next =
      preferred && this.quorum && this.#eligible(preferred) ? preferred : this.#candidate()
    if (next && !this.closed) {
      this.promote?.(next)
      this.#leader = this.#source = next.id
      this.term++
      const wall = new Timestamp({ t: Math.floor(Date.now() / 1000), i: 1 })
      this.electionTime =
        wall.compare(this.electionTime) > 0
          ? wall
          : new Timestamp(this.electionTime.toBigInt() + 1n)
    }
    if (this.afterElection) await this.afterElection()
    if (previous !== this.primary) for (const member of this.members) member.changed()
    this.#schedule()
    this.notify()
  }
  stop(m: Member) {
    return this.#serialize(async () => {
      if (!m.online) return
      m.online = false
      if (m !== this.latest) this.detach?.(m)
      // Fence writes before sending the last topology update. Streaming
      // monitors get the new election id before this listener disconnects.
      await this.#elect()
      await m.stopListener?.()
    })
  }
  restart(m: Member) {
    return this.#serialize(async () => {
      if (m.online) return
      await m.startListener?.()
      m.online = true
      m.processId = new ObjectId()
      m.changed()
      m.since = Date.now()
      m.frozenUntil = 0
      if (m !== this.latest && !m.paused) this.attach?.(m)
      await this.#elect()
    })
  }
  pause(m: Member) {
    check(!this.closed, 'Replica set closed', 91)
    check(m.online && m.secondary && this.primary, 'Expected an online secondary')
    if (m.paused) return
    check(
      this.members.filter((n) => n !== m && n.online && !n.paused).length >= this.majority,
      'Keep a voting majority active',
    )
    m.paused = true
    this.detach?.(m)
  }
  resume(m: Member) {
    check(!this.closed, 'Replica set closed', 91)
    check(m.online && m.secondary, 'Expected an online secondary')
    if (!m.paused) return
    m.paused = false
    this.attach?.(m)
    this.notify()
    if (!this.primary) void this.#serialize(() => this.#elect()).catch(() => {})
  }
  async command(m: Member, cmd: Doc, op: Running): Promise<Doc> {
    if (this.forward) return this.forward(cmd, op)
    const name = Object.keys(cmd)[0]
    if (name === 'replSetFreeze')
      return this.#serialize(async () => {
        check(m.secondary, 'Cannot freeze the primary', 95)
        const duration = seconds(cmd.replSetFreeze)
        m.frozenUntil = duration === 0 ? 0 : Math.max(m.frozenUntil, Date.now() + 1000 * duration)
        await this.#elect()
        return duration === 0
          ? { info: 'unfreezing' }
          : duration === 1
            ? { warning: 'you really want to freeze for only 1 second?' }
            : {}
      })
    if (name === 'replSetStepUp')
      return this.#serialize(async () => {
        check(this.quorum && this.#eligible(m), 'Election failed.', 125)
        await this.#elect(m)
        check(m === this.primary, 'Election failed.', 125)
        return {}
      })
    const duration = seconds(cmd.replSetStepDown, 60)
    const force = truth(cmd.force)
    const catchup = seconds(cmd.secondaryCatchUpPeriodSecs, force ? 0 : 10)
    check(
      duration > 0 && catchup >= 0 && duration >= catchup,
      'Invalid step-down or catch-up period',
    )
    check(this.primary === m, "not primary so can't step down", 10107)
    const term = this.term
    const deadline = Date.now() + duration * 1000
    if (catchup > 0 && !this.#candidate(m)) {
      const max = commandTimeout(cmd.maxTimeMS ?? 0)
      const wait = Math.min(catchup * 1000, max || 2147483647)
      const ready = await this.wait(() => this.primary !== m || !!this.#candidate(m), wait, op)
      check(ready || !max || max >= catchup * 1000, 'operation exceeded time limit', 50)
    }
    return this.#serialize(async () => {
      check(m === this.primary && this.term === term, "not primary so can't step down", 10107)
      const next = this.#candidate(m)
      check(force || next, 'No electable secondaries caught up', 262)
      m.frozenUntil = deadline
      await this.#elect(next)
      return {}
    })
  }
  get majority() {
    return Math.floor(this.voters.length / 2) + 1
  }
  get committed() {
    return this.dataVoters.map((m) => m.time).sort((a, b) => b.compare(a))[this.writeMajority - 1]
  }
  notify() {
    for (const wake of this.waiting) wake()
  }
  close() {
    clearTimeout(this.#timer)
    this.closed = true
    this.notify()
  }
  wait(test: () => boolean, ms: number, op: Running) {
    return new Promise<boolean>((resolve, reject) => {
      let timer: ReturnType<typeof setTimeout> | undefined
      const finish = (success: boolean, error?: MongoError) => {
        this.waiting.delete(wake)
        op.interrupt = undefined
        clearTimeout(timer)
        if (error) reject(error)
        else resolve(success)
      }
      const wake = () => {
        if (this.closed) finish(false, new MongoError(91, 'Replica set closed'))
        else if (test()) finish(true)
      }
      this.waiting.add(wake)
      op.interrupt = () => finish(false, new MongoError(11601, 'Operation was interrupted'))
      if (ms > 0) timer = setTimeout(() => finish(false), ms)
      wake()
    })
  }
}
// Each requirement counts distinct tag values. Two members in the same
// region count once for region and may still count twice for rack.
export function matchesTags(members: { tags: Tags }[], pattern: Pattern) {
  return Object.entries(pattern).every(([key, count]) => {
    const seen = new Set<string>()
    for (const member of members) {
      if (Object.hasOwn(member.tags, key)) seen.add(member.tags[key])
      if (seen.size >= count) return true
    }
    return false
  })
}
export class Member extends HelloMonitor {
  readonly id: number
  constructor(
    readonly set: Topology,
    readonly root: Pick<MongoDB, 'operationTime'>,
    public address: () => string,
    readonly arbiter = false,
  ) {
    super(31382)
    this.id = set.members.push(this) - 1
  }
  initialSync = false
  rbid = 1
  rollback?: () => Promise<void>
  votes = 1
  priority?: number
  removed = false
  hidden = false
  delay = 0
  tags: Tags = {}
  online = true
  paused = false
  frozenUntil = 0
  since = Date.now()
  stopListener?: () => Promise<void>
  startListener?: () => Promise<void>
  retire?: () => Promise<void>
  get electable() {
    if (this.arbiter) return false
    return this.priority === undefined ? this.set.elections || this.id === 0 : this.priority > 0
  }
  get secondary(): boolean {
    return this.set.primary !== this
  }
  optime(ts: Timestamp) {
    return { ts, t: Long.fromNumber(this.set.term) }
  }
  remoteTime?: Timestamp
  receivedTime?: () => Timestamp
  get time() {
    return this.remoteTime ?? this.root.operationTime
  }
  get source() {
    return {
      syncSourceHost: this.secondary && !this.arbiter ? (this.set.primary?.address() ?? '') : '',
      syncSourceId: this.secondary && !this.arbiter ? (this.set.primary?.id ?? -1) : -1,
    }
  }
  hello() {
    if (this.removed)
      return {
        topologyVersion: this.version,
        isWritablePrimary: false,
        secondary: false,
        isreplicaset: true,
        info: 'Does not have a valid replica set config',
      }
    const time = this.time,
      majority = this.delay && this.set.committed.compare(time) > 0 ? time : this.set.committed
    const optime = (ts: Timestamp) => this.optime(ts)
    const tags = Object.fromEntries(
      Object.entries(this.tags).filter(([key]) => !key.startsWith('$')),
    )
    const arbiters = this.set.active
      .filter((m) => m.arbiter && !m.hidden && !m.delay)
      .map((m) => m.address())
    const passives = this.set.dataMembers
      .filter((m) => !m.electable && !m.hidden && !m.delay)
      .map((m) => m.address())
    return {
      topologyVersion: this.version,
      hosts: this.set.active.filter((m) => m.electable).map((m) => m.address()),
      ...(passives.length && { passives }),
      ...(arbiters.length && { arbiters }),
      ...(this.arbiter && { arbiterOnly: true }),
      ...(!this.arbiter && !this.electable && !this.removed && { passive: true }),
      ...(this.hidden && { hidden: true }),
      ...(this.delay && { secondaryDelaySecs: Long.fromNumber(this.delay) }),
      ...(Object.keys(tags).length && { tags }),
      setName: this.set.name,
      setVersion: this.set.membership?.version ?? 1,
      isWritablePrimary: !this.secondary,
      secondary: this.secondary && !this.arbiter && !this.initialSync && !this.removed,
      ...(this.set.primary && { primary: this.set.primary.address() }),
      me: this.address(),
      ...(!this.secondary && { electionId: this.set.electionId }),
      lastWrite: {
        opTime: optime(time),
        lastWriteDate: date(time),
        majorityOpTime: optime(majority),
        majorityWriteDate: date(majority),
      },
    }
  }
  config(cmd: Doc) {
    const flag = cmd.commitmentStatus
    check(
      flag === undefined || typeof flag === 'boolean' || numeric(flag),
      'Expected boolean or number for commitmentStatus',
      14,
    )
    check(!this.secondary || !Number(flag), 'commitmentStatus requires the primary', 10107)
    return {
      config: {
        _id: this.set.name,
        version: this.set.membership?.version ?? 1,
        ...(this.set.membership?.term !== -1 && { term: this.set.membership?.term ?? 1 }),
        members: this.set.active.map((m) => ({
          _id: m.id,
          host: m.address(),
          arbiterOnly: m.arbiter,
          buildIndexes: true,
          hidden: m.hidden,
          priority: new Double(m.priority ?? (m.electable ? 1 : 0)),
          tags: m.tags,
          secondaryDelaySecs: Long.fromNumber(m.delay),
          votes: m.votes,
        })),
        protocolVersion: Long.ONE,
        writeConcernMajorityJournalDefault: true,
        settings: {
          chainingAllowed: true,
          heartbeatIntervalMillis: this.set.heartbeatMS,
          heartbeatTimeoutSecs: 10,
          electionTimeoutMillis: this.set.electionMS,
          catchUpTimeoutMillis: -1,
          catchUpTakeoverDelayMillis: 30000,
          getLastErrorModes: this.set.membership?.modes ?? {},
          getLastErrorDefaults: { w: 1, wtimeout: 0 },
          replicaSetId: this.set.id,
        },
      },
      ...(Number(flag) && { commitmentStatus: !this.set.membership?.previous }),
    }
  }
  status() {
    check(!this.removed, 'Our replica set config is invalid or we are not a member of it', 93)
    const { active: members, voters, majority, committed, electionTime } = this.set
    const optime = (ts: Timestamp) => this.optime(ts)
    const now = new Date(),
      own = this.time
    return {
      set: this.set.name,
      date: now,
      myState: this.arbiter ? 7 : this.initialSync ? 5 : this.secondary ? 2 : 1,
      term: Long.fromNumber(this.set.term),
      ...this.source,
      heartbeatIntervalMillis: Long.fromNumber(this.set.heartbeatMS),
      majorityVoteCount: majority,
      writeMajorityCount: this.set.writeMajority,
      votingMembersCount: voters.length,
      writableVotingMembersCount: this.set.dataVoters.length,
      optimes: {
        lastCommittedOpTime: optime(committed),
        lastCommittedWallTime: date(committed),
        readConcernMajorityOpTime: optime(
          this.delay && committed.compare(own) > 0 ? own : committed,
        ),
        appliedOpTime: optime(own),
        durableOpTime: optime(own),
        writtenOpTime: optime(own),
        lastAppliedWallTime: date(own),
        lastDurableWallTime: date(own),
        lastWrittenWallTime: date(own),
      },
      lastStableRecoveryTimestamp: committed,
      members: members.map((m) => {
        if (!m.online)
          return {
            _id: m.id,
            name: m.address(),
            health: new Double(0),
            state: 8,
            stateStr: '(not reachable/healthy)',
            uptime: 0,
            configVersion: this.set.membership?.version ?? 1,
            configTerm: this.set.membership?.term ?? 1,
            lastHeartbeatMessage: 'Connection refused',
            syncSourceHost: '',
            syncSourceId: -1,
          }
        const time = m.time,
          wall = date(time)
        return {
          _id: m.id,
          name: m.address(),
          health: new Double(1),
          state: m.arbiter ? 7 : m.initialSync ? 5 : m.secondary ? 2 : 1,
          stateStr: m.arbiter
            ? 'ARBITER'
            : m.initialSync
              ? 'STARTUP2'
              : m.secondary
                ? 'SECONDARY'
                : 'PRIMARY',
          uptime: Math.floor((+now - m.since) / 1000),
          ...(!m.arbiter && {
            optime: optime(time),
            optimeDate: wall,
            optimeWritten: optime(time),
            optimeWrittenDate: wall,
            lastAppliedWallTime: wall,
            lastDurableWallTime: wall,
            lastWrittenWallTime: wall,
          }),
          ...m.source,
          infoMessage: '',
          ...(!m.secondary && { electionTime, electionDate: date(electionTime) }),
          configVersion: this.set.membership?.version ?? 1,
          configTerm: this.set.membership?.term ?? 1,
          lastHeartbeatMessage: '',
          ...(m === this
            ? { self: true }
            : {
                ...(!m.arbiter && { optimeDurable: optime(time), optimeDurableDate: wall }),
                lastHeartbeat: now,
                lastHeartbeatRecv: now,
                pingMs: Long.ZERO,
              }),
        }
      }),
    }
  }
  async acknowledge(concern: Doc, op: Running, provenance = 'clientSupplied') {
    const { w, wtimeout = 0 } = concern
    const target = this.set.latest.time
    const error = (code: number, codeName: string, errmsg: string) => ({
      code,
      codeName,
      errmsg,
      errInfo: {
        ...(code === 64 && { wtimeout: true }),
        writeConcern: { ...concern, wtimeout, provenance },
      },
    })
    const inline = object(w)
      ? Object.fromEntries(
          Object.entries(w).map(([key, count]) => [key, Math.trunc(Number(count))]),
        )
      : undefined
    // A configuration change may satisfy, invalidate or redefine a pending concern.
    const evaluate = () => {
      if (this.secondary && this.set.membership)
        return error(
          10107,
          'NotWritablePrimary',
          'Primary stepped down while waiting for write concern',
        )
      const members = w === 'majority' ? this.set.dataVoters : this.set.dataMembers
      const applied = (m: Member) => m.time.compare(target) >= 0
      if (inline || (typeof w === 'string' && w !== 'majority')) {
        const pattern: Pattern | undefined = inline ?? own(this.set.membership?.modes, w)
        if (!pattern)
          return error(
            79,
            'UnknownReplWriteConcern',
            "No write concern mode named '" + w + "' found in replica set configuration",
          )
        for (const key of Object.keys(pattern))
          if (!members.some((m) => Object.hasOwn(m.tags, key)))
            return error(4, 'NoSuchKey', 'No replica set tag key ' + key + ' in config')
        if (!matchesTags(members, pattern)) {
          const name = inline
            ? '{' +
              Object.entries(pattern)
                .map(([k, n]) => '("' + k + '", ' + n + ')')
                .join(', ') +
              '}'
            : JSON.stringify(w)
          return error(
            100,
            'UnsatisfiableWriteConcern',
            'Not enough nodes match write concern mode "' + name + '"',
          )
        }
        return matchesTags(members.filter(applied), pattern)
      }
      const required = w === 'majority' ? this.set.writeMajority : Number(w ?? 1)
      if (required > members.length)
        return error(100, 'UnsatisfiableWriteConcern', 'Not enough data-bearing nodes')
      return required <= 1 || members.filter(applied).length >= required
    }
    let result = evaluate()
    if (
      result === false &&
      !(await this.set.wait(() => (result = evaluate()) !== false, Number(wtimeout), op))
    )
      return error(64, 'WriteConcernFailed', 'waiting for replication timed out')
    if (typeof result === 'object') return result
  }
}
