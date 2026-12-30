import { Long, Timestamp } from '../bson/bson.js'
import type { State } from '../indexes/indexes.js'
import { check, object, type Doc } from '../values.js'

export interface ReadConcern {
  level?: 'local' | 'available' | 'majority' | 'linearizable' | 'snapshot'
  afterClusterTime?: Timestamp
  atClusterTime?: Timestamp
}
export interface SnapshotHistoryOptions {
  maxVersions?: number
  maxBytes?: number
}
export interface ReadPoint {
  time?: Timestamp
  missing?: boolean
}
export const readPoint = Symbol('readPoint')
export function nextTime(last: Timestamp, wallTime = new Date()) {
  const wall = new Timestamp({ t: Math.floor(wallTime.getTime() / 1000), i: 1 })
  return last.compare(wall) >= 0 ? new Timestamp(last.toBigInt() + 1n) : wall
}
const levels = ['local', 'available', 'majority', 'linearizable', 'snapshot']
const fields = ['level', 'afterClusterTime', 'atClusterTime', 'afterOpTime', 'provenance']
export function parseConcern(input: unknown): ReadConcern {
  if (input == null) return {}
  check(object(input), 'Expected a read concern document', 14)
  for (const key of Object.keys(input))
    check(fields.includes(key), 'Unknown readConcern field ' + key, 40415)
  const { level, afterClusterTime, atClusterTime, afterOpTime, provenance } = input
  if (level != null) {
    check(typeof level === 'string', 'Expected a read concern level', 14)
    check(levels.includes(level), 'Unknown read concern level')
  }
  if (provenance != null) {
    check(typeof provenance === 'string', 'Expected a read concern provenance', 14)
    check(
      [
        'clientSupplied',
        'implicitDefault',
        'customDefault',
        'internalWriteDefault',
        'getLastErrorDefaults',
      ].includes(provenance),
      'Unknown read concern provenance',
    )
  }
  for (const key of ['afterClusterTime', 'atClusterTime']) {
    if (!Object.hasOwn(input, key)) continue
    check(input[key] instanceof Timestamp, 'Expected a timestamp for ' + key, 14)
    check(
      key === 'afterClusterTime' ? !input[key].isZero() : input[key].t !== 0,
      'Read concern requires a nonzero timestamp',
      72,
    )
  }
  if (Object.hasOwn(input, 'afterOpTime')) {
    check(object(afterOpTime), 'Expected an afterOpTime document', 10065)
    check(Object.hasOwn(afterOpTime, 'ts'), 'Missing afterOpTime timestamp', 40414)
    check(afterOpTime.ts instanceof Timestamp, 'Expected afterOpTime timestamp', 14)
    check(
      afterOpTime.t == null || afterOpTime.t instanceof Long || Number.isSafeInteger(afterOpTime.t),
      'Expected a term',
      14,
    )
    check(
      Object.keys(afterOpTime).every((k) => k === 'ts' || k === 't'),
      'Unknown afterOpTime field',
      40415,
    )
    check(!afterClusterTime && level !== 'snapshot', 'Incompatible afterOpTime', 72)
  }
  check(
    !atClusterTime || (level === 'snapshot' && !afterClusterTime),
    'atClusterTime requires a snapshot without afterClusterTime',
    72,
  )
  check(
    !afterClusterTime || ['local', 'majority', 'snapshot'].includes(level ?? 'local'),
    'Incompatible afterClusterTime',
    72,
  )
  return input
}
export function checkReadCommand(cmd: Doc, replicaSet: boolean, current: Timestamp) {
  if (cmd.readConcern == null) return
  const rc = parseConcern(cmd.readConcern)
  const op = Object.keys(cmd)[0],
    level = rc.level ?? 'local'
  const tx = cmd.autocommit === false
  const snapshot = level === 'snapshot'
  const ordinary = ['find', 'aggregate', 'distinct', 'count', 'explain', 'getMore'].includes(op)
  if (tx) {
    check(
      cmd.startTransaction || Object.keys(rc).length === 0,
      'Read concern must be supplied on the first transaction command',
      72,
    )
    check(!rc.atClusterTime, 'Explicit snapshot time is unavailable in a transaction', 72)
  } else {
    check(ordinary || level === 'local', 'Command requires local read concern', 72)
    check(!snapshot || op !== 'count', 'Count requires a non-snapshot read concern', 72)
    check(op !== 'getMore' || !rc.afterClusterTime, 'getMore uses the cursor read concern', 72)
    check(
      !snapshot || !cmd.pipeline?.[0]?.$changeStream,
      'Snapshot change streams are unavailable',
      72,
    )
  }
  check(
    replicaSet || (!snapshot && level !== 'linearizable' && !cmd.readConcern.afterOpTime),
    'Read concern requires a replica set',
    123,
  )
  if (rc.afterClusterTime) {
    check(replicaSet, 'afterClusterTime requires a replica set', 20)
    check(
      !['ping', 'hello', 'isMaster', 'ismaster', 'dbHash', 'dbhash'].includes(op),
      'Command does not accept afterClusterTime',
      72,
    )
  }
  const requested = rc.atClusterTime ?? rc.afterClusterTime
  check(
    !requested || requested.compare(current) <= 0,
    'Read timestamp is newer than the current cluster time',
    72,
  )
  if (snapshot && !tx && ['find', 'aggregate', 'distinct'].includes(op)) {
    const point: ReadPoint = { time: rc.atClusterTime }
    Reflect.set(cmd, readPoint, point)
    return point
  }
}

interface Revision {
  end: Timestamp
  before: Map<string, State>
  bytes: number
}
// A revision records the roots replaced by one publication. All databases
// participating in a commit share the same boundary, including empty ones.
export class SnapshotHistory {
  #versions: Revision[] = []
  #bytes = 0
  readonly #count: number
  readonly #limit: number
  constructor(
    private oldest: Timestamp,
    options: SnapshotHistoryOptions = {},
  ) {
    check(object(options), 'Expected snapshot history options', 14)
    this.#count = options.maxVersions ?? 256
    this.#limit = options.maxBytes ?? 64 * 1024 * 1024
    for (const value of [this.#count, this.#limit])
      check(
        Number.isSafeInteger(value) && value >= 0,
        'Expected nonnegative snapshot history limits',
      )
  }
  reset(time: Timestamp) {
    this.oldest = time
    this.#versions = []
    this.#bytes = 0
  }
  record(time: Timestamp, before: Map<string, State>, bytes: number) {
    if (!this.#count || !this.#limit) {
      this.reset(time)
      return
    }
    this.#versions.push({ end: time, before, bytes })
    this.#bytes += bytes
    while (this.#versions.length > this.#count || this.#bytes > this.#limit) {
      const expired = this.#versions.shift()!
      this.oldest = expired.end
      this.#bytes -= expired.bytes
    }
  }
  select(name: string, state: State, current: Timestamp, at: Timestamp) {
    check(at.compare(current) <= 0, 'Read timestamp is newer than the current cluster time', 72)
    check(at.compare(this.oldest) >= 0, 'Requested snapshot has expired', 239)
    for (let i = this.#versions.length - 1; i >= 0; i--) {
      const revision = this.#versions[i]
      if (revision.end.compare(at) <= 0) break
      state = revision.before.get(name) ?? state
    }
    return state
  }
}
