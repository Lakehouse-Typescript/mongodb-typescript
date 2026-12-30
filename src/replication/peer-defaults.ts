import { Timestamp } from '../bson/bson.js'
import { nextTime, parseConcern } from './read-concern.js'
import type { Membership, Seat } from './peer-membership.js'
import { check, numeric, object, own, type Doc } from '../values.js'

export interface Defaults {
  read?: string
  write?: Doc
  time: Timestamp
  wall: Date
}
export function implicitMajority(seats: Seat[]) {
  const voting = seats.filter((m) => m.votes)
  const data = voting.filter((m) => !m.arbiter)
  return voting.length === data.length || data.length > Math.floor(voting.length / 2) + 1
}
export function defaultWrite(config: Membership) {
  return (
    config.defaults?.write ??
    (implicitMajority(config.members) ? { w: 'majority', wtimeout: 0 } : undefined)
  )
}
export function describeDefaults(config: Membership, inMemory = false) {
  const defaults = config.defaults
  const write = defaultWrite(config)
  return {
    defaultReadConcern: { level: defaults?.read ?? 'local' },
    ...(write && { defaultWriteConcern: write }),
    defaultWriteConcernSource: defaults?.write ? 'global' : 'implicit',
    defaultReadConcernSource: defaults?.read ? 'global' : 'implicit',
    ...(defaults && { updateOpTime: defaults.time, updateWallClockTime: defaults.wall }),
    ...(inMemory && { inMemory: true }),
    localUpdateWallClockTime: defaults?.wall ?? new Date(),
  }
}
export function validDefaults(value: Defaults) {
  return (
    object(value) &&
    value.time instanceof Timestamp &&
    value.wall instanceof Date &&
    (value.read === undefined || ['local', 'available', 'majority'].includes(value.read)) &&
    (value.write === undefined ||
      (object(value.write) &&
        (typeof value.write.w === 'string' ||
          (Number.isInteger(value.write.w) && value.write.w > 0 && value.write.w <= 50) ||
          object(value.write.w)) &&
        Number.isInteger(value.write.wtimeout) &&
        value.write.wtimeout >= 0 &&
        value.write.wtimeout <= 2147483647))
  )
}
export function updateDefaults(config: Membership, cmd: Doc, current: Timestamp): Membership {
  const { defaultReadConcern: rc, defaultWriteConcern: wc } = cmd
  check(rc !== undefined || wc !== undefined, 'Expected a default read or write concern')
  const previous = config.defaults
  const wall = new Date()
  const defaults: Defaults = {
    ...previous,
    wall,
    time: nextTime(previous && previous.time.compare(current) > 0 ? previous.time : current, wall),
  }
  if (rc !== undefined) {
    check(object(rc), 'Expected a default read concern', 14)
    const { level } = parseConcern(rc)
    check(
      Object.keys(rc).every((k) => k === 'level') &&
        (!level || ['local', 'available', 'majority'].includes(level)),
      'Unsuitable default read concern',
    )
    if (level) defaults.read = level
    else delete defaults.read
  }
  if (wc !== undefined) {
    if (!Object.keys(wc).length)
      check(!defaults.write, 'The global default write concern cannot be unset once it is set.', 20)
    else {
      check(wc.w != null, 'Default write concern must have w field')
      const w = numeric(wc.w) ? Math.trunc(Number(wc.w)) : wc.w
      check(w !== 0, 'Unacknowledged write concern is not suitable for the default write concern')
      if (typeof w === 'string')
        check(
          w === 'majority' || own(config.modes, w),
          'Unknown replica set write concern mode',
          79,
        )
      const timeout = wc.wtimeout ?? 0
      check(
        numeric(timeout) && Number(timeout) >= 0 && Number(timeout) <= 2147483647,
        'Invalid write concern timeout',
        9,
      )
      defaults.write = { ...wc, w, wtimeout: Math.trunc(Number(timeout)) }
    }
  }
  check(validDefaults(defaults), 'Invalid cluster defaults')
  return { ...config, defaults }
}
