import { implicitMajority, validDefaults, type Defaults } from './peer-defaults.js'
import type { Topology } from './topology.js'
import { check, equal, numeric, object, type Doc } from '../values.js'

export type Tags = Record<string, string>
export type Pattern = Record<string, number>
type Modes = Record<string, Pattern>

export function validTags(value: unknown): value is Tags {
  return object(value) && Object.values(value).every((v) => typeof v === 'string')
}
export function validModes(value: unknown, members: { tags?: Tags }[]): value is Modes {
  return (
    object(value) &&
    Object.values(value).every(
      (pattern) =>
        object(pattern) &&
        Object.entries(pattern).every(
          ([key, count]) =>
            typeof count === 'number' &&
            Number.isInteger(count) &&
            count > 0 &&
            count <= 2147483647 &&
            members.some((member) => Object.hasOwn(member.tags ?? {}, key)),
        ),
    )
  )
}
function parseModes(raw: unknown, members: Seat[]): Modes {
  check(object(raw), 'Expected getLastErrorModes to be an object', 93)
  const modes = Object.fromEntries(
    Object.entries(raw).map(([name, pattern]) => {
      check(object(pattern), 'Expected a write concern pattern for ' + name, 93)
      return [
        name,
        Object.fromEntries(
          Object.entries(pattern).map(([key, minimum]) => {
            check(numeric(minimum), 'Expected a numeric tag count', 93)
            return [key, Math.trunc(Number(minimum))]
          }),
        ),
      ]
    }),
  )
  check(validModes(modes, members), 'Invalid tag count or unknown replica set tag', 93)
  return modes
}

export interface Seat {
  arbiter?: true
  delay?: number
  tags?: Tags
  id: number
  votes: number
  priority: number
  hidden: boolean
}
export interface Membership {
  version: number
  term: number
  members: Seat[]
  previous?: Seat[]
  modes?: Modes
  defaults?: Defaults
  /** Version of the last forced configuration in this history. */
  recovery?: number
}

export function bootstrap(count: number, ids?: readonly number[], arbiter = -1): Membership {
  const active = ids === undefined ? Array.from({ length: count }, (_, i) => i) : ids
  check(
    Array.isArray(active) &&
      active.length > 0 &&
      active.length <= 7 &&
      new Set(active).size === active.length &&
      active.every((id) => Number.isInteger(id) && id >= 0 && id < count),
    'Expected one to seven unique initial member IDs from the peer list',
  )
  check(
    active.some((id) => id !== arbiter),
    'Expected an electable data-bearing member',
  )
  return {
    version: 1,
    term: 1,
    members: active.map((id) => ({
      id,
      votes: 1,
      priority: id === arbiter ? 0 : 1,
      hidden: false,
      ...(id === arbiter && { arbiter: true as const }),
    })),
  }
}
function validSeats(seats: Seat[], count: number, arbiter: number) {
  return (
    Array.isArray(seats) &&
    seats.length > 0 &&
    seats.length <= count &&
    seats.every(
      (m) =>
        object(m) &&
        (m.id === arbiter
          ? m.arbiter === true && !m.priority && m.votes === 1 && !m.tags
          : m.arbiter === undefined) &&
        (m.delay === undefined ||
          (Number.isInteger(m.delay) && m.delay >= 0 && m.delay <= 31622400 && !m.priority)) &&
        (m.tags === undefined || validTags(m.tags)) &&
        Number.isInteger(m.id) &&
        m.id >= 0 &&
        m.id < count &&
        [0, 1].includes(m.votes) &&
        typeof m.hidden === 'boolean' &&
        Number.isFinite(m.priority) &&
        m.priority >= 0 &&
        m.priority <= 1000 &&
        (!m.priority || (m.votes && !m.hidden)),
    ) &&
    seats.some((m) => m.priority > 0) &&
    seats.filter((m) => m.votes).length <= 7 &&
    new Set(seats.map((m) => m.id)).size === seats.length
  )
}
export function validMembership(value: Membership, count: number, arbiter = -1) {
  return (
    object(value) &&
    Number.isSafeInteger(value.version) &&
    value.version > 0 &&
    Number.isSafeInteger(value.term) &&
    (value.term > 0 || (value.term === -1 && value.recovery === value.version)) &&
    (value.recovery === undefined ||
      (Number.isSafeInteger(value.recovery) &&
        value.recovery > 1 &&
        value.recovery <= value.version)) &&
    validSeats(value.members, count, arbiter) &&
    (value.defaults === undefined || validDefaults(value.defaults)) &&
    (value.modes === undefined || validModes(value.modes, value.members)) &&
    (value.previous === undefined || validSeats(value.previous, count, arbiter))
  )
}
export function includesMember(config: Membership, id: number) {
  return config.members.some((m) => m.id === id) || !!config.previous?.some((m) => m.id === id)
}
export function quorum(config: Membership, ids: Set<number>, requireData = false) {
  const enough = (seats: Seat[]) => {
    const votes = seats.filter((m) => m.votes)
    const majority = Math.floor(votes.length / 2) + 1
    if (votes.filter((m) => ids.has(m.id)).length < majority) return false
    if (!requireData) return true
    const data = votes.filter((m) => !m.arbiter)
    return data.filter((m) => ids.has(m.id)).length >= Math.min(majority, data.length)
  }
  return enough(config.members) && (!config.previous || enough(config.previous))
}

function recognized(doc: Doc, names: string[]) {
  for (const field of Object.keys(doc))
    check(names.includes(field), 'Unknown replica configuration field ' + field, 93)
}
export function proposal(set: Topology, cmd: Doc, current: Membership): Membership {
  const input = cmd.replSetReconfig
  const forced = !!cmd.force
  check(
    object(input) &&
      input._id === set.name &&
      Array.isArray(input.members) &&
      numeric(input.version),
    'Invalid replica set configuration',
    93,
  )
  recognized(input, [
    '_id',
    'members',
    'term',
    'version',
    'protocolVersion',
    'settings',
    'writeConcernMajorityJournalDefault',
    'configsvr',
  ])
  let version = Number(input.version)
  check(
    Number.isSafeInteger(version) && version > 0 && version <= 2147483647,
    'Invalid configuration version',
    93,
  )
  if (forced) {
    // Independent survivors can issue recovery commands without coordinating.
    version = Math.max(current.version, version) + 10000 + Math.floor(Math.random() * 100000)
    check(version <= 2147483647, 'Forced configuration version is too large', 93)
  }
  check(version > current.version, 'Configuration version must increase', 103)
  check(
    !input.configsvr &&
      input.writeConcernMajorityJournalDefault !== false &&
      Number(input.protocolVersion ?? 1) === 1,
    'Expected a journaled protocol version 1 replica set',
    103,
  )
  if (input.settings !== undefined) {
    check(object(input.settings), 'Invalid replica set settings', 93)
    const settings = set.local!.config({}).config.settings
    for (const [key, value] of Object.entries(input.settings)) {
      if (key === 'getLastErrorModes') continue
      check(Object.hasOwn(settings, key), 'Unknown replica set setting ' + key, 93)
      check(
        equal(value, settings[key as keyof typeof settings]),
        'Replica set settings differ from server settings',
        103,
      )
    }
  }
  check(
    input.members.length > 0 && input.members.length <= 50,
    'Expected one to fifty members',
    103,
  )
  const ids = new Set<number>(),
    hosts = new Set<string>()
  const members: Seat[] = input.members.map((m: Doc) => {
    check(
      object(m) && numeric(m._id) && typeof m.host === 'string',
      'Expected a member ID and host',
      93,
    )
    recognized(m, [
      '_id',
      'host',
      'votes',
      'priority',
      'hidden',
      'arbiterOnly',
      'buildIndexes',
      'tags',
      'secondaryDelaySecs',
    ])
    const id = Number(m._id)
    check(Number.isInteger(id) && id >= 0, 'Invalid member ID', 93)
    check(!ids.has(id) && !hosts.has(m.host), 'Duplicate member ID or host', 103)
    ids.add(id)
    hosts.add(m.host)
    check(
      set.members[id]?.address() === m.host,
      'Member ID and host must match a trusted peer',
      103,
    )
    const arbiter = set.members[id].arbiter
    check(
      m.arbiterOnly === undefined || typeof m.arbiterOnly === 'boolean',
      'Expected a boolean arbiterOnly',
      93,
    )
    check((m.arbiterOnly ?? false) === arbiter, 'Arbiter role must match the trusted peer', 103)
    check(m.buildIndexes !== false, 'Changing buildIndexes is unavailable', 103)
    if (arbiter) {
      check(Number(m.votes ?? 1) === 1, 'Arbiter must vote', 93)
      check([0, 1].includes(Number(m.priority ?? 1)), 'Arbiter priority must be 0', 103)
    }
    const votes = Number(m.votes ?? 1),
      priority = arbiter ? 0 : Number(m.priority ?? 1),
      hidden = m.hidden ?? false
    check(
      (m.votes === undefined || numeric(m.votes)) &&
        (m.priority === undefined || numeric(m.priority)) &&
        typeof hidden === 'boolean' &&
        [0, 1].includes(votes) &&
        Number.isFinite(priority) &&
        priority >= 0 &&
        priority <= 1000 &&
        (!priority || (votes && !hidden)),
      'Invalid member votes, priority or hidden flag',
      93,
    )
    const delayValue = m.secondaryDelaySecs ?? 0
    check(numeric(delayValue), 'Expected a numeric secondaryDelaySecs', 93)
    const delay = Math.trunc(Number(delayValue))
    check(
      Number.isInteger(delay) && delay >= 0 && delay <= 31622400 && (!delay || priority === 0),
      'Delayed members require priority zero and a delay of at most 366 days',
      93,
    )
    const tags = m.tags ?? {}
    check(validTags(tags), 'Expected a document of string-valued member tags', 93)
    check(!arbiter || !Object.keys(tags).length, 'Cannot set tags on arbiters', 93)
    return {
      id,
      ...(arbiter && { arbiter: true as const }),
      votes,
      priority,
      hidden,
      ...(delay && { delay }),
      ...(Object.keys(tags).length && { tags }),
    }
  })
  check(
    validSeats(members, set.members.length, set.arbiterId),
    'Expected one to seven voters and an electable primary',
    103,
  )
  check(
    current.defaults?.write || implicitMajority(current.members) === implicitMajority(members),
    'Use setDefaultRWConcern before changing the implicit default write concern',
    103,
  )
  const before = current.members.filter((m) => m.votes).map((m) => m.id)
  const after = members.filter((m) => m.votes).map((m) => m.id)
  check(
    forced ||
      before.filter((id) => !after.includes(id)).length +
        after.filter((id) => !before.includes(id)).length <=
        1,
    'Change at most one voting member per configuration',
    103,
  )
  check(ids.has(set.local!.id), 'The current primary must belong to the new configuration', 74)
  check(
    forced || members.some((m) => m.id === set.local!.id && m.priority > 0),
    'The current primary must remain electable',
    104,
  )
  const modes = parseModes(
    input.settings?.getLastErrorModes === undefined ? {} : input.settings.getLastErrorModes,
    members,
  )
  return {
    version,
    term: forced ? -1 : set.term,
    members,
    ...(forced
      ? { recovery: version }
      : { previous: current.members, ...(current.recovery && { recovery: current.recovery }) }),
    ...(current.defaults && { defaults: current.defaults }),
    ...(Object.keys(modes).length && { modes }),
  }
}
