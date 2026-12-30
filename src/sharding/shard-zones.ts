import { Long, MaxKey, MinKey, ObjectId } from '../bson/bson.js'
import { check, compare, equal, numeric, object, type Doc } from '../values.js'
import { bound, locate, type Chunk, type Routing } from './shard-key.js'
import type { ShardCatalog } from './shard-catalog.js'

export interface ZoneRange {
  _id: ObjectId
  ns: string
  min: Doc
  max: Doc
  tag: string
}

export function ranges(c: ShardCatalog, ns: string) {
  return (c.zones ?? []).filter((z) => z.ns === ns)
}

function normalize(value: unknown, key: Doc) {
  check(object(value), 'Expected a zone boundary document', 14)
  const prefix = Object.keys(value),
    fields = Object.keys(key)
  check(
    prefix.length && prefix.every((k, i) => k === fields[i]),
    'Zone boundary must be a prefix of the shard key',
    61,
  )
  return Object.fromEntries(
    fields.map((k) => {
      const v = Object.hasOwn(value, k) ? value[k] : new MinKey()
      check(!Array.isArray(v), 'Invalid array boundary', 61)
      if (key[k] === 'hashed')
        check(
          v instanceof Long || v instanceof MinKey || v instanceof MaxKey,
          'Expected a hashed boundary',
          72,
        )
      return [k, v]
    }),
  )
}

export function setZone(c: ShardCatalog, cmd: Doc) {
  const op = Object.keys(cmd)[0],
    member = c.shards.find((s) => s._id === cmd[op])
  check(member, 'Shard does not exist', 70)
  check(Object.hasOwn(cmd, 'zone'), 'Missing zone', 4)
  check(typeof cmd.zone === 'string', 'Expected a zone name', 14)
  const tags = (member.tags ??= [])
  if (op === 'addShardToZone') {
    if (!tags.includes(cmd.zone)) tags.push(cmd.zone)
  } else if (tags.includes(cmd.zone)) {
    check(
      !c.zones?.some((z) => z.tag === cmd.zone) ||
        c.shards.some((s) => s !== member && s.tags?.includes(cmd.zone)),
      'Zone is still in use',
      163,
    )
    tags.splice(tags.indexOf(cmd.zone), 1)
  }
}

export function setRange(c: ShardCatalog, cmd: Doc, r?: Routing) {
  const ns = cmd.updateZoneKeyRange,
    tag = cmd.zone
  for (const k of ['min', 'max', 'zone']) check(Object.hasOwn(cmd, k), 'Missing ' + k, 4)
  check(tag === null || typeof tag === 'string', 'Expected a zone name or null', 14)
  check(object(cmd.min) && object(cmd.max), 'Expected zone bounds', 14)
  const existing = ranges(c, ns)
  const key =
    r?.key ?? Object.fromEntries(Object.keys(existing[0]?.min ?? cmd.min).map((k) => [k, 1]))
  const min = normalize(cmd.min, key),
    max = normalize(cmd.max, key)
  check(compare(min, max) < 0, 'Range minimum must be smaller than maximum', 9)
  if (tag === null) {
    c.zones = c.zones?.filter((z) => z.ns !== ns || !equal(z.min, min) || !equal(z.max, max))
    return
  }
  check(
    c.shards.some((s) => s.tags?.includes(tag)),
    'Zone does not exist',
    177,
  )
  for (const z of existing) {
    if (equal(z.min, min) && equal(z.max, max) && z.tag === tag) return
    check(compare(z.max, min) <= 0 || compare(z.min, max) >= 0, 'Zone ranges overlap', 178)
  }
  const zones = (c.zones ??= [])
  zones.push({ _id: new ObjectId(), ns, min, max, tag })
  zones.sort((a, b) => compare(a.ns, b.ns) || compare(a.min, b.min))
}
export function splitAt(r: Routing, point: Doc) {
  const chunk = locate(r, point)
  if (equal(point, chunk.min) || equal(point, chunk.max)) return false
  check(
    compare(chunk.min, point) < 0 && compare(point, chunk.max) < 0,
    'Point outside shard key space',
    61,
  )
  r.chunks.splice(r.chunks.indexOf(chunk) + 1, 0, {
    _id: new ObjectId(),
    min: point,
    max: chunk.max,
    shard: chunk.shard,
  })
  chunk.changedAt = new Date()
  chunk.max = point
  return true
}
export function alignRanges(r: Routing, zones: ZoneRange[]) {
  let changed = false
  for (const z of zones) {
    if (splitAt(r, z.min)) changed = true
    if (splitAt(r, z.max)) changed = true
  }
  return changed
}
export function zoneFor(chunk: Chunk, zones: ZoneRange[]) {
  return zones.find((z) => compare(z.min, chunk.max) < 0 && compare(chunk.min, z.max) < 0)
}
export function eligible(c: ShardCatalog, zone?: ZoneRange) {
  return c.shards.filter((s) => !zone || s.tags?.includes(zone.tag)).map((s) => s._id)
}
export function initializeZones(c: ShardCatalog, r: Routing, empty: boolean) {
  const zones = ranges(c, r._id)
  if (!zones.length) return
  for (const z of zones) {
    z.min = normalize(z.min, r.key)
    z.max = normalize(z.max, r.key)
  }
  if (!empty) return
  alignRanges(r, zones)
  const counts = new Map<string, number>()
  for (const chunk of r.chunks) {
    const zone = zoneFor(chunk, zones)
    if (!zone) continue
    const placements = eligible(c, zone)
    const n = counts.get(zone.tag) ?? 0
    chunk.shard = placements[n % placements.length]
    counts.set(zone.tag, n + 1)
  }
}
export function moveRange(c: ShardCatalog, r: Routing, cmd: Doc) {
  check(cmd.min !== undefined || cmd.max !== undefined, 'Specify at least one range boundary', 72)
  check(
    c.shards.some((s) => s._id === cmd.toShard),
    'Unknown destination shard',
    70,
  )
  for (const v of [cmd.min, cmd.max])
    if (v !== undefined)
      check(
        object(v) && equal(Object.keys(v), Object.keys(r.key)),
        'Range does not match shard key',
        13388,
      )
  const lo = cmd.min === undefined ? undefined : bound(r.key, cmd.min)
  const hi = cmd.max === undefined ? undefined : bound(r.key, cmd.max)
  const chunk = lo
    ? locate(r, lo)
    : r.chunks.find((x) => compare(x.min, hi) < 0 && compare(x.max, hi) >= 0)
  check(chunk, 'Range outside a single chunk', 13388)
  const min = lo ?? chunk.min,
    max = hi ?? chunk.max
  check(compare(min, max) < 0, 'Minimum must precede maximum', 9)
  check(compare(max, chunk.max) <= 0, 'Range spans multiple chunks', 13388)
  if (chunk.shard === cmd.toShard) return
  check(r.permitMigrations !== false, 'Migrations are blocked', 117)
  splitAt(r, min)
  splitAt(r, max)
  const moving = locate(r, min)
  moving.shard = cmd.toShard
  moving.changedAt = new Date()
}
export const MiB = 1024 * 1024
export function configure(r: Routing, cmd: Doc) {
  if (Object.hasOwn(cmd, 'setAllowMigrations')) {
    check(Object.hasOwn(cmd, 'allowMigrations'), 'Expected allowMigrations', 40414)
    check(typeof cmd.allowMigrations === 'boolean', 'Expected boolean allowMigrations', 14)
    if (cmd.allowMigrations) delete r.permitMigrations
    else r.permitMigrations = false
    return
  }
  if (Object.hasOwn(cmd, 'chunkSize')) {
    check(numeric(cmd.chunkSize), 'Expected numeric chunkSize', 14)
    const size = Math.trunc(Number(cmd.chunkSize))
    check(
      size >= 0 && size <= 1024,
      'Chunk size must be between 1 and 1024 MiB or zero to reset',
      72,
    )
    if (size) r.chunkSize = size
    else delete r.chunkSize
  }
  for (const field of ['enableBalancing', 'enableAutoMerger', 'defragmentCollection'])
    if (Object.hasOwn(cmd, field))
      check(typeof cmd[field] === 'boolean', 'Expected boolean ' + field, 14)
  if (cmd.enableBalancing !== undefined) r.noBalance = !cmd.enableBalancing
  if (cmd.enableAutoMerger !== undefined) r.enableAutoMerge = cmd.enableAutoMerger
  if (cmd.defragmentCollection !== undefined) r.defragmentCollection = cmd.defragmentCollection
}
