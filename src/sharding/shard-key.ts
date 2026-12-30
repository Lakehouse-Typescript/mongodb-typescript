import { Long, MaxKey, MinKey, ObjectId, type UUID } from '../bson/bson.js'
import { hashedIndexKey } from '../indexes/hashed-key.js'
import { isRegex } from '../query/patterns.js'
import { check, compare, equal, object, own, pathParts, type Doc } from '../values.js'

export interface Chunk {
  _id: ObjectId
  min: Doc
  max: Doc
  shard: string
  bytes?: number
  changedAt?: Date
  jumbo?: boolean
}
export interface Routing {
  _id: string
  uuid: UUID
  key: Doc
  unique: boolean
  unsplittable?: true
  emptyCopies?: { shard: string; indexes: number; unstableIndexes?: string[] }[]
  buckets?: true
  chunks: Chunk[]
  chunkSize?: number
  noBalance?: boolean
  permitMigrations?: boolean
  enableAutoMerge?: boolean
  defragmentCollection?: boolean
}
// Time-series data is stored under the logical name in a shard snapshot.
// MongoDB tracks placement on the physical bucket collection.
export function placementNamespace(r: Routing) {
  return r.buckets ? r._id.replace('.', '.system.buckets.') : r._id
}
export function validateKey(key: unknown, unique: boolean): asserts key is Doc {
  check(object(key) && Object.keys(key).length, 'Expected a nonempty shard key')
  let hashed = 0
  for (const [path, direction] of Object.entries(key)) {
    check(
      pathParts(path).every((p) => !p.startsWith('$')),
      'Invalid shard key path',
    )
    if (direction === 'hashed') hashed++
    else check(direction === 1, 'Shard key direction must be 1 or hashed')
  }
  check(hashed <= 1, 'Only one field can be hashed')
  check(!hashed || !unique, 'Hashed shard keys cannot be unique', 72)
}
function component(value: any, hashed: boolean) {
  check(!Array.isArray(value), 'Shard key cannot contain array values or array descendants', 61)
  return hashed ? hashedIndexKey(value ?? null) : (value ?? null)
}
export function fieldValue(doc: Doc, field: string) {
  let value: any = doc
  for (const part of field.split('.')) {
    check(!Array.isArray(value), 'Shard key cannot traverse an array', 61)
    value = object(value) ? own(value, part) : undefined
  }
  return value
}
export function extract(key: Doc, doc: Doc) {
  return Object.fromEntries(
    Object.entries(key).map(([field, direction]) => [
      field,
      component(fieldValue(doc, field), direction === 'hashed'),
    ]),
  )
}
export function bound(key: Doc, value: Doc, hash = false) {
  check(
    object(value) && equal(Object.keys(key), Object.keys(value)),
    'Expected the full shard key',
    61,
  )
  return Object.fromEntries(
    Object.entries(key).map(([k, v]) => [k, component(value[k], hash && v === 'hashed')]),
  )
}
export function locate(r: Routing, value: Doc) {
  let low = 0,
    high = r.chunks.length
  while (low + 1 < high) {
    const mid = (low + high) >>> 1
    if (compare(value, r.chunks[mid].min) < 0) high = mid
    else low = mid
  }
  return r.chunks[low]
}
export function initialChunks(
  key: Doc,
  primary: string,
  shards: string[],
  empty: boolean,
  numInitialChunks?: number,
) {
  const keys = Object.keys(key)
  const hashed = key[keys[0]] === 'hashed'
  const count = numInitialChunks || (empty && hashed ? shards.length : 1)
  check(
    Number.isSafeInteger(count) && count > 0 && count <= 8192 * shards.length,
    'Invalid initial chunk count',
  )
  check(
    count === 1 || (empty && hashed),
    'Initial chunks require an empty collection with a leading hashed field',
    72,
  )
  const limit = (i: number) =>
    Object.fromEntries(
      keys.map((k, j) => [
        k,
        i === count
          ? new MaxKey()
          : i === 0 || j > 0
            ? new MinKey()
            : Long.fromBigInt((BigInt(i) << 64n) / BigInt(count) - (1n << 63n)),
      ]),
    )
  return Array.from({ length: count }, (_, i) => ({
    _id: new ObjectId(),
    min: limit(i),
    max: limit(i + 1),
    shard: count === 1 ? primary : shards[i % shards.length],
  }))
}

export function intersects(r: Routing, chunk: Chunk, filter: Doc): boolean {
  if (!object(filter)) return true
  if (Array.isArray(filter.$and) && filter.$and.some((part) => !intersects(r, chunk, part)))
    return false
  if (
    Array.isArray(filter.$or) &&
    filter.$or.length &&
    !filter.$or.some((part) => intersects(r, chunk, part))
  )
    return false
  const keys = Object.keys(r.key)
  const lower: [string, unknown][] = [],
    upper: [string, unknown][] = []
  let exact = true
  for (const k of keys) {
    const condition = exact ? own(filter, k) : undefined
    const hashed = r.key[k] === 'hashed'
    const operators = object(condition) && Object.keys(condition).some((x) => x.startsWith('$'))
    const v = operators ? own(condition, '$eq') : condition
    if (v !== undefined && !isRegex(v) && !Array.isArray(v)) {
      const value = component(v, hashed)
      lower.push([k, value])
      upper.push([k, value])
      continue
    }
    if (
      operators &&
      Array.isArray(condition.$in) &&
      condition.$in.length &&
      condition.$in.length <= 128 &&
      condition.$in.every((x: any) => !isRegex(x) && !Array.isArray(x))
    ) {
      // Use an enclosing interval to bound work for compound keys.
      const values = condition.$in
        .map((x: any) => component(x, hashed))
        .sort((a: any, b: any) => compare(a, b))
      if (keys.length === 1) return values.some((x: any) => locate(r, { [k]: x }) === chunk)
      lower.push([k, values[0]])
      upper.push([k, values.at(-1)])
    } else {
      const range = operators && !hashed ? condition : {}
      lower.push([k, own(range, '$gte') ?? own(range, '$gt') ?? new MinKey()])
      upper.push([k, own(range, '$lte') ?? own(range, '$lt') ?? new MaxKey()])
    }
    exact = false
  }
  if (exact) return locate(r, Object.fromEntries(lower)) === chunk
  return (
    (chunk === r.chunks.at(-1) || compare(Object.fromEntries(lower), chunk.max) < 0) &&
    compare(Object.fromEntries(upper), chunk.min) >= 0
  )
}

// Restrict targeting to modifiers that leave every shard key path intact.
// Pipelines, replacements and upserts can select a different destination.
function stationary(r: Routing, update: unknown) {
  if (!object(update)) return false
  const fields = Object.keys(r.key)
  const unchanged = (path: string) =>
    !fields.some((k) => path === k || path.startsWith(k + '.') || k.startsWith(path + '.'))
  return Object.entries(update).every(
    ([op, body]) =>
      op.startsWith('$') &&
      object(body) &&
      Object.keys(body).every(unchanged) &&
      (op !== '$rename' ||
        Object.values(body).every((to) => typeof to === 'string' && unchanged(to))),
  )
}

export function targetShards(r: Routing, cmd: Doc) {
  if (r.unsplittable) return [r.chunks[0].shard]
  const op = Object.keys(cmd)[0]
  if (op === 'insert' && Array.isArray(cmd.documents) && cmd.documents.length) {
    if (
      Object.hasOwn(r.key, '_id') &&
      cmd.documents.some((d: Doc) => !object(d) || !Object.hasOwn(d, '_id'))
    )
      return
    return [
      ...new Set<string>(cmd.documents.map((doc: Doc) => locate(r, extract(r.key, doc)).shard)),
    ]
  }
  let filters: Doc[] = []
  if (!cmd.collation) {
    if (op === 'find') filters = [cmd.filter]
    if (op === 'distinct' || op === 'count') filters = [cmd.query]
    if (op === 'aggregate') filters = [cmd.pipeline?.[0]?.$match]
    if (op === 'update' && Array.isArray(cmd.updates))
      filters = cmd.updates.map((d: Doc) =>
        d && !d.collation && !d.upsert && stationary(r, d.u) ? d.q : {},
      )
    if (
      (op === 'findAndModify' || op === 'findandmodify') &&
      !cmd.upsert &&
      (cmd.remove || stationary(r, cmd.update))
    )
      filters = [cmd.query]
    if (op === 'delete' && Array.isArray(cmd.deletes))
      filters = cmd.deletes.map((d: Doc) => (d?.collation ? {} : d?.q))
  }
  const selected = r.chunks.filter(
    (chunk) => !filters.length || filters.some((f) => intersects(r, chunk, f)),
  )
  return [...new Set((selected.length ? selected : r.chunks).map((c) => c.shard))]
}
