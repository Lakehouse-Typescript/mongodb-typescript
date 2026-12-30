import type { CreateOptions, Table } from '../indexes/indexes.js'
import { check, numeric, object, type Doc } from '../values.js'
import { TreeMap } from '../storage/tree.js'

export interface ClusteredIndex {
  key: { _id: 1 }
  unique: true
  name?: string
  v?: 2
}

export function clusteredOptions(options: CreateOptions, creating: boolean) {
  const spec: any = options.clusteredIndex
  if (spec === undefined || spec === false || (numeric(spec) && Number(spec) === 0)) return
  check(
    typeof spec !== 'boolean' && !numeric(spec),
    'Boolean clustered indexes are internal',
    5979703,
  )
  check(object(spec), 'Expected a clustered index document', 14)
  for (const field of Object.keys(spec))
    check(
      ['v', 'key', 'unique', 'name'].includes(field),
      'Unknown clustered index option ' + field,
      40415,
    )
  check(spec.key != null && spec.unique != null, 'A clustered index requires key and unique', 40414)
  check(
    object(spec.key) &&
      (spec.name == null || typeof spec.name === 'string') &&
      (spec.v == null || numeric(spec.v)) &&
      (typeof spec.unique === 'boolean' || numeric(spec.unique)),
    'Invalid clustered index option type',
    14,
  )
  check(Number(spec.unique) !== 0, 'A clustered index must be unique', 5979700)
  check(
    Object.keys(spec.key).length === 1 && numeric(spec.key._id) && Number(spec.key._id) === 1,
    'A clustered index must use {_id: 1}',
    197,
  )
  check(Math.trunc(Number(spec.v ?? 2)) === 2, 'A clustered index requires v: 2', 5979704)
  check((options as Doc).idIndex == null, 'Cannot specify both idIndex and clusteredIndex', 72)
  check(
    (options as Doc).autoIndexId !== false,
    'A clustered index requires automatic _id indexing',
    6026501,
  )
  check(options.viewOn == null, 'A view cannot have a clustered index', 6026500)
  if (creating) {
    check(options.size == null, 'Clustered collections use expiration instead of size', 6049200)
    check(options.max == null, 'Clustered collections use expiration instead of max', 6049204)
    check(!options.capped, 'Capped clustered creation requires test commands', 6127800)
  }
  return {
    v: 2,
    key: { _id: 1 },
    name: spec.name ?? '_id_',
    unique: true,
  } as const satisfies ClusteredIndex
}

export function primaryName(t: Table) {
  return t.options.clusteredIndex?.name ?? '_id_'
}

export function secondaryCount(t: Table) {
  return t.indexes.size - Number(!!t.options.clusteredIndex)
}

// Internal numeric handles stay stable for incremental history and replication.
// The unique primary tree supplies physical record order for clustered tables.
export function* records(t: Table, reverse = false): Generator<[number, Doc]> {
  if (!t.options.clusteredIndex) {
    yield* t.docs.range(() => 0, reverse)
    return
  }
  const index = t.indexes.get(primaryName(t))!
  for (const [, ids] of index.buckets.range(() => 0, reverse)) {
    for (const [id] of ids) yield [id, t.docs.get(id)!]
  }
}
export function* naturalRows(t: Table) {
  if (!t.options.clusteredIndex) {
    yield* t.docs.values()
    return
  }
  for (const [, row] of records(t)) yield row
}

// A secondary key shared by several rows is ordered by the clustered key.
// Retain the numeric lookup used by write validation and snapshot diffs.
export class ClusteredPostings extends TreeMap<number, any[]> {
  constructor(
    private readonly compareKeys: (a: any, b: any) => number,
    private readonly order = new TreeMap<any, number>(compareKeys),
  ) {
    super((a, b) => a - b)
  }
  override fork(): ClusteredPostings {
    const copy = new ClusteredPostings(this.compareKeys, this.order.fork())
    copy.root = this.root
    return copy
  }
  override verify() {
    return this.order.size === super.size && this.order.verify() && super.verify()
  }
  write(id: number, key: any, tuple: any[], remove: boolean) {
    if (remove) {
      this.order.delete(key)
      super.delete(id)
    } else {
      this.order.set(key, id)
      super.set(id, tuple)
    }
  }
  after(last: any, reverse: boolean) {
    const sign = reverse ? -1 : 1
    return this.seekAfter((k) => (this.compareKeys(k, last) * sign <= 0 ? -sign : 0), reverse)
  }
  *seekAfter(position: (key: any) => number, reverse: boolean): Generator<[number, any[]]> {
    for (const [, id] of this.order.range(position, reverse)) yield [id, super.get(id)!]
  }
  override *range(position: (id: number) => number, reverse = false): Generator<[number, any[]]> {
    for (const entry of this.seekAfter(() => 0, reverse)) if (position(entry[0]) === 0) yield entry
  }
}
