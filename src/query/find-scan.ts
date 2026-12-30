import { ClusteredPostings } from '../catalog/clustered.js'
import type { Scan, Table, Plan, Index } from '../indexes/indexes.js'
import type { TreeMap } from '../storage/tree.js'
import type { FindMetadata } from './find-options.js'
import type { Doc } from '../values.js'
import { compoundRanges, position } from '../indexes/bounds.js'
import { tupleOrder } from '../indexes/keys.js'

type KeyScan = Pick<Scan, 'bounds' | 'direction' | 'exceeded' | 'cover' | 'accepts'> & {
  index: Pick<Index, 'pattern' | 'buckets'>
}

export function* scanKeys(
  { index, bounds, direction, exceeded, cover, accepts }: KeyScan,
  plan: Plan,
  seekPoints = false,
  after?: [number, any[]],
  visited?: Set<number>,
  previousKey?: any[],
) {
  const reverse = (exceeded ?? direction) === -1
  const prefixes = reverse ? bounds.prefixes.slice().reverse() : bounds.prefixes
  const seen = visited ?? (plan.isMultiKey || index.pattern.wide ? new Set<number>() : undefined)
  const sign = reverse ? -1 : 1
  const order = after && tupleOrder(index.pattern)
  const lastBucket = after && index.buckets.get(after[1])
  // Resume within the original bounds. Equal keys use record id as the
  // tiebreaker, even when a write replaced the bucket or removed the old id.
  function range(locate: (key: any[]) => number, backwards: boolean) {
    return index.buckets.range(
      after ? (key) => (order!(key, after[1]) * sign < 0 ? -sign : locate(key)) : locate,
      backwards,
    )
  }
  function* read(bucket: TreeMap<number, any[]>) {
    const resumes = after && bucket === lastBucket
    const items =
      resumes && previousKey && bucket instanceof ClusteredPostings
        ? bucket.after(previousKey[0], reverse)
        : bucket.range(
            resumes ? (id) => ((id - after[0]) * sign <= 0 ? -sign : 0) : () => 0,
            reverse,
          )
    for (const entry of items) {
      const [id, tuple] = entry
      plan.totalKeysExamined!++
      if (seen) {
        plan.dupsTested = (plan.dupsTested ?? 0) + 1
        if (seen.has(id)) {
          plan.dupsDropped = (plan.dupsDropped ?? 0) + 1
          continue
        }
      }
      if ((cover && !cover.matches(tuple)) || (accepts && !accepts(tuple))) continue
      seen?.add(id)
      plan.keysReturned!++
      yield entry
    }
  }
  if (!prefixes.length) return
  if (bounds.manual) {
    for (const [, bucket] of range(bounds.manual, reverse)) yield* read(bucket)
    return
  }
  if (bounds.suffix) {
    for (const prefix of prefixes) {
      const buckets = compoundRanges(index.pattern, bounds, prefix, reverse, range, () => {
        plan.totalKeysExamined!++
      })
      for (const bucket of buckets) yield* read(bucket)
    }
    return
  }
  if ((prefixes.length === 1 || seekPoints) && !bounds.intervals && !bounds.residual) {
    for (const prefix of prefixes) {
      if (prefix.length === index.pattern.paths.length) {
        if (after && order!(prefix, after[1]) * sign < 0) continue
        const bucket = index.buckets.get(prefix)
        if (bucket) yield* read(bucket)
      } else {
        for (const [, bucket] of range(position(index.pattern, prefix, bounds.range), reverse))
          yield* read(bucket)
      }
    }
    return
  }
  // Advance through adjacent intervals without a new seek. On a gap, the
  // first key past the interval tells us which lower bound to seek next.
  const intervals = bounds.intervals ?? [bounds.range]
  const ranges = prefixes.flatMap((prefix) =>
    (reverse ? intervals.slice().reverse() : intervals).map((range) =>
      position(index.pattern, prefix, range),
    ),
  )
  let at = 0
  let exhausted: ((key: any[]) => number) | undefined
  while (at < ranges.length) {
    const start = ranges[at]
    const past = exhausted
    exhausted = undefined
    const from = (key: any[]) =>
      (past ? past(key) * sign <= 0 : start(key) * sign < 0) ? -sign : 0
    let seek = false
    for (const [key, bucket] of range(from, reverse)) {
      const previous = at
      while (at < ranges.length && ranges[at](key) * sign > 0) at++
      if (at === ranges.length || ranges[at](key) * sign < 0) {
        plan.totalKeysExamined!++
        // Once a trailing interval is exhausted, seek just past its parent
        // prefix. The first key in the next group may require another seek.
        if (previous !== at && at < ranges.length && prefixes.length > 1) {
          const last = prefixes[Math.floor((at - 1) / intervals.length)]
          const next = prefixes[Math.floor(at / intervals.length)]
          for (let i = 0; i < last.length; i++) {
            if (index.pattern.compareValues(key[i], last[i])) break
            if (index.pattern.compareValues(last[i], next[i])) {
              exhausted = position(index.pattern, last.slice(0, i + 1))
              break
            }
          }
        }
        seek = true
        break
      }
      yield* read(bucket)
    }
    if (!seek) break
  }
}

// Embedded cursors keep the original immutable trees. Driver cursors can
// rebind a scan to a new version after checking collection and index identity.
export interface FindStream {
  suspend(): void
  refresh(table: Table): void
  next(): Doc | undefined
}

export function* scanRows(scan: FindStream) {
  for (let row; (row = scan.next()) !== undefined;) yield row
}

// Each branch owns its bookmark, including any key already admitted to the
// merge queue. A weak cache reuses the iterator while its table is current.
export class IndexCursor {
  readonly name: string
  readonly pattern: Index['pattern']
  readonly cover?: Scan['cover']
  readonly branchFilter?: Scan['branchFilter']
  #range: Omit<KeyScan, 'index'>
  #entries = new WeakMap<Table, Iterator<[number, any[]]>>()
  #after?: [number, any[]]
  #previousKey?: any[]
  #seen?: Set<number>
  constructor(
    scan: Scan,
    readonly plan: Plan,
  ) {
    const { index, bounds, direction, exceeded, cover, accepts, branchFilter } = scan
    this.name = index.spec.name
    this.pattern = index.pattern
    this.cover = cover
    this.branchFilter = branchFilter
    this.#range = { bounds, direction, exceeded, cover, accepts }
    if (plan.isMultiKey || index.pattern.wide) this.#seen = new Set()
  }
  next(table: Table) {
    let entries = this.#entries.get(table)
    if (!entries) {
      const index = { pattern: this.pattern, buckets: table.indexes.get(this.name)!.buckets }
      entries = scanKeys(
        { ...this.#range, index },
        this.plan,
        false,
        this.#after,
        this.#seen,
        this.#previousKey,
      )
      this.#entries.set(table, entries)
    }
    const entry = entries.next()
    if (!entry.done) {
      if (table.options.clusteredIndex) this.#previousKey = [table.docs.get(entry.value[0])!._id]
      return (this.#after = entry.value)
    }
  }
}
export class FindScan implements FindStream {
  #record?: number
  #keys?: IndexCursor
  #records = new WeakMap<Table, Iterator<[number, Doc]>>()
  constructor(
    private table: Table | undefined,
    private readonly plan: Plan,
    private readonly match: (row: Doc) => boolean,
    private readonly metadata?: FindMetadata,
    scan?: Scan,
    private skip = 0,
  ) {
    if (scan) this.#keys = new IndexCursor(scan, plan)
  }
  suspend() {
    this.table = undefined
  }
  refresh(table: Table) {
    this.table = table
  }
  next(): Doc | undefined {
    const table = this.table!
    const { plan, metadata } = this
    const scan = this.#keys
    if (scan) {
      for (;;) {
        const entry = scan.next(table)
        if (!entry) return
        if (this.skip > 0) {
          this.skip--
          continue
        }
        const [id, tuple] = entry
        const row = scan.cover ? scan.cover.materialize(tuple) : table.docs.get(id)!
        if (!scan.cover) {
          plan.totalDocsExamined++
          if (!this.match(row)) continue
        }
        metadata?.remember(row, id, scan.pattern, tuple, table)
        return row
      }
    }
    let records = this.#records.get(table)
    if (!records) {
      const reverse = plan.direction === 'backward'
      const after = this.#record
      records = table.docs.range(
        (id) => (after === undefined ? 0 : reverse ? (id >= after ? 1 : 0) : id <= after ? -1 : 0),
        reverse,
      )
      this.#records.set(table, records)
    }
    for (;;) {
      const entry = records.next()
      if (entry.done) return
      const [id, row] = entry.value
      plan.totalDocsExamined++
      if (!this.match(row)) continue
      metadata?.remember(row, id)
      this.#record = id
      return row
    }
  }
}
