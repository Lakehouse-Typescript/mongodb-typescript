import { position, type Bounds } from '../indexes/bounds.js'
import { primaryName } from './clustered.js'
import type { FindOptions } from '../query/cursor.js'
import type { FindMetadata } from '../query/find-options.js'
import type { FindStream } from '../query/find-scan.js'
import type { Table, Plan, Index } from '../indexes/indexes.js'
import { own, type Doc } from '../values.js'

// A clustered scan seeks to the first eligible record and reads through the
// last bound. Non-contiguous bounds are checked by the original predicate.
function interval(
  index: Index,
  bounds: Bounds | undefined,
  find: FindOptions | undefined,
  plan: Plan,
  manual?: Bounds['manual'],
) {
  const { prefixes, range, intervals } = bounds ?? { prefixes: [[]] }
  const cmp = index.pattern.compareValues
  let locate: ((tuple: any[]) => number) | undefined
  let low: any, high: any
  if (!prefixes.length) {
    plan.stage = 'EOF'
    return
  } else if (prefixes[0].length) {
    low = prefixes[0][0]
    high = prefixes.at(-1)![0]
    const first = low,
      last = high
    locate = ([key]) => (cmp(key, first) < 0 ? -1 : cmp(key, last) > 0 ? 1 : 0)
  } else if (range && !intervals) {
    low = range.lower?.value
    high = range.upper?.value
    locate = position(index.pattern, [], range)
  }
  if (manual) {
    const lower = find?.min?._id
    const upper = find?.max?._id
    if (lower !== undefined && (low === undefined || cmp(lower, low) > 0)) low = lower
    if (upper !== undefined && (high === undefined || cmp(upper, high) < 0)) high = upper
    const predicate = locate
    locate = predicate
      ? (key) => {
          const a = predicate(key),
            b = manual(key)
          return a < 0 || b < 0 ? -1 : a || b
        }
      : manual
  }
  if (!locate) return
  if (plan.stage !== 'EXPRESS_CLUSTERED_IXSCAN') {
    plan.stage = 'CLUSTERED_IXSCAN'
    plan.minRecord = low
    plan.maxRecord = high
  }
  return locate
}

export class ClusteredScan implements FindStream {
  readonly #locate?: (tuple: any[]) => number
  #input = new WeakMap<Table, Iterator<[number, Doc]>>()
  #last?: any[]
  #done = false
  constructor(
    private table: Table | undefined,
    private readonly plan: Plan,
    private readonly match: (row: Doc) => boolean,
    private readonly metadata: FindMetadata | undefined,
    index: Index,
    bounds: Bounds | undefined,
    find: FindOptions | undefined,
    private readonly point?: Doc,
    manual?: Bounds['manual'],
  ) {
    if (point) {
      plan.stage = 'EXPRESS_CLUSTERED_IXSCAN'
      delete plan.direction
    }
    this.#locate = interval(index, bounds, find, plan, manual)
  }
  suspend() {
    this.table = undefined
  }
  refresh(table: Table) {
    this.table = table
  }
  *#entries(t: Table): Generator<[number, Doc]> {
    const index = t.indexes.get(primaryName(t))!
    const { buckets, pattern } = index
    if (this.point) {
      const ids = buckets.get([own(this.point, '_id')])
      if (ids) for (const [id] of ids) yield [id, t.docs.get(id)!]
      return
    }
    const reverse = this.plan.direction === 'backward'
    const sign = reverse ? -1 : 1
    const last = this.#last
    const locate = this.#locate
    // Returning zero beyond the far bound admits one final record, just
    // like the record-store cursor used for execution statistics.
    for (const [key, ids] of buckets.range((tuple) => {
      if (last && pattern.compareValues(tuple[0], last[0]) * sign <= 0) return -sign
      return locate && locate(tuple) * sign < 0 ? -sign : 0
    }, reverse)) {
      if (locate && locate(key) * sign > 0) {
        this.plan.totalDocsExamined++
        return
      }
      for (const [id] of ids) yield [id, t.docs.get(id)!]
    }
  }
  next(): Doc | undefined {
    if (this.#done || this.plan.stage === 'EOF') return
    const table = this.table!
    let it = this.#input.get(table)
    if (!it) {
      it = this.#entries(table)
      this.#input.set(table, it)
    }
    for (;;) {
      const entry = it.next()
      if (entry.done) {
        this.#done = true
        return
      }
      const [id, row] = entry.value
      this.#last = [row._id]
      this.plan.totalDocsExamined++
      if (!this.match(row)) continue
      this.metadata?.remember(row, id)
      return row
    }
  }
}
