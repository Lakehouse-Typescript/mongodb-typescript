import { MongoError } from '../../values.js'
import { SortRuns } from './sort-runs.js'
import { sortMessage, type SortBudget } from './sort-budget.js'

type Compare<T> = (a: T, b: T) => number

// MongoDB 8.0 on Linux builds a max heap as soon as the top-k page fills.
// Sifting the hole down first, including right-child ties, determines which
// equivalent entry survives the next replacement.
function heap<T>(a: T[], compare: Compare<T>, prepared = false) {
  function push(start: number, i: number, value: T) {
    while (i > start) {
      const parent = Math.floor((i - 1) / 2)
      if (compare(a[parent], value) >= 0) break
      a[i] = a[parent]
      i = parent
    }
    a[i] = value
  }
  function adjust(start: number, end: number, value: T) {
    let i = start
    while (2 * i + 1 < end) {
      let child = 2 * i + 1
      if (child + 1 < end && compare(a[child], a[child + 1]) <= 0) child++
      a[i] = a[child]
      i = child
    }
    push(start, i, value)
  }
  function pop(last: number) {
    const first = a[0]
    adjust(0, last, a[last])
    a[last] = first
  }
  if (!prepared) for (let i = Math.floor(a.length / 2) - 1; i >= 0; i--) adjust(i, a.length, a[i])
  return {
    offer(value: T) {
      if (compare(value, a[0]) >= 0) return false
      const last = a.length - 1
      if (last) pop(last)
      push(0, last, value)
      return true
    },
    finish() {
      for (let i = a.length - 1; i > 0; i--) pop(i)
      return a
    },
  }
}

// Full sorts and pages larger than the input use median-of-three partitioning
// and insertion sort for short ranges. A depth limit bounds worst-case work.
export function sortValues<T>(a: T[], compare: Compare<T>) {
  const less = (i: number, j: number) => compare(a[i], a[j]) < 0
  function swap(i: number, j: number) {
    const tmp = a[i]
    a[i] = a[j]
    a[j] = tmp
  }
  function median(i: number, j: number, k: number) {
    if (less(i, j)) return less(j, k) ? j : less(i, k) ? k : i
    return less(i, k) ? i : less(j, k) ? k : j
  }
  function sort(lo: number, hi: number, depth: number) {
    if (hi - lo <= 16) {
      for (let i = lo + 1; i < hi; i++)
        for (let j = i; j > lo && less(j, j - 1); j--) swap(j, j - 1)
      return
    }
    if (!depth) {
      const tail = heap(a.slice(lo, hi), compare).finish()
      for (let i = 0; i < tail.length; i++) a[lo + i] = tail[i]
      return
    }
    swap(lo, median(lo + 1, Math.floor((lo + hi) / 2), hi - 1))
    let left = lo + 1,
      right = hi - 1
    for (;;) {
      while (left < hi && less(left, lo)) left++
      while (right > lo && less(lo, right)) right--
      if (left >= right) break
      swap(left++, right--)
    }
    sort(lo, left, depth - 1)
    sort(left, hi, depth - 1)
  }
  sort(0, a.length, 2 * Math.floor(Math.log2(a.length || 1)))
  return a
}

// Reserve room for merge iterators before filling a run, including the
// first iterator when the configured budget is smaller than one entry.
function runLimit(bytes: number) {
  const reserved = Math.min(1024 * 1024, bytes / 10)
  return Math.max(0, bytes - Math.max(1, Math.floor(reserved / 136)) * 136)
}
export function* sortedEntries<T>(
  inputs: Iterable<T>[],
  compare: Compare<T>,
  count: number,
  budget?: SortBudget<T>,
): Generator<T> {
  if (budget?.plannerOnly) return
  let rows: T[] = []
  let top: ReturnType<typeof heap<T>> | undefined
  let runs: SortRuns<T> | undefined
  let used = 0
  const limit = budget ? runLimit(budget.stats.memLimit) : Infinity
  function spill() {
    runs ??= new SortRuns(compare, budget!.codec)
    // The permutation starts in the same order as the live page. In
    // particular, a full top-k page has already been heapified.
    runs.save(rows, count, (indices, order) =>
      top ? heap(indices, order, true).finish() : sortValues(indices, order),
    )
    budget!.stats.totalDataSizeSorted += used
    rows = []
    top = undefined
    used = 0
  }
  try {
    for (const input of inputs)
      for (const value of input) {
        if (top) {
          const prior = rows[0]
          if (!top.offer(value)) continue
          if (budget && count !== 1) used -= budget.measure(prior)
        } else {
          rows.push(value)
          if (rows.length === count) top = heap(rows, compare)
        }
        // A one-row page keeps just the best candidate in a dedicated slot.
        if (!budget || count === 1) continue
        used += budget.measure(value)
        if (used <= limit) continue
        if (!budget.allowDiskUse) {
          if (budget.captureFailure) {
            budget.stats.failed = true
            return
          }
          throw new MongoError(292, sortMessage(budget.stats.memLimit))
        }
        spill()
      }
    if (runs) {
      if (rows.length) spill()
      yield* runs.finish(count)
    } else {
      if (budget) budget.stats.totalDataSizeSorted += used
      yield* top ? top.finish() : sortValues(rows, compare)
    }
  } finally {
    if (runs) {
      const stats = budget!.stats
      stats.usedDisk = true
      stats.spills = runs.spills
      stats.spilledDataStorageSize = runs.bytes
      runs.close()
    }
  }
}

export function sortPage<T>(
  inputs: Iterable<T>[],
  compare: Compare<T>,
  count: number,
  budget?: SortBudget<T>,
): T[] {
  return Array.from(sortedEntries(inputs, compare, count, budget))
}
