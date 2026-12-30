import { Long } from './bson/bson.js'
import type { Table, Plan } from './indexes/indexes.js'

export const now = () => globalThis.performance?.now() ?? Date.now()
export const indexUsage = () => ({ ops: 0n, since: new Date() })

class Latency {
  ops = 0n
  elapsed = 0n
  buckets = new Map<number, bigint>()
  record(start: number) {
    const micros = Math.max(0, Math.round((now() - start) * 1000))
    this.ops++
    this.elapsed += BigInt(micros)
    const power = 2 ** Math.floor(Math.log2(micros || 1))
    // Use half intervals between one millisecond and one second.
    const bound =
      micros === 0
        ? 0
        : power >= 1024 && power < 1048576 && micros >= 1.5 * power
          ? 1.5 * power
          : power
    this.buckets.set(bound, (this.buckets.get(bound) ?? 0n) + 1n)
  }
  snapshot(histograms: boolean) {
    return {
      ...(histograms && {
        histogram: [...this.buckets]
          .sort(([a], [b]) => a - b)
          .map(([micros, count]) => ({
            micros: Long.fromNumber(micros),
            count: Long.fromBigInt(count),
          })),
      }),
      latency: Long.fromBigInt(this.elapsed),
      ops: Long.fromBigInt(this.ops),
      queryableEncryptionLatencyMicros: Long.fromNumber(0),
    }
  }
}

// A snapshot shares counters with its live collection. Reopening storage starts
// a fresh observation period, and dropping an index retires just its counters.
export class Metrics {
  scans = 0n
  tails = 0n
  joinScans = 0n
  reads = new Latency()
  writes = new Latency()
  commands = new Latency()
  latency(histograms: boolean) {
    return {
      commands: this.commands.snapshot(histograms),
      reads: this.reads.snapshot(histograms),
      writes: this.writes.snapshot(histograms),
      transactions: new Latency().snapshot(histograms),
    }
  }
}

export function recordPlan(t: Table, plan: Plan) {
  if (plan.stage === 'COLLSCAN') t.metrics.scans++
  if (plan.inputStages) {
    // Several branches of a merge can use the same physical index.
    for (const name of new Set(plan.inputStages.map((p) => p.indexName))) {
      const index = name && t.indexes.get(name)
      if (index) index.usage.ops++
    }
  } else if (plan.indexName) {
    const index = t.indexes.get(plan.indexName)
    if (index) index.usage.ops++
  }
}
export function recordRead(t: Table | undefined, start: number, plan?: Plan) {
  if (!t) return
  t.metrics.reads.record(start)
  if (plan) recordPlan(t, plan)
}

const lifespans = [
  [1000, 'lessThan1Second'],
  [5000, 'lessThan5Seconds'],
  [15000, 'lessThan15Seconds'],
  [30000, 'lessThan30Seconds'],
  [60000, 'lessThan1Minute'],
  [600000, 'lessThan10Minutes'],
  [Infinity, 'greaterThanOrEqual10Minutes'],
] as const

// The server accounts for multi-batch cursors when their last owner releases
// them, including cursors exhausted by an empty final batch.
export class CursorMetrics {
  #buckets = lifespans.map(() => 0n)
  #opened = 0n
  #multi = 0n
  #timeouts = 0n
  #noTimeout = 0
  open(noTimeout: boolean) {
    this.#opened++
    if (noTimeout) this.#noTimeout++
  }
  close(info: import('./operations.js').CursorInfo, reason: 'final' | 'timeout' | 'closed') {
    if (info.noCursorTimeout) this.#noTimeout--
    const elapsed = Date.now() - info.createdDate.getTime()
    this.#buckets[lifespans.findIndex(([limit]) => elapsed < limit)]++
    if (reason === 'timeout') this.#timeouts++
    if (reason === 'final' || info.nBatchesReturned.toBigInt() > 1n) this.#multi++
  }
  snapshot(total: number, pinned: number) {
    return {
      moreThanOneBatch: Long.fromBigInt(this.#multi),
      timedOut: Long.fromBigInt(this.#timeouts),
      totalOpened: Long.fromBigInt(this.#opened),
      lifespan: Object.fromEntries(
        lifespans.map(([, key], i) => [key, Long.fromBigInt(this.#buckets[i])]),
      ),
      open: {
        multiTarget: Long.ZERO,
        noTimeout: Long.fromNumber(this.#noTimeout),
        pinned: Long.fromNumber(pinned),
        queuedData: Long.ZERO,
        singleTarget: Long.ZERO,
        total: Long.fromNumber(total),
      },
    }
  }
}
