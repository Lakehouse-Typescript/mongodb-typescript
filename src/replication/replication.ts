import type { History } from '../change-streams/changes.js'
import { copyTable, type State, type Table } from '../indexes/indexes.js'
import { indexUsage, Metrics } from '../metrics.js'

export type ApplyReplica = (states: Map<string, State>, history: History, initial: boolean) => void

// Fork persistent trees at publication. Immutable nodes can be shared while each
// member keeps its own live roots, bucket catalog, access counters and snapshots.
export function replicaCatalog() {
  const tables = new WeakMap<Table, Table>()
  const metrics = new WeakMap<Metrics, Metrics>()
  const usage = new WeakMap<ReturnType<typeof indexUsage>, ReturnType<typeof indexUsage>>()
  function copy(source: Table) {
    const prior = tables.get(source)
    if (prior) return prior
    const target = copyTable(source)
    target.metrics = metrics.get(source.metrics) ?? new Metrics()
    metrics.set(source.metrics, target.metrics)
    for (const index of target.indexes.values()) {
      const counter = usage.get(index.usage) ?? indexUsage()
      usage.set(index.usage, counter)
      index.usage = counter
    }
    tables.set(source, target)
    return target
  }
  return (state: State): State => new Map(Array.from(state, ([name, t]) => [name, copy(t)]))
}
