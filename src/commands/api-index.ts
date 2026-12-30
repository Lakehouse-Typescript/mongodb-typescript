import type { IndexSpec, Table } from '../indexes/indexes.js'
import type { Doc } from '../values.js'

export const strictApi = Symbol('Stable API v1')

export function unstableIndex(spec: IndexSpec) {
  return !!spec.sparse || Object.values(spec.key).includes('text')
}

// Keep the live index objects and their usage counters. Writes must continue
// maintaining every index, even those unavailable for query planning.
export function planningTable(t: Table, vars: Doc): Table {
  if (!Reflect.has(vars, strictApi)) return t
  let indexes
  for (const [name, index] of t.indexes) {
    if (!unstableIndex(index.spec)) continue
    indexes ??= new Map(t.indexes)
    indexes.delete(name)
  }
  return indexes ? { ...t, indexes } : t
}
