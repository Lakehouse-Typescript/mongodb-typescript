import { classicPoints } from './equality-join.js'
import { collationKey } from '../query/options.js'
import { isRegex } from '../query/patterns.js'
import { select, type Plan, type State, type Table } from '../indexes/indexes.js'
import { now, recordRead } from '../metrics.js'
import { sortLimit } from './pipeline.js'
import { object, type Doc } from '../values.js'
import { geoFilter } from '../indexes/geo-query.js'

export interface LookupStats {
  unwound?: number
  totalDocsExamined: number
  totalKeysExamined: number
  collectionScans: number
  indexesUsed: string[]
  nReturned: number
  executionTimeMillisEstimate: number
}

export interface GraphStats extends LookupStats {
  searches: number
  cacheHits: number
}

export function indexedField(state: State, name: string, field: string) {
  const table = state.get(name)
  return (
    table && [...table.indexes.values()].some((i) => i.pattern.paths[0] === field && !i.spec.hidden)
  )
}

// Prefer an exact restriction on _id or an equality prefix covering the
// connection field. Keep the same access path across successive depths.
function graphIndex(table: Table, spec: Doc, scope: Doc) {
  const filter = spec.restrictSearchWithMatch
  if (!filter) return
  const point = (field: string) => {
    if (!Object.hasOwn(filter, field)) return false
    const v = filter[field]
    if (object(v) && Object.keys(v).some((k) => k.startsWith('$')))
      return v.$exists === false || (Object.hasOwn(v, '$eq') && !Array.isArray(v.$eq))
    return !Array.isArray(v) && !isRegex(v)
  }
  const signature = collationKey(scope)
  let best: string | undefined,
    width = 1
  for (const index of table.indexes.values()) {
    const { spec: options, pattern } = index
    if (
      options.hidden ||
      options.partialFilterExpression ||
      options.sparse ||
      index.text ||
      index.geo ||
      index.wildcard ||
      index.collation !== signature
    )
      continue
    if (options.name === '_id_' && point('_id')) return options.name
    let n = 0
    for (const path of pattern.paths) {
      if (path !== spec.connectToField && !point(path)) break
      n++
    }
    if (n > width && pattern.paths.slice(0, n).includes(spec.connectToField)) {
      best = options.name
      width = n
    }
  }
  return best
}

// Resolve the foreign collection once per stage. Every correlated row has
// its own constants, so its bounds and winning index can be different.
export function joinReader(state: State, name: string, steps: Doc[], graph?: Doc) {
  const table = state.get(name)
  if (
    !table ||
    table.options.viewOn ||
    table.series ||
    !object(steps[0]?.$match) ||
    geoFilter(steps[0].$match)
  )
    return
  const order = steps[1]?.$sort
  const sort =
    object(order) &&
    Object.keys(order).length &&
    !Object.hasOwn(order, '$natural') &&
    Object.values(order).every((v) => v === 1 || v === -1)
      ? order
      : undefined
  const count = sortLimit(steps, sort ? 1 : 0)
  const limit = Number.isSafeInteger(count) ? count : 0
  const remaining = steps.slice(1)
  const presorted = sort ? steps.slice(2) : remaining
  let preferred: string | null | undefined
  return (
    filter: Doc,
    scope: Doc,
    stats?: LookupStats,
    points?: { field: string; keys: any[] },
  ) => {
    const start = now()
    if (graph && preferred === undefined) preferred = graphIndex(table, graph, scope) ?? null
    const { rows, plan, ordered } =
      (points && !sort
        ? classicPoints(table, points.field, points.keys, scope, limit)
        : undefined) ??
      select(table, filter, { hint: preferred ?? undefined }, scope, { sort, limit })
    recordForeign(table, start, plan, stats)
    return { rows, remaining: ordered ? presorted : remaining }
  }
}

export function recordForeign(
  table: Table | undefined,
  start: number,
  plan: Plan,
  stats?: LookupStats,
) {
  recordRead(table, start, plan)
  if (stats) {
    stats.totalDocsExamined += plan.totalDocsExamined
    stats.totalKeysExamined += plan.totalKeysExamined ?? 0
    if (plan.stage === 'COLLSCAN') stats.collectionScans++
    for (const scan of plan.inputStages ?? [plan])
      if (scan.indexName && !stats.indexesUsed.includes(scan.indexName))
        stats.indexesUsed.push(scan.indexName)
  }
}
