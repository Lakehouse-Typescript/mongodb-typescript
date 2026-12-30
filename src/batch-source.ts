import type { FindReader } from './query/cursor.js'
import type { MongoDB } from './database.js'
import type { Plan, State, Table } from './indexes/indexes.js'
import { MongoError, type Doc } from './values.js'

export const batchSource = Symbol('batchSource')
export const checkBatch = Symbol('checkBatch')
export const continueBatch = Symbol('continueBatch')

// These stages can keep reading directly from the query executor. Other
// pipelines can already have buffered their input when returning a batch.
const scanStages = new Set(['$match', '$sort', '$project', '$unset', '$skip', '$limit'])
function usesScan(stage: Doc) {
  const op = Object.keys(stage)[0]
  if (op === '$lookup') return !!stage.$lookup.localField && !stage.$lookup.pipeline
  return scanStages.has(op)
}

// Capture identities in the same snapshot that opened the scan.
export class BatchSource {
  reader?: FindReader
  live = false
  noCursorTimeout = false
  name?: string
  uuid?: Table['uuid']
  indexes = new Map<string, symbol>()
  buffered = false
  pending: ((state: State) => Doc[])[] = []
  pinned?: State
  constructor(
    readonly db: MongoDB,
    readonly router = false,
  ) {}
  validate(state: State) {
    if (!this.name) return
    const table = state.get(this.name)
    if (!table || table.uuid !== this.uuid)
      throw new MongoError(175, 'Collection dropped or renamed during scan', {
        codeName: 'QueryPlanKilled',
      })
    for (const [name, identity] of this.indexes)
      if (table.indexes.get(name)?.identity !== identity)
        throw new MongoError(175, "query plan killed :: index '" + name + "' dropped", {
          codeName: 'QueryPlanKilled',
        })
    if (this.live) this.reader?.refresh(table)
  }
}

export function captureBatch(
  options: object,
  state: State,
  name: string,
  plan: Plan,
  stages?: Doc[],
) {
  const source: BatchSource | undefined = Reflect.get(options, batchSource)
  if (
    !source ||
    plan.stage === 'PLAN_CACHE_STATS' ||
    plan.stage === 'INDEX_STATS' ||
    plan.stage === 'COLL_STATS'
  )
    return
  if (source.router) source.pinned = state
  let table = state.get(name)
  if (plan.view) source.buffered = !!plan.view.buffered
  else if (stages) source.buffered = !stages.every(usesScan)
  // A view is expanded at open time. Its underlying scan survives a change
  // to the view definition, and follows the original physical collection.
  while (table?.options.viewOn) {
    if (table.options.pipeline?.some((step) => !usesScan(step))) source.buffered = true
    name = table.options.viewOn
    table = state.get(name)
  }
  if (!table && name.startsWith('system.buckets.')) {
    name = name.slice('system.buckets.'.length)
    table = state.get(name)
    if (!table?.series) return
  }
  if (!table) return
  source.name = name
  source.uuid = table.uuid
  for (const { indexName } of plan.inputStages ?? [plan]) {
    if (!indexName) continue
    const index = table.indexes.get(indexName)
    if (index) source.indexes.set(indexName, index.identity)
  }
}
