import { readView } from '../aggregation/aggregate.js'
import { statsContext } from '../aggregation/window/statistics.js'
import type { Access } from '../database.js'
import { integer } from '../expressions/convert-numeric.js'
import type { State } from '../indexes/indexes.js'
import { variables, type QueryOptions } from '../query/options.js'
import { check, numeric, object, type Doc } from '../values.js'
import { bucketSource, documents } from '../catalog/views.js'
import { countRows } from './count-plan.js'
export { type CountPlan, countPrefix, countInput } from './count-plan.js'

export interface CountOptions extends QueryOptions {
  skip?: number
  limit?: number
}

export function countQuery(
  state: State,
  name: string,
  filter: Doc,
  options: CountOptions = {},
  explain = false,
  access?: Access,
) {
  check(object(filter ?? {}), 'Expected a count query document', 14)
  check(options.skip == null || numeric(options.skip), 'Expected a numeric skip', 14)
  const skip = Math.trunc(Number(options.skip)) || 0
  check(skip >= 0, 'Expected a nonnegative skip')
  check(options.limit === undefined || numeric(options.limit), 'Expected a numeric limit')
  const limit = options.limit === undefined ? 0 : Math.abs(Number(integer(options.limit, 9)))
  const table = state.get(name)
  const vars = variables(options, table?.options.collation, access?.constants())
  if (table?.options.viewOn && access) {
    const stages: Doc[] = []
    if (Object.keys(filter ?? {}).length) stages.push({ $match: filter })
    if (skip) stages.push({ $skip: skip })
    if (limit) stages.push({ $limit: limit })
    stages.push({ $count: 'count' })
    const view = readView(
      state,
      name,
      stages,
      options,
      vars,
      statsContext(access, options, explain),
    )
    if (view) {
      const { plan, rows } = view
      return {
        ...plan,
        nCounted: rows[0]?.count ?? 0,
        nSkipped: plan.nSkipped ?? Math.min(skip, plan.view?.pipeline?.executorReturned ?? skip),
        totalKeysExamined: plan.totalKeysExamined ?? 0,
      }
    }
  }
  const view =
    table?.options.viewOn || bucketSource(state, name)
      ? documents(state, name, [], vars, false, access && statsContext(access, options, explain))
      : undefined
  return countRows(table, filter ?? {}, options, vars, skip, limit, false, view, explain)
}
