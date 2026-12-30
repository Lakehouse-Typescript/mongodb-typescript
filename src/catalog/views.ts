import { strictApi } from '../commands/api-index.js'
import { strictPipeline } from '../commands/api-pipeline.js'
import { naturalRows } from './clustered.js'
import { checkPipeline } from '../aggregation/pipeline-limits.js'
import { setupSort } from '../query/planning/sort-budget.js'
import { readView } from '../aggregation/aggregate.js'
import { findStages } from './view-plan.js'
import { indexedField, joinReader } from '../aggregation/join-read.js'
import { planTextScore } from '../metadata.js'
import { joinedText } from '../indexes/text-plan.js'
import { textFilter } from '../indexes/text-query.js'
import { joinedNear } from '../indexes/geo-near.js'
import { statsRows, statsContext, type StatsContext } from '../aggregation/window/statistics.js'
import type { Access } from '../database.js'
import { validateFind } from '../query/find-options.js'
import { pipeline, sourceStage } from '../aggregation/pipeline.js'
import { select, resolveHint, type Plan, type State } from '../indexes/indexes.js'
import { check, type Doc } from '../values.js'
import { compile } from '../query/query.js'
import { variables, collationKey } from '../query/options.js'
import type { FindOptions } from '../query/cursor.js'
export function bucketSource(state: State, name: string) {
  if (name.startsWith('system.buckets.')) {
    const t = state.get(name.slice('system.buckets.'.length))
    if (t?.series) return t
  }
}
export function documents(
  state: State,
  name: string,
  seen: string[] = [],
  parent?: Doc,
  checking = false,
  context?: StatsContext,
): Doc[] {
  const t = state.get(name)
  if (!t) {
    const source = bucketSource(state, name)
    return source && !checking
      ? [...source.series!.pack(source.options.timeseries!, source.docs)]
      : []
  }
  if (t.series) return checking ? [] : [...t.series.rows(t.docs)]
  if (!t.options.viewOn) return checking ? [] : Array.from(naturalRows(t))
  check(!seen.includes(name) && seen.length < 20, 'Cyclic view or view depth exceeded', 166)
  const vars = variables({ collation: t.options.collation }, undefined, parent)
  check(
    !parent || collationKey(parent) === collationKey(vars),
    'View collation does not match the operation',
    167,
  )
  const lookup = (source: string, validate = checking, stage?: Doc, scope = vars): Doc[] => {
    if (stage) {
      check(!seen.includes(source) && source !== name, 'Cyclic view', 166)
      check(context, 'Missing statistics context')
      if (stage.$match)
        return joinedText(state.get(source), stage.$match, scope, validate, context.explain)
      if (Object.hasOwn(stage, '$geoNear'))
        return joinedNear(state.get(source), stage.$geoNear, scope, validate, context.explain)
      return statsRows(state, source, stage, context, validate)
    }
    return documents(state, source, [...seen, name], vars, validate, context)
  }
  if (!checking) {
    lookup.indexed = (name: string, field: string) => !!indexedField(state, name, field)
    lookup.reader = (source: string, stages: Doc[], graph?: Doc) =>
      joinReader(state, source, stages, graph)
  }
  const steps = t.options.pipeline ?? []
  if (Reflect.has(vars, strictApi)) strictPipeline(steps)
  checkPipeline(steps, vars)
  const stage = sourceStage(steps, true)
  const rows = lookup(t.options.viewOn, checking, stage)
  if (stage?.$match) planTextScore(vars, steps)
  return pipeline(rows, stage ? steps.slice(1) : steps, lookup, vars, 0, checking)
}
export function readCollection(
  state: State,
  name: string,
  filter: Doc,
  options: FindOptions,
  access?: Access,
  explain = false,
  incremental = false,
  plannerOnly = false,
  distinct?: string,
) {
  const t = state.get(name)
  const vars = variables(options, t?.options.collation, access?.constants(), 'find')
  setupSort(vars, explain, plannerOnly)
  if (!t?.options.viewOn && !bucketSource(state, name))
    return {
      ...select(t, filter, options, vars, options, incremental, explain ? 'explain' : 'execute'),
      vars,
    }
  validateFind(options, !!t?.options.viewOn)
  check(!textFilter(filter), 'Text search requires a collection index', 27)
  if (t?.options.viewOn && access) {
    let settings = options
    if (options.sort && Object.hasOwn(options.sort, '$natural')) {
      resolveHint(undefined, options.hint, options.sort)
      settings = { ...options, hint: { $natural: options.sort.$natural as 1 | -1 } }
    }
    const result = readView(
      state,
      name,
      findStages(filter, options),
      settings,
      vars,
      statsContext(access, options, explain),
      plannerOnly,
      incremental,
      distinct,
    )
    if (result) return result
  }
  const input = documents(
    state,
    name,
    [],
    vars,
    false,
    access && statsContext(access, options, explain),
  )
  const rows = input.filter(compile(filter, vars))
  const plan: Plan = { stage: 'COLLSCAN', totalDocsExamined: input.length, nReturned: rows.length }
  return { rows, vars, plan }
}
