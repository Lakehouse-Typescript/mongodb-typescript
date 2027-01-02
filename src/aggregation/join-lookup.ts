import { internalDepth } from '../bson/bson-depth.js'
import { resultDepth } from '../limits.js'
import { calculateObjectSize } from '../bson/bson.js'
import { checkPipeline } from './pipeline-limits.js'
import { randomInput, requestsRandom, sampleSize } from './sample.js'
import { resolveView, viewDependencies, viewCount } from '../catalog/view-plan.js'
import { sortKeys } from '../indexes/keys.js'
import { orderUnions, unionDemand, unionTrace } from './union.js'
import { graphProjection } from './graph.js'
import { projector } from '../query/projection.js'
import { groupMatch } from '../expressions/expressions.js'
import { indexedField, joinReader, recordForeign } from './join-read.js'
import { joinedText } from '../indexes/text-plan.js'
import { textFilter } from '../indexes/text-query.js'
import { joinedNear } from '../indexes/geo-near.js'
import { geoFilter } from '../indexes/geo-query.js'
import { now, recordRead } from '../metrics.js'
import { type StatsContext, statsRows } from './window/statistics.js'
import { bindMetadata, hasMetadata, idEquality } from '../query/find-options.js'
import { countInput, countPrefix } from '../commands/count-plan.js'
import { bucketSource, documents } from '../catalog/views.js'
import { FindReader } from '../query/cursor.js'
import { select, type Plan, type State, type Table } from '../indexes/indexes.js'
import { cmp, type QueryOptions } from '../query/options.js'
import { windowSort } from './window/window.js'
import { countField, sortLimit, pipeline, sourceStage, type Lookup } from './pipeline.js'
import { check, object, numeric, type Doc } from '../values.js'

export function aggregateInput(
  table: Table | undefined,
  steps: Doc[],
  settings: QueryOptions,
  vars: Doc,
  union: boolean,
  available = Infinity,
  inspecting = false,
  plannerOnly = false,
  view?: { incremental: boolean; distinct?: string; depth: number },
) {
  // Look through a leading match, sort and pagination for a coverable projection.
  const stage = (i: number, op: string) =>
    object(steps[i]) && Object.keys(steps[i]).length === 1 ? steps[i][op] : undefined
  const sample = steps.findIndex(
    (step) => object(step) && Object.hasOwn(step, '$sample') && Object.keys(step).length === 1,
  )
  // A zero-sized sample never pulls its upstream cursor, including earlier
  // samples, but the planner still validates the original stages and hint.
  const emptySample =
    sample >= 0 &&
    steps.some(
      (step) =>
        object(step) &&
        Object.keys(step).length === 1 &&
        Object.hasOwn(step, '$sample') &&
        !Number(sampleSize(step.$sample)),
    )
  if (sample === 0) {
    const fast = randomInput(
      table,
      steps,
      unionDemand(steps, 1, available),
      plannerOnly || emptySample,
    )
    if (fast)
      return {
        ...fast,
        match: undefined,
        at: 0,
        consumed: 1,
        cursor: 1,
        presortedWindow: false,
        reader: undefined,
        dependencies: undefined,
      }
  }
  const size = sample < 0 ? undefined : sampleSize(steps[sample].$sample)
  let at = 0
  const match = stage(at, '$match')
  if (object(match)) at++
  // Sampling followed by a pure count needs only the size of the input.
  // An exact index range can supply that size directly from its subtree weights.
  if (size && sample === at && !table?.series && !textFilter(match) && !geoFilter(match ?? {})) {
    const field = stage(at + 1, '$count')
    const group = stage(at + 1, '$group')
    const names = object(group) ? Object.keys(group).filter((k) => k !== '_id') : []
    if (
      field !== undefined ||
      (names.length === 1 &&
        group._id === null &&
        !names[0].startsWith('$') &&
        !names[0].includes('.') &&
        object(group[names[0]]) &&
        Object.keys(group[names[0]]).length === 1 &&
        group[names[0]].$sum === 1)
    ) {
      if (field !== undefined) countField(field)
      const plan: Plan = countInput(
        table,
        match ?? {},
        settings,
        vars,
        plannerOnly || emptySample,
        inspecting,
      )
      const counted = Math.min(plan.nReturned, Number(size))
      plan.sample = { size, randomCursor: false, counted }
      const rows = counted
        ? [field !== undefined ? { [field]: counted } : { _id: null, [names[0]]: counted }]
        : []
      return {
        plan,
        rows,
        match,
        at,
        consumed: at + 2,
        cursor: at + 2,
        presortedWindow: false,
        reader: undefined,
        dependencies: undefined,
      }
    }
  }
  const window = windowSort(stage(at, '$setWindowFields'))
  const sort = window ?? stage(at, '$sort')
  const ordered = object(sort) && !Object.hasOwn(sort, '$natural')
  let next = at + (ordered && !window ? 1 : 0)
  const skip = stage(next, '$skip')
  if (Number.isSafeInteger(skip) && skip >= 0) next++
  const limit = stage(next, '$limit')
  if (Number.isSafeInteger(limit) && limit > 0) next++
  const graph = stage(next, '$graphLookup')
  const required =
    table && !sort && !textFilter(match)
      ? graphProjection(graph, stage(next + 1, '$project'))
      : undefined
  const projected = stage(next, '$project')
  // A projection pushed into the query cursor is serialized with expanded
  // paths. Constants acquire a $const wrapper during that conversion.
  if (object(projected)) {
    for (const [path, value] of Object.entries(projected)) {
      if (
        !path.includes('.') ||
        typeof value === 'boolean' ||
        numeric(value) ||
        (typeof value === 'string' && value.startsWith('$'))
      )
        continue
      const spec = object(value) ? value : { $const: value }
      calculateObjectSize(
        { field: spec },
        {},
        resultDepth(internalDepth(vars), path.split('.').length - 1),
      )
    }
  }
  const cursor = next + (object(projected) ? 1 : 0)
  let dependencies: Doc | undefined =
    (view || size) && !required && !projected && !(size && requestsRandom(steps))
      ? viewDependencies(steps, next, view?.distinct)
      : undefined
  const projection = required ?? projected ?? dependencies
  const stream = view?.incremental && cursor === steps.length && !window && !required
  const offset = Number.isSafeInteger(skip) && skip >= 0 ? skip : 0
  const bound =
    union && !window && !inspecting
      ? unionDemand(steps, at + (ordered ? 1 : 0), available) - offset
      : ordered && !window
        ? sortLimit(steps, at) - offset
        : limit
  // The slot-based group cursor can seek each point directly. A classic
  // foreign pipeline scans the gaps between its point intervals.
  const grouped = object(steps[at]?.$group) && !textFilter(match) && (!union || view?.depth === 0)
  const scope = grouped ? { ...vars, [groupMatch]: true } : vars
  const input = select(
    table,
    object(match) ? match : {},
    settings,
    scope,
    {
      hint: settings.hint,
      sort: ordered ? sort : undefined,
      projection: object(projection) ? projection : undefined,
      skip: offset,
      limit:
        Number.isSafeInteger(bound) && bound > 0 && !(textFilter(match) && hasMetadata(steps))
          ? bound
          : 0,
    },
    plannerOnly || stream || emptySample,
    inspecting ? 'explain' : 'execute',
  )
  if (input.metadata)
    bindMetadata(vars, { sort: ordered ? sort : undefined }, input.metadata, next > at)
  let rows = input.rows
  const plan = input.plan
  if (size) {
    plan.sample = { size, randomCursor: false, ...(dependencies && { dependencies }) }
    if (!table) plan.stage = 'EOF'
    if (dependencies && !plan.projectionStage) plan.projectionStage = 'PROJECTION_SIMPLE'
  }
  // A group directly in the cursor needs an explicit dependency projection
  // when the index supplies all group keys or the input has a bounded page.
  if (dependencies && stage(next, '$group')) {
    if (!plan.covered && !limit) {
      dependencies = undefined
      delete plan.projectionStage
    } else dependencies = Object.fromEntries(Object.entries(dependencies).map(([k, v]) => [k, !!v]))
  }
  if (required) {
    if (!plan.covered) rows = rows.map(projector(required, vars))
    plan.projectionStage ??= 'PROJECTION_SIMPLE'
    plan.graphProjection = required
  }
  if (
    (graph || union) &&
    plan.indexName === '_id_' &&
    !settings.hint &&
    object(match) &&
    idEquality(match) &&
    !plan.covered
  )
    plan.stage = 'EXPRESS_IXSCAN'
  if (union && !table) plan.stage = 'EOF'
  const consumed = at + (input.ordered && !window ? 1 : 0) + (input.skipped ? 1 : 0)
  const reader =
    stream && input.scan
      ? new FindReader(
          input.scan,
          [],
          input.skipped ? 0 : offset,
          plan.sortBeforeFetch ? Infinity : limit || Infinity,
          projected && projector(projected, vars),
          plan,
          ordered && !input.ordered ? sortKeys(sort, (a, b) => cmp(a, b, vars), vars) : undefined,
          vars,
        )
      : undefined
  return {
    match,
    at,
    rows,
    plan,
    presortedWindow: !!window && input.ordered,
    consumed,
    cursor,
    reader,
    dependencies,
  }
}

export function collectJoinStats(plan: Plan, lookup: Lookup, stages: Doc[]) {
  const trace = plan.view?.pipeline ?? plan.sample?.pipeline ?? plan.unionStats
  if (trace) {
    stages = trace.stages.map(({ step }) => step)
    for (const [i, step] of stages.entries()) {
      const spec = step.$lookup
      const unwind = stages[i + 1]?.$unwind
      if (spec && unwind && (unwind.path ?? unwind) === '$' + spec.as) {
        const usage = lookup.stats?.get(spec)
        if (usage) usage.unwound = trace.stages[i + 1].nReturned
      }
    }
  }
  if (lookup.stats?.size || lookup.graphs?.size) {
    for (const [stage, step] of stages.entries()) {
      const graph = lookup.graphs?.get(step.$graphLookup)
      if (graph) (plan.graphStats ??= []).push({ stage, ...graph })
      const details = lookup.stats?.get(step.$lookup)
      if (details) (plan.lookupStats ??= []).push({ stage, ...details })
    }
  }
}

export function makeLookup(state: State, vars: Doc, context: StatsContext): Lookup {
  const lookup: Lookup = (name: string, checking = false, stage?: Doc, scope = vars) => {
    if (stage?.$match)
      return joinedText(state.get(name), stage.$match, scope, checking, context.explain)
    if (stage && Object.hasOwn(stage, '$geoNear'))
      return joinedNear(state.get(name), stage.$geoNear, scope, checking, context.explain)
    return stage
      ? statsRows(state, name, stage, context, checking)
      : documents(state, name, [], scope, checking, context)
  }
  lookup.checkForeign = (name, steps, scope, depth, match) => {
    const source = state.get(name)
    if (!source?.options.viewOn && !source?.series) {
      if (match) checkPipeline(steps, scope, { depth, extra: 1 })
      return
    }
    const { table, stages } = resolveView(state, name, scope)
    checkPipeline([...stages, ...steps], scope, {
      depth,
      extra: Number(match) + Number(!!table?.series),
    })
  }
  lookup.indexed = (name, field) => !!indexedField(state, name, field)
  lookup.reader = (name, steps, graph) => joinReader(state, name, steps, graph)
  lookup.foreignView = (name, scope, sampled) => {
    if (!sampled && !state.get(name)?.options.viewOn) return
    const resolved = resolveView(state, name, scope)
    const { table, stages } = resolved
    if (table?.series || bucketSource(state, resolved.name) || sourceStage(stages, true)) return
    return {
      stages,
      read(steps, vars, depth, stats) {
        const start = now()
        const { rows, plan } = executeView(
          state,
          resolved.name,
          steps,
          {},
          vars,
          { ...context, explain: false },
          depth,
        )
        recordForeign(table, start, plan, stats)
        return rows
      },
    }
  }
  lookup.union = (name, stages, scope, depth, available) => {
    const resolved = resolveView(state, name, scope)
    const { table, depth: viewDepth } = resolved
    name = resolved.name
    let steps = [...resolved.stages, ...stages]

    if (table?.series || bucketSource(state, name) || sourceStage(steps, true)) return
    steps = orderUnions(steps)
    if (object(steps[0]?.$match))
      check(!geoFilter(steps[0].$match)?.near, 'Near cannot be used in $match', 5626500)
    const execute = (inspect: boolean) => {
      // Explain serializes the user's branch against the resolved namespace.
      const active = inspect && viewDepth && !lookup.plannerOnly ? orderUnions(stages) : steps
      const start = now()
      const branch = makeLookup(state, scope, { ...context, explain: inspect })
      branch.plannerOnly = lookup.plannerOnly
      const count = countPrefix(table, active, {}, scope, inspect)
      const { rows, plan, consumed, cursor, presortedWindow } = count
        ? { ...count, cursor: count.consumed, presortedWindow: false }
        : aggregateInput(table, active, {}, scope, true, available, inspect, lookup.plannerOnly)
      recordRead(table, start, plan)
      const remaining = active.slice(consumed)
      const trace = inspect
        ? unionTrace(plan, active.slice(0, cursor), remaining, cursor - consumed, rows.length, name)
        : undefined

      const out = pipeline(
        lookup.plannerOnly ? [] : rows,
        remaining,
        branch,
        scope,
        depth,
        false,
        trace,
        presortedWindow,
        inspect ? Infinity : available,
      )
      if (trace) collectJoinStats(plan, branch, remaining)
      plan.nReturned = out.length
      return { rows: out, plan }
    }
    // Execution explain opens the foreign executor and then explains the
    // full subpipeline independently, even for a partially consumed page.
    if (!context.explain || lookup.plannerOnly) return execute(context.explain)
    const { rows } = execute(false)
    return { rows, plan: execute(true).plan }
  }
  if (context.explain) {
    lookup.stats = new Map()
    lookup.graphs = new Map()
  }
  return lookup
}

export function executeView(
  state: State,
  name: string,
  steps: Doc[],
  settings: QueryOptions,
  vars: Doc,
  context: StatsContext,
  depth: number,
  plannerOnly = false,
  incremental = false,
  distinct?: string,
) {
  const table = state.get(name)
  if (object(steps[0]?.$match))
    check(!geoFilter(steps[0].$match)?.near, 'Near cannot be used in $match', 5626500)
  const lookup = makeLookup(state, vars, context)
  lookup.plannerOnly = plannerOnly
  const count = viewCount(table, steps, settings, vars, context.explain)
  const { rows, plan, consumed, cursor, presortedWindow, reader, dependencies } = count
    ? {
        ...count,
        cursor: count.consumed,
        presortedWindow: false,
        reader: undefined,
        dependencies: undefined,
      }
    : aggregateInput(table, steps, settings, vars, true, Infinity, context.explain, plannerOnly, {
        incremental,
        distinct,
        depth,
      })
  plan.view = {
    source: name,
    namespace: context.db + '.' + name,
    ...(incremental && !reader && { buffered: true }),
    ...(dependencies && { dependencies }),
  }
  if (reader) return { rows, plan, vars, reader, prepared: true }
  const remaining = steps.slice(consumed)
  const trace = context.explain
    ? unionTrace(plan, steps.slice(0, cursor), remaining, cursor - consumed, rows.length)
    : undefined
  const absorbed = cursor - consumed
  const page = pipeline(
    plannerOnly ? [] : rows,
    remaining.slice(0, absorbed),
    lookup,
    vars,
    depth,
    false,
    trace,
  )
  const residual = remaining.slice(absorbed)
  const result = pipeline(
    page,
    residual,
    lookup,
    vars,
    depth,
    false,
    trace ? (i, n, branch, sortStats) => trace(i + absorbed, n, branch, sortStats) : undefined,
    presortedWindow,
    Infinity,
    plan.view.pipeline ?? true,
  )
  const stats = plan.view.pipeline
  while (stats && !count && (stats.stages[0]?.step.$group || stats.stages[0]?.step.$count)) {
    const group = stats.stages.shift()!
    ;(plan.view.groupInputs ??= []).push(stats.executorReturned)
    stats.executorReturned = stats.nReturned = group.nReturned
    if (group.step.$count)
      stats.stages.unshift({
        ...group,
        step: { $project: { [group.step.$count]: true, _id: false } },
      })
  }
  if (stats) collectJoinStats(plan, lookup, residual)
  plan.nReturned = result.length
  return { rows: result, plan, vars, prepared: true }
}
