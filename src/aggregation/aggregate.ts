import { expectUUID, type CollectionIdentity } from '../catalog/collection-uuid.js'
import {
  distributionStage,
  distributionSource,
  exactNamespace,
  type DistributionSource,
} from '../sharding/shard-distribution.js'
import { statsOptions } from '../query/query-stats.js'
import { sampleSource } from '../query/query-sampling.js'
import {
  catalogRouting,
  catalogRoots,
  clusterCatalog,
  catalogSource,
  type CatalogRouting,
  type CatalogRoots,
} from '../cluster/cluster-catalog.js'
import { internalDepth } from '../bson/bson-depth.js'
import { resultDepth } from '../limits.js'
import { calculateObjectSize } from '../bson/bson.js'
import { checkPipeline } from './pipeline-limits.js'
import { setupSort } from '../query/planning/sort-budget.js'
import { diskUse, slotGroups } from './aggregation-memory.js'
import { opOptions } from '../operations.js'
import {
  listed,
  lookupState,
  withPolicy,
  type Policy,
  resolvePolicy,
  describePolicy,
} from '../query/query-settings.js'
import { sessionSource } from '../write/sessions.js'
import { randomInput, requestsRandom, sampleSize } from './sample.js'
import { resolveView, viewPipeline, viewDependencies, viewCount } from '../catalog/view-plan.js'
import { sortKeys } from '../indexes/keys.js'
import { countUnions, orderUnions, unionDemand, unionTrace } from './union.js'
import { eligibleJoins, equalityPlanner, orderJoins } from './equality-join.js'
import { graphProjection } from './graph.js'
import { projector } from '../query/projection.js'
import { groupMatch } from '../expressions/expressions.js'
import { indexedField, joinReader, recordForeign } from './join-read.js'
import { batchSource, captureBatch, type BatchSource } from '../batch-source.js'
import { planTextScore } from '../metadata.js'
import { joinedText } from '../indexes/text-plan.js'
import { textFilter } from '../indexes/text-query.js'
import { geoNear, joinedNear } from '../indexes/geo-near.js'
import { geoFilter } from '../indexes/geo-query.js'
import { now, recordRead, recordPlan } from '../metrics.js'
import {
  type StatsContext,
  statsContext,
  statsRows,
  mountedDatabase,
  statisticsHost,
  routedStatistics,
} from './window/statistics.js'
import { bindMetadata, hasMetadata, idEquality } from '../query/find-options.js'
import { distinctGroupPrefix } from '../commands/distinct.js'
import { countInput, countPrefix } from '../commands/count.js'
import { documentSource } from './lookup.js'
import { bucketSource, documents } from '../catalog/views.js'
import { Cursor, FindReader } from '../query/cursor.js'
import type { Access } from '../database.js'
import { streamOptions, type Mutation } from '../change-streams/changes.js'
import { select, type Plan, type State, type Table } from '../indexes/indexes.js'
import { timestampSource, variables, cmp, type QueryOptions } from '../query/options.js'
import { windowSort } from './window/window.js'
import {
  countField,
  optimizeSorts,
  sortLimit,
  outputRows,
  pipeline,
  sourceStage,
  type Lookup,
} from './pipeline.js'
import { parseOutput, outputWriter } from './output.js'
import { check, object, numeric, type Doc } from '../values.js'

function aggregateInput(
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

function collectJoinStats(plan: Plan, lookup: Lookup, stages: Doc[]) {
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

function makeLookup(state: State, vars: Doc, context: StatsContext): Lookup {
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

// The resolved view and the caller share one snapshot, variable scope and
// access path. An index can supply a page directly to a find cursor.
export function readView(
  state: State,
  source: string,
  stages: Doc[],
  settings: QueryOptions,
  vars: Doc,
  context: StatsContext,
  plannerOnly = false,
  incremental = false,
  distinct?: string,
) {
  const { name, table, stages: definition } = resolveView(state, source, vars)
  const combined = [...definition, ...stages]
  // Distinct on a view adds projection, unwind and group to the cursor.
  checkPipeline(combined, vars, {
    resolved: !table?.series,
    extra: (distinct === undefined ? 0 : 3) + Number(!!table?.series),
  })
  if (table?.series || bucketSource(state, name) || sourceStage(definition, true)) return
  return executeView(
    state,
    name,
    viewPipeline(combined),
    settings,
    vars,
    context,
    0,
    plannerOnly,
    incremental,
    distinct,
  )
}

function executeView(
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

// A terminal union opens its next input only after the previous one drains.
// Keep command constants and the subpipeline, leaving the snapshot behind.
function unionInput(step: Doc, vars: Doc, context: StatsContext) {
  return (state: State) => pipeline([], [step], makeLookup(state, vars, context), vars)
}

export interface AggregateOptions extends QueryOptions, CollectionIdentity {
  [mountedDatabase]?: string
  [catalogRoots]?: () => CatalogRoots
  [catalogRouting]?: CatalogRouting
  [distributionSource]?: DistributionSource
  [statisticsHost]?: string
  [routedStatistics]?: Doc[]
  allowDiskUse?: boolean
  bypassDocumentValidation?: boolean
  maxAwaitTimeMS?: number
  batchSize?: number
}
export function aggregate<R extends Doc>(
  access: Access,
  source: string | undefined,
  stages: Doc[],
  options: AggregateOptions,
): Cursor<R> {
  check(Array.isArray(stages), 'Expected aggregation pipeline')
  check(
    options.allowDiskUse === undefined || typeof options.allowDiskUse === 'boolean',
    'Expected a boolean allowDiskUse',
    14,
  )
  if (options.collectionUUID != null) {
    check(
      !object(stages[0]) || !Object.hasOwn(stages[0], '$changeStream'),
      'collectionUUID is not supported for a change stream',
      4928900,
    )
    check(source, 'collectionUUID is not supported for a collectionless aggregation', 4928901)
  }
  if (object(stages[0]) && Object.hasOwn(stages[0], '$changeStream')) {
    return new Cursor<R>(
      {
        openStream(configured, explain) {
          const settings = streamOptions(stages[0], { ...options, ...configured })
          const cluster = settings.allChangesForCluster
          check(
            !cluster || (source === undefined && access.databaseName() === 'admin'),
            'Cluster streams must run on the admin database',
            72,
          )
          check(
            !configured.sort && configured.skip === undefined && configured.limit === undefined,
            'Change streams require an unbounded cursor',
            20,
          )
          const steps = stages.slice(1)
          if (configured.projection) steps.push({ $project: configured.projection })
          return access.watch<R>(source, steps, settings, cluster, explain)
        },
      },
      { maxAwaitTimeMS: options.maxAwaitTimeMS, batchSize: options.batchSize },
    )
  }
  return new Cursor(async (configured, explain, plannerOnly) => {
    const clock = access.constants()
    checkPipeline(stages, clock)
    const base = { ...options, ...configured }
    const mounted = base[mountedDatabase]
    const routing = distributionStage(
      stages,
      source,
      mounted ?? access.databaseName(),
      base[distributionSource],
    )
    const namespace = routing && !base.collation ? exactNamespace(stages[1]?.$match) : undefined
    if (routing) {
      check(!access.inTransaction(), 'Shard distribution requires a separate operation', 263)
      // An unfiltered server scan includes local capped collections. An
      // exact namespace match can restrict the scan to replicated data.
      check(
        (!access.snapshotSession && base.readConcern?.level !== 'snapshot') ||
          (namespace && !namespace.startsWith('local.')),
        'Snapshot unavailable for shard distribution',
        246,
      )
    }
    const ownership = routing && (plannerOnly ? [] : await routing.read(namespace))
    const catalog = catalogSource(stages, source)
    if (catalog) {
      check(!Reflect.get(base, 'apiStrict'), '$listClusterCatalog is outside API version 1', 323)
      check(!access.inTransaction(), 'Catalog listing requires a separate operation', 263)
      check(
        !access.snapshotSession && base.readConcern?.level !== 'snapshot',
        'Point-in-time catalog listing is unavailable',
        9089302,
      )
    }
    const opStage = stages.findIndex((s) => object(s) && Object.hasOwn(s, '$currentOp'))
    if (opStage !== -1) {
      check(
        !source && (mounted ?? access.databaseName()) === 'admin',
        '$currentOp requires a collectionless aggregation on admin',
        73,
      )
      check(opStage === 0 || stages[0]?.$documents, 'Expected an initial collectionless stage', 73)
      check(
        opStage === 0 && !stages.slice(1).some((s) => object(s) && Object.hasOwn(s, '$currentOp')),
        '$currentOp must come first',
        40602,
      )
      check(Object.keys(stages[0]).length === 1, 'Expected one pipeline stage', 40323)
      check(!Reflect.get(base, 'apiStrict'), '$currentOp is outside API version 1', 323)
      check(!access.inTransaction(), 'Operation inspection requires a separate operation', 263)
      const level = Reflect.get(base, 'readConcern')?.level
      check(
        level == null || level === 'local',
        'Operation inspection requires local read concern',
        72,
      )
    }
    const operationOptions = opStage === 0 ? opOptions(stages[0].$currentOp) : undefined
    const statsStage = stages.findIndex((s) => object(s) && Object.hasOwn(s, '$queryStats'))
    let queryStatsRows: Doc[] | undefined
    if (statsStage !== -1) {
      check(
        !source &&
          (mounted ?? access.databaseName()) === 'admin' &&
          (!statsStage || stages[0]?.$documents),
        '$queryStats requires an admin database pipeline',
        73,
      )
      check(
        !statsStage && !stages.slice(1).some((s) => object(s) && Object.hasOwn(s, '$queryStats')),
        '$queryStats must come first',
        40602,
      )
      check(Object.keys(stages[0]).length === 1, 'Expected one pipeline stage', 40323)
      check(!Reflect.get(base, 'apiStrict'), '$queryStats is outside API version 1', 323)
      check(!access.inTransaction(), 'Inspect statistics outside a transaction', 263)
      const spec = statsOptions(stages[0].$queryStats)
      queryStatsRows = plannerOnly ? [] : await access.operations().queryStats.list(spec)
    }
    const sampled = stages.findIndex((s) => object(s) && Object.hasOwn(s, '$listSampledQueries'))
    let sampleNamespace: string | undefined
    if (sampled !== -1) {
      sampleNamespace = sampleSource(stages[sampled].$listSampledQueries)
      check(
        !source && (mounted ?? access.databaseName()) === 'admin',
        '$listSampledQueries requires an admin database pipeline',
        73,
      )
      check(
        sampled === 0 &&
          !stages.slice(1).some((s) => object(s) && Object.hasOwn(s, '$listSampledQueries')),
        '$listSampledQueries must come first',
        40602,
      )
      check(Object.keys(stages[0]).length === 1, 'Expected one pipeline stage', 40323)
      check(!access.inTransaction(), 'Inspect samples outside a transaction', 263)
      check(!Reflect.get(base, 'apiStrict'), '$listSampledQueries is outside API version 1', 323)
    }
    const listing = stages.findIndex((s) => object(s) && Object.hasOwn(s, '$querySettings'))
    if (listing !== -1) {
      check(!source && listing === 0, '$querySettings requires a collectionless pipeline', 73)
      check(Object.keys(stages[0]).length === 1, 'Expected one pipeline stage', 40323)
      check(!Reflect.get(base, 'apiStrict'), '$querySettings is outside API version 1', 323)
      check(!access.inTransaction(), 'Query settings inspection requires a separate operation', 263)
    }
    const policyForQuery = () =>
      resolvePolicy(access, base, { aggregate: source ?? 1, pipeline: stages }, explain)
    const sessions = stages.some(
      (s) => object(s) && ('$listLocalSessions' in s || '$listSessions' in s),
    )
      ? await sessionSource(stages, mounted ?? access.databaseName(), source)
      : undefined
    if (sessions)
      check(!access.inTransaction(), 'Session listing is unavailable in transactions', 263)
    const write = parseOutput(stages, mounted ?? access.databaseName(), clock)
    if (mounted && write) {
      const available =
        catalog && base[catalogRoots] ? base[catalogRoots]().has(write.db) : write.db === mounted
      check(available, 'Database unavailable in this connection', 26)
      write.db = access.databaseName()
    }
    const run = (state: State, policy?: Policy, destination?: State, changes?: Mutation[]) => {
      const context = statsContext(access, base, explain)
      // The admin pipeline can list a mounted database under its alias.
      // Subsequent joins still resolve against admin's own namespace.
      const mountedRoots = catalog && base[catalogRoots]?.()
      if (mountedRoots) state = mountedRoots.get('admin') ?? new Map()
      if (source && base.collectionUUID != null)
        expectUUID(state, { db: context.db, coll: source }, base.collectionUUID)
      const lookupPlan = lookupState(state, stages, context.db, policy)
      const settings = withPolicy(base, lookupPlan.policy)
      const foreign = lookupPlan.foreign
      const start = now()
      let table = source ? state.get(source) : undefined
      const vars = variables(settings, table?.options.collation, access.constants())
      setupSort(vars, explain, plannerOnly)
      const writer =
        write &&
        outputWriter(
          write,
          destination!,
          vars,
          settings.bypassDocumentValidation,
          timestampSource(clock),
        )
      const lookup = makeLookup(foreign, vars, context)
      lookup.plannerOnly = plannerOnly
      let steps = write ? stages.slice(0, -1) : stages
      if (sessions && !sessions.local) {
        const { uids } = sessions
        const filter = uids.length ? { '_id.uid': uids.length === 1 ? uids[0] : { $in: uids } } : {}
        steps = [{ $match: filter }, ...steps.slice(1)]
      }
      let rows: Doc[] = []
      let plan: Plan = { stage: 'COLLSCAN', totalDocsExamined: 0, nReturned: 0 }
      for (const [i, step] of steps.entries()) {
        if (object(step) && Object.hasOwn(step, '$documents')) {
          check(!i, '$documents must come first', 40602)
          check(!source, '$documents requires a collectionless pipeline', 73)
          check(Object.keys(step).length === 1, 'Expected one pipeline stage', 40323)
        }
      }
      if (
        object(steps[0]?.$match) &&
        !Object.keys(steps[0].$match).length &&
        object(steps[1]) &&
        Object.hasOwn(steps[1], '$geoNear')
      )
        steps = steps.slice(1)
      const initial = sourceStage(steps)
      if (table?.series && !initial?.$collStats) checkPipeline(stages, vars, { extra: 1 })
      if (table?.options.viewOn && textFilter(steps[0]?.$match))
        check(false, 'Text search requires a collection index', 27)
      if (source && table?.options.viewOn && !initial) {
        if (!write) {
          const view = readView(
            state,
            source,
            steps,
            settings,
            vars,
            context,
            plannerOnly,
            !explain && Reflect.has(settings, batchSource),
          )
          if (view) {
            captureBatch(settings, state, source, view.plan, stages)
            const physical = state.get(view.plan.view!.source)
            if (explain) {
              if (physical && view.plan.sample) recordPlan(physical, view.plan)
              physical?.metrics.commands.record(start)
            } else recordRead(physical, start, view.plan)
            return { ...view, error: undefined }
          }
        } else {
          const base = resolveView(state, source, vars)
          checkPipeline([...base.stages, ...stages], vars, {
            resolved: !base.table?.series,
            extra: Number(!!base.table?.series),
          })
          if (
            !base.table?.series &&
            !bucketSource(state, base.name) &&
            !sourceStage(base.stages, true)
          ) {
            table = base.table
            steps = viewPipeline([...base.stages, ...steps])
          }
        }
      }
      const near = !!initial && Object.hasOwn(initial, '$geoNear')
      const stats = near ? undefined : initial
      if (object(steps[0]?.$match))
        check(!geoFilter(steps[0].$match)?.near, 'Near cannot be used in $match', 5626500)
      let trace: Parameters<typeof pipeline>[6] =
        (stats ||
          sessions?.local ||
          ownership ||
          queryStatsRows ||
          sampled === 0 ||
          listing === 0 ||
          operationOptions ||
          catalog) &&
        explain
          ? (stage: number, nReturned: number) => {
              const stages = (plan.pipelineStats ??= [])
              stages[stage + 1] = {
                nReturned,
                executionTimeMillisEstimate: Math.max(0, Math.floor(now() - start)),
              }
            }
          : undefined
      let presortedWindow = false
      if (!trace) steps = optimizeSorts(steps)
      const ordinary = !initial && source && !table?.options.viewOn && !bucketSource(state, source)
      const unions = steps.some((s) => object(s) && Object.hasOwn(s, '$unionWith'))
      if (unions) steps = orderUnions(steps)
      const sampling = steps.some((step) => object(step) && Object.hasOwn(step, '$sample'))
      const joins =
        ordinary && !table?.series && steps.some((step) => step?.$lookup || step?.$graphLookup)
      if (joins) steps = orderJoins(steps, state)
      const prefix =
        ordinary &&
        ((unions && !write
          ? countUnions(table, steps, settings, vars, lookup, explain)
          : undefined) ??
          countPrefix(table, steps, settings, vars, explain) ??
          distinctGroupPrefix(table, steps, settings, vars))
      if (near) {
        check(source, '$geoNear requires a collection', 73)
        const n = steps[1]?.$limit
        const result = geoNear(
          table,
          initial!.$geoNear,
          vars,
          settings,
          Number.isSafeInteger(n) && n > 0 ? n : 0,
        )
        rows = result.rows
        plan = result.plan
        steps = steps.slice(1)
      } else if (stats) {
        // A latency snapshot includes the aggregate command in progress.
        if (!explain && stats.$collStats?.latencyStats) recordRead(table, start)
        rows = base[routedStatistics] ?? statsRows(state, source, stats, context)
        trace?.(-1, rows.length)
        plan.stage = Object.hasOwn(stats, '$planCacheStats')
          ? 'PLAN_CACHE_STATS'
          : Object.hasOwn(stats, '$indexStats')
            ? 'INDEX_STATS'
            : 'COLL_STATS'
        steps = steps.slice(1)
      } else if (prefix) {
        rows = prefix.rows
        plan = prefix.plan
        steps = steps.slice(prefix.consumed)
        if (unions && explain && !plan.unionStats) {
          const cursor = stages.slice(0, prefix.consumed)
          trace = unionTrace(plan, cursor, steps, 0, rows.length)
        }
      } else if (ordinary) {
        const input = aggregateInput(
          table,
          steps,
          settings,
          vars,
          unions,
          Infinity,
          explain,
          (unions || sampling) && plannerOnly,
        )
        const { match, at } = input
        // Group pushdown accounts for slot values. Residual stages and subpipelines
        // use the classic accumulator representation instead.
        if (
          policy?.querySettings?.queryFramework !== 'classic' &&
          !(object(match) && idEquality(match) && !settings.hint) &&
          !textFilter(match ?? {})
        ) {
          const groups = new WeakMap<object, boolean>()
          let stored = true
          for (const stage of steps) {
            if (!object(stage)) break
            if (object(stage.$group) || object(stage.$bucket)) {
              groups.set(stage.$group ?? stage.$bucket, stored)
              stored = false
            } else if (
              !['$match', '$sort', '$skip', '$limit', '$project'].includes(Object.keys(stage)[0])
            )
              break
          }
          Reflect.set(vars, slotGroups, groups)
        }
        rows = input.rows
        plan = input.plan
        presortedWindow = input.presortedWindow
        if (joins && table)
          lookup.equality = equalityPlanner(
            foreign,
            policy?.querySettings?.queryFramework === 'classic' ||
              (object(match) && idEquality(match) && !settings.hint)
              ? []
              : steps,
            context.db,
            Reflect.get(vars, diskUse) !== false,
            explain,
          )
        if (joins && !table && (eligibleJoins(state, steps).size || steps[at]?.$graphLookup))
          plan.stage = 'EOF'
        const before = steps
        steps = steps.slice(input.consumed)
        if (plan.sample) plan.sample.namespace = context.db + '.' + source
        const residualSort = !joins && before.slice(input.cursor).some((stage) => stage?.$sort)
        if ((unions || plan.sample || residualSort) && explain) {
          if (plannerOnly) rows = []
          const size = unionDemand(steps, 0)
          if (rows.length > size) rows = rows.slice(0, size)
          trace = unionTrace(
            plan,
            before.slice(0, input.cursor),
            steps,
            input.cursor - input.consumed,
            rows.length,
          )
        }
      } else if (source) {
        rows = lookup(source)
        plan.totalDocsExamined = rows.length
      }
      if (catalog) {
        const routing = base[catalogRouting]
        const roots =
          context.db === 'admin'
            ? (mountedRoots ?? access.catalogRoots())
            : new Map([[context.db, state]])
        if (routing && context.db === 'admin') roots.set('config', routing.config())
        rows = plannerOnly ? [] : clusterCatalog(roots, catalog, routing)
        plan.stage = 'LIST_CLUSTER_CATALOG'
        steps = steps.slice(1)
        trace?.(-1, rows.length)
      } else if (operationOptions) {
        const registry = access.operations()
        const self =
          !settings[statisticsHost] && !plannerOnly
            ? registry.begin({ aggregate: 1, pipeline: stages, cursor: {}, $db: 'admin' })
            : undefined
        try {
          rows = plannerOnly ? [] : registry.list(operationOptions)
        } finally {
          if (self) registry.end(self)
        }
        plan.stage = 'CURRENT_OP'
        steps = steps.slice(1)
        trace?.(-1, rows.length)
      } else if (ownership) {
        rows = ownership
        plan.stage = 'SHARDED_DATA_DISTRIBUTION'
        steps = steps.slice(1)
        trace?.(-1, rows.length)
      } else if (queryStatsRows) {
        rows = queryStatsRows
        plan.stage = 'QUERY_STATS'
        steps = steps.slice(1)
        trace?.(-1, rows.length)
      } else if (sampled === 0) {
        rows = plannerOnly ? [] : access.sampledQueries(sampleNamespace)
        plan.stage = 'LIST_SAMPLED_QUERIES'
        steps = steps.slice(1)
        trace?.(-1, rows.length)
      } else if (listing === 0) {
        rows = listed(access.querySettings(), stages[0].$querySettings)
        plan.stage = 'QUERY_SETTINGS'
        steps = steps.slice(1)
        trace?.(-1, rows.length)
      } else if (sessions?.local) {
        steps = steps.slice(1)
        const demand = unionDemand(steps, 0)
        rows = plannerOnly ? [] : access.sessions(!settings[statisticsHost], sessions.uids, demand)
        plan.stage = 'LIST_LOCAL_SESSIONS'
        plan.sessionOptions = sessions.spec
        trace?.(-1, rows.length)
      } else if (sessions)
        plan.sessionFilter = sessions.uids.length
          ? {
              '_id.uid':
                sessions.uids.length === 1 ? { $eq: sessions.uids[0] } : { $in: sessions.uids },
            }
          : {}
      if (!source && object(steps[0]) && Object.hasOwn(steps[0], '$documents')) {
        const input = steps[0].$documents
        rows = documentSource(input, vars)
        steps = steps.slice(1)
        if (unions && explain) {
          trace = unionTrace(plan, [], steps, 0, rows.length)
          plan.unionStats!.inline = { input, ...(plannerOnly && { constant: rows }) }
          if (plannerOnly) rows = []
        }
      }
      planTextScore(vars, steps)
      const writing = writer && changes
      const error = writing
        ? writer(outputRows(rows, steps, lookup, vars, presortedWindow), changes)
        : undefined
      const batch: BatchSource | undefined = Reflect.get(settings, batchSource)
      if (batch && !write && !explain) {
        let end = steps.length
        while (end && object(steps[end - 1]) && Object.hasOwn(steps[end - 1], '$unionWith')) end--
        for (const step of steps.slice(end)) {
          pipeline([], [step], lookup, vars, 0, true)
          const read = unionInput(step, vars, context)
          // A deferred branch may start on a later getMore after another commit.
          batch.pending.push(base.readConcern?.level === 'snapshot' ? () => read(state) : read)
        }
        steps = steps.slice(0, end)
      }
      // Record cardinalities after the joins pushed into the cursor. The
      // remaining stages may filter, count or expand its output.
      const tail: { nReturned: number; executionTimeMillisEstimate: number }[] = []
      let graphStarted = false
      if (explain && lookup.equality && !unions && !plan.sample) {
        trace = (i, nReturned) => {
          const stage = steps[i]
          const unwind = stage?.$unwind
          const prior = steps[i - 1]?.$lookup
          if (unwind && prior && (unwind.path ?? unwind) === '$' + prior.as) {
            const usage = lookup.stats?.get(prior)
            if (usage) usage.unwound = nReturned
          }
          if (stage?.$graphLookup) graphStarted = true
          if (
            (graphStarted || lookup.equality!.plans.length) &&
            !lookup.equality!.eligible.has(stage?.$lookup)
          )
            tail.push({
              nReturned,
              executionTimeMillisEstimate: Math.max(0, Math.floor(now() - start)),
            })
        }
      }
      const result = writing
        ? []
        : pipeline(rows, steps, lookup, vars, 0, false, trace, presortedWindow)
      if (explain && lookup.equality) {
        for (const join of lookup.equality.plans) {
          plan = {
            ...join,
            inputStage: plan,
            totalDocsExamined: plan.totalDocsExamined + join.totalDocsExamined,
            totalKeysExamined: (plan.totalKeysExamined ?? 0) + (join.totalKeysExamined ?? 0),
          }
        }
      }
      if (tail.length) {
        plan.joinTail = tail
        plan.joinReturned = plan.nReturned
      }
      collectJoinStats(plan, lookup, stages)
      if (source) captureBatch(settings, state, source, plan, stages)
      if (explain) {
        if (table && plan.sample) recordPlan(table, plan)
        table?.metrics.commands.record(start)
      } else if (!stats?.$collStats?.latencyStats) recordRead(table, start, plan)
      return {
        error,
        rows: write ? [] : result,
        vars,
        plan: { ...plan, nReturned: write ? 0 : result.length },
      }
    }
    const execute = async (snapshot?: State) => {
      const started = now()
      let input = source ? snapshot?.get(source) : undefined
      const policy = await policyForQuery()
      const result = write
        ? await access.output(
            write.db,
            explain,
            (state, destination, changes) => {
              if (source) input = state.get(source)
              return run(state, policy, destination, changes)
            },
            base.readConcern
              ? { command: { aggregate: source ?? 1, pipeline: stages }, options: base }
              : undefined,
          )
        : run(snapshot!, policy)
      // Unordered writes publish successful operations before reporting a batch error.
      if (result.error) throw result.error
      describePolicy(result.plan, policy)
      const ops = access.operations()
      if (!explain && ops.queryStats.enabled) {
        const execution = await ops.profile(
          {
            aggregate: source ?? 1,
            pipeline: stages,
            $db: mounted ?? access.databaseName(),
            ...base,
          },
          input,
          started,
        )
        return { ...result, execution }
      }
      return result
    }
    return write
      ? execute()
      : access.read(execute, {
          command: { aggregate: source ?? 1, pipeline: stages },
          options: base,
          inspect: !!operationOptions,
        })
  })
}
