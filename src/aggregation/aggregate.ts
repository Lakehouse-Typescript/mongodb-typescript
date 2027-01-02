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
import { resolveView, viewPipeline } from '../catalog/view-plan.js'
import { countUnions, orderUnions, unionDemand, unionTrace } from './union.js'
import { eligibleJoins, equalityPlanner, orderJoins } from './equality-join.js'
import { batchSource, captureBatch, type BatchSource } from '../batch-source.js'
import { planTextScore } from '../metadata.js'
import { textFilter } from '../indexes/text-query.js'
import { geoNear } from '../indexes/geo-near.js'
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
import { idEquality } from '../query/find-options.js'
import { distinctGroupPrefix } from '../commands/distinct.js'
import { countPrefix } from '../commands/count-plan.js'
import { documentSource } from './lookup.js'
import { bucketSource } from '../catalog/views.js'
import { Cursor } from '../query/cursor.js'
import type { Access } from '../database.js'
import { streamOptions, type Mutation } from '../change-streams/changes.js'
import type { Plan, State } from '../indexes/indexes.js'
import { timestampSource, variables, type QueryOptions } from '../query/options.js'
import { optimizeSorts, outputRows, pipeline, sourceStage } from './pipeline.js'
import { parseOutput, outputWriter } from './output.js'
import { check, object, type Doc } from '../values.js'
import { aggregateInput, collectJoinStats, makeLookup, executeView } from './join-lookup.js'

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
