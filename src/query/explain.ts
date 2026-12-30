import { distributionSource, distributionPlan } from '../sharding/shard-distribution.js'
import { catalogPlan } from '../catalog/catalog-plan.js'
import { sortMessage } from './planning/sort-budget.js'
import { idEquality } from './find-options.js'
import { sampleSize } from '../aggregation/sample.js'
import type { LookupStats } from '../aggregation/join-read.js'
import { orderJoins } from '../aggregation/equality-join.js'
import { Long } from '../bson/bson.js'
import { optimizeSorts } from '../aggregation/pipeline.js'
import type { Plan } from '../indexes/indexes.js'
import { isRegex } from './patterns.js'
import { shorthand } from '../expressions/convert.js'
import { clone, object, type Doc, type MongoError, type Sort } from '../values.js'

// Query plans describe the access paths. Only the execution tree carries
// counters, including the per-branch work below a sorted merge.
export function tree(
  plan: Plan,
  command: Doc,
  stats: boolean,
  write = false,
  equalityInput = false,
): Doc {
  const details = (fields: Doc) => (stats ? fields : {})
  if (plan.stage === 'MULTI_ITERATOR')
    return {
      isCached: false,
      stage: plan.stage,
      ...details({
        nReturned: plan.nReturned,
        advanced: plan.nReturned,
        works: plan.nReturned,
        isEOF: 0,
        needTime: 0,
        needYield: 0,
      }),
    }
  if (plan.stage === 'EQ_LOOKUP') {
    const {
      stage,
      foreignCollection,
      localField,
      foreignField,
      asField,
      strategy,
      indexName,
      indexKeyPattern,
    } = plan
    const input = plan.inputStage!
    return {
      stage,
      foreignCollection,
      localField,
      foreignField,
      asField,
      strategy,
      ...(indexName && { indexName, indexKeyPattern }),
      scanDirection: 'forward',
      ...details({
        nReturned: plan.nReturned,
        docsExamined: plan.totalDocsExamined - input.totalDocsExamined,
        keysExamined: (plan.totalKeysExamined ?? 0) - (input.totalKeysExamined ?? 0),
      }),
      inputStage: tree(input, command, stats, false, true),
    }
  }
  function scan(input: Plan): Doc {
    const node = {
      stage: input.stage,
      indexName: input.indexName,
      keyPattern: input.keyPattern,
      isMultiKey: input.isMultiKey,
      isUnique: input.isUnique,
      isSparse: input.isSparse,
      isPartial: input.isPartial,
      indexVersion: input.indexVersion,
      multiKeyPaths: input.multiKeyPaths,
      ...(input.indexBounds && { indexBounds: input.indexBounds }),
      ...(input.stage === 'COUNT_SCAN' ? {} : { direction: input.direction }),
      ...details({
        keysExamined: input.totalKeysExamined,
        ...(input.stage === 'IXSCAN' && {
          dupsTested: input.dupsTested ?? 0,
          dupsDropped: input.dupsDropped ?? 0,
        }),
        nReturned: input.keysReturned ?? input.nReturned,
      }),
    }
    if (!input.fetchBeforeMerge) return node
    return {
      stage: 'FETCH',
      inputStage: node,
      ...details({ docsExamined: input.totalDocsExamined, nReturned: input.nReturned }),
    }
  }
  const merging = plan.stage === 'SORT_MERGE' || plan.stage === 'OR'
  let node: Doc
  if (plan.stage === 'TEXT_MATCH') {
    node = {
      stage: plan.stage,
      indexName: plan.indexName,
      indexPrefix: plan.indexPrefix,
      parsedTextQuery: plan.parsedTextQuery,
      textIndexVersion: plan.textIndexVersion,
      inputStage: {
        stage: 'FETCH',
        inputStage: scan({ ...plan, stage: 'IXSCAN', keysReturned: plan.totalKeysExamined }),
        ...details({ docsExamined: plan.totalDocsExamined, nReturned: plan.nReturned }),
      },
      ...details({ nReturned: plan.nReturned }),
    }
  } else if (plan.stage === 'GEO_NEAR_2D' || plan.stage === 'GEO_NEAR_2DSPHERE') {
    node = {
      stage: plan.stage,
      indexName: plan.indexName,
      keyPattern: plan.keyPattern,
      indexVersion: 2,
      ...details({
        nReturned: plan.nReturned,
        keysExamined: plan.totalKeysExamined,
        docsExamined: plan.totalDocsExamined,
      }),
    }
  } else if (plan.inputStages) {
    node = {
      stage: plan.stage,
      inputStages: plan.inputStages.map(scan),
      ...(plan.sortPattern && { sortPattern: plan.sortPattern }),
      ...details({
        dupsDropped: plan.dupsDropped,
        dupsTested: plan.dupsTested,
        nReturned: plan.keysReturned ?? plan.nReturned,
      }),
    }
  } else if (plan.stage === 'IDHACK' || plan.stage === 'EXPRESS_IXSCAN')
    node = {
      stage: plan.stage,
      ...(plan.stage === 'EXPRESS_IXSCAN' && {
        indexName: plan.indexName,
        keyPattern: plan.keyPattern,
      }),
      ...details({
        nReturned: plan.keysReturned,
        keysExamined: plan.totalKeysExamined,
        docsExamined: plan.totalDocsExamined,
      }),
    }
  else if (plan.stage === 'IXSCAN' || plan.stage === 'DISTINCT_SCAN' || plan.stage === 'COUNT_SCAN')
    node = scan(plan)
  else
    node = {
      stage: plan.stage,
      ...(plan.direction && { direction: plan.direction }),
      ...(plan.stage === 'CLUSTERED_IXSCAN' && {
        minRecord: plan.minRecord,
        maxRecord: plan.maxRecord,
      }),
      ...details({
        docsExamined: plan.totalDocsExamined,
        nReturned: plan.blockingSort?.input ?? plan.nReturned,
      }),
    }
  if (plan.nCounted !== undefined) {
    const counts = details({ nReturned: 0, nCounted: plan.nCounted, nSkipped: plan.nSkipped })
    if (plan.stage === 'RECORD_STORE_FAST_COUNT') return { stage: plan.stage, ...counts }
    const matches = plan.nCounted + plan.nSkipped!
    if (stats && plan.stage === 'COLLSCAN') node.nReturned = matches
    if (plan.stage === 'IXSCAN' && !plan.covered)
      node = {
        stage: 'FETCH',
        inputStage: node,
        ...details({
          docsExamined: plan.totalDocsExamined,
          nReturned: plan.fetchReturned ?? matches,
        }),
      }
    if (plan.subplan)
      node = { stage: 'SUBPLAN', inputStage: node, ...details({ nReturned: matches }) }
    if (!plan.countGroup) return { stage: 'COUNT', inputStage: node, ...counts }
    const { skip, limit, missing } = plan.countGroup
    if (missing || plan.stage === 'EXPRESS_IXSCAN') return node
    if (skip)
      node = {
        stage: 'SKIP',
        skipAmount: skip,
        inputStage: node,
        ...details({ nReturned: plan.nCounted }),
      }
    if (limit)
      node = {
        stage: 'LIMIT',
        limitAmount: limit,
        inputStage: node,
        ...details({ nReturned: plan.nCounted }),
      }
    return { stage: 'GROUP', inputStage: node, ...details({ nReturned: Number(!!plan.nCounted) }) }
  }
  if (
    write ||
    plan.stage === 'CLUSTERED_IXSCAN' ||
    equalityInput ||
    plan.blockingSort ||
    plan.stage === 'TEXT_MATCH' ||
    plan.returnKey ||
    plan.indexBounds ||
    Object.hasOwn(plan.keyPattern ?? {}, '$_path') ||
    Object.values(plan.keyPattern ?? {}).includes('hashed') ||
    plan.distinctKey ||
    plan.projectionStage ||
    plan.skipBeforeFetch ||
    merging ||
    plan.sortBeforeFetch ||
    plan.maxScansToExplodeReached
  ) {
    const steps = optimizeSorts(command.pipeline ?? [])
    let at = 0
    const leading = (op: string) =>
      Object.hasOwn(steps[at] ?? {}, op) ? steps[at++][op] : undefined
    leading('$match')
    const sort = command.sort ?? leading('$sort')
    const skip = command.skip ?? leading('$skip')
    const limit = command.limit ?? leading('$limit')
    const field = plan.distinctProjection ?? plan.distinctKey
    const projection = field
      ? { ...(field !== '_id' && !field.startsWith('_id.') && { _id: 0 }), [field]: 1 }
      : (command.projection ?? leading('$project'))
    const wrap = (stage: string, extra: Doc, nReturned = plan.nReturned) => {
      node = { stage, ...extra, ...details({ nReturned }), inputStage: node }
    }
    const wrapSort = () => {
      const bound = plan.blockingSort?.limit ?? (limit ? Math.abs(limit) + (skip ?? 0) : Infinity)
      const input =
        plan.blockingSort?.input ?? plan.fetchReturned ?? plan.keysReturned ?? plan.nReturned
      const { memLimit, type, ...counters } = plan.sortStats ?? {}
      wrap(
        'SORT',
        {
          sortPattern: plan.blockingSort?.pattern ?? sort,
          ...(plan.sortStats && { memLimit, type, ...details(counters) }),
          ...(Number.isFinite(bound) && { limitAmount: bound }),
        },
        plan.sortStats?.failed ? 0 : Math.min(bound, input),
      )
    }
    if (plan.sortBeforeFetch) wrapSort()
    if (plan.skipBeforeFetch) wrap('SKIP', { skipAmount: skip })
    if (
      plan.fetchAfterMerge ||
      (!merging && !plan.covered && (plan.stage === 'IXSCAN' || plan.stage === 'DISTINCT_SCAN'))
    ) {
      const childDocs = plan.inputStages?.reduce((sum, s) => sum + s.totalDocsExamined, 0) ?? 0
      wrap(
        'FETCH',
        details({ docsExamined: plan.totalDocsExamined - childDocs }),
        plan.fetchReturned ?? (!plan.sortBeforeFetch ? plan.blockingSort?.input : undefined),
      )
    }
    if (plan.inMemorySort && !plan.sortBeforeFetch) wrapSort()
    if (skip && !plan.skipBeforeFetch) wrap('SKIP', { skipAmount: skip })
    if (plan.sortKeyGenerator) wrap('SORT_KEY_GENERATOR', {})
    if (plan.returnKey) wrap('RETURN_KEY', {})
    else if (plan.projectionStage)
      wrap(plan.projectionStage, {
        transformBy:
          command.showRecordId && !Object.hasOwn(projection ?? {}, '$recordId')
            ? { ...projection, $recordId: { $meta: 'recordId' } }
            : projection,
      })
    if (limit && !plan.inMemorySort) wrap('LIMIT', { limitAmount: Math.abs(limit) })
    if (plan.subplan) wrap('SUBPLAN', {})
  }
  return node
}

function graphExpression(value: any): any {
  if (typeof value === 'string' && value.startsWith('$'))
    return value.replace(/^\$\$CURRENT\./, '$')
  if (Array.isArray(value)) return value.map(graphExpression)
  if (!object(value)) return { $const: value }
  const op = Object.keys(value)[0]
  const arg = value[op]
  if (op === '$const' || op === '$literal') return { $const: arg }
  if (op === '$meta') return { $meta: arg }
  if (Object.hasOwn(shorthand, op))
    return {
      $convert: {
        input: graphExpression(Array.isArray(arg) ? arg[0] : arg),
        to: { $const: op === '$toUUID' ? { type: 'binData', subtype: 4 } : shorthand[op] },
        ...(op === '$toString' && { format: { $const: 'auto' } }),
        ...(op === '$toUUID' && { format: { $const: 'uuid' } }),
      },
    }
  if (op === '$cond' && object(arg))
    return { $cond: [arg.if, arg.then, arg.else].map(graphExpression) }
  if (op === '$getField' && (!object(arg) || !Object.hasOwn(arg, 'field')))
    return { $getField: { field: graphExpression(arg), input: '$$CURRENT' } }
  if (op === '$map' || op === '$filter')
    return {
      [op]: {
        input: graphExpression(arg.input),
        as: arg.as ?? 'this',
        ...(op === '$map'
          ? { in: graphExpression(arg.in) }
          : {
              cond: graphExpression(arg.cond),
              ...(arg.limit !== undefined && { limit: graphExpression(arg.limit) }),
            }),
      },
    }
  if (op?.startsWith('$') && !object(arg) && !Array.isArray(arg))
    return { [op]: [graphExpression(arg)] }
  return Object.fromEntries(Object.entries(value).map(([k, v]) => [k, graphExpression(v)]))
}
function graphSpec(spec: Doc) {
  const {
    from,
    as,
    connectToField,
    connectFromField,
    startWith,
    depthField,
    maxDepth,
    restrictSearchWithMatch,
  } = spec
  return {
    from,
    as,
    connectToField,
    connectFromField,
    startWith: graphExpression(startWith),
    ...(depthField !== undefined && { depthField }),
    ...(maxDepth !== undefined && {
      maxDepth:
        maxDepth instanceof Long
          ? maxDepth
          : Number(maxDepth) >= Number(Long.MAX_VALUE)
            ? Long.MAX_VALUE
            : Long.fromNumber(Number(maxDepth)),
    }),
    ...(restrictSearchWithMatch && { restrictSearchWithMatch }),
  }
}

export function unionStage(step: Doc): Doc {
  if (step.$unset) {
    const paths = Array.isArray(step.$unset) ? step.$unset : [step.$unset]
    return { $project: { _id: true, ...Object.fromEntries(paths.map((k: string) => [k, false])) } }
  }
  if (step.$replaceWith) return { $replaceRoot: { newRoot: graphExpression(step.$replaceWith) } }
  if (step.$sample) return { $sample: { size: sampleSize(step.$sample) } }
  if (object(step.$match))
    return {
      $match: Object.fromEntries(
        Object.entries(step.$match).map(([k, v]) => [
          k,
          k.startsWith('$') || object(v) || isRegex(v) ? v : { $eq: v },
        ]),
      ),
    }
  if (object(step.$project)) {
    const fields = Object.entries(step.$project).map(([k, v]) => [
      k,
      typeof v === 'number' || typeof v === 'boolean' ? !!v : graphExpression(v),
    ])
    const project = Object.fromEntries(fields)
    if (!Object.hasOwn(project, '_id') && Object.values(project).some(Boolean)) project._id = true
    return { $project: project }
  }
  if (step.$set || step.$addFields) {
    const op = step.$set ? '$set' : '$addFields'
    return {
      [op]: Object.fromEntries(Object.entries(step[op]).map(([k, v]) => [k, graphExpression(v)])),
    }
  }
  if (step.$unwind)
    return { $unwind: typeof step.$unwind === 'string' ? { path: step.$unwind } : step.$unwind }
  if (step.$sort) return { $sort: { sortKey: step.$sort } }
  if (step.$skip) return { $skip: Long.fromNumber(Number(step.$skip)) }
  if (step.$limit) return { $limit: Long.fromNumber(Number(step.$limit)) }
  return step
}

function inlineStages(
  input: any,
  constant: Doc[] | undefined,
  size: number,
  metrics?: (n: number) => Doc,
) {
  const field = '_tempDocumentsField'
  const path = '$' + field
  const value = constant
    ? { $const: constant }
    : Array.isArray(input)
      ? input.map((v) =>
          object(v) && !Object.keys(v).length ? { $const: {} } : graphExpression(v),
        )
      : graphExpression(input)
  return [
    { $queue: metrics ? [] : [{}], ...metrics?.(1) },
    { $project: { _id: true, [field]: value }, ...metrics?.(1) },
    { $unwind: { path }, ...metrics?.(size) },
    { $replaceRoot: { newRoot: path }, ...metrics?.(size) },
  ]
}

function joinStage(step: Doc, details: LookupStats, plannerOnly: boolean, unwind?: Doc | string) {
  const graph = !!step.$graphLookup
  const spec: Doc = graph ? graphSpec(step.$graphLookup) : { ...step.$lookup }
  if (!spec.pipeline?.length && spec.localField && !Object.keys(spec.let ?? {}).length) {
    delete spec.let
    delete spec.pipeline
  } else if (spec.pipeline) spec.let ??= {}
  if (unwind) {
    const options = typeof unwind === 'string' ? {} : unwind
    spec.unwinding = {
      preserveNullAndEmptyArrays: options.preserveNullAndEmptyArrays ?? false,
      ...(options.includeArrayIndex && { includeArrayIndex: options.includeArrayIndex }),
    }
  }
  return {
    [graph ? '$graphLookup' : '$lookup']: spec,
    ...(!plannerOnly &&
      !graph && {
        totalDocsExamined: Long.fromNumber(details.totalDocsExamined),
        totalKeysExamined: Long.fromNumber(details.totalKeysExamined),
        collectionScans: Long.fromNumber(details.collectionScans),
        indexesUsed: details.indexesUsed,
      }),
    ...(!plannerOnly && {
      nReturned: Long.fromNumber(details.unwound ?? details.nReturned),
      executionTimeMillisEstimate: Long.fromNumber(details.executionTimeMillisEstimate),
    }),
  }
}

function pipelineStages(plan: Plan, planner: boolean): Doc[] {
  const { unionStats, view, ...input } = plan
  const trace = (view?.pipeline ?? plan.sample?.pipeline ?? unionStats)!
  const { cursor, nReturned, stages, inline } = trace
  if (view && !plan.countGroup) {
    delete input.nCounted
    delete input.nSkipped
  }
  const command = { pipeline: cursor }
  const projection = cursor.find((step) => step.$project)
  if (projection) Object.assign(command, { projection: unionStage(projection).$project })
  const dependencies = view?.dependencies ?? plan.sample?.dependencies
  if (dependencies) Object.assign(command, { projection: dependencies })
  input.nReturned = trace.executorReturned
  if (view && input.stage === 'EOF') command.pipeline = []
  function accessPath(stats: boolean): Doc {
    if (view && input.stage === 'EOF') return { stage: 'EOF', ...(stats && { nReturned: 0 }) }
    if (view?.groupInputs) {
      const counts = [...view.groupInputs, input.nReturned]
      let child = tree({ ...input, nReturned: counts[0] }, command, stats, false, true)
      for (const nReturned of counts.slice(1))
        child = { stage: 'GROUP', inputStage: child, ...(stats && { nReturned }) }
      return child
    }
    return tree(input, command, stats, false, true)
  }
  const winning = accessPath(false)
  const queryPlanner = {
    ...(plan.sample?.namespace && { namespace: plan.sample.namespace }),
    ...(view && { namespace: view.namespace, ...(!stages.length && { optimizedPipeline: true }) }),
    winningPlan: winning.stage === 'GROUP' ? { queryPlan: winning } : winning,
    maxScansToExplodeReached: !!input.maxScansToExplodeReached,
  }
  const counts = (rows: number, time = 0) =>
    planner
      ? {}
      : {
          nReturned: Long.fromNumber(rows),
          executionTimeMillisEstimate: Long.fromNumber(time),
        }
  const result: Doc[] = inline
    ? inlineStages(inline.input, inline.constant, nReturned, planner ? undefined : counts)
    : [
        {
          $cursor: {
            queryPlanner,
            ...(!planner && {
              executionStats: {
                nReturned: input.nReturned,
                totalDocsExamined: input.totalDocsExamined,
                totalKeysExamined: input.totalKeysExamined ?? 0,
                executionStages: accessPath(true),
              },
            }),
          },
          ...counts(nReturned),
        },
      ]
  let mergedStage = -1
  for (const [
    i,
    { step, plan: branch, nReturned, executionTimeMillisEstimate, sortStats },
  ] of stages.entries()) {
    if (i === mergedStage) continue
    const metrics = counts(nReturned, executionTimeMillisEstimate)
    const detail = (
      step.$graphLookup ? plan.graphStats : step.$lookup ? plan.lookupStats : undefined
    )?.find((entry) => entry.stage === i)
    if (detail) {
      const unwind = detail.unwound === undefined ? undefined : stages[i + 1]?.step.$unwind
      if (unwind) mergedStage = i + 1
      result.push(joinStage(step, detail, planner, unwind))
    } else if (step.$unionWith !== undefined) {
      const spec = typeof step.$unionWith === 'string' ? { coll: step.$unionWith } : step.$unionWith
      const coll = branch?.unionStats?.collection ?? spec.coll
      const pipeline = branch?.unionStats
        ? pipelineStages(branch, planner)
        : (spec.pipeline ?? []).flatMap((s: Doc) =>
            Object.hasOwn(s, '$documents')
              ? inlineStages(
                  s.$documents,
                  Array.isArray(s.$documents) ? s.$documents : undefined,
                  0,
                )
              : [unionStage(s)],
          )
      result.push({ $unionWith: { ...(coll !== undefined && { coll }), pipeline }, ...metrics })
    } else if (step.$sort) {
      const skip = stages[i + 1]?.step.$skip
      const at = i + (skip !== undefined ? 2 : 1)
      const limit = stages[at]?.step.$limit
      if (limit !== undefined) mergedStage = at
      result.push({
        $sort: {
          sortKey: step.$sort,
          ...(limit !== undefined && { limit: Long.fromNumber(Number(limit) + Number(skip ?? 0)) }),
        },
        ...(!planner &&
          sortStats && {
            totalDataSizeSortedBytesEstimate: sortStats.totalDataSizeSorted,
            usedDisk: sortStats.usedDisk,
            spills: sortStats.spills,
            spilledDataStorageSize: sortStats.spilledDataStorageSize,
          }),
        ...metrics,
      })
    } else if (step.$count) {
      result.push(
        { $group: { _id: { $const: null }, [step.$count]: { $sum: { $const: 1 } } }, ...metrics },
        { $project: { [step.$count]: true, _id: false }, ...metrics },
      )
    } else result.push({ ...unionStage(step), ...metrics })
  }
  return result
}

function cacheFields(plan: Plan) {
  while (plan.stage === 'EQ_LOOKUP' && plan.inputStage) plan = plan.inputStage
  if (!plan.planCacheKey) return {}
  const { queryHash, planCacheKey, planCacheShapeHash, indexFilterSet, rejectedPlans } = plan
  return { queryHash, planCacheKey, planCacheShapeHash, indexFilterSet, rejectedPlans }
}
export function explain(plan: Plan, command: Doc, verbosity?: string): Doc {
  const { queryShapeHash, querySettings, ...physical } = plan
  const result: Doc = explainPlan(physical, command, verbosity)
  if (queryShapeHash) result.queryShapeHash = queryShapeHash
  const planner = result.queryPlanner ?? result.stages?.[0]?.$cursor?.queryPlanner
  if (planner && querySettings) {
    planner.querySettings = querySettings
    if (querySettings.queryFramework === 'sbe' && !planner.winningPlan?.queryPlan)
      planner.winningPlan = { queryPlan: planner.winningPlan }
    result.explainVersion = planner.winningPlan?.queryPlan ? '2' : '1'
  }
  return result
}
function explainPlan(plan: Plan, command: Doc, verbosity?: string) {
  if (plan.stage === 'SHARDED_DATA_DISTRIBUTION')
    return distributionPlan(
      Reflect.get(command, distributionSource),
      command.pipeline.slice(1).map(unionStage),
    )
  if (plan.stage === 'LIST_CLUSTER_CATALOG') {
    const [first, ...rest] = command.pipeline
    const source = catalogPlan(first.$listClusterCatalog)
    const stages = [...source, ...rest.map(unionStage)]
    if (verbosity !== 'queryPlanner') {
      for (const [i, stage] of stages.entries()) {
        const stats = plan.pipelineStats?.[Math.max(0, i - source.length + 1)]
        if (!stats) continue
        if (stage.$lookup && i < source.length)
          Object.assign(stage, {
            totalDocsExamined: Long.ZERO,
            totalKeysExamined: Long.ZERO,
            collectionScans: Long.ZERO,
            indexesUsed: [],
          })
        stage.nReturned = Long.fromNumber(stats.nReturned)
        stage.executionTimeMillisEstimate = Long.fromNumber(stats.executionTimeMillisEstimate)
      }
    }
    return { explainVersion: '1', stages }
  }
  if (plan.stage === 'PLAN_CACHE_STATS') {
    const [, ...rest] = command.pipeline
    const first = rest[0]?.$match
    const steps = [
      { $planCacheStats: { ...(first && { match: first }), allHosts: false } },
      ...rest.slice(first ? 1 : 0),
    ]
    return {
      explainVersion: '1',
      stages: steps.map((step, i) => {
        const stats = plan.pipelineStats?.[i + Number(!!first)]
        return {
          ...(i ? unionStage(step) : step),
          ...(verbosity !== 'queryPlanner' &&
            stats && {
              nReturned: Long.fromNumber(stats.nReturned),
              executionTimeMillisEstimate: Long.fromNumber(stats.executionTimeMillisEstimate),
            }),
        }
      }),
    }
  }

  if (plan.view?.pipeline || plan.sample?.pipeline) {
    const stages = pipelineStages(plan, verbosity === 'queryPlanner')
    const explainVersion =
      stages[0].$cursor.queryPlanner.winningPlan.queryPlan || plan.countGroup?.missing ? '2' : '1'
    return stages.length === 1
      ? { explainVersion, ...stages[0].$cursor }
      : { explainVersion, stages }
  }
  if (plan.unionStats)
    return {
      explainVersion: plan.countGroup && plan.stage !== 'EXPRESS_IXSCAN' ? '2' : '1',
      stages: pipelineStages(plan, verbosity === 'queryPlanner'),
    }
  if (
    plan.sessionOptions ||
    plan.stage === 'QUERY_STATS' ||
    plan.stage === 'LIST_SAMPLED_QUERIES' ||
    plan.stage === 'QUERY_SETTINGS' ||
    plan.stage === 'CURRENT_OP'
  )
    return {
      explainVersion: '1',
      stages: command.pipeline.map((step: Doc, i: number) => {
        const stats = plan.pipelineStats?.[i]
        return {
          ...(i
            ? unionStage(step)
            : plan.stage === 'QUERY_STATS' ||
                plan.stage === 'LIST_SAMPLED_QUERIES' ||
                plan.stage === 'QUERY_SETTINGS' ||
                plan.stage === 'CURRENT_OP'
              ? step
              : { $listLocalSessions: plan.sessionOptions }),
          ...(verbosity !== 'queryPlanner' &&
            stats && {
              nReturned: Long.fromNumber(stats.nReturned),
              executionTimeMillisEstimate: Long.fromNumber(stats.executionTimeMillisEstimate),
            }),
        }
      }),
    }
  if (plan.pipelineStats)
    return {
      stages: command.pipeline.map((stage: Doc, i: number) => ({
        ...stage,
        ...(verbosity !== 'queryPlanner' && plan.pipelineStats?.[i]),
      })),
    }
  if (
    plan.stage === 'EOF' &&
    !plan.graphStats &&
    command.pipeline?.some((step: Doc) => step.$lookup)
  ) {
    const queryPlan = { stage: 'EOF' }
    return {
      explainVersion: '2',
      queryPlanner: { winningPlan: { queryPlan } },
      ...(verbosity !== 'queryPlanner' && {
        executionStats: {
          nReturned: 0,
          totalDocsExamined: 0,
          totalKeysExamined: 0,
          executionStages: queryPlan,
        },
      }),
    }
  }
  const original = command.pipeline
  const equality = plan.stage === 'EQ_LOOKUP'
  const joins = [...(plan.lookupStats ?? []), ...(plan.graphStats ?? [])].sort(
    (a, b) => a.stage - b.stage,
  )
  const ordered = equality || joins.length ? orderJoins(optimizeSorts(original)) : original
  const graph = !!plan.graphStats?.length
  if (!equality && graph) {
    const at = ordered.indexOf(original[joins[0].stage])
    const prefix = ordered.slice(0, at)
    if (plan.graphProjection) prefix.push({ $project: plan.graphProjection })
    command = { ...command, pipeline: prefix }
    plan = { ...plan, nReturned: joins[0].nReturned }
  }
  if (equality) {
    const at = ordered.findIndex((s: Doc) => s.$lookup)
    command = { ...command, pipeline: ordered.slice(0, at) }
    plan = { ...plan, nReturned: plan.joinReturned ?? plan.nReturned }
  }
  if (
    command.find &&
    plan.stage === 'IXSCAN' &&
    plan.indexName === '_id_' &&
    !command.hint &&
    !command.returnKey &&
    !command.showRecordId &&
    !command.skip &&
    !command.projection &&
    idEquality(command.filter ?? {})
  )
    plan = { ...plan, stage: 'EXPRESS_IXSCAN' }
  const winning = tree(plan, command, false, false, graph)
  const executionStages = tree(plan, command, true, false, graph)
  let trial = plan.trialStats?.[0]?.executionStages
  for (
    let node: Doc | undefined = winning, executed: Doc | undefined = executionStages;
    trial && node && executed && trial.stage === node.stage;
    node = node.inputStage, executed = executed.inputStage, trial = trial.inputStage
  ) {
    if (trial.filter) node.filter = executed.filter = trial.filter
  }
  if (plan.isCached !== undefined) winning.isCached = plan.isCached
  if (plan.sessionFilter && Object.keys(plan.sessionFilter).length)
    winning.filter = plan.sessionFilter
  const cursor = {
    queryPlanner: {
      ...cacheFields(plan),
      winningPlan: equality || winning.stage === 'GROUP' ? { queryPlan: winning } : winning,
      maxScansToExplodeReached: !!plan.maxScansToExplodeReached,
    },
    executionStats: {
      ...plan,
      executionStages,
      ...(plan.sortStats && { executionSuccess: !plan.sortStats.failed }),
      ...(plan.sortStats?.failed && {
        failed: true,
        errorCode: 292,
        errorMessage: sortMessage(plan.sortStats.memLimit),
        nReturned: 0,
      }),
      ...(verbosity === 'allPlansExecution' && { allPlansExecution: plan.trialStats ?? [] }),
    },
  }

  for (const key of ['trialStats', 'sortStats', 'isCached', ...Object.keys(cacheFields(plan))])
    Reflect.deleteProperty(cursor.executionStats, key)
  const plannerOnly = verbosity === 'queryPlanner'
  const result = plannerOnly ? { queryPlanner: cursor.queryPlanner } : cursor
  if (equality || joins.length) {
    const first = equality
      ? ordered.length - (plan.joinTail?.length ?? 0)
      : ordered.indexOf(original[joins[0].stage])
    const stages: Doc[] = []
    for (let i = first; i < ordered.length; i++) {
      const step = ordered[i]
      const details = joins.find((entry) => original[entry.stage] === step)
      if (!details) {
        const stats = plan.joinTail?.[i - (ordered.length - (plan.joinTail?.length ?? 0))]
        let explained = step
        if (graph && object(step.$match)) {
          explained = {
            $match: Object.fromEntries(
              Object.entries(step.$match).map(([k, v]) => [
                k,
                k.startsWith('$') || object(v) || isRegex(v) ? v : { $eq: v },
              ]),
            ),
          }
        }
        if (
          graph &&
          object(step.$project) &&
          Object.values(step.$project).every((v) => [true, false, 0, 1].includes(v as number))
        ) {
          explained = {
            $project: Object.fromEntries(
              Object.entries({ _id: true, ...step.$project }).map(([k, v]) => [k, !!v]),
            ),
          }
        }
        stages.push(
          !plannerOnly && stats
            ? {
                ...explained,
                nReturned: Long.fromNumber(stats.nReturned),
                executionTimeMillisEstimate: Long.fromNumber(stats.executionTimeMillisEstimate),
              }
            : explained,
        )
        continue
      }
      const unwind = details.unwound === undefined ? undefined : ordered[++i].$unwind
      stages.push(joinStage(step, details, plannerOnly, unwind))
    }
    delete cursor.executionStats.graphProjection
    delete cursor.executionStats.graphStats
    delete cursor.executionStats.lookupStats
    delete cursor.executionStats.joinReturned
    delete cursor.executionStats.joinTail
    if (!equality) cursor.executionStats.nReturned = joins[0].nReturned
    if (equality) {
      delete cursor.executionStats.inputStage
      if (!stages.length) return { explainVersion: '2', ...result }
    }
    return {
      explainVersion: equality ? '2' : '1',
      stages: [
        {
          $cursor: result,
          ...(graph &&
            !plannerOnly && {
              nReturned: Long.fromNumber(cursor.executionStats.nReturned),
              executionTimeMillisEstimate: Long.ZERO,
            }),
        },
        ...stages,
      ],
    }
  }
  const group = plan.countGroup
  if (!group) return result
  const stages: Doc[] = command.pipeline
  const i = stages.findIndex((s) => Object.hasOwn(s, '$group') || Object.hasOwn(s, '$count'))
  const tail: Doc[] = []
  const nReturned = Number(!!plan.nCounted)
  cursor.executionStats.nReturned = nReturned
  if (plan.stage === 'EXPRESS_IXSCAN') {
    tail.push({
      $group: group.field ? { _id: null, [group.field]: { $sum: 1 } } : stages[i].$group,
      nReturned,
    })
  }
  if (group.field) tail.push({ $project: { [group.field]: true, _id: false }, nReturned })
  tail.push(...stages.slice(i + 1))
  return tail.length ? { stages: [{ $cursor: cursor, nReturned }, ...tail] } : cursor
}

export interface ModifyPlan {
  plan: Plan
  remove: boolean
  image: boolean
  many: boolean
  after: boolean
  express?: boolean
  projection?: Doc
  sort?: Sort
  matched: number
  modified: number
  upserted: number
  returned: number
  error?: MongoError
}

function writeStage(result: ModifyPlan): WritePlan['stage'] {
  if (result.plan.stage === 'EOF') return 'EOF'
  if (result.express) return result.remove ? 'EXPRESS_DELETE' : 'EXPRESS_UPDATE'
  if (!result.remove) return 'UPDATE'
  return result.many ? 'BATCHED_DELETE' : 'DELETE'
}

export interface WritePlan {
  stage: 'EOF' | 'EXPRESS_DELETE' | 'EXPRESS_UPDATE' | 'UPDATE' | 'BATCHED_DELETE' | 'DELETE'
  input: Plan
  executionSuccess: boolean
  errorCode?: number
  errorMessage?: string
  totalDocsExamined: number
  totalKeysExamined: number
  nMatched: number
  nWouldModify: number
  nWouldDelete: number
  nWouldUpsert: number
}

function execution(result: ModifyPlan) {
  const { plan, error } = result
  return {
    executionSuccess: !error,
    ...(error && { errorCode: error.code, errorMessage: error.message }),
    totalKeysExamined: plan.totalKeysExamined ?? 0,
    totalDocsExamined: plan.totalDocsExamined,
  }
}

export function writeSummary(result: ModifyPlan): WritePlan {
  return {
    stage: writeStage(result),
    input: clone(result.plan),
    ...execution(result),
    nMatched: result.matched,
    nWouldModify: result.modified,
    nWouldDelete: result.remove ? result.matched : 0,
    nWouldUpsert: result.upserted,
  }
}

export function explainModification(result: ModifyPlan, verbosity: string) {
  const { plan, remove, projection, sort, matched, modified, upserted, returned } = result
  const docs = plan.totalDocsExamined,
    keys = plan.totalKeysExamined ?? 0
  function stages(stats: boolean): Doc {
    if (plan.stage === 'EOF')
      return { isCached: false, stage: 'EOF', ...(stats && { nReturned: 0 }) }
    if (result.express)
      return {
        isCached: false,
        stage: writeStage(result),
        keyPattern: '{ _id: 1 }',
        indexName: plan.indexName,
        ...(stats && {
          nReturned: returned,
          keysExamined: keys,
          docsExamined: docs,
          nWouldModify: modified,
          nWouldDelete: remove ? matched : 0,
          nWouldUpsert: upserted,
        }),
      }
    const inputStage = tree(
      plan,
      { sort, limit: sort && !result.many && plan.stage !== 'IDHACK' ? 1 : 0 },
      stats,
      true,
    )
    const counts = remove
      ? { nWouldDelete: matched }
      : { nMatched: matched, nWouldModify: modified, nWouldUpsert: upserted }
    const image = result.image ? matched + (upserted && result.after ? 1 : 0) : 0
    const write = {
      stage: writeStage(result),
      ...(stats && { nReturned: image, ...counts }),
      inputStage,
    }
    return {
      isCached: false,
      ...(projection
        ? {
            stage: 'PROJECTION_DEFAULT',
            transformBy: projection,
            ...(stats && { nReturned: returned }),
            inputStage: write,
          }
        : write),
    }
  }
  return {
    queryPlanner: { ...cacheFields(result.plan), winningPlan: stages(false) },
    ...(verbosity !== 'queryPlanner' && {
      executionStats: {
        ...execution(result),
        nReturned: returned,
        executionStages: stages(true),
        ...(verbosity === 'allPlansExecution' && { allPlansExecution: [] }),
      },
    }),
  }
}
