import { catalogPlan } from '../catalog/catalog-plan.js'
import { defaultPipelineLength, pipelineLimit } from './aggregation-memory.js'
import { constantOperand } from '../expressions/expressions.js'
import { knownStage } from '../transform.js'
import { check, fail, object, type Doc } from '../values.js'

const maxDepth = 20
export function checkPipelineDepth(depth: number) {
  check(
    depth <= maxDepth,
    'Maximum number of nested sub-pipelines exceeded. Limit is ' + maxDepth,
    232,
  )
}
function checkLength(length: number, limit: number, parsed: boolean) {
  if (length <= limit) return
  const message = 'Pipeline length must be no longer than ' + limit + ' stages'
  if (parsed) fail(5054701, message)
  fail(7749501, message + '.')
}

// Computed partitions add a temporary field before sorting and remove
// it after the window. A constant partition needs only the requested sort.
function windowWidth(partition: unknown, sort: unknown) {
  if (constantOperand(partition)) return object(sort) && Object.keys(sort).length ? 2 : 1
  if (
    typeof partition === 'string' &&
    (/^\$[^$]/.test(partition) || /^\$\$(ROOT|CURRENT)\./.test(partition))
  )
    return 2
  return 4
}
function stageWidth(op: string, spec: any) {
  switch (op) {
    case '$count':
    case '$bucket':
    case '$sortByCount':
    case '$densify':
      return 2
    case '$shardedDataDistribution':
      return 7
    case '$listClusterCatalog':
      return catalogPlan(spec ?? {}).length
    case '$documents':
      return 4
    case '$setWindowFields':
      return windowWidth(spec?.partitionBy, spec?.sortBy)
    case '$fill': {
      if (!object(spec?.output)) return 1
      const fields = Object.values(spec.output)
      if (!fields.some((f) => object(f) && Object.hasOwn(f, 'method'))) return 1
      const computed = Array.isArray(spec.partitionByFields) && spec.partitionByFields.length
      const width = computed ? 4 : windowWidth(spec.partitionBy, spec.sortBy)
      return width + Number(fields.some((f) => object(f) && Object.hasOwn(f, 'value')))
    }
    default:
      return 1
  }
}
const sources = new Set([
  '$changeStream',
  '$listSampledQueries',
  '$querySettings',
  '$listClusterCatalog',
  '$listLocalSessions',
  '$listSessions',
  '$currentOp',
  '$shardedDataDistribution',
  '$queryStats',
])
export function recognizedStage(name: string) {
  return knownStage(name) || sources.has(name)
}
interface Options {
  depth?: number
  extra?: number
  resolved?: boolean
}
// Check the submitted pipeline before optimizations can absorb stages or
// stop execution early. Each foreign pipeline and facet gets its own count.
export function checkPipeline(stages: Doc[], vars: Doc, options: Options = {}) {
  const limit = Reflect.get(vars, pipelineLimit) ?? defaultPipelineLength
  function visit(steps: Doc[], depth: number, facet: boolean, extra = 0, resolved = false) {
    checkPipelineDepth(depth)
    if (!resolved && steps.length + extra > limit) {
      // The lightweight command parser checks stage names first.
      for (const step of steps) {
        check(object(step) && Object.keys(step).length === 1, 'Expected one pipeline stage', 40323)
        const op = Object.keys(step)[0]
        check(recognizedStage(op), 'Unrecognized pipeline stage name: ' + op, 40324)
      }
      checkLength(steps.length + extra, limit, false)
    }
    let expanded = extra
    for (const stage of steps) {
      if (!object(stage)) continue
      const op = Object.keys(stage)[0],
        spec = stage[op]
      expanded += stageWidth(op, spec)
      if (op === '$lookup' || op === '$unionWith' || op === '$graphLookup') {
        checkPipelineDepth(depth + 1)
        if (op !== '$graphLookup' && Array.isArray(spec?.pipeline))
          visit(spec.pipeline, depth + 1, facet)
      } else if (op === '$facet' && object(spec)) {
        check(!facet, 'Invalid stage in $facet', 40600)
        for (const branch of Object.values(spec))
          if (Array.isArray(branch)) visit(branch, depth, true)
      }
    }
    checkLength(expanded, limit, true)
  }
  visit(stages, options.depth ?? 0, false, options.extra, options.resolved)
}

export function checkStreamLength(length: number, options: Doc, limit = defaultPipelineLength) {
  checkLength(length + 1, limit, false)
  // Oplog match, transaction unwind, transformation, invalidate and resume
  // checks are present for every stream. Other stages depend on its options.
  let expanded = length + 5
  if (!options.showExpandedEvents) expanded++
  if (options.fullDocumentBeforeChange && options.fullDocumentBeforeChange !== 'off') expanded++
  if (options.fullDocument && options.fullDocument !== 'default') expanded++
  const resume = options.resumeAfter ?? options.startAfter
  if (typeof resume?._data === 'string' && !resume._data.endsWith(':0')) expanded++
  checkLength(expanded, limit, true)
}
