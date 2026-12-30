import { check, object, MongoError } from '../values.js'

const unstableStages = new Set([
  '$currentOp',
  '$indexStats',
  '$planCacheStats',
  '$listSessions',
  '$listLocalSessions',
  '$listClusterCatalog',
  '$listSampledQueries',
  '$queryStats',
  '$querySettings',
  '$fill',
  '$search',
  '$searchMeta',
  '$vectorSearch',
  '$listSearchIndexes',
  '$changeStreamSplitLargeEvent',
])

const unstableMetadata = new Set([
  'indexKey',
  'textScore',
  'searchScore',
  'searchHighlights',
  'searchSequenceToken',
])

// Only expression and sort positions interpret $meta. A literal object in a
// predicate, a $documents stage or a write payload may contain the same keys.
export class ApiExpressionError extends MongoError {
  constructor(stage?: string) {
    const prefix =
      stage && ['$project', '$set', '$addFields'].includes(stage)
        ? 'Invalid ' + stage + ' :: caused by :: '
        : ''
    super(323, prefix + 'Provided apiStrict is true with an unstable parameter')
  }
}
export function strictExpression(value: unknown, stage?: string): void {
  if (Array.isArray(value)) return value.forEach((item) => strictExpression(item, stage))
  if (!object(value) || Object.hasOwn(value, '$literal') || Object.hasOwn(value, '$const')) return
  if (unstableMetadata.has(value.$meta)) throw new ApiExpressionError(stage)
  for (const child of Object.values(value)) strictExpression(child, stage)
}

export function strictFilter(filter: unknown) {
  if (!object(filter)) return
  strictExpression(filter.$expr)
  for (const key of ['$or', '$and', '$nor'])
    if (Array.isArray(filter[key])) filter[key].forEach(strictFilter)
}

const expressionStages = new Set([
  '$project',
  '$addFields',
  '$set',
  '$group',
  '$sort',
  '$sortByCount',
  '$setWindowFields',
  '$redact',
  '$replaceRoot',
  '$replaceWith',
  '$bucket',
  '$bucketAuto',
])

export function strictPipeline(pipeline: unknown, version = '1') {
  if (!Array.isArray(pipeline)) return
  for (const stage of pipeline) {
    if (!object(stage)) continue
    const key = Object.keys(stage)[0]
    if (version === '1')
      check(
        !unstableStages.has(key),
        key + " is not allowed with 'apiStrict: true' in API Version 1",
        323,
      )
    const value = stage[key]
    if (expressionStages.has(key)) strictExpression(value, key)
    if (!object(value)) continue
    if (key === '$match') strictFilter(value)
    if (key === '$geoNear') strictFilter(value.query)
    if (key === '$lookup') strictExpression(value.let)
    if (key === '$graphLookup') strictExpression(value.startWith)
    if (version === '1' && key === '$collStats')
      check(
        !['storageStats', 'latencyStats', 'queryExecStats'].some((k) => Object.hasOwn(value, k)),
        "only the 'count' option to $collStats is supported in API Version 1",
        323,
      )
    if (version === '1' && key === '$changeStream')
      check(
        !Object.hasOwn(value, 'showExpandedEvents'),
        'showExpandedEvents is outside API version 1',
        323,
      )
    if (key === '$lookup' || key === '$unionWith') strictPipeline(value.pipeline, version)
    if (key === '$facet') for (const branch of Object.values(value)) strictPipeline(branch, version)
  }
}
