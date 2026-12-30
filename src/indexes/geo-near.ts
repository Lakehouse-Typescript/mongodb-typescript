import { planningTable } from '../commands/api-index.js'
import { double } from '../expressions/arithmetic.js'
import { aggregationPath, writePath } from '../aggregation/aggregation-path.js'
import { constant, truth, validateExpression } from '../expressions/expressions.js'
import { geoMetadata } from '../metadata.js'
import { closest, geoFilter, origin, type Near } from './geo-query.js'
import { spatialRead } from './geo-plan.js'
import { compile } from '../query/query.js'
import { metadataPath } from '../timeseries/timeseries.js'
import { resolveHint, type Table, type Plan } from './indexes.js'
import type { QueryOptions } from '../query/options.js'
import { check, fail, MongoError, numeric, object, type Doc } from '../values.js'
import { recordRead, now } from '../metrics.js'

function evaluate(value: any, vars: Doc, code: number) {
  validateExpression(value, vars)
  try {
    return constant(value, vars)
  } catch (e) {
    if (e instanceof MongoError && e.code === 9) fail(code, 'Expected a constant expression')
    throw e
  }
}
function options(spec: any, vars: Doc, checking: boolean) {
  check(object(spec), 'Expected $geoNear options', 10065)
  for (const key of Object.keys(spec)) {
    check(key !== 'start', 'Invalid start option', 50856)
    check(key !== 'num', 'Use a limit stage', 50857)
    check(key !== 'limit', 'Use a limit stage', 50858)
    check(
      [
        'near',
        'distanceField',
        'distanceMultiplier',
        'includeLocs',
        'query',
        'key',
        'minDistance',
        'maxDistance',
        'spherical',
        'uniqueDocs',
      ].includes(key),
      'Unknown $geoNear option ' + key,
    )
  }
  check(Object.hasOwn(spec, 'near'), 'Expected near', 5860400)
  check(Object.hasOwn(spec, 'distanceField'), 'Expected distanceField', 25278)
  check(typeof spec.distanceField === 'string', 'Expected a distance field name', 16606)
  const field = aggregationPath(spec.distanceField, vars)
  check(
    spec.includeLocs === undefined || typeof spec.includeLocs === 'string',
    'Expected a location field name',
    16607,
  )
  const location =
    spec.includeLocs === undefined ? undefined : aggregationPath(spec.includeLocs, vars)
  check(spec.key === undefined || typeof spec.key === 'string', 'Expected an index field name', 14)
  check(spec.key !== '', 'Empty index field')
  if (spec.key) aggregationPath(spec.key, vars)
  check(spec.query === undefined || object(spec.query), 'Expected a query', 14)
  check(!geoFilter(spec.query ?? {})?.near, 'Too many near expressions')
  const match = compile(spec.query, vars)
  const multiplier = spec.distanceMultiplier === undefined ? 1 : spec.distanceMultiplier
  check(numeric(multiplier), 'Expected a numeric multiplier', 14)
  check(Number(multiplier) >= 0, 'Negative distance multiplier')
  const opt = (key: string, fallback: number) => {
    if (spec[key] === undefined) return fallback
    const n = evaluate(spec[key], vars, key === 'minDistance' ? 7555701 : 7555702)
    check(numeric(n), 'Expected a numeric distance', 14)
    check(Number(n) >= 0, 'Expected a nonnegative distance')
    return Number(n)
  }
  if (checking) {
    validateExpression(spec.near, vars)
    return
  }
  const value = evaluate(spec.near, vars, 5860402)
  check(object(value) || Array.isArray(value), 'Expected a point for near', 5860401)
  const near: Near = {
    ...origin(value, truth(spec.spherical)),
    min: opt('minDistance', 0),
    max: opt('maxDistance', Infinity),
  }
  return { near, match, multiplier: Number(multiplier), field, location }
}
function geoPath(t: Table) {
  const geo = [...t.indexes.values()].filter((i) => i.geo && !i.spec.hidden)
  const flat = geo.filter((i) => i.geo!.kind === '2d')
  const choices = flat.length ? flat : geo
  check(
    choices.length === 1 && choices[0].geo!.columns.length === 1,
    'Expected a single geospatial index',
    27,
  )
  const index = choices[0]
  return index.pattern.paths[index.geo!.columns[0]]
}

export function geoNear(
  t: Table | undefined,
  spec: Doc,
  vars: Doc,
  settings: QueryOptions = {},
  limit = 0,
  checking = false,
) {
  const args = options(spec, vars, checking)
  const plan: Plan = { stage: 'COLLSCAN', nReturned: 0, totalDocsExamined: 0, totalKeysExamined: 0 }
  const rows: Doc[] = []
  const sources =
    Reflect.get(vars, geoMetadata) ??
    new WeakMap<Doc, { geo: { distance: number; location: any } }>()
  Reflect.set(vars, geoMetadata, sources)
  if (!args) return { rows, plan }
  check(t, 'Collection not found', 26)
  check(!t.options.viewOn, '$geoNear must be first after view expansion', 40603)
  const { near, field, match, multiplier, location } = args
  if (t.series) {
    check(spec.key, 'Time-series $geoNear requires a key', 5892921)
    check(spec.query === undefined, 'Use $match for time-series queries', 1938439)
  }
  t = planningTable(t, vars)
  const path = spec.key ?? geoPath(t)
  const metric = t.series && !metadataPath(path, t.options.timeseries?.metaField)
  if (metric) check(!location, 'Time-series metrics do not support includeLocs', 5860208)
  const emit = (row: Doc, geo: { distance: number; location: any }) => {
    let result = writePath(row, field, double(geo.distance * multiplier))
    if (location) result = writePath(result, location, geo.location)
    sources.set(result, { geo })
    rows.push(result)
  }
  const { forced, natural } = resolveHint(t, settings.hint)
  check(natural === undefined, 'Near requires a geospatial index', 291)
  if (
    metric &&
    !Array.from(t.indexes.values()).some(
      (i) => !i.spec.hidden && i.geo && i.spec.key[path] === '2dsphere' && near.spherical,
    )
  ) {
    for (const row of t.docs.values()) {
      plan.totalDocsExamined++
      const geo = closest(row, path, near)
      if (geo) emit(row, geo)
    }
    rows.sort((a, b) => sources.get(a)!.geo.distance - sources.get(b)!.geo.distance)
    if (limit && rows.length > limit) rows.length = limit
    plan.nReturned = rows.length
    return { rows, plan }
  }
  const input = spatialRead(t, { path, near, filter: spec.query ?? {} }, forced, match, vars, {
    limit,
  })!
  for (const row of input.rows) emit(row, input.metadata.sources.get(row)!.geo!)
  return { rows, plan: input.plan }
}
export function joinedNear(
  t: Table | undefined,
  spec: Doc,
  scope: Doc,
  checking: boolean,
  explain: boolean,
) {
  const start = now()
  const result = geoNear(t, spec, scope, {}, 0, checking)
  if (!checking && !explain) recordRead(t, start, result.plan)
  return result.rows
}
