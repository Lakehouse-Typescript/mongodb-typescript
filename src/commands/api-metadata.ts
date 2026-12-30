import { unstableIndex } from './api-index.js'
import { ApiExpressionError, strictPipeline } from './api-pipeline.js'
import { calculateObjectSize } from '../bson/bson.js'
import type { CreateOptions, IndexSpec, State } from '../indexes/indexes.js'
import { maxDocumentSize } from '../limits.js'
import { byteLength } from '../bson/utf8.js'
import { check, object } from '../values.js'

export interface ValidateDBMetadataOptions {
  apiParameters: { version: string; strict?: boolean; deprecationErrors?: boolean }
  db?: string
  collection?: string
}
export interface ApiVersionError {
  ns: string
  code: number
  codeName: string
  errmsg: string
  shard?: string
}
export interface ValidateDBMetadataResult {
  apiVersionErrors: ApiVersionError[]
  hasMoreErrors?: true
}

export const routedMetadata = Symbol('routedMetadata')

export function metadataOptions(input: unknown): ValidateDBMetadataOptions {
  check(object(input), 'Expected metadata validation options', 14)
  for (const key of Object.keys(input))
    check(
      ['apiParameters', 'db', 'collection'].includes(key),
      'Unknown validation option ' + key,
      40415,
    )
  const { apiParameters, db, collection } = input
  check(apiParameters != null, 'Missing apiParameters', 40414)
  check(object(apiParameters), 'Expected apiParameters document', 14)
  for (const key of Object.keys(apiParameters)) {
    if (key === 'version') continue
    check(key === 'strict' || key === 'deprecationErrors', 'Unknown API option ' + key, 40415)
    check(typeof apiParameters[key] === 'boolean', 'Expected boolean ' + key, 14)
  }
  const { version, strict, deprecationErrors } = apiParameters
  check(version != null, 'Missing apiParameters.version', 40414)
  check(typeof version === 'string', 'Expected API version string', 14)
  if (db != null) {
    check(typeof db === 'string', 'Expected a database name', 14)
    check(db.length, 'Expected a non-empty database name', 28539)
    check(byteLength(db) <= 63 && !/[.\0]/.test(db), 'Invalid database name', 73)
    check(!/[/\\ "]/.test(db), 'Invalid database name', 13280)
  }
  check(collection == null || typeof collection === 'string', 'Expected a collection name', 14)
  return {
    apiParameters: {
      version,
      ...(strict !== undefined && { strict }),
      ...(deprecationErrors !== undefined && { deprecationErrors }),
    },
    ...(db != null && { db }),
    ...(collection != null && { collection }),
  }
}

function apiError(ns: string, errmsg: string): ApiVersionError {
  return { ns, code: 323, codeName: 'APIStrictError', errmsg }
}
export function indexError(ns: string, name: string) {
  return apiError(ns, 'The index with name ' + name + ' is not allowed in API version 1.')
}

class Report {
  readonly result: ValidateDBMetadataResult = { apiVersionErrors: [] }
  #bytes = 0
  append(error: ApiVersionError) {
    // Include the BSON array key and reserve room for the command envelope.
    this.#bytes += calculateObjectSize(error) + 15
    if (this.#bytes >= maxDocumentSize) {
      this.result.hasMoreErrors = true
      return false
    }
    this.result.apiVersionErrors.push(error)
    return true
  }
}

// The live catalog and a pinned storage snapshot expose the same definitions.
// Validation only needs index specifications and view pipelines.
interface Definition {
  name: string
  options: CreateOptions
  indexes: IndexSpec[]
}
export function* metadataCatalog(
  roots: Iterable<[string, State]>,
  options: ValidateDBMetadataOptions,
) {
  for (const [name, state] of roots) {
    if (options.db !== undefined && name !== options.db) continue
    const tables = []
    for (const [coll, t] of state) {
      if (
        options.collection !== undefined &&
        options.collection !== coll &&
        !(t.series && options.collection === 'system.buckets.' + coll)
      )
        continue
      tables.push({
        name: coll,
        options: t.options,
        indexes: Array.from(t.indexes.values(), (i) => i.spec),
      })
    }
    yield { name, tables }
  }
}

export function validateMetadata(
  databases: Iterable<{ name: string; tables: Definition[] }>,
  { apiParameters, db, collection }: ValidateDBMetadataOptions,
): ValidateDBMetadataResult {
  const report = new Report()
  for (const { name, tables } of databases) {
    if (db !== undefined && name !== db) continue
    if (collection !== undefined)
      check(
        collection.length && !collection.startsWith('.') && !collection.includes('\0'),
        'Invalid collection name',
        73,
      )
    if (!apiParameters.strict) continue
    // MongoDB checks a view's own pipeline before examining collection indexes.
    for (const table of tables) {
      if (table.options.viewOn == null || (collection !== undefined && collection !== table.name))
        continue
      try {
        strictPipeline(table.options.pipeline, apiParameters.version)
      } catch (e) {
        if (!(e instanceof ApiExpressionError)) throw e
        if (!report.append(apiError(name + '.' + table.name, e.message))) return report.result
      }
    }
    if (apiParameters.version !== '1') continue
    for (const table of tables) {
      if (table.options.viewOn != null) continue
      const coll = (table.options.timeseries ? 'system.buckets.' : '') + table.name
      if (collection !== undefined && coll !== collection) continue
      for (const spec of table.indexes)
        if (unstableIndex(spec) && !report.append(indexError(name + '.' + coll, spec.name)))
          return report.result
    }
  }
  return report.result
}

export function mergeMetadata(
  parts: [string, ValidateDBMetadataResult][],
  copies: Iterable<ApiVersionError>,
) {
  const report = new Report()
  for (const [shard, result] of parts) {
    for (const entry of result.apiVersionErrors)
      if (!report.append({ shard, ...entry })) return report.result
    if (result.hasMoreErrors) {
      report.result.hasMoreErrors = true
      break
    }
  }
  if (!report.result.hasMoreErrors) for (const entry of copies) if (!report.append(entry)) break
  return report.result
}
