import { double } from './expressions/arithmetic.js'
import { check, object, type Doc } from './values.js'

export type MetadataReader = (row: Doc) => any
export type MetadataProvider = (kind: string, path?: string) => MetadataReader
export const textMetadata = Symbol('textMetadata')
export const randomMetadata = Symbol('randomMetadata')
export const geoMetadata = Symbol('geoMetadata')
export const metadataProvider = Symbol('query metadata')

// Redaction stops text score dependency analysis. A score requested by an
// earlier stage stays attached to the document as it passes through the policy.
export function planTextScore(vars: Doc, stages: Doc[]) {
  if (!Reflect.has(vars, textMetadata)) return
  function requestsScore(value: any): boolean {
    if (Array.isArray(value)) return value.some(requestsScore)
    if (!object(value) || Object.hasOwn(value, '$literal') || Object.hasOwn(value, '$const'))
      return false
    return value.$meta === 'textScore' || Object.values(value).some(requestsScore)
  }
  const at = stages.findIndex((stage) => object(stage) && Object.hasOwn(stage, '$redact'))
  if (at >= 0 && !stages.slice(0, at).some(requestsScore))
    Reflect.set(vars, textMetadata, new WeakMap())
}

// Row-preserving stages can replace a document or expand it into several.
// Keep query metadata out of the BSON fields and discard it at grouping stages.
export function carryMetadata(vars: Doc, input: Doc, output: Doc): Doc {
  if (input === output) return output
  const sources = Reflect.get(vars, textMetadata) ?? Reflect.get(vars, geoMetadata)
  const random = Reflect.get(vars, randomMetadata)
  // Constant replacements may share an object across several documents.
  if (sources?.has(output) || random?.has(output)) output = { ...output }
  if (sources?.has(input)) sources.set(output, sources.get(input))
  if (random?.has(input)) random.set(output, random.get(input))
  return output
}

const searchFields = new Set([
  'searchScore',
  'searchHighlights',
  'searchScoreDetails',
  'vectorSearchScore',
  'searchSequenceToken',
])
const optional = new Set(['timeseriesBucketMinTime', 'timeseriesBucketMaxTime', 'randVal'])
const queryFields = new Set(['recordId', 'indexKey', 'sortKey'])

export function documentMetadata(kind: string) {
  return (
    optional.has(kind) ||
    queryFields.has(kind) ||
    kind === 'textScore' ||
    kind === 'geoNearDistance' ||
    kind === 'geoNearPoint'
  )
}

export function readMetadata(vars: Doc, kind: string, path?: string): MetadataReader {
  check(typeof kind === 'string', '$meta requires a string', 17307)
  if (kind === 'geoNearDistance' || kind === 'geoNearPoint') {
    const sources = Reflect.get(vars, geoMetadata)
    check(sources, 'Query metadata is unavailable', 40218)
    return (row) => {
      const geo = sources.get(row)?.geo
      return geo && (kind === 'geoNearDistance' ? double(geo.distance) : geo.location)
    }
  }
  if (kind === 'textScore') {
    const sources = Reflect.get(vars, textMetadata)
    check(sources, 'Query metadata is unavailable', 40218)
    return (row) => {
      const score = sources.get(row)?.score
      return score === undefined ? undefined : double(score)
    }
  }
  if (kind === 'randVal')
    return (row) => {
      const score = Reflect.get(vars, randomMetadata)?.get(row)
      return score === undefined ? undefined : double(score)
    }
  if (optional.has(kind) || searchFields.has(kind)) return () => undefined
  check(queryFields.has(kind), 'Unsupported metadata field', 17308)
  const provider: MetadataProvider | undefined = Reflect.get(vars, metadataProvider)
  if (provider) return provider(kind, path)
  return kind === 'sortKey' ? () => [] : () => undefined
}
