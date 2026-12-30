import { check, fail, type Doc } from './values.js'
import { serialize, deserialize } from './bson/bson.js'

export const maxDocumentSize = 16 * 1024 * 1024
// Internal BSON objects can also carry command fields around a document.
export const maxInternalSize = maxDocumentSize + 16 * 1024

export function checkInternalSize(bytes: number) {
  check(bytes <= maxInternalSize, 'BSON object exceeds the internal size limit', 10334)
}

export function resultDepth(limit: number, prefix = 0) {
  return {
    limit: limit - prefix,
    kind: 'result' as const,
    overflow: () =>
      fail(
        15,
        'cannot convert document to BSON because it exceeds the limit of ' +
          limit +
          ' levels of nesting',
      ),
  }
}

export function copyResult(row: Doc, depth: ReturnType<typeof resultDepth>) {
  const bytes = serialize(row, {}, depth)
  return deserialize(bytes, { promoteLongs: false, preserveDoubles: 'integral' })
}
export function writeDepth(limit: number, update: boolean, wrapper = 0) {
  return {
    limit: limit + wrapper,
    kind: 'storage' as const,
    overflow: () =>
      fail(
        15,
        update
          ? 'Document exceeds maximum nesting depth of ' + limit
          : 'cannot insert document because it exceeds ' + limit + ' levels of nesting',
      ),
  }
}
