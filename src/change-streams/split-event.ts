import { calculateObjectSize } from '../bson/bson.js'
import type { ResumeToken } from './changes.js'
import { maxInternalSize } from '../limits.js'
import { check, compare, MongoError, object, put, type Doc } from '../values.js'

export const splitStage = '$changeStreamSplitLargeEvent'

export function validateSplit(spec: unknown) {
  check(
    object(spec) && Object.keys(spec).length === 0,
    splitStage + ' expects an empty document',
    7182800,
  )
}

export function fatalStreamError(message: string): never {
  throw new MongoError(280, message, {
    codeName: 'ChangeStreamFatalError',
    errorLabels: ['NonResumableChangeStreamError'],
  })
}

// Reserve 8 KiB for the response envelope and account for the original
// post-batch token separately. Tokens may vary in size from one event to another.
export function splitEvent(row: Doc, bytes: number, token: ResumeToken) {
  const budget = maxInternalSize - 8192 - calculateObjectSize(token)
  if (bytes <= budget) return

  // Measure entire top-level BSON elements, including the type and field name.
  // The field name is a binary tie breaker, independent of the watch collation.
  const fields = Object.keys(row)
    .filter((key) => key !== '_id' && row[key] !== undefined)
    .map((key) => ({ key, size: calculateObjectSize({ [key]: row[key] }) - 5 }))
    .sort((a, b) => a.size - b.size || compare(a.key, b.key))
  check(fields.length, 'Cannot split an event containing only its token', 7182502)
  const rows: Doc[] = []
  let at = 0
  while (at < fields.length) {
    const fragment = rows.length + 1
    const _id = { _data: token._data + ':f' + fragment }
    const part: Doc = { _id, splitEvent: { fragment, of: 0 } }
    // The server also carries the fragment token as a sort key while packing.
    let size = calculateObjectSize({ ...part, $sortKey: [_id] })
    const start = at
    while (at < fields.length && size + fields[at].size <= budget) {
      const field = fields[at++]
      put(part, field.key, row[field.key])
      size += field.size
    }
    check(at > start, 'A top-level field exceeds the maximum change stream fragment size', 7182500)
    rows.push(part)
  }
  for (const [i, part] of rows.entries()) {
    // A user-projected splitEvent field takes precedence in its own fragment.
    if (part.splitEvent !== row.splitEvent) part.splitEvent = { fragment: i + 1, of: rows.length }
  }
  return rows
}
