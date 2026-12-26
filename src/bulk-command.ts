import type { RetryBatch } from './retry-writes.js'
import {
  ClientBulkWriteError,
  executeBulk,
  modelsFromCommand,
  type ClientBulkResult,
} from './client.js'
import type { MongoDB } from './database.js'
import type { Doc, MongoError } from './values.js'
export async function bulkCommand(
  cmd: Doc,
  resolve: (name: string) => MongoDB,
  retry?: RetryBatch,
) {
  const models = modelsFromCommand(cmd)
  let result: ClientBulkResult | undefined,
    errors = new Map<number, MongoError>()
  try {
    result = await executeBulk(
      resolve,
      models,
      {
        ordered: cmd.ordered,
        bypassDocumentValidation: cmd.bypassDocumentValidation,
        verboseResults: !cmd.errorsOnly,
        let: cmd.let,
      },
      retry,
    )
  } catch (e) {
    if (!(e instanceof ClientBulkWriteError)) throw e
    if (cmd.autocommit === false && e.code === 112) throw e
    errors = e.writeErrors
    result = e.partialResult
  }
  const rows: Doc[] = []
  for (const [idx] of models.entries()) {
    const error = errors.get(idx)
    if (error) {
      rows.push({
        idx,
        ok: 0,
        n: 0,
        ...(retry && cmd.ops[idx].update != null && { nModified: 0 }),
        code: error.code,
        errmsg: error.message,
        ...error.details,
      })
      if (cmd.ordered !== false) break
    } else if (!cmd.errorsOnly) {
      const update = result?.updateResults?.get(idx),
        deleted = result?.deleteResults?.get(idx)
      if (update)
        rows.push({
          idx,
          ok: 1,
          n: update.matchedCount,
          nModified: update.modifiedCount,
          ...(update.didUpsert ? { upserted: { _id: update.upsertedId } } : {}),
        })
      else rows.push({ idx, ok: 1, n: deleted?.deletedCount ?? 1 })
    }
  }
  return {
    rows,
    counts: {
      nErrors: errors.size,
      nInserted: result?.insertedCount ?? 0,
      nMatched: result?.matchedCount ?? 0,
      nModified: result?.modifiedCount ?? 0,
      nDeleted: result?.deletedCount ?? 0,
      nUpserted: result?.upsertedCount ?? 0,
    },
  }
}
