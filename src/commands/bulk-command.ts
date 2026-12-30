import { writeErrorDetails } from './write-command.js'
import { CollectionUUIDMismatch } from '../catalog/collection-uuid.js'
import type { RetryBatch } from '../write/retry-writes.js'
import {
  ClientBulkWriteError,
  executeBulk,
  modelsFromCommand,
  type ClientBulkResult,
} from '../client.js'
import type { MongoDB } from '../database.js'
import { type Doc, MongoError } from '../values.js'
export async function bulkCommand(
  cmd: Doc,
  resolve: (name: string) => MongoDB,
  retry?: RetryBatch,
  router = false,
) {
  const models = modelsFromCommand(cmd)
  let result: ClientBulkResult | undefined,
    errors = new Map<number, MongoError>()
  try {
    const excluded = Object.hasOwn(cmd, 'bypassEmptyTsReplacement')
      ? 'bulkWrite.bypassEmptyTsReplacement'
      : cmd.nsInfo.some((ns: Doc) => ns.collectionUUID != null)
        ? 'nsInfo.collectionUUID'
        : undefined
    if (cmd.apiStrict && excluded) {
      const error = new MongoError(323, excluded + ' is outside API version 1')
      if (!router) throw error
      const count = cmd.ordered === false ? models.length : 1
      throw new ClientBulkWriteError(
        new Map(Array.from({ length: count }, (_, index) => [index, error])),
      )
    }
    result = await executeBulk(
      resolve,
      models,
      {
        ordered: cmd.ordered,
        bypassDocumentValidation: cmd.bypassDocumentValidation,
        bypassEmptyTsReplacement: cmd.bypassEmptyTsReplacement,
        verboseResults: !cmd.errorsOnly,
        let: cmd.let,
      },
      retry,
    )
  } catch (e) {
    if (!(e instanceof ClientBulkWriteError)) throw e
    if (cmd.autocommit === false && e.code === 112) throw e
    errors = e.writeErrors
    if (!router)
      for (const error of errors.values())
        if (error instanceof CollectionUUIDMismatch && error.timeSeries) throw error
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
        ...((router || retry || error.code === 361) &&
          cmd.ops[idx].update != null && { nModified: 0 }),
        code: error.code,
        errmsg: error.message,
        ...writeErrorDetails(error.code, error.details),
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
      ...(router && { retriedStmtIds: [] }),
      nErrors: errors.size,
      nInserted: result?.insertedCount ?? 0,
      nMatched: result?.matchedCount ?? 0,
      nModified: result?.modifiedCount ?? 0,
      nDeleted: result?.deletedCount ?? 0,
      nUpserted: result?.upsertedCount ?? 0,
    },
  }
}
