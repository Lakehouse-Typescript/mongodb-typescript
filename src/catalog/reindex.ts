import type { CappedLimit } from './capped.js'
import { secondaryCount } from './clustered.js'
import { commandTimeout } from '../expressions/convert-numeric.js'
import type { Access } from '../database.js'
import { indexBuilder, type IndexSpec, type State } from '../indexes/indexes.js'
import { indexUsage, now } from '../metrics.js'
import { wireOperation, type Running } from '../operations.js'
import { bucketSpec, listedIndex } from '../aggregation/window/statistics.js'
import { validIndexSpec } from './validate.js'
import { check, clone, MongoError, object } from '../values.js'
import { bucketSource } from './views.js'

export interface ReIndexOptions {
  signal?: AbortSignal
  maxTimeMS?: CappedLimit
  comment?: unknown
}
export interface ReIndexResult {
  nIndexesWas: number
  nIndexes: number
  indexes: (IndexSpec & { v: 2; originalSpec?: IndexSpec & { v: 2 } })[]
}

async function build(state: State, name: string, inspect: () => number) {
  const start = inspect()
  const buckets = bucketSource(state, name)
  const key = buckets ? name.slice('system.buckets.'.length) : name
  const original = buckets ?? state.get(key)
  check(original, 'Collection does not exist', 26)
  check(!original.options.viewOn && (!original.series || buckets), 'Cannot re-index a view', 166)
  const nIndexesWas = secondaryCount(original)
  const indexes: ReIndexResult['indexes'] = []
  // The clustered primary holds the records. Build every other tree privately.
  const replacements = new Map(original.indexes)
  let lastYield = start,
    rows = 0
  for (const [indexName, source] of original.indexes) {
    if (source.spec.clustered) continue
    check(validIndexSpec(indexName, source), 'Invalid index specification for ' + indexName, 67)
    const builder = indexBuilder(source)
    for (const [id, row] of original.docs) {
      builder.add(id, row)
      if (++rows % 64 === 0 && inspect() - lastYield >= 8) {
        await new Promise<void>((resolve) => setTimeout(resolve, 0))
        lastYield = inspect()
      }
    }
    const rebuilt = builder.index
    rebuilt.usage = indexUsage()
    delete rebuilt.wildcardMetadata
    replacements.set(indexName, rebuilt)
    const spec = buckets ? bucketSpec(rebuilt) : listedIndex(rebuilt)
    indexes.push(clone({ v: 2 as const, ...spec }))
  }
  if (indexes.length) state.set(key, { ...original, indexes: replacements })
  original.metrics.commands.record(start)
  return { changed: indexes.length > 0, value: { nIndexesWas, nIndexes: indexes.length, indexes } }
}

export async function reIndex(
  access: Access,
  name: string,
  options: ReIndexOptions,
): Promise<ReIndexResult> {
  check(!access.inTransaction(), 'Cannot rebuild indexes in a transaction', 263)
  check(object(options), 'Expected reIndex options', 14)
  const { signal, maxTimeMS, comment } = options
  check(signal === undefined || signal instanceof AbortSignal, 'Expected an AbortSignal', 14)
  signal?.throwIfAborted()
  const timeout = maxTimeMS === undefined ? 0 : commandTimeout(maxTimeMS)
  const wire: Running | undefined = Reflect.get(options, wireOperation)
  const registry = access.operations()
  const op =
    wire ??
    registry.begin({
      reIndex: name,
      ...(maxTimeMS !== undefined && { maxTimeMS }),
      ...(comment !== undefined && { comment }),
      ...(access.session && { lsid: access.session }),
      $db: access.databaseName(),
    })
  const deadline = timeout ? op.started + timeout : Infinity
  let cancel!: (reason: unknown) => void
  let cancelled = false
  // A queued job can be cancelled even while an earlier save or backup owns the queue.
  const stopped = new Promise<never>((_, reject) => {
    cancel = (reason) => {
      cancelled = true
      reject(reason)
    }
  })
  const abort = () => cancel(signal?.reason)
  const interrupt = () => cancel(new MongoError(11601, 'Operation was interrupted'))
  const expire = () => cancel(new MongoError(50, 'operation exceeded time limit'))
  const timer = timeout ? setTimeout(expire, Math.max(0, Math.ceil(deadline - now()))) : undefined
  signal?.addEventListener('abort', abort, { once: true })
  op.interrupt = interrupt
  function inspect() {
    signal?.throwIfAborted()
    const time = now()
    check(time < deadline, 'operation exceeded time limit', 50)
    check(!cancelled, 'Operation was interrupted', 11601)
    return time
  }
  function release() {
    if (timer !== undefined) clearTimeout(timer)
    signal?.removeEventListener('abort', abort)
    op.interrupt = undefined
  }
  try {
    const work = access.maintain(async (state) => {
      const result = await build(state, name, inspect)
      inspect()
      // Once publication starts, the caller must receive the storage outcome.
      release()
      return result
    })
    return await Promise.race([work, stopped])
  } finally {
    release()
    if (!wire) registry.end(op)
  }
}
