import { modifyRequest } from './write/write-plan.js'
import { parseCollectionUUID, type CollectionIdentity } from './catalog/collection-uuid.js'
import { strictApi } from './commands/api-index.js'
import type { ValidateDBMetadataOptions } from './commands/api-metadata.js'
import type { FsyncOptions, FsyncResult, FsyncLockResult } from './storage/backup.js'
import { retryCollection, type RetryBatch } from './write/retry-writes.js'
import { parseRename, type RenameOptions } from './catalog/rename.js'
import type { Collection } from './catalog/collection.js'
import type {
  ListDatabasesOptions,
  ListDatabasesResult,
  DatabaseNamesResult,
} from './catalog/catalog.js'
import type { StorageOptions } from './storage/persistence.js'
import type { ClientTransactionOptions } from './write/transaction-state.js'
import type {
  ChangeStream,
  SplitChangeEvent,
  SplitPipeline,
  ChangeEvent,
  ChangeStreamOptions,
  HistoryOptions,
} from './change-streams/changes.js'
import { MongoDB, checkDatabaseName, createGroup, type DatabaseGroup } from './database.js'
import { validateArrayFilters, validateUpdate } from './write/update.js'
import { MongoError, argument, check, object, type Doc } from './values.js'
import type { CollectionOptions, UpdateOptions } from './catalog/collection.js'

interface Model extends CollectionIdentity {
  namespace: string
}
export type ClientWriteModel = Model &
  (
    | { name: 'insertOne'; document: Doc }
    | ({ name: 'deleteOne' | 'deleteMany'; filter: Doc } & UpdateOptions)
    | ({ name: 'replaceOne'; filter: Doc; replacement: Doc } & UpdateOptions)
    | ({ name: 'updateOne' | 'updateMany'; filter: Doc; update: Doc | Doc[] } & UpdateOptions)
  )
export interface ClientBulkOptions extends CollectionOptions {
  ordered?: boolean
  verboseResults?: boolean
  let?: Doc
  bypassDocumentValidation?: boolean
  bypassEmptyTsReplacement?: boolean
}
export interface ClientBulkResult {
  acknowledged: boolean
  insertedCount: number
  matchedCount: number
  modifiedCount: number
  deletedCount: number
  upsertedCount: number
  insertResults?: Map<number, { insertedId: any }>
  updateResults?: Map<
    number,
    { matchedCount: number; modifiedCount: number; didUpsert: boolean; upsertedId?: any }
  >
  deleteResults?: Map<number, { deletedCount: number }>
}
export class ClientBulkWriteError extends MongoError {
  override name = 'ClientBulkWriteError'
  constructor(
    readonly writeErrors: Map<number, MongoError>,
    readonly partialResult?: ClientBulkResult,
  ) {
    const first = writeErrors.values().next().value!
    super(first.code, first.message, first.details)
  }
}
export async function executeBulk(
  resolve: (name: string) => MongoDB,
  models: readonly ClientWriteModel[],
  options: ClientBulkOptions = {},
  retry?: RetryBatch,
) {
  const { ordered = true, verboseResults = false } = options
  const acknowledged = options.writeConcern?.w !== 0
  argument(
    acknowledged || !verboseResults,
    'Cannot request unacknowledged write concern and verbose results',
  )
  argument(
    acknowledged || !ordered,
    'Cannot request unacknowledged write concern and ordered writes',
  )
  argument(models.length > 0, 'Expected a non-empty list of models')
  for (const model of models) {
    parseCollectionUUID(model.collectionUUID)
    argument(typeof model.namespace === 'string', 'Invalid namespace')
    const dot = model.namespace.indexOf('.')
    argument(dot > 0 && dot < model.namespace.length - 1, 'Invalid namespace')
    if (model.name === 'replaceOne') validateUpdate(model.replacement, true)
    else if (model.name === 'updateOne' || model.name === 'updateMany') validateUpdate(model.update)
    else
      argument(['insertOne', 'deleteOne', 'deleteMany'].includes(model.name), 'Invalid write model')
  }
  const result: ClientBulkResult = {
    acknowledged,
    insertedCount: 0,
    modifiedCount: 0,
    deletedCount: 0,
    matchedCount: 0,
    upsertedCount: 0,
  }
  if (verboseResults) {
    result.insertResults = new Map()
    result.updateResults = new Map()
    result.deleteResults = new Map()
  }
  const errors = new Map<number, MongoError>()
  let successes = 0
  for (const [index, model] of models.entries()) {
    const dot = model.namespace.indexOf('.')
    const db = resolve(model.namespace.slice(0, dot)),
      coll = model.namespace.slice(dot + 1)
    const c = retry
      ? db[retryCollection](coll, retry, {
          index,
          kind:
            model.name === 'insertOne'
              ? 'insert'
              : model.name.startsWith('delete')
                ? 'delete'
                : 'update',
        })
      : db.collection(coll)
    const opts = {
      bypassDocumentValidation: options.bypassDocumentValidation,
      bypassEmptyTsReplacement: options.bypassEmptyTsReplacement,
      ...model,
      let: options.let,
    }
    try {
      if (retry)
        check(
          model.name !== 'updateMany' && model.name !== 'deleteMany' && !(model as Doc).multi,
          'Retryable writes require single-document operations',
          72,
        )
      if (model.name === 'insertOne') {
        const { insertedId } = await c.insertOne(model.document, opts)
        result.insertedCount++
        result.insertResults?.set(index, { insertedId })
      } else if (model.name === 'deleteOne' || model.name === 'deleteMany') {
        const { deletedCount } = await c[model.name](model.filter, opts)
        result.deletedCount += deletedCount
        result.deleteResults?.set(index, { deletedCount })
      } else if (
        model.name === 'updateOne' ||
        model.name === 'updateMany' ||
        model.name === 'replaceOne'
      ) {
        const r =
          model.name === 'replaceOne'
            ? await c.replaceOne(model.filter, model.replacement, opts)
            : await c[model.name](model.filter, model.update, opts)
        result.modifiedCount += r.modifiedCount
        result.matchedCount += r.matchedCount
        result.upsertedCount += r.upsertedCount
        result.updateResults?.set(index, {
          matchedCount: r.matchedCount + r.upsertedCount,
          modifiedCount: r.modifiedCount,
          didUpsert: r.upsertedCount === 1,
          ...(r.upsertedCount ? { upsertedId: r.upsertedId } : {}),
        })
      } else throw new MongoError(9, 'Invalid write model')
      successes++
    } catch (e) {
      if (!(e instanceof MongoError)) throw e
      errors.set(index, e)
      if (ordered) break
    }
  }
  if (acknowledged && errors.size)
    throw new ClientBulkWriteError(errors, successes ? result : undefined)
  return result
}

export interface TransactionClient {
  db(name?: string): MongoDB
  bulkWrite(
    models: readonly ClientWriteModel[],
    options?: ClientBulkOptions,
  ): Promise<ClientBulkResult>
}
export interface ClientTransaction extends TransactionClient {
  commit(): Promise<void>
  abort(): Promise<void>
}

export interface ClientOptions {
  changeHistory?: HistoryOptions
  pipelineLengthLimit?: number
  maxBSONDepth?: number
  allowDiskUseByDefault?: boolean
  aggregationLimits?: import('./aggregation/aggregation-memory.js').AggregationLimits
  snapshotHistory?: import('./replication/read-concern.js').SnapshotHistoryOptions
  ttlMonitorIntervalMS?: number
}
export interface ClientOpenOptions extends ClientOptions, StorageOptions {}
export const clientGroup = Symbol('clientGroup')
export class EmbeddedClient {
  readonly #group: DatabaseGroup
  constructor(options: ClientOptions = {}) {
    check(
      !(
        'path' in options ||
        'indexedDB' in options ||
        'storage' in options ||
        'incremental' in options
      ),
      'Use EmbeddedClient.open() for durable storage',
    )
    this.#group = MongoDB[createGroup](
      options.changeHistory,
      options.ttlMonitorIntervalMS,
      options.snapshotHistory,
      options.aggregationLimits,
      options.allowDiskUseByDefault,
      options.pipelineLengthLimit,
      options.maxBSONDepth,
    )
  }
  static async open(source: string | ClientOpenOptions = ':memory:') {
    const {
      changeHistory,
      snapshotHistory,
      ttlMonitorIntervalMS,
      aggregationLimits,
      allowDiskUseByDefault,
      pipelineLengthLimit,
      maxBSONDepth,
    } = typeof source === 'string' ? {} : (source ?? {})
    const client = new EmbeddedClient({
      changeHistory,
      snapshotHistory,
      ttlMonitorIntervalMS,
      aggregationLimits,
      allowDiskUseByDefault,
      pipelineLengthLimit,
      maxBSONDepth,
    })
    await client.#group.load(source)
    return client
  }
  fsync(options: FsyncOptions & { lock: true }): Promise<FsyncLockResult>
  fsync(options?: FsyncOptions & { lock?: false }): Promise<{ numFiles: number }>
  fsync(options: FsyncOptions): Promise<FsyncResult>
  fsync(options: FsyncOptions = {}): Promise<FsyncResult> {
    return this.#group.fsync(options)
  }
  fsyncUnlock() {
    return this.#group.fsyncUnlock()
  }
  get [clientGroup]() {
    return this.#group
  }
  async validateDBMetadata(options: ValidateDBMetadataOptions) {
    return this.#group.validateDBMetadata(options)
  }
  listDatabases(options: ListDatabasesOptions & { nameOnly: true }): Promise<DatabaseNamesResult>
  listDatabases(options?: ListDatabasesOptions & { nameOnly?: false }): Promise<ListDatabasesResult>
  listDatabases(options?: ListDatabasesOptions): Promise<ListDatabasesResult | DatabaseNamesResult>
  async listDatabases(options: ListDatabasesOptions = {}) {
    return this.#group.listDatabases(options)
  }
  watch(
    stages: SplitPipeline,
    options?: ChangeStreamOptions,
  ): ChangeStream<SplitChangeEvent<ChangeEvent>>
  watch<R extends Doc = ChangeEvent>(stages?: Doc[], options?: ChangeStreamOptions): ChangeStream<R>
  watch<R extends Doc = ChangeEvent>(stages: Doc[] = [], options: ChangeStreamOptions = {}) {
    return this.#group.watch<R>(stages, options)
  }
  db(name = 'test') {
    checkDatabaseName(name)
    return this.#group.db(name)
  }
  async renameCollection<T extends Doc = Doc>(
    source: string,
    target: string,
    options: RenameOptions = {},
  ): Promise<Collection<T>> {
    const request = parseRename(source, target, options)
    const destination = this.db(request.to.db).collection<T>(request.to.coll)
    await this.#group.renameCollection(request)
    return destination
  }
  async beginTransaction(options: ClientTransactionOptions = {}): Promise<ClientTransaction> {
    const handle = await this.#group.beginTransaction(options)
    return {
      ...handle,
      async bulkWrite(models, options) {
        try {
          return await executeBulk(handle.db, models, { ...options, ordered: true })
        } catch (error) {
          await handle.abort()
          throw error
        }
      },
    }
  }
  async transaction<R>(
    body: (tx: TransactionClient) => Promise<R> | R,
    options: ClientTransactionOptions = {},
  ): Promise<R> {
    const handle = await this.beginTransaction(options)
    try {
      const result = await body({ db: handle.db, bulkWrite: handle.bulkWrite })
      await handle.commit()
      return result
    } catch (error) {
      await handle.abort()
      throw error
    }
  }
  bulkWrite(models: readonly ClientWriteModel[], options: ClientBulkOptions = {}) {
    return executeBulk((name) => this.db(name), models, options)
  }
  async close() {
    await this.#group.close()
  }
}
export function modelsFromCommand(cmd: Doc): ClientWriteModel[] {
  check(Array.isArray(cmd.ops) && Array.isArray(cmd.nsInfo), 'Missing bulk write operations')
  const ids = cmd.nsInfo.map((info: Doc) => parseCollectionUUID(info?.collectionUUID))
  return cmd.ops.map((op: Doc) => {
    check(
      !Object.hasOwn(op, 'bypassEmptyTsReplacement'),
      'Timestamp bypass belongs on the bulk command',
      40415,
    )
    const index = op.insert ?? op.delete ?? op.update
    const namespace = cmd.nsInfo[index]?.ns
    const collectionUUID = ids[index]
    if (cmd.apiStrict) op = { ...op, [strictApi]: true }
    check(typeof namespace === 'string', 'Invalid bulk namespace')
    if ('insert' in op)
      return { name: 'insertOne', namespace, collectionUUID, document: op.document }
    if ('delete' in op)
      return {
        ...op,
        name: op.multi ? 'deleteMany' : 'deleteOne',
        filter: op.filter,
        namespace,
        collectionUUID,
      }
    validateArrayFilters(op.arrayFilters)
    check(op.constants == null || object(op.constants), 'Expected update constants', 14)
    check(
      op.upsertSupplied == null || typeof op.upsertSupplied === 'boolean',
      'Expected boolean upsertSupplied',
      14,
    )
    if (op.constants != null || op.upsertSupplied)
      op = {
        ...op,
        [modifyRequest]: {
          retryable: false,
          constants: op.constants ?? undefined,
          upsertSupplied: op.upsertSupplied,
        },
      }
    const replacement = object(op.updateMods) && !Object.keys(op.updateMods)[0]?.startsWith('$')
    return {
      ...op,
      name: replacement ? 'replaceOne' : op.multi ? 'updateMany' : 'updateOne',
      namespace,
      collectionUUID,
      filter: op.filter,
      update: op.updateMods,
      replacement: op.updateMods,
    }
  })
}
