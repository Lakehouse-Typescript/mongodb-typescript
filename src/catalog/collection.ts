import type { ReadRequest } from '../operations.js'
import {
  expectUUID,
  CollectionUUIDMismatch,
  resolveReadName,
  type ReadTarget,
  type CollectionIdentity,
} from './collection-uuid.js'
import { secondaryCount } from './clustered.js'
import { shardScan } from '../query/query-stats.js'
import {
  sampledChanges,
  changedPaths,
  changeSets,
  type SampledChanges,
} from '../query/query-sampling.js'
import {
  measureRange,
  planSplits,
  type DataSizeOptions,
  type SplitVectorOptions,
} from '../query/planning/range-stats.js'
import {
  validateCollection,
  type ValidateOptions,
  type MetadataValidation,
  type ValidationReport,
} from './validate.js'
import { storageDepth } from '../bson/bson-depth.js'
import { describePolicy, withPolicy, resolvePolicy } from '../query/query-settings.js'
import { manageCache, type IndexFilter, type PlanCacheEntry } from '../query/planning/plan-cache.js'
import type { PlanCacheShape } from '../query/planning/plan-shape.js'
import { carryMetadata } from '../metadata.js'
import {
  modifyProjection,
  modifyRequest,
  modifySort,
  planModification,
  prepareUpdate,
  type WriteRequest,
  type WriteMode,
  writeTargets,
  type WriteClock,
} from '../write/write-plan.js'
import { writeSummary, type WritePlan } from '../query/explain.js'
export { modifyRequest } from '../write/write-plan.js'
import { captureBatch } from '../batch-source.js'
import type { RenameOptions } from './rename.js'
import { now, recordRead } from '../metrics.js'
import { reIndex, type ReIndexOptions } from './reindex.js'
import { countQuery, type CountOptions } from '../commands/count.js'
import { openTail, TailableScan } from '../query/tailable.js'
import { bucketSpec, collectionStats, listedIndex } from '../aggregation/window/statistics.js'
import type { CappedLimit } from './capped.js'
import { distinctQuery } from '../commands/distinct.js'
import type {
  ChangeStream,
  SplitChangeEvent,
  SplitPipeline,
  ChangeEvent,
  ChangeStreamOptions,
} from '../change-streams/changes.js'
import { bucketSource, readCollection } from './views.js'
import { aggregate, type AggregateOptions } from '../aggregation/aggregate.js'
import { timestampSource, variables, type QueryOptions } from '../query/options.js'
import { ObjectId, type Binary, type Long } from '../bson/bson.js'
import type { Access } from '../database.js'
import { Cursor, type FindOptions } from '../query/cursor.js'
import {
  addIndex,
  resolveIndex,
  erase,
  store,
  type IndexOptions,
  type Table,
  type State,
  type IndexSpec,
} from '../indexes/indexes.js'
import { type ModifierLog } from '../write/update-diff.js'
import type { ModifyPlan } from '../query/explain.js'
import { seed, validateUpdate } from '../write/update.js'
import {
  argument,
  check,
  clone,
  equal,
  MongoError,
  object,
  type Doc,
  type IndexKey,
  type Sort,
} from '../values.js'

function operationClock(base: ReturnType<Access['constants']>, override?: WriteClock) {
  if (!override) return base
  // A supplied clock replaces user-visible runtime constants only.
  const { NOW, CLUSTER_TIME, ...settings } = base
  return { ...settings, ...override }
}
export const buildIndexes = Symbol('buildIndexes')
export type Id<T> = T extends { _id: infer I }
  ? I
  : T extends { _id?: infer I }
    ? unknown extends I
      ? ObjectId
      : I
    : ObjectId
type DistinctValue<V> = V extends readonly (infer Item)[] ? Item : V
export type WithId<T> = T & { _id: Id<T> }
export interface InsertOptions extends CollectionIdentity {
  bypassDocumentValidation?: boolean
  bypassEmptyTsReplacement?: boolean
}
export interface UpdateOptions extends QueryOptions, InsertOptions {
  sort?: Sort
  upsert?: boolean
  arrayFilters?: Doc[]
}
export const explainModify = Symbol('explainModify')
export interface ModifyOptions<Metadata extends boolean = boolean> extends UpdateOptions {
  includeResultMetadata?: Metadata
  writeConcern?: CollectionOptions['writeConcern']
  [modifyRequest]?: WriteRequest
  projection?: Doc
  returnDocument?: 'before' | 'after'
}
export type ModifyResult<T = Doc> =
  | {
      ok: 1
      lastErrorObject: { n: number; updatedExisting?: boolean; upserted?: Id<T> }
      value: WithId<T> | null
    }
  | { ok: 1; lastErrorObject?: never; value?: never }
type ModifyReply<T, Metadata extends boolean> = Metadata extends true
  ? ModifyResult<T>
  : WithId<T> | null

export interface CollectionOptions {
  writeConcern?: { w: 0 | 1 | 'majority' }
}
export interface BulkResult {
  acknowledged: boolean
  insertedCount: number
  matchedCount: number
  modifiedCount: number
  deletedCount: number
  upsertedCount: number
  insertedIds: Record<number, any>
  upsertedIds: Record<number, any>
}
export class BulkWriteError extends MongoError {
  override name = 'BulkWriteError'
  constructor(
    public readonly writeErrors: { index: number; code: number; errmsg: string; details: Doc }[],
    public readonly result: BulkResult,
  ) {
    super(writeErrors[0].code, writeErrors[0].errmsg, writeErrors[0].details)
  }
}
function sampleStatement(options: UpdateOptions) {
  const statement: Doc = {}
  for (const field of ['sort', 'arrayFilters', 'collation', 'hint'] as const)
    if (options[field] != null) statement[field] = options[field]
  return statement
}
function modify(
  clock: WriteClock,
  t: Table,
  filter: Doc,
  update: Doc | Doc[],
  options: ModifyOptions,
  many = false,
  replace = false,
  changes?: SampledChanges,
  index = 0,
) {
  check(object(filter), 'Expected filter document')
  const vars = variables(options, t.options.collation, clock, 'write')
  check(!t.inTransaction || !t.options.capped, 'Capped writes cannot run in a transaction', 263)
  check(
    !t.inTransaction || !t.options.timeseries,
    'Time-series updates cannot run in a transaction',
    263,
  )
  const apply = prepareUpdate(t, filter, update, options, vars, many, replace)
  const sort = modifySort(t, filter, options, vars)
  const { rows } = writeTargets(t, filter, { ...options, sort }, vars, many)
  const project = modifyProjection(options, filter, vars)
  let after: Doc | undefined,
    modifiedCount = 0,
    upsertedId: any = null,
    upsertedCount = 0
  if (!rows.length && options.upsert) {
    const base = seed(filter, replace, vars)
    const inserted = apply(base, true)
    check(
      !Object.hasOwn(base, '_id') || equal(base._id, inserted._id),
      'The _id field is immutable',
      66,
    )
    after = store(t, inserted, {
      maxDepth: storageDepth(clock),
      bypass: options.bypassDocumentValidation,
      insertMode: 'upsert',
    })
    upsertedId = clone(after._id)
    upsertedCount = 1
  }
  for (const row of rows) {
    const log: ModifierLog | undefined =
      !replace && !Array.isArray(update) && t.record ? [] : undefined
    const next = apply(row, false, log)
    after = store(t, next, {
      maxDepth: storageDepth(clock),
      previous: row,
      bypass: options.bypassDocumentValidation,
      update: Array.isArray(update) ? 'pipeline' : log,
    })
    if (changes && row !== after) changedPaths((changes[index] ??= new Set()), row, after)
    // Pipeline modifications are counted before storage restores _id to the front.
    if (row !== after || (Array.isArray(update) && Object.keys(next)[0] !== '_id')) modifiedCount++
  }
  if (after && rows[0]) carryMetadata(vars, rows[0], after)
  return {
    project,
    before: rows[0],
    after,
    result: {
      acknowledged: true,
      matchedCount: rows.length,
      modifiedCount,
      upsertedCount,
      upsertedId,
    },
  }
}
function remove(
  clock: WriteClock,
  t: Table,
  filter: Doc,
  many: boolean,
  options: ModifyOptions = {},
) {
  check(
    !t.inTransaction || !t.options.capped,
    'Cannot delete from a capped collection in a transaction',
    20,
  )
  check(object(filter), 'Expected filter document')
  const vars = variables(options, t.options.collation, clock, 'write')
  const sort = modifySort(t, filter, options, vars)
  const { rows } = writeTargets(t, filter, { ...options, sort }, vars, many)
  const project = modifyProjection(options, filter, vars)
  for (const row of rows) erase(t, row)
  return { project, before: rows[0], result: { acknowledged: true, deletedCount: rows.length } }
}
// Named and UUID reads share the same executor. Resolve at cursor execution so
// the lookup and the read always see the same catalog generation.
export class CollectionReader<T extends Doc = Doc> {
  readonly #target: ReadTarget
  constructor(
    target: ReadTarget,
    protected readonly access: Access,
  ) {
    this.#target = target
  }
  get #input() {
    return typeof this.#target === 'string' ? this.#target : this.#target.id
  }
  #read<R>(fn: (state: State, name: string) => R, request?: ReadRequest): Promise<R> {
    const target = this.#target
    return this.access.read((state) => {
      const name = resolveReadName(state, target)
      if (typeof target !== 'string' && request) {
        const cmd = request.command
        cmd[Object.keys(cmd)[0]] = name
      }
      return fn(state, name)
    }, request)
  }
  [openTail](filter: Doc = {}, options: FindOptions) {
    return new TailableScan(this.access, this.#target, filter, options)
  }
  find(filter: Doc | undefined, options: FindOptions & { returnKey: true }): Cursor<Doc>
  find(
    filter: Doc | undefined,
    options: FindOptions & { showRecordId: true },
  ): Cursor<WithId<T> & { $recordId: Long | Binary }>
  find(filter?: Doc, options?: FindOptions): Cursor<WithId<T>>
  find(filter: Doc = {}, options: FindOptions = {}): Cursor<Doc> {
    if (typeof this.#target !== 'string')
      check(
        options.collectionUUID == null,
        'A UUID target already specifies the collection identity',
        72,
      )
    const cursor = new Cursor(
      async (configured, explain, plannerOnly) =>
        this.#read(
          async (state, name) => {
            if (configured.collectionUUID != null)
              expectUUID(
                state,
                { db: this.access.databaseName(), coll: name },
                configured.collectionUUID,
              )
            const policy = await resolvePolicy(
              this.access,
              configured,
              { find: name, filter },
              explain,
            )
            configured = withPolicy(configured, policy)
            const start = now()
            const skipped = Reflect.get(configured, shardScan)?.skipped
            const result = readCollection(
              state,
              name,
              filter,
              skipped ? { ...configured, skip: 0 } : configured,
              this.access,
              explain,
              !explain,
              plannerOnly,
            )
            if (skipped) Object.assign(result, { skipped: true })
            describePolicy(result.plan, policy)
            captureBatch(configured, state, name, result.plan)
            const table = state.get(result.plan.view?.source ?? name)
            if (explain) table?.metrics.commands.record(start)
            else recordRead(table, start, result.plan)
            const ops = this.access.operations()
            if (!explain && ops.queryStats.enabled) {
              const execution = await ops.profile(
                {
                  find: name,
                  filter,
                  $db: this.access.databaseName(),
                  ...configured,
                  ...(typeof this.#target !== 'string' && { find: name }),
                },
                state.get(name),
                start,
              )
              return { ...result, execution }
            }
            return result
          },
          { command: { find: this.#input, filter }, options: configured },
        ),
      { ...options },
      filter,
      (configured) => this[openTail](filter, configured),
    )
    this.access.track?.(cursor)
    return cursor
  }
  findOne(filter: Doc | undefined, options: FindOptions & { returnKey: true }): Promise<Doc | null>
  findOne(
    filter: Doc | undefined,
    options: FindOptions & { showRecordId: true },
  ): Promise<(WithId<T> & { $recordId: Long | Binary }) | null>
  findOne(filter?: Doc, options?: FindOptions): Promise<WithId<T> | null>
  async findOne(filter: Doc = {}, options: FindOptions = {}): Promise<Doc | null> {
    return this.find(filter, options).limit(1).next()
  }
  async count(filter: Doc = {}, options: CountOptions = {}) {
    return this.#read(
      (state, name) => {
        const start = now()
        const plan = countQuery(state, name, filter, options, false, this.access)
        recordRead(state.get(plan.view?.source ?? name), start, plan)
        return plan.nCounted
      },
      { command: { count: this.#input, query: filter }, options },
    )
  }
  async explainCount(filter: Doc = {}, options: CountOptions = {}) {
    return this.#read(
      (state, name) => {
        const start = now()
        const result = clone(countQuery(state, name, filter, options, true, this.access))
        state.get(name)?.metrics.commands.record(start)
        return result
      },
      { command: { count: this.#input, query: filter }, options },
    )
  }
  async countDocuments(filter: Doc = {}, options: CountOptions & CollectionIdentity = {}) {
    if (typeof this.#target !== 'string')
      check(
        options.collectionUUID == null,
        'A UUID target already specifies the collection identity',
        72,
      )
    const stages: Doc[] = [{ $match: filter }]
    if (typeof options.skip === 'number') stages.push({ $skip: options.skip })
    if (typeof options.limit === 'number') stages.push({ $limit: options.limit })
    stages.push({ $group: { _id: 1, n: { $sum: 1 } } })
    const count = async (access: Access, name: string) => {
      const cursor = aggregate<{ n: number }>(access, name, stages, options)
      access.track?.(cursor)
      return (await cursor.next())?.n ?? 0
    }
    if (typeof this.#target === 'string') return count(this.access, this.#target)
    // Run the count pipeline on the same snapshot that supplied the name.
    return this.#read(
      (state, name) => count({ ...this.access, read: async (fn) => fn(state) }, name),
      { command: { aggregate: this.#input, pipeline: stages }, options },
    )
  }
  async estimatedDocumentCount() {
    return this.#read(
      (state, name) => {
        const start = now()
        const t = state.get(name)
        if (t?.options.viewOn || bucketSource(state, name)) {
          const plan = countQuery(state, name, {}, {}, false, this.access)
          recordRead(state.get(plan.view?.source ?? name), start, plan)
          return plan.nCounted
        }
        recordRead(t, start)
        return t?.docs.size ?? 0
      },
      typeof this.#target === 'string'
        ? undefined
        : { command: { count: this.#input }, options: {} },
    )
  }
  distinct<K extends string & keyof WithId<T>>(
    path: K,
    filter?: Doc,
    options?: QueryOptions,
  ): Promise<DistinctValue<WithId<T>[K]>[]>
  distinct(path: string, filter?: Doc, options?: QueryOptions): Promise<any[]>
  async distinct(path: string, filter: Doc = {}, options: QueryOptions = {}) {
    return this.#read(
      async (state, name) => {
        const policy = await resolvePolicy(
          this.access,
          options,
          { distinct: name, key: path, query: filter },
          false,
        )
        options = withPolicy(options, policy)
        const start = now()
        const result = distinctQuery(state, name, path, filter, options, false, this.access)
        recordRead(state.get(result.plan.view?.source ?? name), start, result.plan)
        return result.values
      },
      { command: { distinct: this.#input, key: path, query: filter }, options },
    )
  }
  async explainDistinct(path: string, filter: Doc = {}, options: QueryOptions = {}) {
    return this.#read(
      async (state, name) => {
        const policy = await resolvePolicy(
          this.access,
          options,
          { distinct: name, key: path, query: filter },
          true,
        )
        options = withPolicy(options, policy)
        const start = now()
        const result = clone(
          distinctQuery(state, name, path, filter, options, true, this.access).plan,
        )
        describePolicy(result, policy)
        state.get(name)?.metrics.commands.record(start)
        return result
      },
      { command: { distinct: this.#input, key: path, query: filter }, options },
    )
  }
  listIndexes() {
    const cursor = new Cursor<IndexSpec>(() =>
      this.#read(
        (state, name) => {
          const start = now()
          const buckets = bucketSource(state, name)
          const t = buckets ?? state.get(name)
          const rows = Array.from(
            t?.indexes.values() ?? [],
            buckets ? bucketSpec : (i) => listedIndex(i, t?.options.expireAfterSeconds),
          )
          t?.metrics.commands.record(start)
          return {
            rows,
            plan: { stage: 'COLLSCAN', totalDocsExamined: rows.length, nReturned: rows.length },
          }
        },
        typeof this.#target === 'string'
          ? undefined
          : { command: { listIndexes: this.#input }, options: {} },
      ),
    )
    this.access.track?.(cursor)
    return cursor
  }
  async indexes() {
    return this.listIndexes().toArray()
  }
}
export class Collection<T extends Doc = Doc> extends CollectionReader<T> {
  readonly #acknowledged: boolean
  constructor(
    readonly collectionName: string,
    access: Access,
    options: CollectionOptions = {},
  ) {
    super(collectionName, access)
    this.#acknowledged = options.writeConcern?.w !== 0
  }
  #write<R>(options: InsertOptions, fn: (t: Table) => R, kind?: 'createIndexes' | 'dropIndexes') {
    check(
      options.bypassEmptyTsReplacement === undefined ||
        typeof options.bypassEmptyTsReplacement === 'boolean',
      'Expected boolean bypassEmptyTsReplacement',
      14,
    )
    return this.access.write(this.collectionName, fn, {
      collectionUUID: options.collectionUUID,
      createEmpty: kind === 'createIndexes',
      dropIndexes: kind === 'dropIndexes',
    })
  }
  #changes(options: Doc): SampledChanges | undefined {
    return changeSets(options) ?? (this.access.sampling(this.collectionName) ? [] : undefined)
  }
  async #result<R extends { acknowledged: boolean }>(write: Promise<R>, cmd: Doc) {
    const result = await write
    const sample = this.access.sampleQueries([cmd], result)
    if (sample) await sample
    return { ...result, acknowledged: this.#acknowledged }
  }
  watch(
    stages: SplitPipeline,
    options?: ChangeStreamOptions,
  ): ChangeStream<SplitChangeEvent<ChangeEvent<WithId<T>>>>
  watch<R extends Doc = ChangeEvent<WithId<T>>>(
    stages?: Doc[],
    options?: ChangeStreamOptions,
  ): ChangeStream<R>
  watch<R extends Doc = ChangeEvent<WithId<T>>>(
    stages: Doc[] = [],
    options: ChangeStreamOptions = {},
  ) {
    return this.access.watch<R>(this.collectionName, stages, options)
  }
  async options() {
    return this.access.read((state) => {
      const t = state.get(this.collectionName)
      check(t, 'Collection not found', 26)
      return clone(t.options)
    })
  }
  async isCapped() {
    return !!(await this.options()).capped
  }
  dataSize(options: DataSizeOptions = {}) {
    return measureRange(this.access, this.collectionName, options)
  }
  splitVector(options: SplitVectorOptions) {
    return planSplits(this.access, this.collectionName, options)
  }
  async stats({ scale = 1 }: { scale?: CappedLimit } = {}) {
    check(!this.access.inTransaction(), 'Statistics are unavailable in a transaction', 263)
    return this.access.read((state) => {
      const start = now()
      const t = state.get(this.collectionName) ?? bucketSource(state, this.collectionName)
      const result = collectionStats(
        t,
        this.access.databaseName() + '.' + this.collectionName,
        scale,
      )
      t?.metrics.commands.record(start)
      return result
    })
  }
  aggregate<R extends Doc = Doc>(stages: Doc[] = [], options: AggregateOptions = {}): Cursor<R> {
    const cursor = aggregate<R>(this.access, this.collectionName, stages, options)
    this.access.track?.(cursor)
    return cursor
  }
  async insertOne(doc: T, options: InsertOptions = {}) {
    return this.#write(options, (t) => {
      const clock = this.access.constants()
      const row = store(t, doc, {
        maxDepth: storageDepth(clock),
        bypass: options.bypassDocumentValidation,
        reserveTimestamp: timestampSource(clock, options.bypassEmptyTsReplacement),
      })
      return { acknowledged: this.#acknowledged, insertedId: clone(row._id) as Id<T> }
    })
  }
  async insertMany(docs: readonly T[], options: InsertOptions & { ordered?: boolean } = {}) {
    const { acknowledged, insertedCount, insertedIds } = await this.bulkWrite(
      docs.map((document) => ({ insertOne: { document } })),
      options,
    )
    return { acknowledged, insertedCount, insertedIds: insertedIds as Record<number, Id<T>> }
  }
  async updateOne(filter: Doc, update: Doc | Doc[], options: UpdateOptions = {}) {
    const changes = this.#changes(options)
    return this.#result(
      this.#write(
        options,
        (t) =>
          modify(this.access.constants(), t, filter, update, options, false, false, changes).result,
      ),
      {
        [sampledChanges]: changes,
        update: this.collectionName,
        let: options.let,
        bypassDocumentValidation: options.bypassDocumentValidation,
        updates: [{ ...sampleStatement(options), q: filter, u: update, upsert: options.upsert }],
      },
    )
  }
  async updateMany(filter: Doc, update: Doc | Doc[], options: UpdateOptions = {}) {
    const changes = this.#changes(options)
    // updateMany is atomic per record. Publish completed records before reporting
    // an error on a later record. A transaction still owns its entire staged state.
    const result = await this.#write(options, (t) => {
      try {
        return modify(this.access.constants(), t, filter, update, options, true, false, changes)
          .result
      } catch (error) {
        if (!(error instanceof MongoError) || this.access.inTransaction()) throw error
        return error
      }
    })
    if (result instanceof MongoError) throw result
    const sample = this.access.sampleQueries(
      [
        {
          [sampledChanges]: changes,
          update: this.collectionName,
          let: options.let,
          bypassDocumentValidation: options.bypassDocumentValidation,
          updates: [
            {
              ...sampleStatement(options),
              q: filter,
              u: update,
              multi: true,
              upsert: options.upsert,
            },
          ],
        },
      ],
      result,
    )
    if (sample) await sample
    return { ...result, acknowledged: this.#acknowledged }
  }
  async replaceOne(filter: Doc, replacement: T, options: UpdateOptions = {}) {
    const changes = this.#changes(options)
    return this.#result(
      this.#write(
        options,
        (t) =>
          modify(this.access.constants(), t, filter, replacement, options, false, true, changes)
            .result,
      ),
      {
        [sampledChanges]: changes,
        update: this.collectionName,
        let: options.let,
        bypassDocumentValidation: options.bypassDocumentValidation,
        updates: [
          { ...sampleStatement(options), q: filter, u: replacement, upsert: options.upsert },
        ],
      },
    )
  }
  async deleteOne(filter: Doc, options: QueryOptions & CollectionIdentity = {}) {
    return this.#result(
      this.#write(
        options,
        (t) => remove(this.access.constants(), t, filter, false, options).result,
      ),
      {
        delete: this.collectionName,
        let: options.let,
        deletes: [{ ...sampleStatement(options), q: filter, limit: 1 }],
      },
    )
  }
  async deleteMany(filter: Doc, options: QueryOptions & CollectionIdentity = {}) {
    return this.#result(
      this.#write(options, (t) => remove(this.access.constants(), t, filter, true, options).result),
      {
        delete: this.collectionName,
        let: options.let,
        deletes: [{ ...sampleStatement(options), q: filter, limit: 0 }],
      },
    )
  }
  async explainUpdate(
    filter: Doc,
    update: Doc | Doc[],
    options: UpdateOptions & { multi?: boolean } = {},
  ): Promise<WritePlan> {
    check(object(update) || Array.isArray(update), 'Expected update document or pipeline', 9)
    return writeSummary(
      await this[explainModify](filter, update, options, options.multi ? 'many' : 'one', true),
    )
  }
  async explainDelete(
    filter: Doc,
    options: QueryOptions & CollectionIdentity & { multi?: boolean } = {},
  ): Promise<WritePlan> {
    return writeSummary(
      await this[explainModify](filter, undefined, options, options.multi ? 'many' : 'one', true),
    )
  }
  async [explainModify](
    filter: Doc,
    update: Doc | Doc[] | undefined,
    options: ModifyOptions,
    mode: WriteMode,
    execute: boolean,
  ): Promise<ModifyPlan> {
    return this.access.read((state) => {
      if (options.collectionUUID != null)
        expectUUID(
          state,
          { db: this.access.databaseName(), coll: this.collectionName },
          options.collectionUUID,
        )
      return planModification(
        state.get(this.collectionName),
        operationClock(this.access.constants(), options[modifyRequest]?.clock),
        filter,
        update,
        options,
        mode,
        execute,
      )
    })
  }
  async findOneAndDelete<M extends boolean = false>(filter: Doc, options: ModifyOptions<M> = {}) {
    return this.#findModify(filter, { kind: 'delete' }, options)
  }
  async findOneAndUpdate<M extends boolean = false>(
    filter: Doc,
    update: Doc | Doc[],
    options: ModifyOptions<M> = {},
  ) {
    return this.#findModify(filter, { kind: 'update', update }, options)
  }
  async findOneAndReplace<M extends boolean = false>(
    filter: Doc,
    replacement: T,
    options: ModifyOptions<M> = {},
  ) {
    return this.#findModify(filter, { kind: 'replace', update: replacement }, options)
  }
  async #findModify<M extends boolean>(
    filter: Doc,
    operation: { kind: 'delete' } | { kind: 'update' | 'replace'; update: Doc | Doc[] },
    options: ModifyOptions<M>,
  ): Promise<ModifyReply<T, M>> {
    if (operation.kind === 'update' && Array.isArray(operation.update)) {
      if (!options[modifyRequest])
        argument(
          operation.update.some((stage) => object(stage) && Object.keys(stage)[0]?.startsWith('$')),
          'Update document requires atomic operators',
        )
      check(options.arrayFilters == null, 'Pipeline updates cannot use arrayFilters', 9)
    }
    const changes = this.#changes(options)
    const metadata = options.includeResultMetadata
    const acknowledged = options.writeConcern ? options.writeConcern.w !== 0 : this.#acknowledged
    const outcome = await this.#write(options, (t) => {
      const retry = this.access.retry
      const prior = retry?.lookup(0, 'findAndModify')
      if (prior) return prior as { value: WithId<T> | null; lastErrorObject: Doc }
      const clock = operationClock(this.access.constants(), options[modifyRequest]?.clock)
      let row: Doc | undefined, project: (row: Doc) => Doc
      let lastErrorObject: { n: number; updatedExisting?: boolean; upserted?: Id<T> }
      if (operation.kind === 'delete') {
        check(
          !t.inTransaction || !t.options.capped,
          'Capped writes cannot run in a transaction',
          263,
        )
        check(
          !t.series || !options[modifyRequest]?.retryable,
          'Retryable time-series removal',
          7308305,
        )
        const removed = remove(clock, t, filter, false, options)
        row = removed.before
        project = removed.project
        lastErrorObject = { n: removed.result.deletedCount }
      } else {
        check(
          !t.series || !options[modifyRequest]?.retryable,
          'Retryable time-series update',
          7314600,
        )
        const change = modify(
          clock,
          t,
          filter,
          operation.update,
          options,
          false,
          operation.kind === 'replace',
          changes,
        )
        const { matchedCount, upsertedCount, upsertedId } = change.result
        row = options.returnDocument === 'after' ? change.after : change.before
        project = change.project
        lastErrorObject = { n: matchedCount + upsertedCount, updatedExisting: matchedCount === 1 }
        if (upsertedCount) lastErrorObject.upserted = upsertedId
      }
      // MongoDB replays the stored image before applying any return projection.
      // Save it even if evaluating the projection below raises a runtime error.
      retry?.save(0, 'findAndModify', { value: row ?? null, lastErrorObject })
      // Syntax and constant expressions are validated before the mutation.
      // Execution of the return projection follows the write. An evaluation
      // error leaves a standalone write committed and aborts a transaction.
      try {
        return { value: row ? (project(row) as WithId<T>) : null, lastErrorObject }
      } catch (error) {
        if (!(error instanceof MongoError) || this.access.inTransaction()) throw error
        return error
      }
    })
    if (outcome instanceof MongoError) throw outcome
    const sample = this.access.sampleQueries(
      [
        {
          [sampledChanges]: changes,
          findAndModify: this.collectionName,
          query: filter,
          remove: operation.kind === 'delete',
          update: operation.kind === 'delete' ? undefined : operation.update,
          new: options.returnDocument === 'after',
          upsert: options.upsert,
          sort: options.sort,
          fields: options.projection,
          collation: options.collation,
          arrayFilters: options.arrayFilters,
          hint: options.hint,
          let: options.let,
        },
      ],
      outcome,
    )
    if (sample) await sample
    if (!acknowledged) return (metadata ? { ok: 1 } : null) as ModifyReply<T, M>
    return (
      metadata
        ? { lastErrorObject: outcome.lastErrorObject, value: outcome.value, ok: 1 }
        : outcome.value
    ) as ModifyReply<T, M>
  }
  async bulkWrite(
    operations: readonly Doc[],
    { ordered = true, ...options }: { ordered?: boolean } & QueryOptions & InsertOptions = {},
  ): Promise<BulkResult> {
    argument(operations.length, 'Expected one or more operations')
    for (const op of operations) {
      argument(object(op) && Object.keys(op).length === 1, 'Invalid bulk operation')
      const [name, arg] = Object.entries(op)[0]
      argument(object(arg), 'Expected operation options')
      if (name === 'updateOne' || name === 'updateMany') validateUpdate(arg.update)
      else if (name === 'replaceOne') validateUpdate(arg.replacement, true)
      else
        argument(
          ['insertOne', 'deleteOne', 'deleteMany'].includes(name),
          'Unknown operation ' + name,
        )
    }
    const changes = this.#changes(options)
    const errors: BulkWriteError['writeErrors'] = []
    const result: BulkResult = {
      acknowledged: this.#acknowledged,
      insertedCount: 0,
      modifiedCount: 0,
      matchedCount: 0,
      deletedCount: 0,
      upsertedCount: 0,
      insertedIds: {},
      upsertedIds: {},
    }
    await this.#write(options, (t) => {
      const clock = this.access.constants()
      const first = t.nextId
      for (const [index, operation] of operations.entries()) {
        try {
          const [name, arg] = Object.entries(operation)[0]
          const retry = this.access.retry
          if (retry)
            check(
              name !== 'updateMany' && name !== 'deleteMany' && !arg.multi,
              'Retryable writes require single-document operations',
              72,
            )
          if (name === 'insertOne') {
            const insert = () => ({
              insertedId: clone(
                store(t, arg.document, {
                  maxDepth: storageDepth(clock),
                  bypass: options.bypassDocumentValidation,
                  reserveTimestamp: timestampSource(clock, options.bypassEmptyTsReplacement),
                })._id,
              ),
            })
            result.insertedIds[index] = (
              retry ? retry.run(index, 'insert', insert, !t.series) : insert()
            ).insertedId
            result.insertedCount++
          } else if (name === 'deleteOne' || name === 'deleteMany') {
            const eraseOne = () =>
              remove(
                operationClock(clock, arg[modifyRequest]?.clock),
                t,
                arg.filter,
                name === 'deleteMany',
                {
                  ...options,
                  ...arg,
                },
              ).result
            result.deletedCount += (
              retry ? retry.run(index, 'delete', eraseOne) : eraseOne()
            ).deletedCount
          } else {
            const update = () =>
              modify(
                operationClock(clock, arg[modifyRequest]?.clock),
                t,
                arg.filter,
                name === 'replaceOne' ? arg.replacement : arg.update,
                { ...options, ...arg },
                name === 'updateMany' || (name === 'replaceOne' && arg.multi === true),
                name === 'replaceOne',
                changes,
                index,
              ).result
            const r = retry ? retry.run(index, 'update', update) : update()
            result.matchedCount += r.matchedCount
            result.modifiedCount += r.modifiedCount
            if (r.upsertedCount) result.upsertedIds[index] = r.upsertedId
            result.upsertedCount += r.upsertedCount
          }
        } catch (e) {
          if (!(e instanceof MongoError)) throw e
          errors.push({ index, code: e.code, errmsg: e.message, details: e.details })
          if (ordered || this.access.inTransaction()) break
        }
      }
      if (errors.length && this.access.inTransaction()) throw new BulkWriteError(errors, result)
      if (t.series && result.insertedCount > 1 && operations.every((op) => op.insertOne))
        t.series.sortBatch(first, t.nextId, t.docs, t.options.timeseries!)
    }).catch((e) => {
      if (!(e instanceof CollectionUUIDMismatch) || e.timeSeries) throw e
      for (const [index, op] of operations.entries()) {
        // An earlier attempt can have committed a prefix of a retryable batch.
        const kind = op.insertOne ? 'insert' : op.deleteOne || op.deleteMany ? 'delete' : 'update'
        const saved = this.access.retry?.lookup(index, kind)
        if (saved) {
          if (kind === 'insert') {
            result.insertedIds[index] = saved.insertedId
            result.insertedCount++
          } else if (kind === 'delete') result.deletedCount += saved.deletedCount
          else {
            result.matchedCount += saved.matchedCount
            result.modifiedCount += saved.modifiedCount
            if (saved.upsertedCount) result.upsertedIds[index] = saved.upsertedId
            result.upsertedCount += saved.upsertedCount
          }
          continue
        }
        errors.push({ index, code: e.code, errmsg: e.message, details: e.details })
        if (ordered || this.access.inTransaction()) break
      }
      if (errors.length) throw new BulkWriteError(errors, result)
    })
    if (this.access.sampling(this.collectionName)) {
      const commands: Doc[] = []
      const failed = new Set(errors.map((e) => e.index))
      for (const [index, op] of operations.entries()) {
        if (failed.has(index)) {
          if (ordered) break
          continue
        }
        const [name, arg] = Object.entries(op)[0]
        if (name === 'insertOne') continue
        const cmd = name.startsWith('delete')
          ? {
              delete: this.collectionName,
              deletes: [
                { ...sampleStatement(arg), q: arg.filter, limit: name === 'deleteOne' ? 1 : 0 },
              ],
            }
          : {
              update: this.collectionName,
              updates: [
                {
                  ...sampleStatement(arg),
                  q: arg.filter,
                  u: arg.update ?? arg.replacement,
                  multi: name === 'updateMany' || !!arg.multi,
                  upsert: !!arg.upsert,
                },
              ],
            }
        commands.push({
          ...cmd,
          [sampledChanges]: changes?.[index] && [changes[index]],
          ordered,
          let: options.let,
          bypassDocumentValidation: options.bypassDocumentValidation,
        })
      }
      if (commands.length) await this.access.sampleQueries(commands, result)
    }
    if (errors.length) throw new BulkWriteError(errors, result)
    return result
  }
  async createIndex(
    fields: IndexKey,
    { collectionUUID, ...options }: IndexOptions & CollectionIdentity = {},
  ) {
    return this.#write({ collectionUUID }, (t) => addIndex(t, fields, options), 'createIndexes')
  }
  async createIndexes(
    specs: (IndexOptions & { key: IndexKey })[],
    options: CollectionIdentity = {},
  ) {
    return (await this[buildIndexes](specs, options)).names
  }
  [buildIndexes](specs: (IndexOptions & { key: IndexKey })[], options: CollectionIdentity = {}) {
    return this.#write(
      options,
      (t) => {
        const numIndexesBefore = secondaryCount(t)
        const names = specs.map((spec) => addIndex(t, spec.key, spec))
        return { names, numIndexesBefore, numIndexesAfter: secondaryCount(t) }
      },
      'createIndexes',
    )
  }
  reIndex(options: ReIndexOptions = {}) {
    return reIndex(this.access, this.collectionName, options)
  }
  planCacheStats() {
    return this.aggregate<PlanCacheEntry>([{ $planCacheStats: {} }])
  }
  #cacheCommand(op: string, cmd: Doc) {
    check(!this.access.inTransaction(), 'Plan cache commands cannot run in transactions', 263)
    return this.access.read((state) => manageCache(state.get(this.collectionName), op, cmd))
  }
  async planCacheClear(shape: PlanCacheShape | undefined = undefined) {
    await this.#cacheCommand('planCacheClear', shape ?? {})
  }
  async planCacheSetFilter(spec: IndexFilter) {
    await this.#cacheCommand('planCacheSetFilter', spec)
  }
  async planCacheClearFilters(shape?: PlanCacheShape) {
    await this.#cacheCommand('planCacheClearFilters', shape ?? {})
  }
  planCacheListFilters() {
    return this.#cacheCommand('planCacheListFilters', {})
  }
  validate(options?: ValidateOptions & { metadata?: false }): Promise<ValidationReport>
  validate(options: ValidateOptions & { metadata: true }): Promise<MetadataValidation>
  validate(options: ValidateOptions): Promise<MetadataValidation | ValidationReport>
  validate(options: ValidateOptions = {}) {
    return validateCollection(this.access, this.collectionName, options)
  }
  async rename(name: string, options: RenameOptions = {}) {
    await this.access.rename(this.collectionName, name, options)
    return new Collection<T>(name, this.access, { writeConcern: { w: this.#acknowledged ? 1 : 0 } })
  }
  async dropIndex(selector: string | IndexKey, options: CollectionIdentity = {}) {
    return this.#write(
      options,
      (t) => {
        const index = resolveIndex(t, selector)
        const name = index.spec.name
        check(!index.spec.clustered, 'Cannot drop the clustered index', 5979800)
        check(name !== '_id_', 'Cannot drop _id index', 72)
        t.indexes.delete(name)
        t.record?.({
          operationType: 'dropIndexes',
          operationDescription: { indexes: [{ v: 2, ...index.spec }] },
        })
        return { ok: 1 }
      },
      'dropIndexes',
    )
  }
  async dropIndexes(options: CollectionIdentity = {}) {
    return this.#write(
      options,
      (t) => {
        const indexes = []
        for (const [name, index] of t.indexes)
          if (name !== '_id_' && !index.spec.clustered) {
            indexes.push({ v: 2, ...index.spec })
            t.indexes.delete(name)
          }
        if (indexes.length)
          t.record?.({ operationType: 'dropIndexes', operationDescription: { indexes } })
        return true
      },
      'dropIndexes',
    )
  }
  async drop(options: CollectionIdentity = {}) {
    return this.access.drop(this.collectionName, options)
  }
}
