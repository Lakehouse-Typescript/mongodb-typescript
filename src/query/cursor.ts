import type { CollectionIdentity } from '../catalog/collection-uuid.js'
import type { QueryExecution } from './query-stats.js'
import { internalDepth } from '../bson/bson-depth.js'
import { resultDepth, copyResult } from '../limits.js'
import type { ChangeStream } from '../change-streams/changes.js'
import type { Binary, Long } from '../bson/bson.js'
import type { TailableScan } from './tailable.js'
import { sorted, sortKeys, sortRows } from '../indexes/keys.js'
import { cmp, variables, type QueryOptions } from './options.js'
import { check, clone, type Doc, type Sort, type IndexKey } from '../values.js'
import { findProjector, idEquality, type FindMetadata } from './find-options.js'
import type { Plan, Table } from '../indexes/indexes.js'
import { scanRows, type FindStream } from './find-scan.js'

export interface FindOptions extends QueryOptions, CollectionIdentity {
  min?: Doc
  max?: Doc
  returnKey?: boolean
  showRecordId?: boolean
  allowDiskUse?: boolean
  tailable?: boolean
  awaitData?: boolean
  maxAwaitTimeMS?: number
  singleBatch?: boolean
  batchSize?: number
  projection?: Doc
  sort?: Sort
  limit?: number
  skip?: number
}
type OpenStream<T extends Doc> = (options: FindOptions, explain: boolean) => ChangeStream<T>
type ReadRows = (
  options: FindOptions,
  explain: boolean,
  plannerOnly: boolean,
) => Promise<{
  rows: Doc[]
  plan: Plan
  ordered?: boolean
  skipped?: boolean
  vars?: Doc
  metadata?: FindMetadata
  scan?: FindStream
  reader?: FindReader
  execution?: QueryExecution
  prepared?: boolean
}>

export const findBatch = Symbol('findBatch')
export const cursorGuard = Symbol('cursorGuard')

// A peek reserves exactly one document. Both hasNext() and the wire byte
// limit may need to hand that same document to the next consumer.
export class FindReader {
  #pending?: Doc
  #position = 0
  done = false
  constructor(
    private scan: FindStream | undefined,
    private rows: Doc[],
    private skip: number,
    private remaining: number,
    private project: ReturnType<typeof findProjector>,
    private readonly plan: Plan,
    private sort?: ReturnType<typeof sortKeys>,
    private readonly sortVars: Doc = {},
    private readonly recordId = false,
  ) {}
  suspend() {
    this.scan?.suspend()
  }
  refresh(table: Table) {
    this.scan?.refresh(table)
  }
  #bufferSorted(scan: FindStream, sorter: ReturnType<typeof sortKeys>) {
    this.rows = sortRows(
      scanRows(scan),
      sorter,
      this.skip + this.remaining,
      this.sortVars,
      this.plan,
      this.recordId,
    ).rows
    this.scan = undefined
    this.sort = undefined
    this.remaining = Infinity
  }
  #finish() {
    this.done = true
    this.scan = undefined
    this.rows = []
    this.project = undefined
    this.sort = undefined
    this.#pending = undefined
  }
  peek() {
    if (this.done || this.#pending) return this.#pending
    try {
      if (this.scan && this.sort) this.#bufferSorted(this.scan, this.sort)
      for (;;) {
        const row = this.scan ? this.scan.next() : this.rows[this.#position++]
        if (row === undefined) {
          this.#finish()
          return
        }
        if (this.skip > 0) {
          this.skip--
          continue
        }
        this.#pending = this.project ? this.project(row) : row
        return this.#pending
      }
    } catch (error) {
      this.#finish()
      throw error
    }
  }
  next() {
    const row = this.peek()
    if (row !== undefined) {
      this.#pending = undefined
      this.plan.nReturned++
      if (--this.remaining === 0) this.#finish()
    }
    return row
  }
}
interface Result<T> {
  rows: T[]
  plan: Plan
  reader?: FindReader
}
export class Cursor<T extends Doc = Doc> implements AsyncIterable<T> {
  declare [cursorGuard]?: () => void
  #stream?: ChangeStream<T>
  #tail?: TailableScan
  #buffer: Doc[] = []
  #position = 0
  #result?: Promise<Result<T>>
  #depth?: ReturnType<typeof resultDepth>
  #copy(row: Doc): T {
    this[cursorGuard]?.()
    return (this.#depth ? copyResult(row, this.#depth) : clone(row)) as T
  }
  #closed = false
  constructor(
    private readonly read: ReadRows | { openStream: OpenStream<T> },
    private readonly options: FindOptions = {},
    private readonly filter: Doc = {},
    private readonly openTail?: (options: FindOptions) => TailableScan,
  ) {}
  private get openStream() {
    return typeof this.read === 'function' ? undefined : this.read.openStream
  }
  #configure(options: FindOptions) {
    check(
      !this.#result && !this.#tail && !this.#stream && !this.#closed,
      'Cursor already initialized',
    )
    Object.assign(this.options, options)
    return this
  }
  sort(sort: Sort | string, direction: 1 | -1 = 1) {
    return this.#configure({ sort: typeof sort === 'string' ? { [sort]: direction } : sort })
  }
  min(min: Doc) {
    return this.#configure({ min })
  }
  max(max: Doc) {
    return this.#configure({ max })
  }
  returnKey(returnKey?: true): Cursor<Doc>
  returnKey(returnKey: false): this
  returnKey(returnKey: boolean): Cursor<Doc>
  returnKey(returnKey = true): Cursor<Doc> {
    return this.#configure({ returnKey })
  }
  showRecordId(showRecordId?: true): Cursor<T & { $recordId: Long | Binary }>
  showRecordId(showRecordId: boolean): this
  showRecordId(showRecordId = true): Cursor<T> {
    return this.#configure({ showRecordId })
  }
  hint(hint: string | IndexKey) {
    return this.#configure({ hint })
  }
  collation(collation: NonNullable<QueryOptions['collation']>) {
    return this.#configure({ collation })
  }
  allowDiskUse(allowDiskUse = true) {
    check(typeof allowDiskUse === 'boolean', 'Expected a boolean allowDiskUse', 14)
    return this.#configure({ allowDiskUse })
  }
  batchSize(batchSize: number) {
    return this.#configure({ batchSize })
  }
  maxAwaitTimeMS(maxAwaitTimeMS: number) {
    return this.#configure({ maxAwaitTimeMS })
  }
  limit(limit: number) {
    return this.#configure({ limit })
  }
  skip(skip: number) {
    return this.#configure({ skip })
  }
  project<U extends Doc = Doc>(projection: Doc) {
    return this.#configure({ projection }) as unknown as Cursor<U>
  }
  #execution?: QueryExecution
  async [findBatch]() {
    const result = await this.#load()
    return { ...result, execution: this.#execution }
  }
  #returned(count: number, done: boolean) {
    if (!this.#execution) return
    this.#execution.batch(count)
    if (done) this.#execution.finish()
  }
  #load(explain = false, plannerOnly = false): Promise<Result<T>> {
    this[cursorGuard]?.()
    check(
      !this.options.awaitData || this.options.tailable,
      'awaitData requires a tailable cursor',
      9,
    )
    if (!explain && this.#result) return this.#result
    check(typeof this.read === 'function', 'Live cursors use incremental reads')
    const result = this.read(this.options, explain, plannerOnly).then(
      ({
        rows,
        plan,
        ordered,
        skipped,
        metadata,
        scan,
        vars = variables(this.options),
        prepared,
        execution,
        reader,
      }) => {
        if (execution) {
          this.#execution = execution
          execution.plan = plan
        }
        if (!explain && !this.openTail) this.#depth = resultDepth(internalDepth(vars))
        if (prepared && (this.openTail || reader)) {
          if (explain) return { rows: rows as T[], plan }
          plan.nReturned = 0
          return {
            rows: [],
            plan,
            reader: reader ?? new FindReader(undefined, rows, 0, Infinity, undefined, plan),
          }
        }
        const { sort, limit = 0, skip = 0 } = this.options
        check(
          Number.isSafeInteger(skip) && skip >= 0 && Number.isSafeInteger(limit),
          'Invalid skip or limit',
        )
        const compare = (a: any, b: any) => cmp(a, b, vars)
        if (sort && !ordered && !scan)
          rows = sorted(
            rows,
            sort,
            compare,
            vars,
            limit ? skip + Math.abs(limit) : Infinity,
            plan,
            this.options.showRecordId,
          )
        const offset = skipped ? 0 : skip
        const project = findProjector(this.options, this.filter, vars, metadata)
        if (!explain && this.openTail) {
          const point =
            scan &&
            !this.options.hint &&
            !this.options.showRecordId &&
            idEquality(this.filter) &&
            !Object.hasOwn(this.filter._id ?? {}, '$eq')
          const remaining = point ? 1 : Math.abs(limit) || Infinity
          if (!scan) rows = rows.slice(offset, limit ? offset + Math.abs(limit) : undefined)
          plan.nReturned = 0
          const reader = new FindReader(
            scan,
            rows,
            scan ? offset : 0,
            (!scan || plan.sortBeforeFetch) && plan.inMemorySort ? Infinity : remaining,
            project,
            plan,
            scan && sort && !ordered ? sortKeys(sort, compare, vars) : undefined,
            vars,
            this.options.showRecordId,
          )
          return { rows: [], plan, reader }
        }
        rows = rows.slice(offset, limit ? offset + Math.abs(limit) : undefined)
        if (project) rows = rows.map(project)
        return { rows: rows as T[], plan: { ...plan, nReturned: rows.length } }
      },
    )
    if (!explain) this.#result = result
    return result
  }
  async explain(
    verbosity?: 'executionStats' | 'queryPlanner' | 'allPlansExecution',
  ): Promise<Plan> {
    let plan: Plan
    if (this.openStream) {
      const stream = this.openStream(this.options, true)
      await stream.close()
      plan = { stage: 'CHANGE_STREAM', totalDocsExamined: 0, nReturned: 0, pipelineStats: [] }
    } else if (this.options.tailable) {
      check(this.openTail, 'Only collection finds can use tailable cursors')
      plan = await this.openTail(this.options).explain()
    } else plan = (await this.#load(true, verbosity === 'queryPlanner')).plan
    if (verbosity) return clone(plan)
    const { stage, indexName, totalDocsExamined, nReturned } = plan
    return { stage, ...(indexName ? { indexName } : {}), totalDocsExamined, nReturned }
  }
  get closed() {
    return this.#closed || !!this.#tail?.closed || !!this.#stream?.closed
  }
  async #poll(wait: boolean, consume: boolean): Promise<T | null> {
    if (this.closed) return null
    check(this.openTail, 'Only collection finds can use tailable cursors')
    let first = !this.#tail
    const tail = (this.#tail ??= this.openTail(this.options))
    while (!tail.closed && this.#position >= this.#buffer.length) {
      if (tail.limitReached) {
        tail.close()
        return null
      }
      const timeout = first
        ? 0
        : wait
          ? Infinity
          : tail.awaitData
            ? (this.options.maxAwaitTimeMS ?? 1000)
            : 0
      const size = first
        ? this.options.batchSize || 101
        : this.options.batchSize || Number.MAX_SAFE_INTEGER
      const batch = await tail.batch(size, timeout)
      if (tail.closed) return null
      this.#buffer = batch
      first = false
      this.#position = 0
      if (!batch.length && !wait) return null
    }
    if (tail.closed) return null
    const row = this.#buffer[this.#position]
    if (consume) this.#position++
    return clone(row) as T
  }
  get resumeToken() {
    return this.#stream?.resumeToken
  }
  #changes() {
    return (this.#stream ??= this.openStream!(this.options, false))
  }
  async tryNext(): Promise<T | null> {
    if (this.openStream) {
      if (this.closed) return null
      const timeout = this.#stream ? (this.options.maxAwaitTimeMS ?? 0) : 0
      return this.#changes().tryNext(timeout)
    }
    return this.options.tailable ? this.#poll(false, true) : this.next()
  }
  async hasNext() {
    if (this.openStream) return !this.closed && this.#changes().hasNext()
    if (this.options.tailable) return (await this.#poll(true, false)) !== null
    if (this.#closed) return false
    this.#execution?.resume()
    const { rows, reader } = await this.#load()
    const more = reader ? reader.peek() !== undefined : this.#position < rows.length
    this.#returned(0, !more)
    return more
  }
  async next(): Promise<T | null> {
    if (this.openStream) return this.closed ? null : this.#changes().next()
    if (this.options.tailable) return this.#poll(true, true)
    if (this.#closed) return null
    this.#execution?.resume()
    const { rows, reader } = await this.#load()
    if (reader) {
      const row = reader.next()
      this.#returned(row === undefined ? 0 : 1, reader.done)
      return row === undefined ? null : this.#copy(row)
    }
    const row = this.#position < rows.length ? this.#copy(rows[this.#position++]) : null
    this.#returned(row === null ? 0 : 1, this.#position >= rows.length)
    return row
  }
  async toArray(): Promise<T[]> {
    if (this.openStream || this.options.tailable) {
      const rows: T[] = []
      for await (const row of this) rows.push(row)
      return rows
    }
    if (this.#closed) return []
    this.#execution?.resume()
    const { rows, reader } = await this.#load()
    if (reader) {
      const out: T[] = []
      for (let row; (row = reader.next()) !== undefined;) out.push(this.#copy(row))
      this.#returned(out.length, true)
      return out
    }
    const out = rows.slice(this.#position).map((row) => this.#copy(row))
    this.#position = rows.length
    this.#returned(out.length, true)
    return out
  }
  rewind() {
    void this.#stream?.close()
    this.#stream = undefined
    this.#tail?.close()
    this.#tail = undefined
    this.#buffer = []
    this.#execution?.finish()
    this.#execution = undefined
    this.#result = undefined
    this.#position = 0
    this.#closed = false
  }
  async close() {
    this.#tail?.close()
    this.#buffer = []
    this.#closed = true
    this.#execution?.finish()
    this.#execution = undefined
    this.#result = undefined
    await this.#stream?.close()
  }
  async forEach(fn: (doc: T) => unknown) {
    for await (const doc of this) if ((await fn(doc)) === false) break
  }
  async *[Symbol.asyncIterator]() {
    try {
      for (let doc; (doc = await this.next()) !== null;) yield doc
    } finally {
      await this.close()
    }
  }
}
