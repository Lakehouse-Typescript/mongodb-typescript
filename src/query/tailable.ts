import { expectUUID, resolveReadName, type ReadTarget } from '../catalog/collection-uuid.js'
import { readPoint, type ReadPoint } from '../replication/read-concern.js'
import { statisticsHost } from '../aggregation/window/statistics.js'
import { now } from '../metrics.js'
import { calculateObjectSize } from '../bson/bson.js'
import type { FindOptions } from './cursor.js'
import type { Access } from '../database.js'
import type { Plan, Table } from '../indexes/indexes.js'
import { maxDocumentSize } from '../limits.js'
import { variables } from './options.js'
import { FindMetadata, findProjector, validateFind } from './find-options.js'
import { compile } from './query.js'
import { check, object, numeric, type Doc } from '../values.js'

export const openTail = Symbol('openTail')

// Keep a record position across batches. A user can delete and reuse an _id.
export class TailableScan {
  readonly #stop = new AbortController()
  #uuid?: Table['uuid']
  #name?: string
  #last?: number
  #skip: number
  #remaining: number
  #reverse: boolean
  #match!: (row: Doc) => boolean
  #metadata?: FindMetadata
  #project?: (row: Doc) => Doc
  #busy = false
  #point?: ReadPoint
  constructor(
    private readonly access: Access,
    private readonly target: ReadTarget,
    private readonly filter: Doc,
    private readonly options: FindOptions,
  ) {
    check(!access.inTransaction(), 'Cannot open a tailable cursor in a transaction', 72)
    if (options.readConcern?.level === 'snapshot' || access.snapshotSession) {
      this.#point = Reflect.get(options, readPoint) ?? {}
      this.options = { ...options, [readPoint]: this.#point } as FindOptions
    }
    const { sort, hint, skip = 0, limit = 0 } = options
    validateFind(options)
    check(!options.singleBatch, 'Tailable cursors require multiple batches')
    check(
      !sort || !Object.keys(sort).length || (Object.keys(sort).length === 1 && sort.$natural === 1),
      'Tailable cursors require natural ascending order',
    )
    const natural = object(hint) ? hint.$natural : undefined
    check(!sort?.$natural || !hint || natural === 1, 'Incompatible hint and natural sort')
    check(natural === undefined || natural === 1 || natural === -1, 'Invalid natural direction')
    this.#reverse = natural === -1
    check(numeric(skip) && numeric(limit), 'Expected numeric skip and limit', 14)
    this.#skip = Number(skip)
    this.#remaining = Number(limit)
    check(
      Number.isSafeInteger(this.#skip) &&
        this.#skip >= 0 &&
        Number.isSafeInteger(this.#remaining) &&
        this.#remaining >= 0,
      'Invalid skip or limit',
    )
    if (!this.#remaining) this.#remaining = Infinity
  }
  get closed() {
    return this.#stop.signal.aborted
  }
  get limitReached() {
    return this.#remaining === 0
  }
  get busy() {
    return this.#busy
  }
  get awaitData() {
    return !!this.options.awaitData
  }
  close() {
    this.#stop.abort()
  }

  async explain(): Promise<Plan> {
    return this.access.read((state) => {
      const name = resolveReadName(state, this.target)
      if (this.options.collectionUUID != null)
        expectUUID(
          state,
          { db: this.access.databaseName(), coll: name },
          this.options.collectionUUID,
        )
      const t = state.get(name)
      const plan: Plan = {
        stage: t ? 'COLLSCAN' : 'EOF',
        totalKeysExamined: 0,
        totalDocsExamined: 0,
        nReturned: 0,
        ...(t && { direction: this.#reverse ? 'backward' : 'forward' }),
      }
      this.#scan(t, Infinity, plan)
      if (this.options.returnKey) plan.returnKey = true
      else if (this.options.showRecordId || this.options.projection)
        plan.projectionStage = 'PROJECTION_DEFAULT'
      return plan
    }, this.#request())
  }
  get #input() {
    return this.#name ?? (typeof this.target === 'string' ? this.target : this.target.id)
  }
  #request() {
    return { command: { find: this.#input, filter: this.filter }, options: this.options }
  }
  #scan(t: Table | undefined, size: number, plan?: Plan) {
    const rows: Doc[] = []
    if (!this.#uuid) {
      check(!t?.options.viewOn && !t?.series, 'Tailable cursors cannot read views', 168)
      check(!t || t.options.capped, 'A tailable cursor requires a capped collection')
      const vars = variables(this.options, t?.options.collation, this.access.constants(), 'find')
      this.#match = compile(this.filter, vars)
      this.#metadata = new FindMetadata()
      this.#project = findProjector(this.options, this.filter, vars, this.#metadata)
      if (t && !plan) t.metrics.tails++
      if (!t?.docs.size) {
        this.close()
        return rows
      }
      this.#uuid = t.uuid
    }
    check(t && t.uuid === this.#uuid, 'Collection dropped or renamed during scan', 175)
    const last = this.#last
    check(last === undefined || t.docs.get(last), 'Capped cursor position was deleted', 136)
    if (!size || !this.#remaining) return rows
    const reverse = this.#reverse
    const records = t.docs.range(
      (id) => (last === undefined ? 0 : reverse ? (id >= last ? 1 : 0) : id <= last ? -1 : 0),
      reverse,
    )
    let bytes = 0
    for (const [id, row] of records) {
      if (plan) plan.totalDocsExamined++
      if (this.#match(row)) {
        if (this.#skip) this.#skip--
        else {
          const result = this.#project ? this.#project(this.#metadata!.remember(row, id)) : row
          if (plan) plan.nReturned++
          else {
            bytes += calculateObjectSize(result) + 16
            if (rows.length && bytes > maxDocumentSize) break
            rows.push(result)
          }
          this.#remaining--
        }
      }
      this.#last = id
      if (rows.length === size || !this.#remaining) break
    }
    return rows
  }
  async batch(size: number, timeout: number) {
    check(!this.#busy, 'Cursor already in use', 143)
    this.#busy = true
    const registry = this.access.operations()
    const op =
      timeout > 0 && !Reflect.has(this.options, statisticsHost)
        ? registry.begin({
            find: this.#input,
            filter: this.filter,
            ...this.options,
            $db: this.access.databaseName(),
          })
        : undefined
    if (op) op.interrupt = () => this.close()
    try {
      check(Number.isSafeInteger(size) && size >= 0, 'Invalid batch size')
      check(
        (Number.isSafeInteger(timeout) && timeout >= 0) || timeout === Infinity,
        'Invalid wait time',
      )
      const deadline = Date.now() + timeout
      while (!this.closed) {
        const t = await this.access.read((state) => {
          // A live cursor stays with its opening namespace until it is invalidated.
          this.#name ??= resolveReadName(state, this.target)
          if (!this.#uuid && this.options.collectionUUID != null)
            expectUUID(
              state,
              { db: this.access.databaseName(), coll: this.#name },
              this.options.collectionUUID,
            )
          return state.get(this.#name)
        }, this.#request())
        if (this.closed) break
        const start = now()
        const rows = this.#scan(t, size)
        t?.metrics.reads.record(start)
        const remaining = deadline - Date.now()
        if (rows.length || !t || this.closed || remaining <= 0 || !size) return rows
        // A pinned tail wakes on timeout or cancellation. Commits can only
        // make progress for a tail that follows the live table.
        await this.access.waitForChange(
          this.#name!,
          this.#point ? undefined : t,
          remaining,
          this.#stop.signal,
        )
      }
      check(!op?.interrupted, 'Operation was interrupted', 11601)
      return []
    } catch (error) {
      this.close()
      throw error
    } finally {
      if (op) registry.end(op)
      this.#busy = false
    }
  }
}
