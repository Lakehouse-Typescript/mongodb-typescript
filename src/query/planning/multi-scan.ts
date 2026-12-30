import { sortBudget, indexSortBytes } from './sort-budget.js'
import { IndexCursor, type FindStream } from '../find-scan.js'
import type { FindMetadata } from '../find-options.js'
import type { Table, Plan, Scan } from '../../indexes/indexes.js'
import { mergeScans } from '../../aggregation/merge-scans.js'
import { sortPage } from './sorter.js'
import type { Doc, Sort } from '../../values.js'

interface Options {
  vars: Doc
  sort?: Sort
  sortLimit?: number
  deduplicate: boolean
  projectKeys: boolean
  residual?: (row: Doc) => boolean
  skip: number
}

interface Candidate {
  branch: IndexCursor
  columns: number[]
  id: number
  tuple: any[]
  doc?: Doc
  version: number
}

// Unordered OR visits one branch at a time. A sorted merge holds one head
// per active branch and advances only the winner when another row is needed.
export class MultiScan implements FindStream {
  #seen?: Set<number>
  #version = 0
  #stream: Iterator<Candidate>
  constructor(
    private table: Table | undefined,
    private readonly plan: Plan,
    scans: Scan[],
    private readonly metadata: FindMetadata | undefined,
    private readonly options: Options,
  ) {
    if (options.deduplicate) this.#seen = new Set()
    const fields = Object.keys(options.sort ?? {})
    const inputs = scans.map((scan, i) => {
      const branch = new IndexCursor(scan, plan.inputStages![i])
      return this.#candidates(
        branch,
        fields.map((field) => branch.pattern.paths.indexOf(field)),
      )
    })
    this.#stream = this.#combine(inputs, scans[0].index.pattern.compareValues)
  }
  suspend() {
    this.table = undefined
    this.#version++
  }
  refresh(table: Table) {
    this.table = table
  }
  *#candidates(branch: IndexCursor, columns: number[]): Generator<Candidate> {
    const input = branch.plan,
      plan = this.plan
    for (;;) {
      const before = input.totalKeysExamined!
      const next = branch.next(this.table!)
      plan.totalKeysExamined! += input.totalKeysExamined! - before
      if (!next) return
      const [id, tuple] = next
      let doc: Doc | undefined
      if (branch.branchFilter) {
        doc = this.table!.docs.get(id)!
        input.totalDocsExamined++
        plan.totalDocsExamined++
        if (!branch.branchFilter(doc)) continue
      }
      input.nReturned++
      // Reserve the id on admission so two pending heads cannot both win.
      if (this.#seen) {
        plan.dupsTested!++
        if (this.#seen.has(id)) {
          plan.dupsDropped!++
          continue
        }
        this.#seen.add(id)
      }
      yield { branch, columns, id, tuple, doc, version: this.#version }
    }
  }
  *#combine(inputs: Generator<Candidate>[], compare: Scan['index']['pattern']['compareValues']) {
    const { sort, sortLimit } = this.options
    if (!sort) {
      for (const input of inputs) yield* input
      return
    }
    const directions = Object.values(sort)
    function order(a: Candidate, b: Candidate) {
      for (let i = 0; i < directions.length; i++) {
        const c = compare(a.tuple[a.columns[i]], b.tuple[b.columns[i]])
        if (c) return c * Number(directions[i])
      }
      return 0
    }
    if (sortLimit !== undefined) {
      const page = sortPage(
        inputs,
        order,
        sortLimit,
        sortBudget<Candidate>(
          this.options.vars,
          (entry) => indexSortBytes(entry.tuple, entry.columns),
          this.plan,
          undefined,
          'default',
        ),
      )
      this.plan.keysReturned = this.#seen!.size
      yield* page
    } else yield* mergeScans(inputs, order)
  }
  next(): Doc | undefined {
    const { plan, options } = this
    for (;;) {
      const entry = this.#stream.next()
      if (entry.done) return
      const { id, tuple, branch, doc, version } = entry.value
      if (options.sortLimit === undefined) plan.keysReturned!++
      if (options.skip > 0) {
        options.skip--
        continue
      }
      let row: Doc
      if (options.projectKeys && branch.cover) row = branch.cover.materialize(tuple)
      else {
        // A fetched head owns its document. A deferred fetch must still find
        // the original key and record id together after yielding to a writer.
        if (
          !doc &&
          version !== this.#version &&
          !this.table!.indexes.get(branch.name)!.buckets.get(tuple)?.get(id)
        )
          continue
        row = doc ?? this.table!.docs.get(id)!
        if (plan.fetchAfterMerge) plan.totalDocsExamined++
        if (options.residual && !options.residual(row)) continue
      }
      if (plan.fetchAfterMerge) plan.fetchReturned!++
      this.metadata?.remember(row, id, branch.pattern, tuple, this.table)
      return row
    }
  }
}
