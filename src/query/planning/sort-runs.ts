import { mergeScans } from '../../aggregation/merge-scans.js'
import { check } from '../../values.js'

type FileSystem = typeof import('node:fs')
type Run = { offset: number; length: number }
const pageSize = 4096
const fanIn = 32

// Keep the original row references and spill the permutation. This preserves
// weakly-held metadata (record ids, text scores and multikey index tuples)
// while freeing computed sort keys between runs. No BSON payloads go to disk.
export interface RunCodec<T> {
  retain(value: T): unknown
  restore(value: unknown): T
}
export class SortRuns<T> {
  readonly #fs: FileSystem
  readonly #fd: number
  readonly #path: string
  readonly #dir: string
  readonly #values: unknown[] = []
  readonly #buffer = new Uint32Array(pageSize)
  readonly #levels: Run[][] = []
  #unlinked = false
  bytes = 0
  spills = 0
  constructor(
    private readonly compare: (a: T, b: T) => number,
    private readonly codec?: RunCodec<T>,
  ) {
    const runtime = typeof process === 'undefined' ? undefined : process
    const fs = runtime?.getBuiltinModule?.('node:fs') as FileSystem | undefined
    const os = runtime?.getBuiltinModule?.('node:os') as typeof import('node:os') | undefined
    const path = runtime?.getBuiltinModule?.('node:path') as typeof import('node:path') | undefined
    check(
      fs && os && path && typeof fs.mkdtempSync === 'function',
      'Temporary storage is unavailable for this sort',
      292,
    )
    this.#fs = fs
    this.#dir = fs.mkdtempSync(path.join(os.tmpdir(), 'mongodb-sort-'))
    this.#path = path.join(this.#dir, 'runs')
    try {
      this.#fd = fs.openSync(this.#path, 'wx+', 0o600)
    } catch (e) {
      fs.rmdirSync(this.#dir)
      throw e
    }
    // POSIX will release an unlinked file even if the process is interrupted.
    try {
      fs.unlinkSync(this.#path)
      this.#unlinked = true
    } catch {
      /* Some platforms require close before unlink. */
    }
  }
  close() {
    try {
      this.#fs.closeSync(this.#fd)
    } finally {
      try {
        if (!this.#unlinked) this.#fs.rmSync(this.#path, { force: true })
      } finally {
        this.#fs.rmdirSync(this.#dir)
      }
    }
  }
  #write(indices: Iterable<number>): Run {
    const offset = this.bytes,
      buffer = this.#buffer
    let used = 0
    const flush = () => {
      const data = new Uint8Array(buffer.buffer, 0, used * 4)
      let pos = 0
      while (pos < data.length) {
        const n = this.#fs.writeSync(this.#fd, data, pos, data.length - pos, this.bytes)
        check(n > 0, 'Incomplete temporary sort write', 8)
        this.bytes += n
        pos += n
      }
      used = 0
    }
    for (const index of indices) {
      buffer[used++] = index
      if (used === pageSize) flush()
    }
    if (used) flush()
    this.spills++
    return { offset, length: (this.bytes - offset) / 4 }
  }
  save(
    rows: T[],
    limit: number,
    sortOrder: (indices: number[], order: (a: number, b: number) => number) => void,
  ) {
    const start = this.#values.length
    check(start + rows.length <= 0xffffffff, 'Too many sort entries', 146)
    const order = new Array<number>(rows.length)
    for (let i = 0; i < rows.length; i++) {
      order[i] = i + start
      this.#values.push(this.codec ? this.codec.retain(rows[i]) : rows[i])
    }
    sortOrder(order, (a, b) => this.compare(rows[a - start], rows[b - start]))
    // Compact full groups as the scan proceeds. With tiny budgets, one
    // input row can produce one run, so retaining every header is costly.
    let run = this.#write(order)
    for (let level = 0; ; level++) {
      const pending = (this.#levels[level] ??= [])
      pending.push(run)
      if (pending.length < fanIn) break
      run = this.#write(this.#indices(pending, limit))
      pending.length = 0
    }
  }
  *#read(run: Run) {
    const buffer = new Uint32Array(Math.min(pageSize, run.length))
    for (let start = 0; start < run.length; start += buffer.length) {
      const size = Math.min(buffer.length, run.length - start)
      const data = new Uint8Array(buffer.buffer, 0, size * 4)
      for (let pos = 0; pos < data.length;) {
        const n = this.#fs.readSync(
          this.#fd,
          data,
          pos,
          data.length - pos,
          run.offset + start * 4 + pos,
        )
        check(n > 0, 'Incomplete temporary sort read', 8)
        pos += n
      }
      for (let i = 0; i < size; i++) {
        const index = buffer[i],
          raw = this.#values[index]
        yield { index, value: this.codec ? this.codec.restore(raw) : (raw as T) }
      }
    }
  }
  *#merge(runs: Run[], limit: number) {
    const iterators = runs.map((run) => this.#read(run))
    let n = 0
    for (const entry of mergeScans(
      iterators,
      (a, b) => this.compare(a.value, b.value) || a.index - b.index,
    )) {
      yield entry
      if (++n === limit) break
    }
  }
  *#indices(runs: Run[], limit: number) {
    for (const { index } of this.#merge(runs, limit)) yield index
  }
  *finish(limit: number) {
    let runs = this.#levels.flat()
    while (runs.length > fanIn) {
      const next: Run[] = []
      for (let i = 0; i < runs.length; i += fanIn)
        next.push(this.#write(this.#indices(runs.slice(i, i + fanIn), limit)))
      runs = next
    }
    for (const { value } of this.#merge(runs, limit)) yield value
  }
}
