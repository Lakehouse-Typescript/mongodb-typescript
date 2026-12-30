import { now } from '../metrics.js'
import type { Operations, Running } from '../operations.js'
import { check, object, MongoError } from '../values.js'
import { commandTimeout } from '../expressions/convert-numeric.js'

export interface FsyncOptions {
  lock?: boolean
  maxTimeMS?: number
}
export interface FsyncLockResult {
  info: string
  lockCount: number
  seeAlso: string
}
export interface FsyncUnlockResult {
  info: string
  lockCount: number
}
export type FsyncResult = FsyncLockResult | { numFiles: number }

export const backupLock = Symbol('backup lock')
interface Reservation {
  owner: object
  granted: boolean
  cancel?: () => void
}
function timeout(value: unknown, op?: Running) {
  if (value === undefined) return 0
  const ms = commandTimeout(value)
  return ms && op ? Math.max(1, Math.ceil(ms - (now() - op.started))) : ms
}

// A reservation separates the last revision to flush from writers arriving
// after the request. Readers can still use that revision while writers wait.
export class BackupLock {
  #reservations = new Set<Reservation>()
  #worker?: Running
  #wake = new Set<() => void>()
  #release?: () => void
  reserve?: () => Promise<() => Promise<void>>
  #lease?: Promise<(() => Promise<void>) | undefined>
  #releasing?: Promise<void>
  #gate?: Promise<void>
  #drain?: Promise<void>
  constructor(private readonly operations?: Operations) {}
  get readable() {
    return this.#drain
  }
  get gate() {
    return this.#gate
  }
  get count() {
    let n = 0
    for (const r of this.#reservations) if (r.granted) n++
    return n
  }
  #wait(ms: number, op?: Running, drain?: Promise<unknown>, reservation?: Reservation) {
    return new Promise<void>((resolve, reject) => {
      let timer: ReturnType<typeof setTimeout> | undefined
      let done = false
      const finish = (error?: unknown) => {
        if (done) return
        done = true
        if (timer) clearTimeout(timer)
        if (op) {
          op.interrupt = undefined
          op.waitingForLock = false
        }
        if (reservation) reservation.cancel = undefined
        this.#wake.delete(wake)
        if (error) reject(error)
        else resolve()
      }
      const wake = () => finish()
      if (ms)
        timer = setTimeout(() => finish(new MongoError(50, 'operation exceeded time limit')), ms)
      if (op) {
        op.waitingForLock = true
        op.interrupt = () => finish(new MongoError(11601, 'Operation was interrupted'))
      }
      if (reservation)
        reservation.cancel = () => finish(new MongoError(91, 'Backup lock owner closed'))
      if (drain)
        void drain.then(wake, (error) =>
          finish(error || new MongoError(1, 'Backup reservation failed')),
        )
      else this.#wake.add(wake)
    })
  }
  async waitForUnlock(op: Running) {
    while (this.#gate) await this.#wait(timeout(op.cmd.maxTimeMS, op), op)
  }
  async flush(
    owner: object,
    pending: Promise<void>,
    options: FsyncOptions = {},
    op?: Running,
  ): Promise<FsyncResult> {
    check(object(options), 'Expected fsync options', 14)
    check(
      options.lock === undefined || typeof options.lock === 'boolean',
      'Expected a boolean lock',
      14,
    )
    const ms = timeout(options.maxTimeMS, op)
    const drain = this.#drain ?? pending
    if (!options.lock) {
      await this.#wait(ms, op, drain)
      return { numFiles: 1 }
    }
    if (!this.#gate) {
      this.#drain = drain
      this.#gate = new Promise<void>((resolve) => {
        this.#release = resolve
      })
    }
    const reservation: Reservation = { owner, granted: false }
    this.#reservations.add(reservation)
    try {
      // Nested callers share one physical reservation. A re-lock during
      // release waits for that release while the local write gate stays shut.
      if (!this.#lease) {
        const prior = this.#releasing
        const acquire = async () => {
          await drain
          await prior
          if (this.#lease !== lease || !this.reserve) return
          const release = await this.reserve()
          check(typeof release === 'function', 'Expected a backup release function', 14)
          return release
        }
        const lease: Promise<(() => Promise<void>) | undefined> = acquire()
        this.#lease = lease
      }
      await this.#wait(ms, op, this.#lease, reservation)
      check(this.#reservations.has(reservation), 'Backup lock owner closed', 91)
      reservation.granted = true
      if (!this.#worker && this.operations) {
        const worker = this.operations.begin({})
        worker.backupWorker = true
        if (op) worker.host = op.host
        this.#worker = worker
      }
      return {
        info: 'now locked against writes, use db.fsyncUnlock() to unlock',
        lockCount: this.count,
        seeAlso: 'http://dochub.mongodb.org/core/fsynccommand',
      }
    } catch (e) {
      void this.#remove(reservation)?.catch(() => {})
      throw e
    }
  }
  async unlock(op?: Running): Promise<FsyncUnlockResult> {
    if (op) timeout(op.cmd.maxTimeMS, op)
    const lock = [...this.#reservations].reverse().find((r) => r.granted)
    check(lock, 'fsyncUnlock called when not locked', 20)
    const released = this.#remove(lock)
    const lockCount = this.count
    await released
    return { info: 'fsyncUnlock completed', lockCount }
  }
  close(owner?: object) {
    for (const r of this.#reservations) if (!owner || r.owner === owner) this.#remove(r)
    return this.#releasing
  }
  #remove(r: Reservation) {
    if (!this.#reservations.delete(r)) return
    r.cancel?.()
    if (this.#worker && !this.count) {
      this.operations!.end(this.#worker)
      this.#worker = undefined
    }
    if (this.#reservations.size) return
    const lease = this.#lease
    this.#lease = undefined
    this.#releasing = lease!
      .then(
        (release) => release?.(),
        () => {},
      )
      .finally(() => {
        if (this.#reservations.size || this.#releasing !== releasing) return
        this.#releasing = undefined
        this.#open()
      })
    const releasing = this.#releasing
    return releasing
  }
  #open() {
    this.#gate = undefined
    this.#drain = undefined
    this.#release?.()
    this.#release = undefined
    for (const wake of this.#wake) wake()
  }
}
