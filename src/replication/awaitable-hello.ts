import { Long, ObjectId, Timestamp } from '../bson/bson.js'
import { commandTimeout } from '../expressions/convert-numeric.js'
import type { Running } from '../operations.js'
import { check, MongoError, numeric, object, type Doc } from '../values.js'

export class HelloMonitor {
  constructor(private readonly futureCode = 51764) {}
  processId = new ObjectId()
  #counter = 1
  #watchers = new Set<() => void>()
  get version() {
    return { processId: this.processId, counter: Long.fromNumber(this.#counter) }
  }
  changed() {
    this.#counter++
    for (const wake of this.#watchers) wake()
  }
  async awaitHello(cmd: Doc, op: Running) {
    const { topologyVersion: v, maxAwaitTimeMS: ms } = cmd
    if (v === undefined && ms === undefined) return
    if (v !== undefined) {
      check(object(v), 'Expected topologyVersion document', 14)
      check(
        Object.keys(v).every((k) => k === 'counter' || k === 'processId'),
        'Unknown topologyVersion field',
        40415,
      )
      check(
        v.counter !== undefined && v.processId !== undefined,
        'Incomplete topologyVersion',
        40414,
      )
      check(
        v.processId instanceof ObjectId &&
          v.counter instanceof Long &&
          !(v.counter instanceof Timestamp),
        'Expected processId and long counter',
        14,
      )
      check(v.counter.toBigInt() >= 0n, 'Expected non-negative topology counter', 31372)
    }
    if (ms !== undefined) check(numeric(ms), 'Expected numeric maxAwaitTimeMS', 14)
    check(
      v !== undefined && ms !== undefined,
      'Supply both topologyVersion and maxAwaitTimeMS',
      31368,
    )
    const wait = commandTimeout(ms)
    if (!this.processId.equals(v.processId)) return
    check(
      Number(v.counter) <= this.#counter,
      'Topology counter is ahead of the server',
      this.futureCode,
    )
    if (Number(v.counter) < this.#counter || !wait) return
    await new Promise<void>((resolve, reject) => {
      const finish = () => {
        clearTimeout(timer)
        this.#watchers.delete(wake)
        op.interrupt = undefined
      }
      const wake = () => {
        finish()
        resolve()
      }
      const timer = setTimeout(wake, wait)
      this.#watchers.add(wake)
      op.interrupt = () => {
        finish()
        reject(new MongoError(11601, 'Operation was interrupted'))
      }
    })
  }
}
