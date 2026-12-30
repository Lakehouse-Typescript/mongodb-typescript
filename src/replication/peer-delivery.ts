import type { CallPeer } from './peer-transport.js'
import type { Doc } from '../values.js'

interface Delivery {
  committed: boolean
  start(): Promise<void>
  discard(): void
}

// An append carries a complete manifest. A lagging voter only needs the
// newest decision, then the outstanding proposal. Starting transfers in
// order also prevents a stale response from overtaking the next commit.
export function deliveries(call: CallPeer, retain: () => () => void) {
  const queues = new Map<number, Delivery[]>()
  async function drain(target: number, first: Delivery, pending: Delivery[]) {
    let current: Delivery | undefined = first
    while (current) {
      await current.start()
      current = pending.shift()
    }
    queues.delete(target)
  }
  function send(target: number, message: Doc): Promise<Doc | undefined> {
    if (message.action !== 'append') return call(target, message)
    return new Promise((resolve, reject) => {
      const release = retain()
      const item: Delivery = {
        committed: message.committed,
        async start() {
          try {
            resolve(await call(target, message))
          } catch (error) {
            reject(error)
          } finally {
            release()
          }
        },
        discard() {
          release()
          resolve(undefined)
        },
      }
      const pending = queues.get(target)
      if (!pending) {
        const list: Delivery[] = []
        queues.set(target, list)
        void drain(target, item, list)
        return
      }
      while (pending.length && (item.committed || !pending.at(-1)!.committed))
        pending.pop()!.discard()
      pending.push(item)
    })
  }
  function clear() {
    for (const pending of queues.values()) while (pending.length) pending.pop()!.discard()
  }
  return { send, clear }
}
