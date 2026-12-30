import type { ServerOptions } from '../network/listener.js'
import type { Topology } from './topology.js'
import { MongoError, type Doc } from '../values.js'

export interface ReplicaWrite {
  data: Uint8Array
  segment?: Uint8Array
}
export type LocalCopy = { slot: number; digest: string } | null
export type View = ReturnType<Topology['view']>
export type MemberOptions = Omit<
  ServerOptions,
  'db' | 'client' | 'path' | 'clientPath' | 'incremental' | 'transactions' | 'retryWrites'
>

type Output = { action: 'output'; body: Uint8Array; roles: Doc[]; term: number }
export type ToMember =
  | Output
  | {
      action: 'open'
      local: LocalCopy
      directory: string
      id: number
      setId: string
      name: string
      elections: boolean
      count: number
      options: MemberOptions
      generation: number
      interval: number
      data: Uint8Array
    }
  | { action: 'view'; view: View }
  | { action: 'fence' }
  | { action: 'stage'; generation: number; change?: ReplicaWrite }
  | { action: 'publish'; applied: number[]; time: bigint; durable: boolean }
  | { action: 'close' }

export type ToSupervisor =
  | Output
  | { action: 'propose'; local: LocalCopy; change: ReplicaWrite; term: number; time: bigint }
  | { action: 'fetch'; id: string }
  | { action: 'command'; body: Uint8Array; id: number }
  | { action: 'sync' }
  | { action: 'interrupt'; id: number }

export interface Address {
  readonly port: number
  readonly uri: string
  readonly host: string
}

type Packet<T> =
  | { id: number; request: T }
  | { id: number; result?: unknown; error?: { message: string; code: number } }
type Send<T> = (packet: Packet<T>, done: (error: Error | null) => void) => void

// A peer can receive a storage request while its own proposal is outstanding.
// Route replies separately so neither side blocks the other's message pump.
export class Channel<Out, In> {
  #sequence = 0
  #closed = false
  #pending = new Map<number, (value?: unknown, error?: Error) => void>()
  constructor(
    private send: Send<Out>,
    private handle: (request: In) => Promise<unknown>,
  ) {}
  call<T = void>(request: Out, timeout = 0): Promise<T> {
    return new Promise((resolve, reject) => {
      if (this.#closed) return reject(new MongoError(91, 'Replica process disconnected'))
      const id = ++this.#sequence
      let timer: ReturnType<typeof setTimeout> | undefined
      const finish = (value?: unknown, error?: Error) => {
        if (!this.#pending.delete(id)) return
        clearTimeout(timer)
        if (error) reject(error)
        else resolve(value as T)
      }
      this.#pending.set(id, finish)
      if (timeout)
        timer = setTimeout(
          () => finish(undefined, new MongoError(50, 'Replica process timed out')),
          timeout,
        )
      try {
        this.send({ id, request }, (error) => {
          if (error) finish(undefined, error)
        })
      } catch (e) {
        finish(undefined, e as Error)
      }
    })
  }
  receive = async (packet: Packet<In>) => {
    const { id } = packet
    if (!('request' in packet)) {
      const { error, result } = packet
      this.#pending.get(id)?.(result, error && new MongoError(error.code, error.message))
      return
    }
    let reply: Packet<Out>
    try {
      reply = { id, result: await this.handle(packet.request) }
    } catch (e) {
      reply = {
        id,
        error: {
          code: e instanceof MongoError ? e.code : 1,
          message: e instanceof Error ? e.message : 'Replica operation failed',
        },
      }
    }
    if (!this.#closed) {
      try {
        this.send(reply, (error) => {
          if (error) this.close()
        })
      } catch {
        this.close()
      }
    }
  }
  close() {
    this.#closed = true
    for (const finish of this.#pending.values())
      finish(undefined, new MongoError(91, 'Replica process disconnected'))
  }
}
