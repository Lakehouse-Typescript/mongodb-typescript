import type { RouterTurn } from './router-turn.js'
import { remoteWorker, type Target } from './shard-network.js'
import { fileStorage } from '../storage/file.js'
import { join } from 'node:path'
import { clusterWorker } from '../cluster/cluster-worker.js'
import type { ShardRequest } from './shard-engine.js'

export interface ShardReplicaMember {
  readonly id: number
  readonly address?: string
  readonly tags: Readonly<Record<string, string>>
  readonly directory: string
  readonly pid: number | undefined
  readonly online: boolean
  readonly primary: boolean
  readonly secondary: boolean
  readonly reads: number
  stop(): Promise<void>
  restart(): Promise<void>
  stats(): Promise<{ ns: string; count: number; bytes: number }[]>
}

export interface ShardServer {
  readonly members: readonly ShardReplicaMember[]
  readonly primary: ShardReplicaMember | undefined
  readonly term: number
  stepDown(): Promise<void>
  readonly id: string
  readonly directory: string
  readonly pid: number | undefined
  stop(): Promise<void>
  restart(): Promise<void>
  stats(): Promise<{ ns: string; count: number; bytes: number }[]>
}

export function shardHost(id: string, directory: string, onLoss: () => void, target?: Target) {
  const remote = target && remoteWorker(target, onLoss)
  const worker =
    remote ??
    clusterWorker<ShardRequest>(
      new URL('./shard-process.js', import.meta.url),
      'Shard ' + id,
      async () => {},
      onLoss,
    )
  return {
    get directory() {
      return remote?.directory ?? directory
    },
    address: remote?.address,
    heartbeat: remote?.heartbeat,
    attach: remote?.attach,
    async recover() {
      if (remote) return remote.recover()
      return (await fileStorage(join(directory, 'decision.bson'))).load()
    },
    id,
    call<T = void>(req: ShardRequest, timeout?: number) {
      return worker.call<T>(req, timeout)
    },
    stop: worker.stop,
    get pid() {
      return worker.pid
    },
    async pin(generation: string, member?: number) {
      return remote!.start<{ term: number; candidate: number; current: boolean }>({
        action: 'pin',
        generation,
        member,
      })
    },
    async unpin() {
      if (remote?.pid) await remote.call({ action: 'unpin' }, 3000).catch(() => remote.stop())
    },
    async open(generation: string, member?: number, turn?: RouterTurn) {
      return worker.start<{ term: number; candidate: number; current: boolean }>({
        action: 'open',
        directory: remote ? '' : directory,
        generation,
        member,
        turn,
      })
    },
  }
}
