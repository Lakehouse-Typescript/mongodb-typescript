import type { RouterTurn } from '../sharding/router-turn.js'
import { join } from 'node:path'
import { Binary, ObjectId, Timestamp, deserialize, serialize } from '../bson/bson.js'
import { fileStorage } from '../storage/file.js'
import { store, table } from '../indexes/indexes.js'
import { bootstrap } from '../replication/peer-membership.js'
import { elections } from '../replication/peer-election.js'
import { peerStore } from '../replication/peer-store.js'
import type { CallPeer } from '../replication/peer-transport.js'
import { verifySnapshot } from '../storage/storage.js'
import { Member, Topology } from '../replication/topology.js'
import { check } from '../values.js'

export type ConfigRequest =
  | {
      action: 'open'
      directory: string
      id: number
      setId: string
      count: number
      repair?: boolean
    }
  | { action: 'receive'; from: number; body: Uint8Array }
  | { action: 'read'; known?: string }
  | { action: 'status' | 'stepDown' | 'stepUp' | 'close' }
  | { action: 'publish'; data: Uint8Array; previous: string; turn?: RouterTurn }
  | { action: 'enter' | 'leave' }
export type ConfigReply =
  | { action: 'send'; target: number; body: Uint8Array }
  | { action: 'role'; primary: boolean; term: number }
export type ConfigStatus = {
  term: number
  primary: boolean
  revision: string
  index: number
  lastTerm: number
}

const decode = (body: Uint8Array) => deserialize(body, { promoteLongs: false })
export async function configEngine(
  { directory, id, setId, count }: Extract<ConfigRequest, { action: 'open' }>,
  hooks: {
    call: CallPeer
    role(primary: boolean, term: number): void
    failed(error: unknown): void
    identity?: string
  },
) {
  const release = await (await fileStorage(join(directory, 'peer-owner'))).acquireBackup!(undefined)
  try {
    const replica = await peerStore(
      directory,
      setId,
      hooks.identity ?? JSON.stringify(['config-1', setId, count, id]),
      1,
      count,
      bootstrap(count),
      id,
    )
    const set = new Topology('configRS', true, new ObjectId(setId))
    set.electionMS = 1000
    set.heartbeatMS = 150
    const clock = {
      get operationTime() {
        return replica.committed.image.history.operationTime!
      },
    }
    for (let i = 0; i < count; i++) new Member(set, clock, () => 'config-' + i)
    set.local = set.members[id]
    const protocol = elections(set, replica, {
      call: hooks.call,
      promote() {
        hooks.role(true, replica.term)
      },
      async demote() {
        hooks.role(false, replica.term)
      },
      apply() {},
      failed: hooks.failed,
    })
    // The consensus store retains the complete routing snapshot in bounded
    // BSON documents, even when change history spans multiple documents.
    function parts() {
      return replica.committed.image.states.get('config')?.get('routing')?.docs
    }
    function revision() {
      const first = parts()?.values().next().value
      if (!first) {
        check(!replica.committed.point.data, 'Missing configuration snapshot', 14)
        return ''
      }
      check(first._id === 0 && first.data instanceof Binary, 'Invalid routing snapshot', 14)
      return Buffer.from(first.data.buffer.subarray(0, 32)).toString('hex')
    }
    async function read() {
      const rows = parts()
      if (!rows) {
        revision()
        return
      }
      const data = Buffer.concat(
        Array.from(rows.values(), (row, i) => {
          check(
            row._id === i && row.data instanceof Binary,
            'Invalid configuration snapshot part',
            14,
          )
          return row.data.buffer
        }),
      )
      await verifySnapshot(data)
      return data
    }
    await read()
    protocol.start()
    const dispatch = async (msg: ConfigRequest, validate?: () => void) => {
      switch (msg.action) {
        case 'receive':
          return serialize(await protocol.receive(msg.from, decode(msg.body)))
        case 'status':
          return {
            term: replica.term,
            primary: set.primary === set.local,
            revision: revision(),
            index: replica.point.index,
            lastTerm: replica.point.term,
          } satisfies ConfigStatus
        case 'stepUp':
          return protocol.control({ replSetStepUp: 1 })
        case 'stepDown':
          return protocol.control({ replSetStepDown: 2, secondaryCatchUpPeriodSecs: 1 })
        case 'enter':
          await set.readBarrier!()
          check(set.primary === set.local, 'Configuration primary changed', 10107)
          return { term: replica.term, revision: revision() }
        case 'read':
          await set.readBarrier!()
          if (msg.known && revision() === msg.known) return msg.known
          return read()
        case 'publish': {
          await verifySnapshot(msg.data)
          const t = table(),
            size = 4 * 1024 * 1024
          for (let offset = 0; offset < msg.data.length; offset += size)
            store(t, {
              _id: offset / size,
              data: new Binary(msg.data.subarray(offset, offset + size)),
            })
          const prior = replica.committed.image.history
          const history = {
            ...prior,
            operationTime: new Timestamp(prior.operationTime!.toBigInt() + 1n),
          }
          await protocol.write(
            { states: new Map([['config', new Map([['routing', t]])]]), history },
            () => {
              validate?.()
              check(
                !msg.turn || msg.turn.term === replica.term,
                'Router turn belongs to a previous term',
                10107,
              )
              check(revision() === msg.previous, 'Configuration catalog changed', 112)
            },
          )
          return
        }
        case 'close':
          try {
            await protocol.stop()
          } finally {
            await release()
          }
          return
      }
    }
    return { dispatch, receive: protocol.receive }
  } catch (error) {
    await release()
    throw error
  }
}
