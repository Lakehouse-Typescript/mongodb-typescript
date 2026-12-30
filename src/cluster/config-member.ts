import { routerTurns, validateGroup } from '../sharding/router-turn.js'
import { CommitQueue } from '../storage/persistence.js'
import { X509Certificate } from 'node:crypto'
import { mkdir, readdir, rename } from 'node:fs/promises'
import { join } from 'node:path'
import type { Socket } from 'node:net'
import { createServer } from 'node:tls'
import { ObjectId } from '../bson/bson.js'
import { configEngine, type ConfigRequest, type ConfigStatus } from './config-engine.js'
import { fileStorage } from '../storage/file.js'
import {
  configuration,
  transport,
  type PeerTLS,
  type ReplicaPeer,
} from '../replication/peer-transport.js'
import { endpoint, hostName, hostPort, verifyName } from '../replication/peer-address.js'
import { link, validPin, fingerprint } from '../sharding/shard-network.js'
import { readSnapshot, snapshot } from '../storage/storage.js'
import { check, equal, MongoError, object } from '../values.js'

export interface ConfigMemberOptions {
  directory: string
  clusterId: string
  id: number
  members: readonly ReplicaPeer[]
  tls: PeerTLS
  routerFingerprint256: string
  routerGroup?: string
  bindHost?: string
  peerBindHost?: string
  onError?: (error: unknown) => void
}

export type ConfigWire =
  | Exclude<ConfigRequest, { action: 'open' | 'receive' }>
  | {
      action: 'attach'
      clusterId: string
      id: number
      owner: string
      pins: string[]
      routerGroup?: string
      repair: boolean
    }

export async function startConfigMember({
  directory,
  clusterId,
  id,
  members,
  tls,
  routerFingerprint256,
  routerGroup,
  bindHost,
  peerBindHost,
  onError,
}: ConfigMemberOptions) {
  check(
    typeof directory === 'string' && directory.length,
    'Expected a configuration member directory',
    72,
  )
  check(
    Array.isArray(members) &&
      members.length >= 1 &&
      members.length <= 7 &&
      members.every((m) => object(m) && !m.arbiterOnly),
    'Expected one to seven configuration voters',
    72,
  )
  validateGroup(routerGroup)
  const turns = routerTurns()
  const attachments = new CommitQueue()
  const peers = { setName: 'configRS', setId: clusterId, id, members, peerTLS: tls, peerBindHost }
  const layout = configuration(peers)
  const pins = members.map((m) => m.fingerprint256)
  check(
    validPin(routerFingerprint256) && !pins.includes(routerFingerprint256),
    'Expected a distinct router certificate',
    72,
  )
  const local = endpoint(members[id])
  verifyName(new X509Certificate(tls.cert), local.host, 'Configuration server')
  const host = bindHost === undefined ? local.host : hostName(bindHost, true)
  const identity = JSON.stringify([
    'mdbts-config-service-1',
    clusterId,
    id,
    pins,
    routerFingerprint256,
    ...(routerGroup ? [routerGroup] : []),
  ])
  // The transport also checks the complete advertised peer layout. Both
  // the persisted vote and its certificate identity survive address changes.
  const group = JSON.stringify([
    'mdbts-config-service-1',
    layout,
    routerFingerprint256,
    ...(routerGroup ? [routerGroup] : []),
  ])
  await mkdir(directory, { recursive: true })
  const voter = join(directory, 'voter')
  let engine: Awaited<ReturnType<typeof configEngine>> | undefined
  let peer: Awaited<ReturnType<typeof transport>> | undefined
  const sessions = new Set<Promise<void>>()
  let closing: Promise<void> | undefined,
    failed = false
  const sockets = new Set<Socket>()
  const { cert, key, ca, passphrase } = tls
  const server = createServer({
    cert,
    key,
    ca,
    passphrase,
    requestCert: true,
    rejectUnauthorized: true,
    minVersion: 'TLSv1.2',
    handshakeTimeout: 5000,
  })
  const marker = await fileStorage(join(directory, 'config-member.bson'))
  const release = await (await fileStorage(join(directory, 'service'))).acquireBackup!(undefined)
  let owner: string | undefined, bytes: Uint8Array | undefined
  let initializing = false
  function guard() {
    check(!closing && !failed, 'Configuration member closed', 91)
    check(engine, 'Configuration voter needs repair from a surviving majority', 14)
    return engine
  }
  async function boot() {
    const running = await configEngine(
      { action: 'open', directory: voter, id, setId: clusterId, count: members.length },
      {
        identity,
        call(target, message) {
          check(peer, 'Configuration transport is starting', 91)
          return peer.call(target, message)
        },
        role(primary) {
          if (!primary) turns.leave()
        },
        failed(error) {
          if (!failed) {
            failed = true
            void close().catch(() => {})
            onError?.(error)
          }
        },
      },
    )
    try {
      // Mark the snapshot durable before this voter can accept a peer request.
      if (initializing) {
        const ready = await snapshot({ identity })
        await marker.save(ready, bytes)
        bytes = ready
        initializing = false
      }
      peer = await transport(peers, group, 2500, running.receive)
      engine = running
    } catch (error) {
      await running.dispatch({ action: 'close' })
      throw error
    }
  }
  async function close() {
    return (closing ??= (async () => {
      try {
        const stopped = new Promise<void>((resolve) => server.close(() => resolve()))
        for (const socket of sockets) socket.destroy()
        await stopped
        turns.leave()
        await Promise.all(sessions)
      } finally {
        try {
          await peer?.close()
        } finally {
          try {
            await engine?.dispatch({ action: 'close' })
          } finally {
            await release()
          }
        }
      }
    })())
  }
  const status = () => guard().dispatch({ action: 'status' }) as Promise<ConfigStatus>
  try {
    bytes = await marker.load()
    if (bytes) {
      const saved = await readSnapshot(bytes)
      check(
        saved.identity === identity &&
          (saved.owner === undefined ||
            (typeof saved.owner === 'string' && /^[a-f0-9]{24}$/.test(saved.owner))),
        'Configuration directory belongs to another member',
        72,
      )
      owner = saved.owner
      initializing = !owner && saved.initializing === true
    } else {
      const names = await readdir(directory)
      check(
        names.every((name) => name === 'service.lock' || name === 'voter'),
        'Use a dedicated configuration member directory',
        72,
      )
    }
    const files: string[] = await readdir(voter).catch((error: NodeJS.ErrnoException) => {
      if (error.code !== 'ENOENT') throw error
      return []
    })
    check(bytes || !files.length, 'Missing configuration member identity', 14)
    if (!bytes) {
      // Persist the identity first so an interrupted first boot can resume.
      initializing = true
      bytes = await snapshot({ identity, initializing })
      await marker.save(bytes, undefined)
    }
    if (initializing || files.includes('peer.bson')) {
      try {
        await boot()
      } catch (error) {
        if (initializing || !(error instanceof MongoError) || error.code !== 14) throw error
        onError?.(error)
      }
    }
    server.on('connection', (socket) => {
      sockets.add(socket)
      socket.once('close', () => sockets.delete(socket))
    })
    server.on('secureConnection', (socket) => {
      if (
        closing ||
        !socket.authorized ||
        socket.getPeerX509Certificate()?.fingerprint256 !== routerFingerprint256
      ) {
        socket.destroy()
        return
      }
      socket.setTimeout(10000, () => socket.destroy())
      let attached = false
      const connection = link<never, ConfigWire>(socket, async (msg) => {
        check(object(msg) && !closing && !failed, 'Configuration member unavailable', 91)
        if (msg.action === 'attach') {
          return attachments.run(async () => {
            check(
              (routerGroup || !sessions.size) && !attached && !socket.destroyed,
              'Configuration voter is already attached',
              112,
            )
            check(
              msg.routerGroup === routerGroup &&
                (!routerGroup || msg.owner === routerGroup) &&
                msg.clusterId === clusterId &&
                msg.id === id &&
                equal(msg.pins, pins) &&
                typeof msg.owner === 'string' &&
                /^[a-f0-9]{24}$/.test(msg.owner),
              'Incorrect configuration server identity',
              72,
            )
            check(
              !owner || owner === msg.owner,
              'Configuration member belongs to another router catalog',
              72,
            )
            sessions.add(connection.drained)
            if (!owner) {
              const next = await snapshot({ identity, owner: msg.owner })
              await marker.save(next, bytes)
              owner = msg.owner
              bytes = next
            }
            if (!engine && msg.repair === true) {
              try {
                await rename(voter, voter + '.saved-' + new ObjectId().toHexString())
              } catch (error) {
                if ((error as NodeJS.ErrnoException).code !== 'ENOENT') throw error
              }
              await boot()
            }
            const state = await status()
            attached = true
            socket.setTimeout(0)
            return { pid: process.pid, directory, state }
          })
        }
        check(attached && sessions.has(connection.drained), 'Attach the router first', 13)
        if (routerGroup && msg.action === 'enter') {
          return turns.enter(socket, async () => {
            check(!socket.destroyed, 'Router disconnected', 91)
            const state = (await guard().dispatch({ action: 'enter' })) as Pick<
              ConfigStatus,
              'term' | 'revision'
            >
            check(!socket.destroyed, 'Router disconnected', 91)
            return state
          })
        }
        if (routerGroup && msg.action === 'leave') return turns.leave(socket)
        check(
          ['status', 'stepUp', 'stepDown', 'publish', 'read'].includes(msg.action),
          'Unknown configuration command',
          59,
        )
        if (msg.action === 'publish') {
          const record = await readSnapshot(msg.data)
          check(
            record.format === 'mdbts-routing-1' &&
              record.network?.owner === owner &&
              record.network.clusterId === clusterId &&
              equal(record.network.configPins, pins) &&
              record.network.router === routerFingerprint256 &&
              record.network.routerGroup === routerGroup,
            'Incorrect configuration catalog identity',
            72,
          )
          if (routerGroup) {
            turns.validate(socket, msg.turn)
            return guard().dispatch(msg, () => turns.validate(socket, msg.turn))
          }
        }
        return guard().dispatch(msg)
      })
      void connection.drained.then(() => {
        turns.leave(socket)
        sessions.delete(connection.drained)
      })
    })
    await new Promise<void>((resolve, reject) => {
      server.once('error', reject)
      server.listen(local.port, host, () => {
        server.off('error', reject)
        resolve()
      })
    })
    return {
      id,
      address: hostPort(local.host, local.port),
      fingerprint256: fingerprint(tls),
      get needsRepair() {
        return !engine
      },
      status,
      close,
    }
  } catch (error) {
    await close()
    throw error
  }
}
