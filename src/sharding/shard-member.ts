import { shardFence, validateGroup } from './router-turn.js'
import { CommitQueue } from '../storage/persistence.js'
import { join } from 'node:path'
import { mkdir, readdir } from 'node:fs/promises'
import { createServer } from 'node:tls'
import type { Socket } from 'node:net'
import type { PeerTLS } from '../replication/peer-transport.js'
import { defaultHost, hostName, hostPort } from '../replication/peer-address.js'
import { fingerprint, link, validPin, type NetworkRequest } from './shard-network.js'
import { shardEngine } from './shard-engine.js'
import { fileStorage } from '../storage/file.js'
import { readSnapshot, snapshot, verifySnapshot } from '../storage/storage.js'
import { check, equal, object } from '../values.js'

export interface ShardMemberOptions {
  directory: string
  clusterId: string
  shard: string
  member: number
  host?: string
  port?: number
  tls: PeerTLS
  routerFingerprint256: string
  routerGroup?: string
}

// Concurrent sessions can share verified bytes, but never mutable query
// state. Retire the shared reference when its last reader releases it.
function shardSnapshots(directory: string) {
  const images = new Map<string, { users: number; data: Promise<Uint8Array | undefined> }>()
  async function read(generation: string) {
    const file = await fileStorage(join(directory, generation + '.bson'))
    const data = await file.load()
    if (data) {
      check(
        Buffer.from(data.subarray(0, 32)).toString('hex') === generation,
        'Incorrect shard generation',
        14,
      )
      await verifySnapshot(data)
    }
    return data
  }
  return (generation: string) => {
    let image = images.get(generation)
    if (!image) {
      image = { users: 0, data: read(generation) }
      images.set(generation, image)
    }
    image.users++
    return {
      data: image.data,
      release() {
        if (!--image.users) images.delete(generation)
      },
    }
  }
}

export async function startShardMember({
  directory,
  clusterId,
  shard,
  member,
  host = defaultHost,
  port = 0,
  tls,
  routerFingerprint256,
  routerGroup,
}: ShardMemberOptions) {
  check(
    typeof directory === 'string' && directory.length,
    'Expected a dedicated shard directory',
    72,
  )
  check(
    typeof clusterId === 'string' && /^[a-f0-9]{24}$/.test(clusterId),
    'Expected a 24-digit hexadecimal cluster id',
    72,
  )
  check(
    typeof shard === 'string' &&
      /^[a-zA-Z0-9_-]{1,64}$/.test(shard) &&
      Number.isInteger(member) &&
      member >= 0 &&
      member < 7,
    'Invalid shard member identity',
    72,
  )
  check(Number.isInteger(port) && port >= 0 && port <= 65535, 'Invalid shard member port', 72)
  const bind = hostName(host, true)
  const fingerprint256 = fingerprint(tls)
  check(
    validPin(routerFingerprint256) && fingerprint256 !== routerFingerprint256,
    'Expected a distinct router certificate fingerprint',
    72,
  )
  validateGroup(routerGroup)
  const identity = {
    ...(routerGroup && { routerGroup }),
    format: 'mdbts-network-shard-1',
    clusterId,
    shard,
    member,
    fingerprint256,
    routerFingerprint256,
  }
  await mkdir(directory, { recursive: true })
  const lock = await fileStorage(join(directory, 'service'))
  const release = await lock.acquireBackup!(undefined)
  try {
    const file = await fileStorage(join(directory, 'identity.bson'))
    let bytes = await file.load()
    let owner: string | undefined
    if (bytes) {
      const { owner: saved, ...config } = await readSnapshot(bytes)
      check(
        equal(config, identity) && typeof saved === 'string' && /^[0-9a-f]{24}$/.test(saved),
        'Shard directory belongs to another member',
        72,
      )
      owner = saved
    } else {
      check(
        !(await readdir(directory)).some((name) => name.endsWith('.bson')),
        'Use a fresh directory for a network shard',
        72,
      )
    }
    const { cert, key, ca, passphrase } = tls
    const sockets = new Set<Socket>()
    const sessions = new Set<Promise<void>>()
    const queue = new CommitQueue()
    const pinSnapshot = shardSnapshots(directory)
    const fence = routerGroup ? await shardFence(directory) : undefined
    let closing: Promise<void> | undefined
    const server = createServer(
      {
        cert,
        key,
        ca,
        passphrase,
        requestCert: true,
        rejectUnauthorized: true,
        minVersion: 'TLSv1.2',
        handshakeTimeout: 5000,
      },
      (socket) => {
        if (
          closing ||
          !socket.authorized ||
          socket.getPeerX509Certificate()?.fingerprint256 !== routerFingerprint256
        ) {
          socket.destroy()
          return
        }
        let attached = false,
          opened = false
        let engine = shardEngine()
        socket.setTimeout(10000, () => socket.destroy())
        let reader: ReturnType<typeof shardEngine> | undefined
        let image: ReturnType<typeof pinSnapshot> | undefined
        function unpin() {
          reader = undefined
          image?.release()
          image = undefined
        }
        const connection = link<never, NetworkRequest>(socket, async (msg) => {
          check(object(msg), 'Invalid member request', 14)
          // Each socket handles its messages in order. The immutable bytes
          // remain usable if another session collects the file mid-query.
          if (msg.action === 'pin' || msg.action === 'unpin') {
            check(
              fence && attached && sessions.has(connection.drained),
              'Attach a shared router first',
              13,
            )
            unpin()
            if (opened) engine = shardEngine()
            opened = false
            if (msg.action === 'unpin') return
            check(
              (msg.member ?? 0) === member &&
                typeof msg.generation === 'string' &&
                /^[a-f0-9]{64}$/.test(msg.generation),
              'Invalid shard snapshot',
              14,
            )
            const generation = msg.generation
            image = pinSnapshot(generation)
            try {
              const bytes = await image.data
              if (!bytes) return { current: false }
              const view = shardEngine({ generation, bytes })
              const result = await view({
                action: 'open',
                directory,
                generation,
                member: msg.member,
              })
              reader = view
              return result
            } finally {
              if (!reader) unpin()
            }
          }
          if (reader) {
            check(
              msg.action !== 'open' && 'generation' in msg,
              'Release the pinned snapshot first',
              20,
            )
            return reader(msg)
          }
          return queue.run(async () => {
            if (msg.action === 'attach') {
              check(
                !attached && (routerGroup || !sessions.size),
                'Shard member is already attached',
                112,
              )
              check(
                msg.routerGroup === routerGroup &&
                  (!routerGroup || msg.owner === routerGroup) &&
                  msg.clusterId === clusterId &&
                  msg.shard === shard &&
                  msg.index === member &&
                  typeof msg.owner === 'string' &&
                  /^[0-9a-f]{24}$/.test(msg.owner),
                'Incorrect shard identity',
                72,
              )
              check(!owner || msg.owner === owner, 'Shard belongs to another router catalog', 72)
              sessions.add(connection.drained)
              if (!owner) {
                const next = await snapshot({ ...identity, owner: msg.owner })
                await file.save(next, bytes)
                owner = msg.owner
                bytes = next
              }
              attached = true
              socket.setTimeout(0)
              return { pid: process.pid, directory }
            }
            check(attached && sessions.has(connection.drained), 'Attach the router first', 13)
            if (msg.action === 'heartbeat') return
            if (fence) {
              if (msg.action === 'open') await fence.enter(socket, msg.turn, !!msg.generation)
              else {
                fence.check(socket)
                check(
                  msg.action !== 'decision' && msg.action !== 'recover',
                  'Use shared catalog decisions',
                  72,
                )
              }
            }
            if (msg.action === 'recover')
              return (await fileStorage(join(directory, 'decision.bson'))).load()
            check(
              [
                'open',
                'vote',
                'prepare',
                'decision',
                'install',
                'collect',
                'stats',
                'read',
                'events',
                'lookup',
                'watch',
                'query',
                'catalog',
                'explain',
              ].includes(msg.action),
              'Unknown shard operation',
              59,
            )
            if (msg.action !== 'decision')
              check(
                typeof msg.generation === 'string' &&
                  (/^[a-f0-9]{64}$/.test(msg.generation) ||
                    (!msg.generation && ['open', 'vote'].includes(msg.action))),
                'Invalid member generation',
                14,
              )
            if (msg.action === 'open') {
              check(
                (!opened || routerGroup) && (msg.member ?? 0) === member,
                'Unexpected shard voter',
                72,
              )
              // The server owns the path. The network request cannot select it.
              const result = await engine({ ...msg, directory })
              opened = true
              return result
            }
            check(opened, 'Open the shard before sending operations', 13)
            return engine(msg)
          })
        })
        void connection.drained.then(() => {
          unpin()
          sessions.delete(connection.drained)
        })
      },
    )
    server.on('connection', (socket) => {
      sockets.add(socket)
      socket.once('close', () => sockets.delete(socket))
    })
    await new Promise<void>((resolve, reject) => {
      server.once('error', reject)
      server.listen(port, bind, () => {
        server.off('error', reject)
        resolve()
      })
    })
    const address = server.address()
    check(address && typeof address === 'object', 'Missing shard listener', 6)
    return {
      port: address.port,
      host: bind,
      address: hostPort(bind, address.port),
      fingerprint256,
      close() {
        return (closing ??= (async () => {
          const stopped = new Promise<void>((resolve) => server.close(() => resolve()))
          for (const socket of sockets) socket.destroy()
          await stopped
          await Promise.all(sessions)
          await queue.pending
          await release()
        })())
      },
    }
  } catch (error) {
    await release()
    throw error
  }
}
