import { validateGroup } from './router-turn.js'
import { X509Certificate } from 'node:crypto'
import { Binary, deserialize, ObjectId, serialize } from '../bson/bson.js'
import { isIP } from 'node:net'
import { join } from 'node:path'
import { connect, type TLSSocket } from 'node:tls'
import { fileStorage } from '../storage/file.js'
import { defaultHost, hostName, hostPort } from '../replication/peer-address.js'
import type { PeerTLS } from '../replication/peer-transport.js'
import { Channel } from '../replication/replica-channel.js'
import type { ShardRequest } from './shard-engine.js'
import { readSnapshot, snapshot } from '../storage/storage.js'
import { check, equal, MongoError, object } from '../values.js'

export interface ShardEndpoint {
  host?: string
  port: number
  fingerprint256: string
}
export interface ShardNetwork {
  clusterId: string
  tls: PeerTLS
  shards: Record<string, readonly ShardEndpoint[]>
  configServers?: readonly ShardEndpoint[]
  routerGroup?: string
  connectTimeoutMS?: number
  reconnectIntervalMS?: number
}
export interface NetworkIdentity {
  clusterId: string
  owner: string
  router: string
  pins: string[][]
  configPins?: string[]
  routerGroup?: string
}
export interface Target {
  network: ShardNetwork
  identity: NetworkIdentity
  shard: string
  index: number
}
export function validPin(value: unknown) {
  return typeof value === 'string' && /^([A-F0-9]{2}:){31}[A-F0-9]{2}$/.test(value)
}
export function fingerprint(tls: PeerTLS) {
  check(tls?.cert && tls.key && tls.ca, 'Expected shard certificate, key and CA', 72)
  return new X509Certificate(tls.cert).fingerprint256
}
export function validateNetwork(network: ShardNetwork) {
  check(
    object(network) &&
      typeof network.clusterId === 'string' &&
      /^[0-9a-f]{24}$/.test(network.clusterId),
    'Expected a 24-digit hexadecimal cluster id',
    72,
  )
  validateGroup(network.routerGroup)
  check(
    !network.routerGroup || network.configServers,
    'A shared router group requires network configuration servers',
    72,
  )
  check(object(network.shards), 'Expected named shard endpoints', 72)
  for (const n of [network.connectTimeoutMS, network.reconnectIntervalMS])
    check(
      n === undefined || (Number.isSafeInteger(n) && n > 0 && n <= 2147483647),
      'Expected a positive network timeout',
      72,
    )
  const names = Object.keys(network.shards)
  check(
    names.length > 0 &&
      names.length <= 64 &&
      names.every((name) => /^[a-zA-Z0-9_-]{1,64}$/.test(name)),
    'Expected one to 64 named shards',
    72,
  )
  const count = network.shards[names[0]]?.length
  const addresses = new Set<string>()
  const pins = new Set([fingerprint(network.tls)])
  const groups = Object.values(network.shards)
  if (network.configServers !== undefined) {
    check(
      Array.isArray(network.configServers) &&
        network.configServers.length >= 1 &&
        network.configServers.length <= 7,
      'Expected one to seven configuration endpoints',
      72,
    )
    groups.push(network.configServers)
  }
  for (const members of groups) {
    check(
      Array.isArray(members) &&
        (members === network.configServers || members.length === count) &&
        count >= 1 &&
        count <= 7,
      'Expected the same count of one through seven members per shard',
      72,
    )
    for (const member of members) {
      check(
        object(member) && validPin(member.fingerprint256) && !pins.has(member.fingerprint256),
        'Expected distinct router and member certificate fingerprints',
        72,
      )
      pins.add(member.fingerprint256)
      check(
        Number.isInteger(member.port) && member.port > 0 && member.port <= 65535,
        'Invalid shard member port',
        72,
      )
      const address = hostPort(hostName(member.host ?? defaultHost), member.port)
      check(!addresses.has(address), 'Expected distinct cluster member endpoints', 72)
      addresses.add(address)
    }
  }
  return { names, count }
}

// Keep the router identity across an interrupted bootstrap, including one
// that reached a voter before the first catalog could be published.
export async function routerOwnership(directory: string, remote: boolean) {
  const file = await fileStorage(join(directory, 'network-owner.bson'))
  let bytes = await file.load()
  check(remote || !bytes, 'Supply the saved network shard configuration', 72)
  const state = bytes && (await readSnapshot(bytes))
  check(
    !state ||
      (typeof state.owner === 'string' &&
        /^[0-9a-f]{24}$/.test(state.owner) &&
        (state.layout === undefined ||
          (typeof state.layout === 'string' &&
            /^(catalog\.bson|(?:config|remote)-[1-7]-[a-f0-9]{24})$/.test(state.layout)))),
    'Invalid router identity',
    14,
  )
  let claimed: string | undefined = state?.owner
  return {
    layout: state?.layout as string | undefined,
    async claim(saved?: NetworkIdentity, group?: string) {
      const owner = (claimed ??= group ?? saved?.owner ?? new ObjectId().toHexString())
      check(!group || group === owner, 'Router directory belongs to a different group', 72)
      if (!bytes) {
        bytes = await snapshot({ owner })
        await file.save(bytes, undefined)
      }
      return owner
    },
    async confirm(owner: string, layout: string) {
      if (!state?.layout) await file.save(await snapshot({ owner, layout }), bytes)
    },
  }
}

export function bindNetwork(
  owner: string,
  network: ShardNetwork,
  names: string[],
  saved?: NetworkIdentity,
) {
  const identity: NetworkIdentity = {
    clusterId: network.clusterId,
    owner,
    router: fingerprint(network.tls),
    ...(network.routerGroup && { routerGroup: network.routerGroup }),
    pins: names.map((id) => network.shards[id].map((m) => m.fingerprint256)),
    ...(network.configServers && {
      configPins: network.configServers.map((m) => m.fingerprint256),
    }),
  }
  check(
    !saved || equal(saved, identity),
    'Network configuration differs from the saved catalog',
    72,
  )
  return identity
}
export type NetworkRequest =
  | ShardRequest
  | {
      action: 'attach'
      clusterId: string
      owner: string
      routerGroup?: string
      shard: string
      index: number
    }
  | { action: 'recover' }
  | { action: 'heartbeat' }
  | { action: 'pin'; generation: string; member?: number }
  | { action: 'unpin' }

const maxBytes = 512 * 1024 * 1024
// Each packet is one length-prefixed BSON document. Only the internal
// snapshot and query payloads are binary. They stay opaque on the wire.
export function link<Out, In>(socket: TLSSocket, handle: (request: In) => Promise<unknown>) {
  const channel = new Channel<Out, In>((packet, done) => {
    const bytes = serialize(packet)
    check(bytes.byteLength <= maxBytes, 'Shard packet is too large', 10334)
    socket.write(bytes, (error) => done(error ?? null))
  }, handle)
  socket.setNoDelay(true)
  socket.setKeepAlive(true, 5000)
  socket.on('error', () => socket.destroy())
  socket.once('close', () => channel.close())
  const drained = (async () => {
    const prefix = Buffer.alloc(4)
    let used = 0,
      length = 0
    const chunks: Buffer[] = []
    try {
      for await (const input of socket) {
        let part: Buffer = input
        while (part.length && !socket.destroyed) {
          if (!length) {
            const n = part.copy(prefix, used, 0, Math.min(4 - used, part.length))
            used += n
            part = part.subarray(n)
            if (used < 4) continue
            length = prefix.readInt32LE()
            check(length >= 5 && length <= maxBytes, 'Invalid shard packet length', 14)
            chunks.push(prefix)
          }
          const n = Math.min(length - used, part.length)
          if (n) chunks.push(part.subarray(0, n))
          used += n
          part = part.subarray(n)
          if (used !== length) continue
          const packet = deserialize(Buffer.concat(chunks, length))
          check(Number.isSafeInteger(packet.id) && packet.id > 0, 'Invalid shard packet id', 14)
          if (packet.result instanceof Binary) packet.result = packet.result.value()
          if (object(packet.request))
            for (const [key, value] of Object.entries(packet.request))
              if (value instanceof Binary) packet.request[key] = value.value()
          chunks.length = length = used = 0
          await channel.receive(packet as Parameters<typeof channel.receive>[0])
        }
      }
    } catch {
      socket.destroy()
    } finally {
      channel.close()
      socket.destroy()
    }
  })()
  return { channel, drained, socket }
}

export function remoteWorker({ network, identity, shard, index }: Target, onLoss: () => void) {
  const endpoint = network.shards[shard][index]
  const host = hostName(endpoint.host ?? defaultHost),
    port = endpoint.port
  const address = hostPort(host, port)
  const timeout = network.connectTimeoutMS ?? 3000
  let active: ReturnType<typeof link<NetworkRequest, never>> | undefined
  let pid: number | undefined
  let opening: Promise<void> | undefined
  let pending: TLSSocket | undefined
  let opened = false,
    inFlight = 0
  let directory = 'tls://' + address
  async function stop() {
    pending?.destroy()
    await opening?.catch(() => {})
    const prev = active
    opened = false
    active = undefined
    pid = undefined
    if (!prev) return
    prev.socket.destroy()
    await prev.drained
  }
  async function call<T = void>(request: NetworkRequest, ms = 30000) {
    const connection = active
    check(connection && !connection.socket.destroyed, 'Shard ' + address + ' is unavailable', 6)
    inFlight++
    try {
      return await connection.channel.call<T>(request, ms)
    } catch (error) {
      if (error instanceof MongoError && error.code === 50) connection.socket.destroy()
      throw error
    } finally {
      inFlight--
    }
  }
  async function attach() {
    if (pid && active && !active.socket.destroyed) return
    return (opening ??= establish().finally(() => {
      opening = undefined
      pending = undefined
    }))
  }
  async function establish() {
    opened = false
    pid = undefined
    const socket = await dialMember(endpoint, network.tls, timeout, (s) => {
      pending = s
    })
    try {
      const connection = link<NetworkRequest, never>(socket, async () => {
        throw new MongoError(13, 'Unexpected member request')
      })
      active = connection
      socket.once('close', () => {
        if (active === connection) {
          active = undefined
          const online = opened
          opened = false
          pid = undefined
          if (online) onLoss()
        }
      })
      const info = await call<{ pid: number; directory: string }>(
        {
          action: 'attach',
          clusterId: identity.clusterId,
          owner: identity.owner,
          routerGroup: network.routerGroup,
          shard,
          index,
        },
        timeout,
      )
      check(
        active === connection &&
          !socket.destroyed &&
          Number.isSafeInteger(info?.pid) &&
          info.pid > 0 &&
          typeof info.directory === 'string',
        'Invalid shard handshake',
        6,
      )
      pid = info.pid
      directory = info.directory
    } catch (error) {
      socket.destroy()
      if (active?.socket === socket) active = undefined
      throw error
    }
  }
  return {
    address,
    get directory() {
      return directory
    },
    get pid() {
      return opened && active && !active.socket.destroyed ? pid : undefined
    },
    call,
    stop,
    attach,
    async recover() {
      await attach()
      return call<Uint8Array | undefined>({ action: 'recover' })
    },
    async heartbeat() {
      if (!inFlight) await call({ action: 'heartbeat' }, timeout)
    },
    async start<T>(request: ShardRequest | Extract<NetworkRequest, { action: 'pin' }>) {
      await attach()
      const result = await call<T>(request)
      opened = true
      return result
    },
  }
}

export async function dialMember(
  endpoint: ShardEndpoint,
  tls: PeerTLS,
  timeout: number,
  observe: (socket: TLSSocket) => void,
) {
  const host = hostName(endpoint.host ?? defaultHost),
    port = endpoint.port
  const address = hostPort(host, port)
  const { cert, key, ca, passphrase } = tls
  const socket = connect({
    host,
    port,
    cert,
    key,
    ca,
    passphrase,
    minVersion: 'TLSv1.2',
    rejectUnauthorized: true,
    ...(isIP(host) ? {} : { servername: host }),
  })
  observe(socket)
  try {
    await new Promise<void>((resolve, reject) => {
      const fail = (error: NodeJS.ErrnoException) => {
        // Configuration errors should surface even when the other members
        // form a majority. Only unavailable endpoints can rejoin later.
        const rejected = socket.authorizationError || error.code?.startsWith('ERR_TLS_CERT_')
        reject(
          new MongoError(
            rejected ? 18 : 6,
            'Cannot connect to member ' + address + ': ' + error.message,
          ),
        )
      }
      socket.on('error', fail)
      socket.once('close', () => reject(new MongoError(6, 'Member connection closed')))
      socket.setTimeout(timeout, () => socket.destroy(new Error('Member connection timed out')))
      socket.once('secureConnect', () => {
        socket.setTimeout(0)
        resolve()
      })
    })
    check(
      socket.authorized &&
        socket.getPeerX509Certificate()?.fingerprint256 === endpoint.fingerprint256,
      'Unexpected member certificate',
      18,
    )

    return socket
  } catch (error) {
    socket.destroy()
    throw error
  }
}
