import { needsDelay } from './peer-delay.js'
import { defaultHost, endpoint, hostName, hostPort, verifyName } from './peer-address.js'
import { X509Certificate } from 'node:crypto'
import { Agent, createServer, request } from 'node:https'
import type { IncomingMessage } from 'node:http'
import type { Socket } from 'node:net'
import { checkServerIdentity, type TLSSocket } from 'node:tls'
import { serialize, deserialize } from '../bson/bson.js'
import { validateReplica } from './replica-set.js'
import { check, MongoError, type Doc } from '../values.js'

export interface ReplicaPeer {
  /** Reserve this certificate and endpoint for a data-free voting member. */
  arbiterOnly?: boolean
  /** Address returned by driver discovery. Defaults to 127.0.0.1. */
  host?: string
  /** Address other voters use to connect. Defaults to host. */
  peerHost?: string
  port: number
  peerPort: number
  fingerprint256: string
}
export interface PeerTLS {
  cert: Buffer | string
  key: Buffer | string
  ca: Buffer | string
  passphrase?: string
}
export interface PeerConfig {
  setName: string
  setId: string
  id: number
  members: readonly ReplicaPeer[]
  peerTLS: PeerTLS
  /** Local interface for incoming voter requests. */
  peerBindHost?: string
}
export function configuration({ setName, setId, id, members, peerTLS }: PeerConfig) {
  check(Array.isArray(members), 'Expected a peer list')
  validateReplica(
    setName,
    members.length,
    members.map((m) => m.port),
    true,
    true,
  )
  check(
    typeof setId === 'string' && /^[a-f0-9]{24}$/.test(setId),
    'Expected a 24-digit hexadecimal replica set id',
  )
  check(Number.isInteger(id) && !!members[id], 'Invalid member id')
  const routes = members.map(endpoint)
  const ports = members.flatMap((m) => [m.port, m.peerPort])
  const addresses = routes.flatMap((m) => [
    hostPort(m.host, m.port),
    hostPort(m.peerHost, m.peerPort),
  ])
  check(
    ports.every((p) => Number.isInteger(p) && p > 0 && p <= 65535) &&
      new Set(addresses).size === addresses.length,
    'Expected distinct driver and peer addresses with ports from 1 through 65535',
  )
  const pins = members.map((m) => m.fingerprint256)
  check(
    pins.every((p) => typeof p === 'string' && /^([0-9A-F]{2}:){31}[0-9A-F]{2}$/.test(p)) &&
      new Set(pins).size === pins.length,
    'Expected distinct SHA-256 certificate fingerprints',
  )
  check(peerTLS?.ca && peerTLS.key && peerTLS.cert, 'Expected a member certificate, key and CA')
  const certificate = new X509Certificate(peerTLS.cert)
  check(
    certificate.fingerprint256 === pins[id],
    'Expected a matching member certificate, key and CA',
  )
  verifyName(certificate, routes[id].peerHost, 'Peer')
  // Preserve the identity of existing IPv4 loopback directories.
  const hosts = routes.flatMap((m) => [m.host, m.peerHost])
  const arbiter = members.findIndex((m) => m.arbiterOnly)
  check(
    members.every(
      (m, i) =>
        m.arbiterOnly === undefined ||
        m.arbiterOnly === false ||
        (m.arbiterOnly === true && i === arbiter),
    ),
    'Expected at most one arbiterOnly peer',
  )
  return JSON.stringify([
    setName,
    setId,
    ports,
    pins,
    ...(hosts.every((h) => h === defaultHost) ? [] : [hosts]),
    ...(arbiter < 0 ? [] : [{ arbiter }]),
  ])
}
async function read(message: IncomingMessage) {
  const chunks: Buffer[] = []
  let size = 0
  for await (const chunk of message) {
    size += chunk.length
    check(size <= 512 * 1024 * 1024, 'Peer message too large')
    chunks.push(chunk)
  }
  return deserialize(Buffer.concat(chunks), { promoteLongs: false })
}
export type CallPeer = (target: number, message: Doc) => Promise<Doc>
export async function transport(
  { id, members, peerTLS, peerBindHost }: PeerConfig,
  config: string,
  timeout: number,
  receive: (from: number, message: Doc) => Promise<Doc>,
) {
  const { cert, key, ca, passphrase } = peerTLS
  const routes = members.map(endpoint)
  const bind = peerBindHost === undefined ? routes[id].peerHost : hostName(peerBindHost, true)
  const tls = {
    cert,
    key,
    ca,
    passphrase,
    minVersion: 'TLSv1.2' as const,
    rejectUnauthorized: true,
  }
  const agent = new Agent({ keepAlive: true, maxCachedSessions: 0, maxSockets: 8 })
  const server = createServer({ ...tls, requestCert: true }, async (req, res) => {
    try {
      const fingerprint = (req.socket as TLSSocket).getPeerX509Certificate()?.fingerprint256
      const from = members.findIndex((p) => p.fingerprint256 === fingerprint)
      check(from >= 0 && from !== id && req.method === 'POST' && req.url === '/', 'Unknown peer')
      const body = await read(req)
      check(
        body.config === config && body.from === from && body.target === id,
        'Peer configuration mismatch',
      )
      const message = body.message
      if (
        message.action === 'appendMembership' ||
        message.action === 'appendDelayed' ||
        message.action === 'appendDefaults' ||
        message.action === 'appendRecovery'
      )
        message.action = 'append'
      const result = await receive(from, message)
      res.end(serialize({ result }))
    } catch (error) {
      res.statusCode = 400
      res.end(
        serialize({
          code: error instanceof MongoError ? error.code : 6,
          error: error instanceof Error ? error.message : 'Peer request failed',
        }),
      )
    }
  })
  // The HTTP connection pool only knows about sockets after TLS negotiation.
  const sockets = new Set<Socket>()
  server.on('connection', (socket) => {
    sockets.add(socket)
    socket.once('close', () => sockets.delete(socket))
  })
  server.setTimeout(Math.max(5000, timeout * 3))
  await new Promise<void>((resolve, reject) => {
    server.once('error', reject)
    server.listen(members[id].peerPort, bind, () => {
      server.off('error', reject)
      resolve()
    })
  })
  let closed = false
  const call: CallPeer = async (target, message) => {
    check(!closed, 'Peer transport closed', 91)
    const peer = routes[target]
    // Older peers must reject membership-bearing appends rather than
    // acknowledging them under the bootstrap voting rules.
    const packet =
      message.action === 'append' && message.point?.membership
        ? {
            ...message,
            action: message.point.membership.recovery
              ? 'appendRecovery'
              : message.point.membership.defaults
                ? 'appendDefaults'
                : needsDelay(message.point.membership) || message.point.window
                  ? 'appendDelayed'
                  : 'appendMembership',
          }
        : message
    const bytes = serialize({ config, from: id, target, message: packet })
    return new Promise((resolve, reject) => {
      const req = request(
        {
          ...tls,
          host: peer.peerHost,
          port: peer.peerPort,
          agent,
          method: 'POST',
          signal: AbortSignal.timeout(message.action === 'output' ? 60000 : timeout),
          checkServerIdentity: (_name, cert) =>
            checkServerIdentity(peer.peerHost, cert) ??
            (cert.fingerprint256 === peer.fingerprint256
              ? undefined
              : new Error('Unexpected peer certificate')),
        },
        (response) => {
          read(response).then((reply) => {
            if (response.statusCode === 200) resolve(reply.result)
            else reject(new MongoError(reply.code, reply.error))
          }, reject)
        },
      )
      req.once('error', reject)
      req.end(bytes)
    })
  }
  return {
    call,
    close: async () => {
      closed = true
      agent.destroy()
      await new Promise<void>((resolve) => {
        server.close(() => resolve())
        for (const socket of sockets) socket.destroy()
      })
    },
  }
}
