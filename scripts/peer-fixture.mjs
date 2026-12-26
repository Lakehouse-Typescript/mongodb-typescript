import { createSocket } from 'node:dgram'
import { X509Certificate, randomBytes, randomInt } from 'node:crypto'
import { createServer } from 'node:net'
import { join } from 'node:path'
import { setTimeout as delay } from 'node:timers/promises'
import { certificates } from './certificates.mjs'

export async function until(test, ms = 15000) {
  const end = Date.now() + ms
  while (Date.now() < end) {
    const result = await test()
    if (result) return result
    await delay(30)
  }
  throw new Error('Timed out waiting for replica agreement')
}
export async function fixture(count = 3, timeout = 1050, names = []) {
  const ca = await certificates()
  // Members routinely stop and reopen the same TCP listeners. Keep a matching
  // UDP reservation for each port across restarts so parallel fixtures skip it.
  // Choose below the usual ephemeral range used by outgoing driver sockets.
  const ports = [],
    reservations = []
  const close = async () => {
    for (const socket of reservations.splice(0)) socket.close()
    await ca.close()
  }
  try {
    const keys = []
    for (let i = 0; i < count; i++)
      keys.push(
        await ca.issue(
          'peer' + i,
          '/CN=peer' + i,
          'serverAuth,clientAuth\nsubjectAltName=' + (names[i] ?? 'IP:127.0.0.1'),
        ),
      )
    for (let attempts = 0; ports.length < count * 2; attempts++) {
      if (attempts > count * 20 + 100) throw new Error('Could not reserve replica test ports')
      const port = randomInt(15000, 30000)
      const reservation = createSocket('udp4')
      const server = createServer()
      try {
        await new Promise((resolve, reject) =>
          reservation.once('error', reject).bind(port, '127.0.0.1', resolve),
        )
        await new Promise((resolve, reject) =>
          server.once('error', reject).listen(port, '127.0.0.1', resolve),
        )
        reservations.push(reservation.unref())
        ports.push(server)
      } catch (error) {
        reservation.close()
        if (error.code !== 'EADDRINUSE' && error.code !== 'EACCES') throw error
      }
    }
    const members = keys.map((key, id) => ({
      port: ports[id].address().port,
      peerPort: ports[id + count].address().port,
      fingerprint256: new X509Certificate(key.cert).fingerprint256,
    }))
    const setId = randomBytes(12).toString('hex')
    const configs = keys.map(({ cert, key }, id) => ({
      setName: 'peers',
      setId,
      id,
      members,
      directory: join(ca.folder, 'node-' + id),
      electionTimeoutMS: timeout,
      checkpointInterval: 4,
      peerTLS: { cert, key, ca: ca.ca },
    }))
    return { configs, ca, keys, close }
  } catch (error) {
    await close()
    throw error
  } finally {
    await Promise.all(ports.map((server) => new Promise((resolve) => server.close(resolve))))
  }
}
