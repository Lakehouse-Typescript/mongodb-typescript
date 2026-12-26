import { X509Certificate } from 'node:crypto'
import { fixture } from './peer-fixture.mjs'
import { startConfigMember } from '../dist/server.js'

export async function configFixture(count = 3, hosts = []) {
  const f = await fixture(
    count,
    undefined,
    hosts.map((host) => 'IP:127.0.0.1,IP:' + host),
  )
  for (const [id, host] of hosts.entries()) {
    Object.assign(f.configs[0].members[id], { host, peerHost: '127.0.0.1' })
  }
  const { ca, keys } = f
  const pin = ({ cert }) => new X509Certificate(cert).fingerprint256
  const settings = f.configs.map(({ id, members, directory, peerTLS, setId }) => ({
    id,
    clusterId: setId,
    members,
    directory,
    tls: peerTLS,
    routerFingerprint256: pin(ca.writer),
  }))
  const voters = []
  const start = async (id) => (voters[id] = await startConfigMember(settings[id]))
  const close = async () => {
    try {
      await Promise.all(voters.map((v) => v.close()))
    } finally {
      await f.close()
    }
  }
  const cli = (id) => ({
    ...settings[id],
    tls: { cert: keys[id].file, key: keys[id].file, ca: ca.caFile },
  })
  const configServers = settings[0].members.map(({ host, port, fingerprint256 }) => ({
    host,
    port,
    fingerprint256,
  }))
  return {
    ca,
    cli,
    settings,
    configServers,
    voters,
    start,
    close,
    clusterId: settings[0].clusterId,
  }
}
