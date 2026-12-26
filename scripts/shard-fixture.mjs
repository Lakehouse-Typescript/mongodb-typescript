import { randomBytes } from 'node:crypto'
import { X509Certificate } from 'node:crypto'
import { join } from 'node:path'
import { startShardMember, startShardedCluster } from '../dist/server.js'
import { configFixture } from './config-fixture.mjs'

// Run the same driver workload with either local workers or TLS endpoints.
export async function shardFixture(options) {
  if (!process.argv.includes('--network-shards')) return startShardedCluster(options)
  const services = await shardServices({
    ...options,
    ...(process.argv.includes('--multi-router') && {
      routerGroup: randomBytes(12).toString('hex'),
    }),
  })
  try {
    const router = await startShardedCluster({ ...options, networkShards: services.networkShards })
    return {
      ...router,
      configServices: services.configServices,
      async close() {
        try {
          await router.close()
        } finally {
          await services.close()
        }
      },
    }
  } catch (error) {
    await services.close()
    throw error
  }
}

export async function shardServices(options, launch = (f, id) => f.start(id)) {
  const f = await configFixture(options.configServers ?? 3)
  const { ca, clusterId, configServers } = f
  const { routerGroup } = options
  for (const settings of f.settings) settings.routerGroup = routerGroup
  const tls = ({ key, cert }) => ({ ca: ca.ca, key, cert })
  const networkShards = {
    clusterId,
    configServers,
    routerGroup,
    tls: tls(ca.writer),
    shards: { shard0: [], shard1: [] },
  }
  const services = []
  async function close() {
    try {
      await Promise.all(services.map((service) => service.close()))
    } finally {
      await f.close()
    }
  }
  try {
    for (const { id } of f.settings) await launch(f, id)
    for (const [shard, addresses] of Object.entries(networkShards.shards)) {
      for (let member = 0; member < (options.replicasPerShard ?? 1); member++) {
        const name = shard + '-' + member
        const keys = await ca.issue(name, '/CN=' + name, 'serverAuth\nsubjectAltName=IP:127.0.0.1')
        const service = await startShardMember({
          directory: join(ca.folder, name),
          shard,
          routerGroup,
          member,
          tls: tls(keys),
          clusterId: networkShards.clusterId,
          routerFingerprint256: new X509Certificate(ca.writer.cert).fingerprint256,
        })
        services.push(service)
        addresses.push({ port: service.port, fingerprint256: service.fingerprint256 })
      }
    }
    return { networkShards, close, configServices: f, dataServices: services }
  } catch (error) {
    await close()
    throw error
  }
}
