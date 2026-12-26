import { spawn } from 'node:child_process'
import { once } from 'node:events'
import { createServer } from 'node:net'
import { reference } from './reference.mjs'
import { MongoClient } from 'mongodb'

export async function shardedReference({
  configServers = 1,
  replicasPerShard = 1,
  replicaTags,
  writeConcernModes,
} = {}) {
  const members = []
  const routers = []
  async function close() {
    await Promise.all(
      routers.map(async ({ router, client, stopped }) => {
        await client.close()
        if (router.pid) {
          router.kill('SIGTERM')
          await stopped
        }
      }),
    )
    await Promise.all(members.map((m) => m.close()))
  }
  try {
    for (const setName of ['configRS', 'shard0', 'shard1']) {
      members.push(
        await reference({
          replicaSet: true,
          setName,
          members: setName === 'configRS' ? configServers : replicasPerShard,
          ...(setName !== 'configRS' && { replicaTags, writeConcernModes }),
          elections: setName === 'configRS' ? configServers > 1 : replicasPerShard > 1,
          role: setName === 'configRS' ? 'configsvr' : 'shardsvr',
        }),
      )
    }
    const endpoint = (i) => members[i].uri.slice('mongodb://'.length)
    async function addRouter() {
      const probe = createServer().listen(0, '127.0.0.1')
      await once(probe, 'listening')
      const { port } = probe.address()
      probe.close()
      await once(probe, 'close')
      const router = spawn(
        process.env.MONGOS ?? 'mongos',
        [
          '--configdb',
          'configRS/' +
            [members[0], ...members[0].peers]
              .map((m) => m.uri.slice('mongodb://'.length))
              .join(','),
          '--port',
          String(port),
          '--bind_ip',
          '127.0.0.1',
          '--nounixsocket',
        ],
        { stdio: ['ignore', 'ignore', 'inherit'] },
      )
      const stopped = once(router, 'exit')
      const client = new MongoClient('mongodb://127.0.0.1:' + port, {
        promoteLongs: false,
        serverSelectionTimeoutMS: 15000,
      })
      routers.push({ router, client, stopped })
      await Promise.race([
        client.connect(),
        stopped.then(() => {
          throw Error('mongos exited early')
        }),
      ])
      return client
    }
    const client = await addRouter()
    const admin = client.db('admin')
    await admin.command({ balancerStop: 1 })
    for (let i = 0; i < 2; i++)
      await admin.command({ addShard: 'shard' + i + '/' + endpoint(i + 1), name: 'shard' + i })
    const shards = members.slice(1).map((m) => [m, ...m.peers].map((peer) => peer.client))
    return {
      client,
      addRouter,
      close,
      shards,
      config: [members[0], ...members[0].peers].map((m) => m.client),
    }
  } catch (e) {
    await close()
    throw e
  }
}
