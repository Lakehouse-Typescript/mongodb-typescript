import { spawn } from 'node:child_process'
import { randomBytes } from 'node:crypto'
import { mkdtemp, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { createServer } from 'node:net'
import { once } from 'node:events'
import { MongoClient } from 'mongodb'
export async function reference({
  replicaSet = false,
  setName = 'rs0',
  role,
  members = 1,
  elections = false,
  replicaTags,
  writeConcernModes,
  initiate = true,
  ipv6 = false,
  auth,
  tls,
  logicalSessionRefreshMillis,
  pipelineLengthLimit,
  maxBSONDepth,
  testCommands = false,
} = {}) {
  const folder = await mkdtemp(join(tmpdir(), 'mdb-parity-'))
  const host = ipv6 ? '::1' : '127.0.0.1'
  const probe = createServer().listen(0, host)
  await once(probe, 'listening')
  const port = probe.address().port
  probe.close()
  await once(probe, 'close')
  const keyFile = join(folder, 'replica-key')
  if (auth && replicaSet)
    await writeFile(keyFile, randomBytes(48).toString('base64'), { mode: 0o600 })
  const server = spawn(
    process.env.MONGOD ?? 'mongod',
    [
      ...(replicaSet ? ['--replSet', setName] : []),
      ...(role
        ? ['--' + role, '--setParameter', 'shutdownTimeoutMillisForSignaledShutdown=50']
        : []),
      ...(role === 'shardsvr' ? ['--setParameter', 'orphanCleanupDelaySecs=0'] : []),
      ...(tls
        ? [
            '--tlsMode',
            'requireTLS',
            '--tlsCertificateKeyFile',
            tls.server.file,
            '--tlsCAFile',
            tls.caFile,
            '--tlsAllowConnectionsWithoutCertificates',
          ]
        : []),
      ...(auth ? (replicaSet ? ['--keyFile', keyFile] : ['--auth']) : []),
      ...(testCommands ? ['--setParameter', 'enableTestCommands=1'] : []),
      ...(maxBSONDepth !== undefined ? ['--setParameter', 'maxBSONDepth=' + maxBSONDepth] : []),
      ...(pipelineLengthLimit !== undefined
        ? ['--setParameter', 'internalPipelineLengthLimit=' + pipelineLengthLimit]
        : []),
      ...(logicalSessionRefreshMillis
        ? ['--setParameter', 'logicalSessionRefreshMillis=' + logicalSessionRefreshMillis]
        : []),
      '--dbpath',
      folder,
      '--port',
      String(port),
      '--bind_ip',
      host,
      ...(ipv6 ? ['--ipv6'] : []),
      '--nounixsocket',
      '--logpath',
      join(folder, 'mongo.log'),
    ],
    { stdio: ['ignore', 'ignore', 'inherit'] },
  )
  const stopped = new Promise((resolve) => server.once('exit', resolve))
  const endpoint = (ipv6 ? '[::1]' : '127.0.0.1') + ':' + port
  const uri = 'mongodb://' + endpoint
  const options = {
    directConnection: true,
    ...(tls && { tls: true, tlsCAFile: tls.caFile }),
    monitorCommands: true,
    serverSelectionTimeoutMS: 12000,
    promoteLongs: false,
  }
  let client = new MongoClient(uri, options)

  const peers = []
  async function close() {
    const stopping = peers.map((peer) => peer.close())
    await client.close()
    if (server.pid) {
      server.kill('SIGTERM')
      await stopped
    }
    await Promise.all(stopping)
    await rm(folder, { recursive: true, force: true })
  }
  try {
    await Promise.race([
      client.connect(),
      once(server, 'error').then(([e]) => {
        throw e
      }),
      stopped.then(() => {
        throw Error('mongod exited early')
      }),
    ])
    if (replicaSet && initiate) {
      for (let id = 1; id < members; id++)
        peers.push(await reference({ replicaSet: true, setName, role, ipv6, initiate: false }))
      const admin = client.db('admin')
      await admin.command({
        replSetInitiate: {
          _id: setName,
          ...(role === 'configsvr' ? { configsvr: true } : {}),
          ...(writeConcernModes && { settings: { getLastErrorModes: writeConcernModes } }),
          members: [
            { _id: 0, host: endpoint, ...(replicaTags && { tags: replicaTags[0] }) },
            ...peers.map((peer, i) => ({
              _id: i + 1,
              host: peer.uri.slice('mongodb://'.length),
              priority: elections ? 1 : 0,
              ...(replicaTags && { tags: replicaTags[i + 1] }),
            })),
          ],
        },
      })
      const voters = [client, ...peers.map((p) => p.client)]
      const deadline = Date.now() + 45000
      for (;;) {
        const views = await Promise.all(voters.map((c) => c.db('admin').command({ hello: 1 })))
        const primary = views.find((h) => h.isWritablePrimary)
        if (
          primary &&
          (elections || primary === views[0]) &&
          views.every((h) => h === primary || (h.secondary && h.primary === primary.me))
        )
          break
        if (Date.now() >= deadline)
          throw Error(
            'Replica election or sync timed out: ' +
              JSON.stringify(
                views.map(({ me, primary, secondary, isWritablePrimary }) => ({
                  me,
                  primary,
                  secondary,
                  isWritablePrimary,
                })),
              ),
          )
        await new Promise((resolve) => setTimeout(resolve, 100))
      }
    }
    if (auth) {
      await client
        .db('admin')
        .command({ createUser: auth.username, pwd: auth.password, roles: ['root'] })
      await client.close()
      client = new MongoClient(uri, { ...options, auth, authSource: 'admin' })
      await client.connect()
    }
    console.log('Reference MongoDB', (await client.db().command({ buildInfo: 1 })).version)
    return { client, close, uri, peers }
  } catch (e) {
    await close()
    throw e
  }
}
