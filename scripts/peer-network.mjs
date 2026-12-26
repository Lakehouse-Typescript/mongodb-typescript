import assert from 'node:assert/strict'
import { execFileSync, spawn } from 'node:child_process'
import { once } from 'node:events'
import { readlink, writeFile } from 'node:fs/promises'
import { join } from 'node:path'
import { fileURLToPath } from 'node:url'
import { MongoClient } from 'mongodb'
import { fixture, until } from './peer-fixture.mjs'

// One private network for the driver and one for replication. Each member
// runs the packaged CLI in its own network namespace with its own loopback.
async function run() {
  const ids = [0, 1, 2]
  const driverHost = (i) => '192.0.2.' + (i + 1)
  const peerHost = (i) => '198.51.100.' + (i + 1)
  const hosts = [],
    servers = [],
    clients = []
  const ip = (...args) => execFileSync('ip', args)
  const f = await fixture(
    3,
    1800,
    ids.map((i) => 'IP:' + peerHost(i)),
  )
  const members = f.configs[0].members.map((m, i) => ({
    ...m,
    host: driverHost(i),
    peerHost: peerHost(i),
    port: 27017,
    peerPort: 28017,
  }))
  const addresses = members.map((m) => m.host + ':' + m.port)
  const uri = 'mongodb://' + addresses.join(',') + '/test?replicaSet=peers&tls=true'
  const authFile = join(f.ca.folder, 'users.json')
  const configPath = (i) => join(f.ca.folder, 'config-' + i + '.json')
  const net = (i, ...args) => ['--target', String(hosts[i].pid), '--net', '--', ...args]
  async function machine(i) {
    const holder = (hosts[i] = spawn(
      'unshare',
      ['--net', '--', 'sh', '-ec', 'echo ready; exec cat'],
      { stdio: ['pipe', 'pipe', 'inherit'] },
    ))
    await Promise.race([
      once(holder.stdout, 'data', { signal: AbortSignal.timeout(5000) }),
      once(holder, 'exit').then(() => {
        throw new Error('Could not create voter network')
      }),
    ])
    const local = (...args) => execFileSync('nsenter', net(i, 'ip', ...args))
    local('link', 'set', 'lo', 'up')
    for (const [bridge, name, host] of [
      ['clients', 'driver', driverHost(i)],
      ['voters', 'peer', peerHost(i)],
    ]) {
      const port = name + i
      ip('link', 'add', port, 'type', 'veth', 'peer', 'name', name)
      ip('link', 'set', name, 'netns', String(holder.pid))
      ip('link', 'set', port, 'master', bridge)
      ip('link', 'set', port, 'up')
      local('addr', 'add', host + '/24', 'dev', name)
      local('link', 'set', name, 'up')
    }
    const key = f.keys[i].file
    const cert = await f.ca.issue(
      'client-listener-' + i,
      '/CN=database-' + i,
      'serverAuth\nsubjectAltName=IP:' + driverHost(i),
    )
    await writeFile(
      configPath(i),
      JSON.stringify({
        ...f.configs[i],
        members,
        authFile,
        peerTLS: { cert: key, key, ca: f.ca.caFile },
        tls: { cert: cert.file, key: cert.file, ca: f.ca.caFile },
      }),
    )
  }
  async function start(i) {
    const cli = fileURLToPath(new URL('../dist/cli.js', import.meta.url))
    const p = (servers[i] = spawn(
      'nsenter',
      net(i, process.execPath, cli, '--peer-config', configPath(i)),
      { stdio: ['ignore', 'pipe', 'inherit'] },
    ))
    const ready = await Promise.race([
      once(p.stdout, 'data', { signal: AbortSignal.timeout(10000) }).then(([data]) =>
        data.toString().trim(),
      ),
      once(p, 'exit').then(() => {
        throw new Error('Failed to start member ' + i)
      }),
    ])
    assert.equal(ready, uri)
  }
  async function terminate(p) {
    if (!p || p.exitCode !== null || p.signalCode !== null) return
    const exit = once(p, 'exit')
    p.kill('SIGKILL')
    await exit
  }
  function connect(url) {
    const c = new MongoClient(url, {
      heartbeatFrequencyMS: 500,
      serverSelectionTimeoutMS: 13000,
      socketTimeoutMS: 12000,
      tlsCAFile: f.ca.caFile,
      tlsCertificateKeyFile: f.ca.writer.file,
      authMechanism: 'MONGODB-X509',
    })
    clients.push(c)
    return c
  }
  const status = (c) => c.db('admin').command({ hello: 1 })
  const rows = (c, db = 'shop') => c.db(db).collection('orders')
  const all = { writeConcern: { w: 3, wtimeoutMS: 10000 } }
  try {
    ip('link', 'set', 'lo', 'up')
    for (const name of ['clients', 'voters']) {
      ip('link', 'add', name, 'type', 'bridge')
      ip('link', 'set', name, 'up')
    }
    ip('addr', 'add', '192.0.2.254/24', 'dev', 'clients')
    await writeFile(
      authFile,
      JSON.stringify({
        users: [
          {
            db: '$external',
            user: f.ca.writer.user,
            roles: [{ role: 'root', db: 'admin' }],
            authenticationRestrictions: [
              { clientSource: ['192.0.2.254'], serverAddress: ['192.0.2.0/24'] },
            ],
          },
        ],
      }),
      { mode: 0o600 },
    )
    for (const i of ids) await machine(i)
    await Promise.all(ids.map(start))
    const client = connect(uri)
    const direct = addresses.map((address) =>
      connect('mongodb://' + address + '/test?directConnection=true&tls=true'),
    )
    await rows(client).insertOne({ _id: 0 }, all)
    const primary = addresses.indexOf((await status(client)).primary)
    assert.ok(primary >= 0)
    for (const i of ids) {
      const hello = await status(direct[i])
      assert.equal(hello.me, addresses[i])
      assert.deepEqual(hello.hosts, addresses)
    }
    // The old primary still has a working driver connection during this partition.
    ip('link', 'set', 'peer' + primary, 'down')
    await until(async () => !(await status(direct[primary])).isWritablePrimary)
    await assert.rejects(rows(direct[primary]).insertOne({ _id: -1 }), { code: 10107 })
    const next = await until(async () => {
      for (const i of ids)
        if (i !== primary && (await status(direct[i])).isWritablePrimary) return { id: i }
    })
    for (let i = 1; i <= 12; i++) {
      await client.withSession((s) =>
        s.withTransaction(
          async () => {
            for (const db of ['shop', 'audit'])
              await rows(client, db).insertOne({ _id: i }, { session: s })
          },
          { writeConcern: { w: 'majority' } },
        ),
      )
    }
    // Remove the isolated voter while the driver can still reach it.
    const admin = client.db('admin')
    const { config } = await admin.command({ replSetGetConfig: 1 })
    const survivors = config.members.filter((m) => m._id !== primary)
    await admin.command({
      replSetReconfig: { ...config, version: config.version + 1, members: survivors },
    })
    assert.deepEqual(
      (await status(client)).hosts,
      survivors.map((m) => m.host),
    )
    ip('link', 'set', 'peer' + primary, 'up')
    await until(async () => (await direct[primary].db('admin').command({ hello: 1 })).isreplicaset)
    await assert.rejects(
      rows(direct[primary]).findOne({}, { readPreference: 'secondaryPreferred' }),
      { code: 13436 },
    )
    await admin.command({ replSetReconfig: { ...config, version: config.version + 2 } })
    await rows(client).insertOne({ _id: 13 }, all)
    await terminate(servers[next.id])
    await until(async () => {
      for (const i of ids)
        if (i !== next.id && (await status(direct[i])).isWritablePrimary) return true
    })
    await rows(client).insertOne({ _id: 14 }, { writeConcern: { w: 'majority' } })
    await start(next.id)
    await rows(client).insertOne({ _id: 15 }, all)
    for (const c of direct)
      for (const db of ['shop', 'audit']) {
        const result = await rows(c, db)
          .find({}, { readPreference: 'secondaryPreferred' })
          .sort({ _id: 1 })
          .toArray()
        const expected =
          db === 'shop'
            ? Array.from({ length: 16 }, (_, i) => i)
            : Array.from({ length: 12 }, (_, i) => i + 1)
        assert.deepEqual(
          result.map((r) => r._id),
          expected,
        )
      }
    console.log(
      'Three isolated hosts, two networks, mutual TLS, X.509, partition, voter removal and rejoin, 12 transactions, primary exit and restart passed',
    )
  } finally {
    await Promise.allSettled(clients.map((c) => c.close(true)))
    await Promise.all(servers.map(terminate))
    await Promise.all(hosts.map(terminate))
    await f.close()
  }
}

const current = await readlink('/proc/self/ns/net')
if (process.argv[2] === '--isolated') {
  assert.notEqual(current, process.argv[3])
  assert.match(process.argv[3], /^net:\[\d+\]$/)
  assert.deepEqual(
    JSON.parse(execFileSync('ip', ['-j', 'link', 'show'], { encoding: 'utf8' })).map(
      (i) => i.ifname,
    ),
    ['lo'],
  )
  await run()
} else
  execFileSync(
    'unshare',
    [
      '--user',
      '--map-root-user',
      '--net',
      '--',
      process.execPath,
      fileURLToPath(import.meta.url),
      '--isolated',
      current,
    ],
    { stdio: 'inherit' },
  )
