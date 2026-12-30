import assert from 'node:assert/strict'
import { test } from 'node:test'
import { spawn } from 'node:child_process'
import { once } from 'node:events'
import { writeFile, readFile } from 'node:fs/promises'
import { join } from 'node:path'
import { fileURLToPath } from 'node:url'
import { MongoClient } from 'mongodb'
import { fixture, until } from '../scripts/peer-fixture.mjs'
import { startReplicaMember, startServer } from '../dist/server.js'
import { configuration } from '../dist/replication/peer-transport.js'
import { hostName } from '../dist/replication/peer-address.js'

test('address validation distinguishes bind interfaces from advertised endpoints and preserves local identities', async (t) => {
  const f = await fixture()
  t.after(f.close)
  const [a] = f.configs
  const pin = a.members[0].fingerprint256
  const legacy = JSON.stringify([
    a.setName,
    a.setId,
    a.members.flatMap((m) => [m.port, m.peerPort]),
    a.members.map((m) => m.fingerprint256),
  ])
  assert.equal(configuration(a), legacy)
  assert.equal(
    configuration({ ...a, members: a.members.map((m) => ({ ...m, host: '127.0.0.1' })) }),
    legacy,
  )
  const change = (index, patch) => ({
    ...a,
    members: a.members.map((m, i) => (i === index ? { ...m, ...patch } : m)),
  })
  assert.equal(hostName('[0:0:0:0:0:0:0:1]'), '::1')
  assert.equal(hostName('DB-A.Example'), 'db-a.example')
  for (const host of [
    '',
    null,
    42,
    '127.0.0.1:5',
    '[localhost]',
    'user@db',
    'host/path',
    'foo,bar',
    '..',
    ' 127.0.0.1',
    'foo?x=1',
    '0.0.0.0',
    '::',
    '[::]',
    'fe80::1%eth0',
    '127.1',
    '0127.0.0.1',
    '0x7f000001',
    'localhost\n',
  ])
    assert.throws(() => configuration(change(1, { host })), /host|address|DNS|zone/i, String(host))
  assert.throws(() => configuration(change(1, { port: a.members[0].peerPort })), /distinct driver/)
  assert.throws(() => configuration(change(1, { fingerprint256: pin })), /fingerprints/)
  assert.throws(
    () => configuration(change(0, { peerHost: 'other.test' })),
    /Peer certificate must cover/,
  )
  assert.notEqual(configuration(change(1, { peerHost: 'node-b.test' })), legacy)
  assert.equal(
    configuration(change(1, { host: 'Node-B.TEST' })),
    configuration(change(1, { host: 'node-b.test' })),
  )
  assert.throws(
    () =>
      configuration({
        ...a,
        members: a.members.map((m, i) =>
          i ? { ...m, host: i === 1 ? '[::1]' : '0:0:0:0:0:0:0:1', port: 27102 } : m,
        ),
      }),
    /distinct driver/,
  )
  const outside = change(1, { host: 'db-b.example' })
  await assert.rejects(startReplicaMember(outside), /require TLS/)
  await assert.rejects(startReplicaMember({ ...outside, tls: f.ca.server }), /require TLS/)
  await assert.rejects(startReplicaMember({ ...a, bindHost: '0.0.0.0' }), /require TLS/)
  await assert.rejects(startReplicaMember({ ...a, bindHost: '::' }), /require TLS/)
  await assert.rejects(
    startReplicaMember({
      ...change(0, { host: 'db-a.example' }),
      tls: f.ca.server,
      auth: { users: [] },
    }),
    /Driver certificate must cover/,
  )
  await assert.rejects(startServer({ host: '0.0.0.0' }), /loopback/)
})

test('a set uses private voting routes and advertises only driver endpoints across elections and restart', async (t) => {
  const f = await fixture(3, 1500, ['IP:::1', 'DNS:localhost', 'IP:127.0.0.3'])
  const hosts = ['LOCALHOST', '127.0.0.2', '[::1]']
  const peerHosts = ['[::1]', 'localhost', '127.0.0.3']
  const binds = ['127.0.0.1', '127.0.0.2', '::1']
  const peerBinds = ['::1', '127.0.0.1', '127.0.0.3']
  const { port, peerPort } = f.configs[0].members[0]
  const members = f.configs[0].members.map((m, i) => ({
    ...m,
    port,
    peerPort,
    host: hosts[i],
    peerHost: peerHosts[i],
  }))
  const addresses = hosts.map((h) => h.toLowerCase() + ':' + port)
  const nodes = [],
    clients = []
  const driverCert = await f.ca.issue(
    'driver',
    '/CN=database',
    'serverAuth\nsubjectAltName=DNS:localhost,IP:127.0.0.2,IP:::1',
  )
  const auth = { users: [{ user: 'operator', pwd: 'local-example', roles: ['root'] }] }
  const authFile = join(f.ca.folder, 'accounts.json')
  await writeFile(authFile, JSON.stringify(auth), { mode: 0o600 })
  const driver = (uri, authenticated = true) => {
    const c = new MongoClient(uri, {
      tlsCAFile: f.ca.caFile,
      heartbeatFrequencyMS: 500,
      serverSelectionTimeoutMS: 10000,
      ...(authenticated && {
        authSource: 'admin',
        auth: { username: 'operator', password: 'local-example' },
      }),
    })
    clients.push(c)
    return c
  }
  async function start(i) {
    const file = join(f.ca.folder, 'node-' + i + '.json')
    const key = f.keys[i].file
    await writeFile(
      file,
      JSON.stringify({
        ...f.configs[i],
        members,
        bindHost: binds[i],
        peerBindHost: peerBinds[i],
        authFile,
        peerTLS: { cert: key, key, ca: f.ca.caFile },
        tls: { cert: driverCert.file, key: driverCert.file },
      }),
    )
    const child = spawn(
      process.execPath,
      [fileURLToPath(new URL('../dist/cli.js', import.meta.url)), '--peer-config', file],
      { stdio: ['ignore', 'pipe', 'pipe'] },
    )
    nodes[i] = child
    let errors = ''
    child.stderr.on('data', (chunk) => {
      errors += chunk
    })
    return Promise.race([
      once(child.stdout, 'data', { signal: AbortSignal.timeout(12000) }).then(([chunk]) =>
        chunk.toString().trim(),
      ),
      once(child, 'exit').then(() => {
        throw new Error(errors || 'Member stopped before startup')
      }),
    ])
  }
  async function stop(child, signal = 'SIGTERM') {
    if (child.exitCode !== null || child.signalCode !== null) return
    const done = once(child, 'exit', { signal: AbortSignal.timeout(10000) })
    child.kill(signal)
    try {
      await done
    } finally {
      if (child.exitCode === null && child.signalCode === null) child.kill('SIGKILL')
    }
  }
  t.after(async () => {
    try {
      await Promise.all(clients.map((c) => c.close(true)))
    } finally {
      try {
        await Promise.all(nodes.map((child) => stop(child)))
      } finally {
        await f.close()
      }
    }
  })
  const uris = await Promise.all(members.map((_, i) => start(i)))
  const expected = 'mongodb://' + addresses.join(',') + '/test?replicaSet=peers&tls=true'
  assert.deepEqual(uris, Array(3).fill(expected))
  const c = driver(expected)
  const rows = c.db('inventory').collection('stock')
  const all = { writeConcern: { w: 3, wtimeoutMS: 8000 } }
  await rows.insertOne({ _id: 1, n: 1 }, all)
  const direct = addresses.map((address) =>
    driver('mongodb://' + address + '/test?directConnection=true&tls=true'),
  )
  const admin = (client, cmd) => client.db('admin').command(cmd)
  const first = addresses.indexOf((await admin(c, { hello: 1 })).primary)
  assert.ok(first >= 0)
  for (const [i, client] of direct.entries()) {
    const hello = await admin(client, { hello: 1 })
    assert.deepEqual(hello.hosts, addresses)
    assert.equal(hello.me, addresses[i])
    assert.equal(hello.primary, addresses[first])
    assert.deepEqual(
      (await admin(client, { replSetGetConfig: 1 })).config.members.map((m) => m.host),
      addresses,
    )
    assert.deepEqual(
      (await admin(client, { replSetGetStatus: 1 })).members.map((m) => m.name),
      addresses,
    )
  }
  const anon = driver(expected, false)
  await assert.rejects(anon.db('inventory').collection('stock').findOne(), { code: 13 })
  await stop(nodes[first], 'SIGKILL')
  await until(() => c.topology.description.servers.get(addresses[first])?.type !== 'RSPrimary')
  await rows.updateOne({ _id: 1 }, { $inc: { n: 1 } }, { writeConcern: { w: 'majority' } })
  assert.notEqual((await admin(c, { hello: 1 })).primary, addresses[first])
  assert.equal(await start(first), expected)
  await rows.insertOne({ _id: 2, n: 1 }, all)
  for (const client of direct) {
    const result = await client
      .db('inventory')
      .collection('stock')
      .find({}, { readPreference: 'secondaryPreferred' })
      .sort({ _id: 1 })
      .toArray()
    assert.deepEqual(result, [
      { _id: 1, n: 2 },
      { _id: 2, n: 1 },
    ])
  }
  for (const config of f.configs) {
    const bytes = await readFile(join(config.directory, 'peer.bson'))
    assert.equal(bytes.includes('local-example'), false)
  }
})

test('a slow voter can finish an old transfer while the majority crosses multiple checkpoints', async (t) => {
  const { transport } = await import('../dist/replication/peer-transport.js')
  const { readSnapshot } = await import('../dist/storage/storage.js')
  const { readdir } = await import('node:fs/promises')
  const f = await fixture(3, 15000)
  const [a, b, c] = f.configs
  let release
  const held = new Promise((resolve) => {
    release = resolve
  })
  let header,
    received = 0,
    observed = 0
  const slow = await transport(
    c,
    JSON.stringify([configuration(c), 4, false, false]),
    10000,
    async (from, msg) => {
      if (msg.action === 'append' && msg.point.data) {
        received++
        if (!header) {
          header = await readSnapshot(msg.point.data.buffer)
          await held
        }
        observed = msg.point.index
      }
      return { term: msg.term, ok: false }
    },
  )
  const nodes = [],
    clients = []
  t.after(async () => {
    release()
    await Promise.all(clients.map((c) => c.close(true)))
    await Promise.all(nodes.map((n) => n.close()))
    await slow.close()
    await f.close()
  })
  for (const config of [a, b]) nodes.push(await startReplicaMember(config))
  const driver = (uri) => {
    const client = new MongoClient(uri, {
      heartbeatFrequencyMS: 500,
      serverSelectionTimeoutMS: 8000,
    })
    clients.push(client)
    return client
  }
  const leader = driver(nodes[0].directUri)
  await leader.db('admin').command({ replSetStepUp: 1 })
  const rows = leader.db().collection('writes')
  await rows.insertOne({ _id: 0 })
  await until(() => header)
  for (let i = 1; i < 32; i++) await rows.insertOne({ _id: i }, { writeConcern: { w: 'majority' } })
  assert.equal(received, 1)
  const part = header.parts[0]
  const reply = await slow.call(0, { action: 'fetch', part })
  assert.equal((await readSnapshot(reply.part.buffer)).id, part)
  const head = await readSnapshot(await readFile(join(a.directory, 'peer.bson')))
  release()
  await until(() => observed === head.committed.index)
  assert.ok(received <= 3)
  await rows.insertOne({ _id: 32 })
  await until(async () => !(await readdir(a.directory)).some((name) => name.includes(part)))
  await slow.close()
  nodes.push(await startReplicaMember(c))
  await rows.insertOne({ _id: 33 }, { writeConcern: { w: 3, wtimeoutMS: 8000 } })
  const follower = driver(nodes[2].directUri)
  assert.equal(
    await follower
      .db()
      .collection('writes')
      .countDocuments({}, { readPreference: 'secondaryPreferred' }),
    34,
  )
})

test('local interface changes preserve voter identity and shutdown drains unfinished peer handshakes', async (t) => {
  const { createConnection } = await import('node:net')
  const f = await fixture(1)
  const options = f.configs[0]
  const [m] = options.members
  let member, connection
  t.after(async () => {
    connection?.destroy()
    await member?.close()
    await f.close()
  })
  member = await startReplicaMember(options)
  await until(() => member.isPrimary)
  const term = member.term
  connection = createConnection(m.peerPort, '127.0.0.1')
  await once(connection, 'connect')
  const closed = once(connection, 'close', { signal: AbortSignal.timeout(3000) })
  await Promise.all([member.close(), closed])
  const changed = { ...m, host: '127.0.0.2', peerHost: '127.0.0.1' }
  await assert.rejects(
    startReplicaMember({ ...options, members: [changed] }),
    /configuration differs/,
  )
  member = await startReplicaMember({ ...options, peerBindHost: 'localhost' })
  await until(() => member.isPrimary)
  assert.ok(member.term > term)
  assert.equal(member.directUri, 'mongodb://127.0.0.1:' + m.port + '/test?directConnection=true')
})
