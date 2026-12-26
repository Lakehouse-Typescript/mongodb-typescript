import { createServer } from 'node:net'
import { once } from 'node:events'
import fs from 'node:fs/promises'
import { syncBuiltinESMExports } from 'node:module'
import { test } from 'node:test'
import assert from 'node:assert/strict'
import { readFile, readdir, mkdtemp, rm } from 'node:fs/promises'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
import { X509Certificate } from 'node:crypto'
import { setTimeout as delay } from 'node:timers/promises'
import { MongoClient, ObjectId } from 'mongodb'
import { startShardMember, startShardedCluster } from '../dist/server.js'
import { certificates } from '../scripts/certificates.mjs'

const pin = (pair) => new X509Certificate(pair.cert).fingerprint256
async function until(predicate) {
  const deadline = Date.now() + 10000
  while (!(await predicate())) {
    assert.ok(Date.now() < deadline, 'Timed out waiting for shard election or recovery')
    await delay(25)
  }
}
async function fixture(t, count = 1, configServers) {
  const root = await mkdtemp(join(tmpdir(), 'shard-tls-'))
  const directory = join(root, 'router')
  const ca = await certificates()
  const clusterId = new ObjectId().toHexString()
  const tls = (pair) => ({ ca: ca.ca, key: pair.key, cert: pair.cert })
  const services = []
  const networkShards = {
    clusterId,
    tls: tls(ca.writer),
    shards: { east: [], west: [] },
    reconnectIntervalMS: 100,
    connectTimeoutMS: 1000,
  }
  let cluster, client
  const close = async () => {
    await client?.close()
    await cluster?.close()
  }
  t.after(async () => {
    await close()
    await Promise.all(services.map((s) => s.stop()))
    await ca.close()
    await rm(root, { recursive: true, force: true })
  })
  for (const shard of ['east', 'west']) {
    for (let member = 0; member < count; member++) {
      const name = shard + member
      const pair = await ca.issue(
        name,
        '/CN=' + name,
        'serverAuth\nsubjectAltName=IP:127.0.0.1,IP:::1,DNS:localhost',
      )
      const options = {
        shard,
        member,
        directory: join(root, name),
        routerFingerprint256: pin(ca.writer),
        clusterId,
        tls: tls(pair),
      }
      let service = await startShardMember(options)
      options.port = service.port
      networkShards.shards[shard].push({
        host: '127.0.0.1',
        port: service.port,
        fingerprint256: pin(pair),
      })
      services.push({
        options,
        pair,
        stop: () => service.close(),
        start: async () => {
          service = await startShardMember(options)
          return service.port
        },
      })
    }
  }
  async function open() {
    cluster = await startShardedCluster({
      directory,
      configServers,
      networkShards,
      balancerIntervalMS: 600000,
    })
    client = new MongoClient(cluster.uri, { serverSelectionTimeoutMS: 3000, retryReads: false })
    const items = client.db('shop').collection('items'),
      admin = client.db('admin')
    const split = async () => {
      await admin.command({ enableSharding: 'shop', primaryShard: 'east' })
      await admin.command({ shardCollection: 'shop.items', key: { x: 1 } })
      await admin.command({ split: 'shop.items', middle: { x: 0 } })
      await admin.command({ moveChunk: 'shop.items', find: { x: 1 }, to: 'west' })
    }
    return { cluster, items, admin, client, split }
  }
  return { open, close, services, root, directory, networkShards, ca, tls }
}

test('remote members own the data and stream history across router restarts', async (t) => {
  const { open, close, services, directory } = await fixture(t)
  const { items, split, cluster, client, admin } = await open()
  await split()
  assert.deepEqual(
    cluster.shards.map((s) => s.primary.directory),
    services.map((s) => s.options.directory),
  )
  const stream = items.watch([], { maxAwaitTimeMS: 25 })
  assert.equal(await stream.tryNext(), null)
  const token = stream.resumeToken
  const text = 'abc'.repeat(100000)
  await client.withSession((session) =>
    session.withTransaction(async () => {
      await items.insertOne({ _id: 1, x: -1 }, { session })
      await items.insertOne({ _id: 2, x: 1, text }, { session })
    }),
  )
  assert.deepEqual(
    await Promise.all(cluster.shards.map(async (s) => (await s.stats())[0].count)),
    [1, 1],
  )
  assert.equal((await items.findOne({ x: 1 })).text, text)
  const explain = await items.find({ x: 1 }).explain('executionStats')
  assert.equal(explain.queryPlanner.winningPlan.stage, 'SINGLE_SHARD')
  await items.updateOne({ x: 1 }, { $inc: { hits: 1 } })
  await admin.command({ moveChunk: 'shop.items', find: { x: 1 }, to: 'east' })
  await close()
  assert.equal((await readdir(directory)).includes('shards'), false)
  const reopened = await open()
  const replay = reopened.items.watch([], {
    resumeAfter: token,
    fullDocument: 'updateLookup',
    maxAwaitTimeMS: 25,
  })
  assert.equal((await replay.tryNext()).documentKey.x, -1)
  assert.equal((await replay.tryNext()).fullDocument.text, text)
  assert.equal((await replay.tryNext()).fullDocument.hits, 1)
  assert.equal(await replay.tryNext(), null)
  assert.equal(await reopened.items.countDocuments(), 2)
})

test('a remote primary outage elects a successor and returning members recover data and majority decisions', async (t) => {
  const { open, services, close } = await fixture(t, 3, 3)
  const { cluster, items, split } = await open()
  await split()
  const east = cluster.shards[0],
    original = east.primary,
    service = services[original.id]
  await service.stop()
  await until(() => !original.online && !!east.primary)
  assert.notEqual(east.primary, original)
  await items.insertOne({ _id: 1, x: -1 }, { writeConcern: { w: 'majority' } })
  await items.insertOne({ _id: 2, x: 1 })
  await close()
  const r = await open()
  assert.equal(await r.items.countDocuments(), 2)
  const voter = r.cluster.shards[0].members[original.id]
  assert.equal(voter.online, false)
  await service.start()
  await until(() => voter.secondary)
  assert.equal((await voter.stats())[0].count, 1)
  await r.items.updateOne({ x: -1 }, { $inc: { n: 1 } }, { writeConcern: { w: 3, wtimeout: 5000 } })
  await r.cluster.shards[0].stepDown()
  assert.equal((await r.items.findOne({ x: -1 }, { readPreference: 'secondary' })).n, 1)
  const records = await Promise.all(
    services.slice(0, 3).map((s) => readFile(join(s.options.directory, 'decision.bson'))),
  )
  assert.ok(records.every((r) => r.equals(records[0])))
  await close()
  assert.equal((await (await open()).items.findOne({ x: -1 })).n, 1)
})

test('network identities fence foreign catalogs, swapped voters and untrusted certificates', async (t) => {
  const { directory, root, networkShards, ca, tls, services, open, close } = await fixture(t)
  const [east, west] = services
  const bad = (name, network) =>
    startShardedCluster({ directory: join(root, name), networkShards: network })
  const wrongPin = {
    ...networkShards,
    shards: {
      ...networkShards.shards,
      east: [{ ...networkShards.shards.east[0], fingerprint256: pin(ca.reader) }],
    },
  }
  await assert.rejects(bad('wrong-pin', wrongPin), { code: 18 })
  await assert.rejects(bad('other-client', { ...networkShards, tls: tls(ca.reader) }), (e) =>
    [6, 91].includes(e.code),
  )
  await assert.rejects(
    bad('wrong-cluster', { ...networkShards, clusterId: new ObjectId().toHexString() }),
    { code: 72 },
  )
  await assert.rejects(
    bad('duplicate', {
      ...networkShards,
      shards: { east: networkShards.shards.east, west: networkShards.shards.east },
    }),
    { code: 72 },
  )
  await assert.rejects(startShardMember({ ...east.options, port: 0 }), (e) =>
    [112, 321].includes(e.code),
  )
  const { items } = await open()
  await items.insertOne({ _id: 1 })
  await assert.rejects(bad('concurrent', networkShards), { code: 112 })
  await close()
  await assert.rejects(bad('different-router', networkShards), { code: 72 })
  await assert.rejects(startShardedCluster({ directory }), { code: 72 })
  await assert.rejects(startShardedCluster({ directory, networkShards: wrongPin }), { code: 72 })
  await east.stop()
  await assert.rejects(
    startShardMember({ ...west.options, port: 0, directory: east.options.directory }),
    { code: 72 },
  )
  // Keep the member identity when the listening address changes. A valid
  // fingerprint still requires a matching certificate subject alternative name.
  east.options.host = '127.0.0.2'
  east.options.port = 0
  networkShards.shards.east[0].host = east.options.host
  networkShards.shards.east[0].port = await east.start()
  await assert.rejects(open(), (e) => e.code === 18 && /cert|altnames/i.test(e.message))
  await east.stop()
  east.options.host = '127.0.0.1'
  networkShards.shards.east[0].host = 'localhost'
  networkShards.shards.east[0].port = await east.start()
  const recovered = await open()
  assert.equal(
    recovered.cluster.shards[0].primary.address,
    'localhost:' + networkShards.shards.east[0].port,
  )
  assert.deepEqual(await recovered.items.findOne({ _id: 1 }), { _id: 1 })
})

test('remote quorum loss fences one shard while targeted reads and writes keep working elsewhere', async (t) => {
  const { open, services } = await fixture(t, 3)
  const { cluster, items, split } = await open()
  await split()
  await items.insertOne({ _id: 1, x: -1 })
  const east = cluster.shards[0]
  await Promise.all([services[1].stop(), services[2].stop()])
  await until(() => !east.primary)
  await assert.rejects(items.insertOne({ _id: 2, x: -2 }), { code: 133 })
  await items.insertOne({ _id: 3, x: 2 })
  assert.equal((await items.findOne({ x: 2 }))._id, 3)
  assert.equal((await items.findOne({ x: -1 }, { readPreference: 'secondary' }))._id, 1)
  await services[1].start()
  await until(() => !!east.primary)
  await items.updateOne({ x: -1 }, { $inc: { n: 1 } })
  await services[2].start()
  await until(() => east.members.every((m) => m.online))
  assert.equal(await items.countDocuments(), 2)
  await east.members[2].stop()
  await delay(250)
  assert.equal(east.members[2].online, false)
  await east.members[2].restart()
  assert.ok(east.members[2].online)
})

test('a reconnecting voter acknowledges only after its decision is durable', async (t) => {
  const { open, services } = await fixture(t, 3, 1)
  const { items, cluster, split } = await open()
  await split()
  const voter = cluster.shards[0].members[2]
  await services[2].stop()
  await until(() => !voter.online)
  const pending = items.insertOne({ _id: -5, x: -5 }, { writeConcern: { w: 3, wtimeout: 10000 } })
  await until(async () => !!(await items.findOne({ x: -5 })))
  const rename = fs.rename
  let reached = false,
    release
  const hold = new Promise((resolve) => {
    release = resolve
  })
  fs.rename = async (from, to) => {
    if (to === join(services[2].options.directory, 'decision.bson')) {
      reached = true
      await hold
    }
    return rename(from, to)
  }
  syncBuiltinESMExports()
  try {
    await services[2].start()
    await until(() => reached)
    const result = await Promise.race([pending.then(() => 'early'), delay(80, 'waiting')])
    assert.equal(result, 'waiting')
  } finally {
    release()
    fs.rename = rename
    syncBuiltinESMExports()
  }
  assert.equal((await pending).insertedId, -5)
})

test('an unreachable voter can stall in TLS while the other shard commits', async (t) => {
  const { open, services, networkShards } = await fixture(t)
  networkShards.connectTimeoutMS = 8000
  const { cluster, items, split } = await open()
  await split()
  await services[0].stop()
  await until(() => !cluster.shards[0].primary)
  const sockets = new Set()
  const stalled = createServer((socket) => {
    sockets.add(socket)
    socket.on('error', () => socket.destroy())
  })
  stalled.listen(services[0].options.port, '127.0.0.1')
  try {
    await once(stalled, 'listening')
    await once(stalled, 'connection', { signal: AbortSignal.timeout(10000) })
    const pending = items.insertOne({ _id: 1, x: 1 })
    const response = await Promise.race([pending, delay(2500, null, { ref: false })])
    assert.equal(response?.insertedId, 1)
  } finally {
    stalled.close()
    for (const socket of sockets) socket.destroy()
    await once(stalled, 'close')
  }
  await services[0].start()
  await until(() => !!cluster.shards[0].primary)
  assert.equal(await items.countDocuments(), 1)
})

for (const configServers of [undefined, 3]) {
  test(
    'a missing ' +
      (configServers ? 'replicated' : 'single-file') +
      ' network catalog cannot replace an existing deployment',
    async (t) => {
      const { open, close, directory, root, services } = await fixture(t, 1, configServers)
      const { items, split, cluster } = await open()
      await split()
      await items.insertMany([
        { _id: 1, x: -1 },
        { _id: 2, x: 1 },
      ])
      const path = cluster.config?.directory ?? join(directory, 'catalog.bson')
      await close()
      const generations = () =>
        Promise.all(
          services.map(async (service) =>
            (await readdir(service.options.directory))
              .filter((name) => name.endsWith('.bson'))
              .sort(),
          ),
        )
      const before = await generations()
      const copy = join(root, 'preserved-catalog')
      await fs.rename(path, copy)
      await assert.rejects(open(), { code: 14 })
      assert.deepEqual(await generations(), before)
      await fs.rename(copy, path)
      assert.equal(await (await open()).items.countDocuments(), 2)
    },
  )
}
