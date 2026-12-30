import { Channel } from '../dist/replication/replica-channel.js'
import { shardFence } from '../dist/sharding/router-turn.js'
import { mkdtemp, rm, readFile, readdir } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { test } from 'node:test'
import assert from 'node:assert/strict'
import { join } from 'node:path'
import { randomBytes } from 'node:crypto'
import { MongoClient } from 'mongodb'
import { startShardedCluster } from '../dist/server.js'
import { shardServices } from '../scripts/shard-fixture.mjs'
import { until } from '../scripts/peer-fixture.mjs'

const ns = 'shop.items'
const split = { split: ns, middle: { x: 0 } }
const move = (to) => ({ moveChunk: ns, find: { x: 1 }, to })

async function group(t, replicasPerShard = 1) {
  const f = await shardServices({ routerGroup: randomBytes(12).toString('hex'), replicasPerShard })
  const routers = new Set()
  const folder = f.configServices.ca.folder
  t.after(async () => {
    await Promise.all([...routers].map((r) => r.close()))
    await f.close()
  })
  const networkShards = { ...f.networkShards, reconnectIntervalMS: 60 }
  async function start(name) {
    const directory = join(folder, name)
    const cluster = await startShardedCluster({
      directory,
      networkShards,
      balancerIntervalMS: 600000,
    })
    const client = new MongoClient(cluster.uri, {
      serverSelectionTimeoutMS: 5000,
      retryReads: false,
      retryWrites: false,
    })
    const router = {
      cluster,
      client,
      items: client.db('shop').collection('items'),
      admin: client.db('admin'),
      async close() {
        await client.close()
        await cluster.close()
        routers.delete(router)
      },
    }
    routers.add(router)
    return router
  }
  const [a, b] = await Promise.all([start('router-a'), start('router-b')])
  return { ...f, a, b, start, networkShards, folder }
}

test('two routers commit concurrent increments and agree on placement across elections and restart', async (t) => {
  const { a, b, start } = await group(t, 3)
  await a.admin.command({ shardCollection: ns, key: { x: 1 } })
  await b.admin.command(split)
  await a.items.insertMany([
    { _id: 1, x: -1, n: 0 },
    { _id: 2, x: 1, n: 0 },
  ])
  await b.admin.command(move('shard1'))
  assert.equal((await a.items.findOne({ x: 1 })).n, 0)
  const writes = async (r) => {
    for (let i = 0; i < 8; i++)
      assert.equal(
        (
          await r.items.updateOne(
            { x: 1 },
            { $inc: { n: 1 } },
            { writeConcern: { w: 3, wtimeout: 3000 } },
          )
        ).modifiedCount,
        1,
      )
  }
  await Promise.all([writes(a), writes(b)])
  assert.equal((await b.items.findOne({ x: 1 })).n, 16)
  await a.cluster.shards[1].stepDown()
  await b.cluster.config.stepDown()
  await a.admin.command(move('shard0'))
  assert.deepEqual(await b.items.find({}).sort({ x: 1 }).toArray(), [
    { _id: 1, x: -1, n: 0 },
    { _id: 2, x: 1, n: 16 },
  ])
  assert.deepEqual(
    await Promise.all(b.cluster.shards.map(async (s) => (await s.stats())[0]?.count ?? 0)),
    [2, 0],
  )
  await Promise.all([a.close(), b.close()])
  const c = await start('new-router')
  assert.equal((await c.items.findOne({ x: 1 })).n, 16)
  await c.admin.command(move('shard1'))
  assert.deepEqual(
    await Promise.all(c.cluster.shards.map(async (s) => (await s.stats())[0]?.count ?? 0)),
    [1, 1],
  )
})

test('a stream on one router sees a transaction on another and resumes across a migration', async (t) => {
  const { a, b } = await group(t)
  await a.admin.command({ shardCollection: ns, key: { x: 1 } })
  await b.admin.command(split)
  await a.admin.command(move('shard1'))
  const watch = a.items.watch([], { maxAwaitTimeMS: 200, fullDocument: 'updateLookup' })
  assert.equal(await watch.tryNext(), null)
  const pending = watch.next()
  await b.client.withSession(async (session) => {
    session.startTransaction()
    await b.items.insertOne({ _id: 1, x: -1 }, { session })
    await b.items.insertOne({ _id: 2, x: 1 }, { session })
    assert.equal(await a.items.countDocuments(), 0)
    await session.commitTransaction()
  })
  const first = await pending
  assert.equal(first.operationType, 'insert')
  const second = await watch.next()
  assert.deepEqual(first.lsid, second.lsid)
  assert.deepEqual([first.documentKey._id, second.documentKey._id].sort(), [1, 2])
  await watch.close()
  await a.admin.command(move('shard0'))
  await a.items.updateOne({ x: 1 }, { $set: { flag: true } })
  const replay = b.items.watch([], {
    resumeAfter: second._id,
    maxAwaitTimeMS: 100,
    fullDocument: 'updateLookup',
  })
  const event = await until(() => replay.tryNext())
  assert.equal(event.operationType, 'update')
  assert.equal(event.fullDocument.flag, true)
  assert.equal(await replay.tryNext(), null)
  await replay.close()
})

test('a transaction cannot overwrite a conflicting update from the other router', async (t) => {
  const { a, b } = await group(t)
  await a.items.insertOne({ _id: 1, x: 1, n: 0 })
  await a.client.withSession(async (session) => {
    session.startTransaction()
    await a.items.updateOne({ _id: 1 }, { $inc: { n: 5 } }, { session })
    await b.items.updateOne({ _id: 1 }, { $inc: { n: 2 } })
    assert.equal((await a.items.findOne({ _id: 1 }, { session })).n, 5)
    await assert.rejects(
      session.commitTransaction(),
      (e) => e.code === 112 && e.hasErrorLabel('TransientTransactionError'),
    )
  })
  assert.equal((await a.items.findOne({ _id: 1 })).n, 2)
  assert.equal((await b.items.findOne({ _id: 1 })).n, 2)
})

test('router group membership and catalog majority are checked on both routers', async (t) => {
  const { a, b, networkShards, folder, configServices: f } = await group(t)
  await a.items.insertOne({ _id: 1, n: 0 })
  for (const override of [
    { routerGroup: randomBytes(12).toString('hex') },
    { routerGroup: undefined },
    { configServers: undefined },
  ])
    await assert.rejects(
      startShardedCluster({
        directory: join(folder, 'wrong-' + randomBytes(4).toString('hex')),
        networkShards: { ...networkShards, ...override },
      }),
      { code: 72 },
    )
  const secondaries = f.voters.filter((v) => v.id !== a.cluster.config.primary.id)
  await Promise.all(secondaries.map((s) => s.close()))
  await until(() => !a.cluster.config.primary && !b.cluster.config.primary)
  for (const r of [a, b])
    await assert.rejects(r.items.updateOne({ _id: 1 }, { $inc: { n: 10 } }), { code: 133 })
  await f.start(secondaries[0].id)
  await until(() => a.cluster.config.primary && b.cluster.config.primary)
  await b.items.updateOne({ _id: 1 }, { $inc: { n: 1 } })
  await f.start(secondaries[1].id)
  assert.equal((await a.items.findOne({ _id: 1 })).n, 1)
})

test('a returning data voter catches up after a different router committed the write', async (t) => {
  const { a, b } = await group(t, 3)
  await a.items.insertOne({ _id: 1, n: 0 })
  const shard = a.cluster.shards[0]
  const member = shard.members.find((m) => m.secondary)
  await member.stop()
  await b.items.updateOne({ _id: 1 }, { $inc: { n: 1 } })
  assert.equal((await a.items.findOne({ _id: 1 })).n, 1)
  await member.restart()
  assert.equal((await member.stats())[0].count, 1)
  await member.restart()
  await shard.restart()
  await a.items.updateOne(
    { _id: 1 },
    { $inc: { n: 1 } },
    { writeConcern: { w: 3, wtimeout: 1000 } },
  )
  assert.equal((await b.items.findOne({ _id: 1 })).n, 2)
})

test('an older turn cannot reclaim a restarted data voter, even at a larger sequence', async (t) => {
  const path = await mkdtemp(join(tmpdir(), 'router-fence-'))
  t.after(() => rm(path, { force: true, recursive: true }))
  const old = {},
    recent = {}
  const first = await shardFence(path)
  await first.enter(old, { term: 1, sequence: 100 }, true)
  await first.enter(recent, { term: 2, sequence: 1 }, true)
  assert.throws(() => first.check(old), { code: 10107 })
  const recovered = await shardFence(path)
  await assert.rejects(recovered.enter(old, { term: 1, sequence: 101 }, true), { code: 10107 })
  await assert.rejects(recovered.enter(old, { term: 2, sequence: 1 }, true), { code: 10107 })
  await recovered.enter(recent, { term: 2, sequence: 2 }, true)
  recovered.check(recent)
  await assert.rejects(recovered.enter(old, { term: 3, sequence: 1 }, false), { code: 14 })
})

test('an offline shard can be reopened after another router advances the catalog', async (t) => {
  const { a, b } = await group(t)
  await a.items.insertOne({ _id: 1 })
  const shard = a.cluster.shards[0]
  await shard.stop()
  await b.items.insertOne({ _id: 2 })
  await shard.restart()
  assert.equal(await a.items.countDocuments(), 2)
})

test('a driver using both router addresses keeps a transaction pinned and selects a survivor', async (t) => {
  const { a, b } = await group(t)
  const client = new MongoClient(
    'mongodb://127.0.0.1:' + a.cluster.port + ',127.0.0.1:' + b.cluster.port,
    {
      monitorCommands: true,
      heartbeatFrequencyMS: 500,
      serverSelectionTimeoutMS: 5000,
      retryWrites: false,
    },
  )
  const pinned = new Set()
  const available = new Set()
  client.on('commandStarted', (event) => {
    if (event.command.autocommit === false) pinned.add(event.address)
  })
  client.on('serverDescriptionChanged', (e) => {
    if (e.newDescription.type === 'Mongos') available.add(e.address)
    else available.delete(e.address)
  })
  try {
    const items = client.db('shop').collection('items')
    await items.insertOne({ _id: 1, n: 0 })
    await until(() => available.size === 2)
    await client.withSession(async (session) => {
      session.startTransaction()
      await items.updateOne({ _id: 1 }, { $inc: { n: 1 } }, { session })
      assert.equal((await items.findOne({ _id: 1 }, { session })).n, 1)
      await session.commitTransaction()
    })
    assert.equal(pinned.size, 1)
    const used = [...pinned][0]
    const stopped = used.endsWith(':' + a.cluster.port) ? a : b
    await stopped.close()
    await until(() => !available.has(used))
    assert.equal((await items.findOne({ _id: 1 })).n, 1)
    await items.updateOne({ _id: 1 }, { $inc: { n: 1 } })
    assert.equal((await items.findOne({ _id: 1 })).n, 2)
  } finally {
    await client.close()
  }
})

test('a replacement router requires the original committed catalog even with a new directory', async (t) => {
  const { a, b, start, configServices: f } = await group(t)
  await a.items.insertOne({ _id: 1 })
  await Promise.all([a.close(), b.close()])
  const paths = f.settings.map((s) => s.directory)
  async function configure(paths) {
    await Promise.all(f.voters.map((v) => v.close()))
    for (const [id, path] of paths.entries()) {
      f.settings[id].directory = path
      await f.start(id)
    }
  }
  await configure(paths.map((path) => path + '-fresh'))
  await assert.rejects(start('replacement'), { code: 14 })
  await configure(paths)
  assert.equal(await (await start('restored')).items.countDocuments(), 1)
})

// Hold one outbound request before it can reach the remote member. All
// other traffic continues, including commands on the other router.
function holdRequest(t, match) {
  const call = Channel.prototype.call
  const release = Promise.withResolvers()
  let captured
  t.mock.method(Channel.prototype, 'call', async function (msg, ...rest) {
    if (!captured && match(msg)) {
      captured = msg
      await release.promise
    }
    return call.call(this, msg, ...rest)
  })
  return async function during(work) {
    let timer
    try {
      const request = await until(() => captured, 5000)
      await Promise.race([
        work(request),
        new Promise((_, reject) => {
          timer = setTimeout(
            () => reject(Error('The paused operation blocked another router')),
            6000,
          )
        }),
      ])
    } finally {
      clearTimeout(timer)
      release.resolve()
    }
  }
}

test('a pinned scatter read survives collection of both generations after a migration', async (t) => {
  const { a, b } = await group(t)
  await a.admin.command({ shardCollection: ns, key: { x: 1 } })
  await a.admin.command(split)
  await a.admin.command(move('shard1'))
  const initial = [
    { _id: 1, x: -1, n: 0 },
    { _id: 2, x: 1, n: 0 },
  ]
  await a.items.insertMany(initial)
  const during = holdRequest(t, (msg) => msg.action === 'read' && !!msg.generation)
  const prior = a.items.aggregate([{ $sort: { x: 1 } }]).toArray()
  await during(async ({ generation }) => {
    assert.deepEqual(await b.items.find().sort({ x: 1 }).toArray(), initial)
    await b.admin.command(move('shard0'))
    await b.items.updateMany({}, { $inc: { n: 1 } })
    for (const shard of b.cluster.shards)
      assert.equal(
        (await readdir(shard.members[0].directory)).includes(generation + '.bson'),
        false,
      )
    assert.deepEqual(
      (await b.items.find().toArray()).map((x) => x.n),
      [1, 1],
    )
  })
  assert.deepEqual(await prior, initial)
  assert.deepEqual(
    (await a.items.find().toArray()).map((x) => x.n),
    [1, 1],
  )
})

test('a router reads the last committed data while another holds a prepared write', async (t) => {
  const { a, b } = await group(t, 3)
  await a.items.insertOne({ _id: 1, n: 0 })
  const during = holdRequest(t, (msg) => msg.action === 'publish')
  const pending = b.items.updateOne({ _id: 1 }, { $inc: { n: 1 } })
  await during(async () => {
    const paths = a.cluster.shards.flatMap((s) =>
      s.members.map((m) => join(m.directory, 'router-turn.bson')),
    )
    const records = () => Promise.all(paths.map((path) => readFile(path)))
    const before = await records()
    assert.equal((await a.items.findOne({ _id: 1 })).n, 0)
    assert.equal(await a.items.countDocuments({ n: 1 }), 0)
    assert.deepEqual(await records(), before)
  })
  assert.equal((await pending).modifiedCount, 1)
  assert.equal((await a.items.findOne({ _id: 1 })).n, 1)
})

test('a retired generation during admission refreshes the snapshot before executing a read', async (t) => {
  const { a, b } = await group(t)
  await a.items.insertOne({ _id: 1, n: 0 })
  const during = holdRequest(t, (msg) => msg.action === 'pin')
  const pending = a.items.findOne({ _id: 1 })
  await during(async () => {
    await b.items.updateOne({ _id: 1 }, { $inc: { n: 1 } })
  })
  assert.equal((await pending).n, 1)
  assert.equal((await a.items.findOne({ _id: 1 })).n, 1)
})

test('a pinned indexed query keeps its original shard key and documents after migration', async (t) => {
  const { a, b } = await group(t)
  await a.admin.command({ shardCollection: ns, key: { x: 1 } })
  await a.admin.command(split)
  await a.items.insertOne({ _id: 1, x: 1, n: 0 })
  const during = holdRequest(t, (msg) => msg.action === 'query')
  const pending = a.items.findOne({ x: 1 })
  await during(async () => {
    await b.admin.command(move('shard1'))
    await b.items.deleteOne({ x: 1 })
    assert.equal(await b.items.findOne({ x: 1 }), null)
  })
  assert.deepEqual(await pending, { _id: 1, x: 1, n: 0 })
  assert.equal(await a.items.findOne({ x: 1 }), null)
})

test('aggregation output is published through an exclusive turn', async (t) => {
  const { a, b } = await group(t)
  await a.items.insertOne({ _id: 1, n: 1 })
  await a.items.aggregate([{ $out: 'copy' }]).toArray()
  const copy = b.client.db('shop').collection('copy')
  assert.equal((await copy.findOne({ _id: 1 })).n, 1)
  await a.items.updateOne({ _id: 1 }, { $inc: { n: 1 } })
  await a.items.aggregate([{ $merge: { into: 'copy', whenMatched: 'replace' } }]).toArray()
  assert.equal((await copy.findOne({ _id: 1 })).n, 2)
})

test('targeted reads pin only the selected voters and reuse a majority-confirmed catalog', async (t) => {
  const { a } = await group(t, 3)
  await a.admin.command({ shardCollection: ns, key: { x: 1 } })
  await a.admin.command(split)
  await a.admin.command(move('shard1'))
  await a.items.insertMany([
    { _id: 1, x: 1 },
    { _id: 2, x: -1 },
  ])
  const dirs = a.cluster.shards.map((s) => s.members[0].directory)
  const hashes = await Promise.all(
    dirs.map(async (dir) =>
      (await readdir(dir)).find((f) => /^[a-f0-9]{64}\.bson$/.test(f)).slice(0, 64),
    ),
  )
  assert.notEqual(hashes[0], hashes[1])
  const pins = [],
    known = []
  const call = Channel.prototype.call
  let releases = 0
  t.mock.method(Channel.prototype, 'call', async function (msg, ...rest) {
    if (msg.action === 'pin') pins.push(msg.generation)
    if (msg.action === 'unpin') releases++
    const result = await call.call(this, msg, ...rest)
    if (msg.action === 'read' && msg.known) known.push([msg.known, result])
    return result
  })
  assert.equal((await a.items.findOne({ x: 1 }, { readPreference: 'secondary' }))._id, 1)
  assert.deepEqual(pins, Array(3).fill(hashes[1]))
  assert.equal(releases, 3)
  assert.equal(known.length, 1)
  assert.equal(known[0][1], known[0][0])
  await a.client.db('config').collection('chunks').find().toArray()
  assert.equal(pins.length, 3)
  assert.equal(known.length, 2)
  await assert.rejects(a.items.find({ x: -1, unknown: { $badOperator: 1 } }).toArray())
  assert.equal(pins.length, 6)
  assert.equal(releases, 6)
  await a.items.updateOne({ x: -1 }, { $set: { updated: true } })
  assert.equal((await a.items.findOne({ x: -1 })).updated, true)
})

test('shard totals and chunk owners share the generation pinned before a concurrent move', async (t) => {
  const { a, b } = await group(t)
  await a.admin.command({ shardCollection: ns, key: { x: 1 } })
  await a.admin.command(split)
  await a.admin.command(move('shard1'))
  await a.items.insertOne({ _id: 1, x: 1, large: 'a'.repeat(512 * 1024) })
  const call = Channel.prototype.call
  const sizes = []
  t.mock.method(Channel.prototype, 'call', async function (msg, ...rest) {
    const reply = await call.call(this, msg, ...rest)
    if (msg.distribution) sizes.push(reply.byteLength)
    return reply
  })
  const during = holdRequest(t, (msg) => msg.action === 'catalog' && msg.distribution)
  const before = a.admin.aggregate([{ $shardedDataDistribution: {} }, { $match: { ns } }]).next()
  await during(async () => {
    await b.admin.command(move('shard0'))
    await b.items.insertOne({ _id: 2, x: -1 })
  })
  const prior = await before
  assert.deepEqual(
    prior.shards.map((s) => [s.shardName, s.numOwnedDocuments]),
    [
      ['shard0', 0],
      ['shard1', 1],
    ],
  )
  assert.equal(sizes.length, 2)
  assert.ok(sizes.every((n) => n > 0 && n < 4096))
  const [current] = await a.cluster.shardedDataDistribution()
  assert.deepEqual(
    current.shards.map((s) => [s.shardName, s.numOwnedDocuments]),
    [['shard0', 2]],
  )
  const stats = await a.items.aggregate([{ $collStats: { count: {} } }]).toArray()
  assert.deepEqual(
    stats.map((s) => [s.shard, s.count]),
    [['shard0', 2]],
  )
})

test('catalog metadata stays on its pinned generation during a concurrent chunk move', async (t) => {
  const { a, b } = await group(t)
  await a.admin.command({ shardCollection: ns, key: { x: 1 } })
  await a.admin.command(split)
  await a.admin.command(move('shard1'))
  await a.items.insertOne({ _id: 1, x: 1, large: 'a'.repeat(512 * 1024) })
  const pipeline = [
    { $listClusterCatalog: { shards: true, tracked: true, balancingConfiguration: true } },
    { $match: { ns } },
  ]
  const call = Channel.prototype.call
  const sizes = []
  t.mock.method(Channel.prototype, 'call', async function (msg, ...rest) {
    const result = await call.call(this, msg, ...rest)
    if (msg.action === 'catalog') sizes.push(result.byteLength)
    return result
  })
  const during = holdRequest(t, (msg) => msg.action === 'catalog')
  const before = a.admin.aggregate(pipeline).next()
  await during(async () => {
    await b.admin.command(move('shard0'))
    await b.admin.command({ setAllowMigrations: ns, allowMigrations: false })
  })
  const prior = await before
  assert.deepEqual(prior.shards.sort(), ['shard0', 'shard1'])
  assert.equal(prior.balancingEnabled, true)
  assert.equal(prior.tracked, true)
  assert.deepEqual(prior.shardKey, { x: 1 })
  assert.equal(sizes.length, 2)
  assert(sizes.every((n) => n > 0 && n < 4096))
  const current = await a.client.db('shop').aggregate(pipeline).next()
  assert.deepEqual(current.shards, ['shard0'])
  assert.equal(current.balancingEnabled, false)
  assert.deepEqual(current.balancingEnabledReason, {
    enableBalancing: true,
    allowMigrations: false,
  })
  assert.equal(sizes.length, 3)
  assert.deepEqual((await a.client.db('shop').listCollections().next()).info.uuid, prior.info.uuid)
  assert.equal(sizes.length, 4)
  const joined = await a.client
    .db('shop')
    .aggregate([
      ...pipeline,
      { $lookup: { from: 'items', as: 'docs', pipeline: [{ $project: { x: 1 } }] } },
    ])
    .next()
  assert.deepEqual(joined.docs, [{ _id: 1, x: 1 }])
  assert.equal(sizes.length, 4)
})

test('whole collection moves switch owners across active routers without exposing a partial result', async (t) => {
  const { a, b, start } = await group(t)
  await a.items.insertMany([{ _id: 1 }, { _id: 2 }])
  const prior = await a.client.db('shop').listCollections({ name: 'items' }).next()
  const during = holdRequest(t, (msg) => msg.action === 'publish')
  const moving = b.admin.command({ moveCollection: ns, toShard: 'shard1' })
  const catalog = () =>
    a.admin
      .aggregate([{ $listClusterCatalog: { tracked: true, shards: true } }, { $match: { ns } }])
      .next()
  await during(async () => {
    const old = await catalog()
    assert.deepEqual(old.shards, ['shard0'])
    assert.equal(old.tracked, false)
    assert.deepEqual(old.info.uuid, prior.info.uuid)
    assert.equal(await a.items.countDocuments(), 2)
  })
  await moving
  const now = await catalog()
  assert.deepEqual(now.shards, ['shard1'])
  assert.equal(now.tracked, true)
  assert.notDeepEqual(now.info.uuid, prior.info.uuid)
  await a.items.insertOne({ _id: 3 })
  assert.equal(await b.items.countDocuments(), 3)
  await b.close()
  const c = await start('moved')
  assert.equal(await c.items.countDocuments(), 3)
  const before = await c.client.db('shop').listCollections({ name: 'items' }).next()
  assert.deepEqual(before.info.uuid, now.info.uuid)
})

test('readers observe the entire old or new shard key while another router reshards data', async (t) => {
  const { a, b } = await group(t)
  await a.admin.command({ shardCollection: ns, key: { x: 1 } })
  await a.items.insertOne({ _id: 1, x: 7, y: 9 })
  const catalog = () =>
    a.admin.aggregate([{ $listClusterCatalog: { shards: true } }, { $match: { ns } }]).next()
  const before = await catalog()
  const during = holdRequest(t, (msg) => msg.action === 'publish')
  const changing = b.admin.command({
    reshardCollection: ns,
    key: { y: 1 },
    numInitialChunks: 1,
    shardDistribution: [{ shard: 'shard1' }],
  })
  await during(async () => {
    assert.deepEqual(await catalog(), before)
    assert.equal((await a.items.findOne({ x: 7 })).y, 9)
  })
  await changing
  const after = await catalog()
  assert.deepEqual(after.shardKey, { y: 1 })
  assert.deepEqual(after.shards, ['shard1'])
  assert.notDeepEqual(before.info.uuid, after.info.uuid)
  assert.equal((await a.items.findOne({ y: 9 })).x, 7)
  await a.items.insertOne({ _id: 2, y: 9 })
  assert.equal(await b.items.countDocuments({ y: 9 }), 2)
})

test('two routers share sampling budgets and durable samples without reusing a dropped identity', async (t) => {
  const { a, b, start } = await group(t)
  await a.admin.command({ shardCollection: ns, key: { x: 1 } })
  await a.admin.command(split)
  await a.admin.command(move('shard1'))
  await b.items.insertMany([
    { _id: 1, x: -2 },
    { _id: 2, x: 5 },
  ])
  const config = (client) => client.db('config').collection('queryAnalyzers').findOne({ _id: ns })
  const list = (router) =>
    router.admin.aggregate([{ $listSampledQueries: { namespace: ns } }]).toArray()
  await a.admin.command({ configureQueryAnalyzer: ns, mode: 'full', samplesPerSecond: 0.01 })
  const initial = await config(b.client)
  assert.equal(initial.mode, 'full')
  assert.equal(initial.samplesPerSecond, 0.01)
  await Promise.all([a.items.findOne({ x: -2 }), b.items.findOne({ x: 5 })])
  const first = await list(a)
  assert.equal(first.length, 1)
  assert.deepEqual(await list(b), first)
  await b.admin.command({ configureQueryAnalyzer: ns, mode: 'off' })
  await a.admin.command({ configureQueryAnalyzer: ns, mode: 'full', samplesPerSecond: 50 })
  await b.items.updateOne({ x: 5 }, { $inc: { counter: 1 } })
  await a.items.distinct('x', { x: -2 })
  const events = await list(b)
  assert.deepEqual(
    events.map((e) => e.cmdName),
    ['find', 'update', 'distinct'],
  )
  const cfgRows = await a.client.db('config').collection('sampledQueries').find({ ns }).toArray()
  assert.deepEqual(cfgRows, events)
  await b.close()
  const c = await start('sampling')
  assert.deepEqual(await list(c), events)
  await c.items.drop()
  assert.equal(await config(a.client), null)
  await a.items.insertOne({ _id: 3, x: 6 })
  await c.items.findOne({ x: 6 })
  assert.deepEqual(await list(a), events)
  await c.admin.command({ configureQueryAnalyzer: ns, mode: 'full', samplesPerSecond: 1 })
  const replacement = await config(a.client)
  assert.notDeepEqual(initial.collUuid, replacement.collUuid)
  await a.items.findOne({ x: 6 })
  const latest = await list(c)
  assert.equal(latest.length, 4)
  assert.deepEqual(latest[3].collectionUuid, replacement.collUuid)
})

test('query statistics count worker scans, honor page limits and stay local to the issuing router', async (t) => {
  const { a, b } = await group(t)
  await a.admin.command({ shardCollection: ns, key: { x: 1 } })
  await a.admin.command(split)
  await a.admin.command(move('shard1'))
  await b.items.insertMany(Array.from({ length: 30 }, (_, i) => ({ _id: i, x: i - 15, y: i % 3 })))
  const inspect = (router) =>
    router.admin
      .aggregate([{ $queryStats: {} }, { $match: { 'key.queryShape.cmdNs.coll': 'items' } }])
      .toArray()
  const set = (internalQueryStatsRateLimit) =>
    a.admin.command({ setParameter: 1, internalQueryStatsRateLimit })
  assert.equal((await set(-1)).was, 0)
  assert.equal((await a.items.find({ y: 1 }).batchSize(3).toArray()).length, 10)
  assert.equal((await a.items.find({ x: 8 }).toArray()).length, 1)
  const page = await a.items
    .find({ x: { $gte: 0 } })
    .skip(2)
    .limit(3)
    .toArray()
  assert.deepEqual(
    page.map((r) => r.x),
    [2, 3, 4],
  )
  await set(0)
  const across = await a.items.find({ y: 1 }).skip(3).limit(6).toArray()
  assert.equal(across.length, 6)
  assert.ok(across.every((r) => r.y === 1))
  const local = await b.items
    .find({ x: { $lt: 0 } })
    .skip(12)
    .toArray()
  assert.deepEqual(
    local.map((r) => r.x),
    [-3, -2, -1],
  )
  assert.deepEqual(await inspect(b), [])
  const rows = await inspect(a)
  assert.equal(rows.length, 3)
  const counters = rows
    .map(({ metrics: m }) =>
      [m.execCount, m.docsReturned.sum, m.docsExamined.sum, m.keysExamined.sum].map(Number),
    )
    .sort((x, y) => x[1] - y[1])
  assert.deepEqual(counters, [
    [1, 1, 1, 1],
    [1, 3, 3, 5],
    [1, 10, 30, 0],
  ])
})

test('database statistics read only compact reports from a single generation across a concurrent migration', async (t) => {
  const { a, b } = await group(t)
  await a.admin.command({ shardCollection: ns, key: { x: 1 } })
  await a.admin.command(split)
  await a.items.insertOne({ _id: 1, x: 1, payload: 'ü'.repeat(300000) })
  const sent = []
  const call = Channel.prototype.call
  t.mock.method(Channel.prototype, 'call', async function (msg, ...args) {
    const reply = await call.call(this, msg, ...args)
    if (msg.action === 'stats' && msg.detail) sent.push(reply.byteLength)
    return reply
  })
  const during = holdRequest(t, (msg) => msg.action === 'stats' && msg.detail)
  const before = a.client.db('shop').command({ dbStats: 1 })
  await during(async () => {
    await b.admin.command(move('shard1'))
    await b.items.insertOne({ _id: 2, x: 2 })
  })
  const old = await before
  assert.equal(old.objects, 1)
  assert.equal(old.collections, 1)
  assert.equal(old.raw.shard0.objects, 1)
  assert.equal(old.raw.shard1.objects, 0)
  const now = await a.cluster.dbStats('shop')
  assert.equal(now.objects, 2)
  assert.equal(now.collections, 2)
  assert.equal(now.raw.shard0.objects.toNumber(), 0)
  assert.equal(now.raw.shard1.objects.toNumber(), 2)
  assert.equal(now.dataSize, old.dataSize + 21)
  const names = await a.cluster.listDatabases({ nameOnly: true, filter: { name: 'shop' } })
  assert.deepEqual(names.databases, [{ name: 'shop' }])
  const data = await b.cluster.listDatabases({ filter: { name: 'shop' } })
  assert.equal(data.totalSize.toNumber(), now.totalSize)
  assert.equal(sent.length, 8)
  assert.ok(sent.every((n) => n > 0 && n < 4096))
})
