import { test } from 'node:test'
import assert from 'node:assert/strict'
import { mkdtemp, rm, readFile, readdir, writeFile } from 'node:fs/promises'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
import { Long, MongoClient, MinKey, MaxKey } from 'mongodb'
import { startShardedCluster } from '../dist/server.js'

async function setup(t, options = {}) {
  const directory = await mkdtemp(join(tmpdir(), 'shard-ts-'))
  let cluster, client
  async function close() {
    await client?.close()
    await cluster?.close()
  }
  t.after(async () => {
    await close()
    await rm(directory, { recursive: true, force: true })
  })
  async function open() {
    cluster = await startShardedCluster({ directory, ...options })
    client = new MongoClient(cluster.uri, { serverSelectionTimeoutMS: 3000, retryReads: false })
    const admin = client.db('admin')
    const db = client.db('shop')
    return { directory, cluster, client, admin, db, coll: db.collection('items'), close, open }
  }
  return open()
}
const ns = 'shop.items'
async function split(admin) {
  await admin.command({ enableSharding: 'shop', primaryShard: 'shard0' })
  await admin.command({ shardCollection: ns, key: { x: 1 } })
  await admin.command({ split: ns, middle: { x: 0 } })
}
async function counts(cluster) {
  return Promise.all(
    cluster.shards.map(async (s) => (await s.stats()).find((d) => d.ns === ns)?.count ?? 0),
  )
}
test('write previews preserve shard-local stages and counts without changing the collection', async (t) => {
  const { admin, db, coll } = await setup(t)
  await split(admin)
  const rows = [-2, -1, 1, 2, 3].map((x) => ({ _id: x, x, n: 0 }))
  await coll.insertMany(rows)
  await admin.command({ moveChunk: ns, find: { x: 1 }, to: 'shard1' })
  const explain = (body, verbosity = 'executionStats') => db.command({ explain: body, verbosity })
  const change = { update: 'items', updates: [{ q: {}, u: { $inc: { n: 1 } }, multi: true }] }
  const planner = await explain(change, 'queryPlanner')
  assert.equal(planner.queryPlanner.winningPlan.stage, 'SHARD_WRITE')
  assert.equal(planner.executionStats, undefined)
  const plan = await explain(change, 'allPlansExecution')
  assert.equal(plan.queryPlanner.winningPlan.stage, 'SHARD_WRITE')
  assert.deepEqual(
    plan.queryPlanner.winningPlan.shards.map((s) => s.winningPlan.stage),
    ['UPDATE', 'UPDATE'],
  )
  const stats = plan.executionStats
  assert.equal(stats.totalDocsExamined, 5)
  assert.equal(stats.executionStages.stage, 'SHARD_WRITE')
  assert.deepEqual(
    stats.executionStages.shards.map((s) => [s.shardName, s.executionStages.nWouldModify]),
    [
      ['shard0', 2],
      ['shard1', 3],
    ],
  )
  assert.deepEqual(
    stats.allPlansExecution.map((s) => s.shardName),
    ['shard0', 'shard1'],
  )
  const removal = await explain({ delete: 'items', deletes: [{ q: {}, limit: 0 }] })
  assert.deepEqual(
    removal.executionStats.executionStages.shards.map((s) => s.executionStages.nWouldDelete),
    [2, 3],
  )
  const image = await explain({
    findAndModify: 'items',
    query: { x: 2 },
    update: { $inc: { n: 2 } },
    new: true,
  })
  assert.equal(image.queryPlanner.winningPlan.stage, 'SINGLE_SHARD')
  assert.deepEqual(
    image.executionStats.executionStages.shards.map((s) => s.shardName),
    ['shard1'],
  )
  const replace = await explain({
    update: 'items',
    updates: [{ q: { x: -2 }, u: { x: -2, n: 4 }, upsert: true }],
  })
  assert.deepEqual(
    replace.queryPlanner.winningPlan.shards.map((s) => s.shardName),
    ['shard0'],
  )
  const twoPhase = await explain({
    update: 'items',
    updates: [{ q: { n: 0 }, u: { $inc: { n: 2 } } }],
  })
  assert.equal(twoPhase.queryPlanner.winningPlan.inputStage.winningPlan.stage, 'SHARD_MERGE')
  assert.equal(twoPhase.executionStats.inputStage.nReturned, 2)
  assert.equal(twoPhase.executionStats.executionStages.shards.length, 1)
  assert.equal(twoPhase.executionStats.executionStages.shards[0].executionStages.nWouldModify, 0)
  assert.deepEqual(await coll.find().sort({ x: 1 }).toArray(), rows)
})

test('router moves ranges between independent processes and persists the cutover', async (t) => {
  const { admin, cluster, coll, client, open, close, directory } = await setup(t)
  const session = client.startSession()
  assert.equal((await admin.command({ hello: 1 })).msg, 'isdbgrid')
  assert.equal(new Set([process.pid, ...cluster.shards.map((s) => s.pid)]).size, 3)
  await assert.rejects(startShardedCluster({ directory }), (e) => e.code === 112 || e.code === 321)
  await split(admin)
  await coll.insertMany([-4, -2, -1, 0, 1, 4].map((x) => ({ _id: x, x })))
  assert.deepEqual(await counts(cluster), [6, 0])
  const cursor = coll.find().sort({ x: 1 }).batchSize(1)
  assert.equal((await cursor.next()).x, -4)
  try {
    const retry = () =>
      client.db('shop').command(
        {
          update: 'items',
          updates: [{ q: { x: 1 }, u: { $inc: { attempts: 1 } } }],
          txnNumber: Long.ONE,
        },
        { session },
      )
    assert.equal((await retry()).nModified, 1)
    await admin.command({ moveChunk: ns, find: { x: 0 }, to: 'shard1' })
    assert.equal((await retry()).nModified, 1)
    assert.equal((await coll.findOne({ x: 1 })).attempts, 1)
  } finally {
    await session.endSession()
  }
  assert.deepEqual(await counts(cluster), [3, 3])
  const report = await coll.find({ x: { $gte: -2 } }).explain('executionStats')
  assert.equal(report.queryPlanner.winningPlan.stage, 'SHARD_MERGE')
  assert.deepEqual(
    report.executionStats.executionStages.shards.map((s) => [s.shardName, Number(s.nReturned)]),
    [
      ['shard0', 2],
      ['shard1', 3],
    ],
  )
  assert.deepEqual(
    (await cursor.toArray()).map((d) => d.x),
    [-2, -1, 0, 1, 4],
  )
  const cfg = client.db('config')
  const meta = await cfg.collection('collections').findOne({ _id: ns })
  assert.deepEqual(meta.key, { x: 1 })
  assert.deepEqual(
    (await cfg.collection('chunks').find({ uuid: meta.uuid }).sort({ min: 1 }).toArray()).map(
      (c) => c.shard,
    ),
    ['shard0', 'shard1'],
  )
  await close()
  const reopened = await open()
  assert.deepEqual(await counts(reopened.cluster), [3, 3])
  assert.deepEqual(
    (await reopened.coll.find().sort({ x: -1 }).skip(1).limit(3).toArray()).map((d) => d.x),
    [1, 0, -1],
  )
  await reopened.admin.command({
    moveChunk: ns,
    bounds: [{ x: 0 }, { x: new MaxKey() }],
    to: 'shard0',
  })
  await reopened.admin.command({
    mergeChunks: ns,
    bounds: [{ x: new MinKey() }, { x: new MaxKey() }],
  })
  assert.deepEqual(await counts(reopened.cluster), [6, 0])
})
test('targeted operations stay available during a shard outage', async (t) => {
  const { admin, cluster, coll } = await setup(t)
  await split(admin)
  await admin.command({ moveChunk: ns, find: { x: 1 }, to: 'shard1' })
  await coll.insertMany([
    { _id: 1, x: -1 },
    { _id: 2, x: 1 },
  ])
  await cluster.shards[0].stop()
  assert.equal((await coll.findOne({ x: 1 }))._id, 2)
  await coll.insertOne({ _id: 3, x: 2 })
  assert.equal((await coll.updateOne({ x: 1 }, { $set: { active: true } })).modifiedCount, 1)
  assert.equal(
    (await coll.findOneAndUpdate({ x: 1 }, { $inc: { n: 1 } }, { returnDocument: 'after' })).n,
    1,
  )
  await assert.rejects(coll.insertOne({ _id: 1, x: 3 }), { code: 11000 })
  assert.equal(await coll.countDocuments({ x: { $gte: 0 } }), 2)
  await assert.rejects(coll.find().toArray(), { code: 6 })
  await cluster.shards[0].restart()
  assert.deepEqual(await counts(cluster), [1, 2])
  assert.deepEqual(
    (
      await coll
        .find({ x: { $in: [-1, 2] } })
        .sort({ x: 1 })
        .toArray()
    ).map((d) => d._id),
    [1, 3],
  )
})
test('multi-shard transactions commit or abort as one unit', async (t) => {
  const { admin, cluster, client, coll } = await setup(t)
  await split(admin)
  await admin.command({ moveChunk: ns, find: { x: 1 }, to: 'shard1' })
  const session = client.startSession()
  try {
    session.startTransaction()
    await coll.insertOne({ _id: 1, x: -1 }, { session })
    await coll.insertOne({ _id: 2, x: 2 }, { session })
    assert.equal(await coll.countDocuments({}, { session }), 2)
    assert.equal(await coll.countDocuments(), 0)
    await session.commitTransaction()
    assert.deepEqual(await counts(cluster), [1, 1])
    session.startTransaction()
    await coll.deleteMany({}, { session })
    await session.abortTransaction()
    assert.equal(await coll.countDocuments(), 2)
  } finally {
    await session.endSession()
  }
})
test('a corrupt shard fails closed and preserves the catalog', async (t) => {
  const { cluster, admin, close, directory, open } = await setup(t)
  await split(admin)
  const path = cluster.shards[0].directory
  await close()
  const catalog = await readFile(join(directory, 'catalog.bson'))
  const file = join(
    path,
    (await readdir(path)).find((f) => f.endsWith('.bson')),
  )
  const bytes = await readFile(file)
  await writeFile(file, bytes.subarray(0, 39))
  await assert.rejects(open(), { code: 14 })
  assert.deepEqual(await readFile(join(directory, 'catalog.bson')), catalog)
  await writeFile(file, bytes)
  assert.deepEqual(await counts((await open()).cluster), [0, 0])
})
test('compound dotted keys, safe index changes and cross-shard key updates', async (t) => {
  const { admin, cluster, coll, db } = await setup(t)
  const key = { 'owner.id': 1, order: 1 }
  await coll.insertOne({ _id: 1, owner: { id: 2 }, order: -1 })
  await assert.rejects(admin.command({ shardCollection: ns, key }), { code: 72 })
  const index = await coll.createIndex({ ...key, extra: 1 })
  await admin.command({ shardCollection: ns, key })
  await admin.command({ split: ns, middle: { 'owner.id': 2, order: 0 } })
  await admin.command({ moveChunk: ns, find: { 'owner.id': 2, order: 0 }, to: 'shard1' })
  await coll.insertMany([
    { _id: 2, owner: { id: 2 }, order: 1 },
    { _id: 3, owner: { id: 1 }, order: 1 },
    { _id: 4 },
  ])
  assert.deepEqual(await counts(cluster), [3, 1])
  await assert.rejects(coll.insertOne({ _id: 5, owner: [{ id: 2 }] }), { code: 61 })
  await assert.rejects(coll.dropIndex(index), { code: 72 })
  await assert.rejects(coll.createIndex({ order: 1 }, { unique: true }), { code: 67 })
  await coll.updateOne({ 'owner.id': 2, order: 1 }, { $set: { order: -2 } })
  assert.deepEqual(await counts(cluster), [4, 0])
  await db.createCollection('v', { viewOn: 'items', pipeline: [{ $match: { 'owner.id': 2 } }] })
  assert.equal(await db.collection('v').countDocuments(), 2)
  assert.equal((await coll.find({ 'owner.id': 2, order: { $lt: 0 } }).toArray()).length, 2)
  await admin.command({ unshardCollection: ns, toShard: 'shard0' })
  await admin.command({ movePrimary: 'shop', to: 'shard1' })
  assert.deepEqual(await counts(cluster), [4, 0])
  await admin.command({ moveCollection: ns, toShard: 'shard1' })
  assert.deepEqual(await counts(cluster), [0, 4])
  assert.equal(await db.collection('v').countDocuments(), 2)
})
test('hashed ranges route reads, retry writes and preserve global aggregation', async (t) => {
  const { admin, db, cluster, coll, open, close } = await setup(t, {
    shards: ['west', 'east', 'south'],
  })
  await admin.command({ shardCollection: ns, key: { x: 'hashed' }, numInitialChunks: 6 })
  await coll.insertMany(Array.from({ length: 45 }, (_, x) => ({ _id: x, x })))
  const distribution = await counts(cluster)
  assert.equal(
    distribution.reduce((n, x) => n + x),
    45,
  )
  assert.ok(distribution.every((n) => n > 0))
  for (let x = 0; x < 45; x += 3) assert.equal((await coll.findOne({ x }))._id, x)
  await Promise.all(Array.from({ length: 12 }, (_, x) => coll.updateOne({ x }, { $inc: { n: 1 } })))
  assert.deepEqual(
    await coll
      .aggregate([{ $group: { _id: null, n: { $sum: '$n' }, rows: { $sum: 1 } } }])
      .toArray(),
    [{ _id: null, n: 12, rows: 45 }],
  )
  await db.collection('refs').insertOne({ _id: 1, foreign: 10 })
  assert.equal(
    (
      await db
        .collection('refs')
        .aggregate([
          { $lookup: { from: 'items', localField: 'foreign', foreignField: 'x', as: 'items' } },
        ])
        .next()
    ).items[0].x,
    10,
  )
  await close()
  const reopened = await open()
  assert.deepEqual(await counts(reopened.cluster), distribution)
  assert.equal(await reopened.coll.countDocuments(), 45)
  await reopened.coll.drop()
  assert.equal(
    await reopened.client.db('config').collection('collections').countDocuments({ _id: ns }),
    0,
  )
  await reopened.coll.insertOne({ _id: 1 })
  assert.deepEqual(await counts(reopened.cluster), [1, 0, 0])
})
test('authorization precedes cluster and collection routing', async (t) => {
  const pwd = 'sharded-test-password'
  const { cluster } = await setup(t, {
    auth: {
      users: [
        { user: 'root', pwd, roles: ['root'] },
        { user: 'reader', pwd, db: 'shop', roles: ['read'] },
        { user: 'manager', pwd, roles: ['clusterManager'] },
        { user: 'monitor', pwd, roles: ['clusterMonitor'] },
      ],
    },
  })
  const root = new MongoClient(cluster.uri, {
    auth: { username: 'root', password: pwd },
    authSource: 'admin',
  })
  const reader = new MongoClient(cluster.uri, {
    auth: { username: 'reader', password: pwd },
    authSource: 'shop',
  })
  const manager = new MongoClient(cluster.uri, {
    auth: { username: 'manager', password: pwd },
    authSource: 'admin',
  })
  const monitor = new MongoClient(cluster.uri, {
    auth: { username: 'monitor', password: pwd },
    authSource: 'admin',
  })
  try {
    await split(root.db('admin'))
    await manager.db('admin').command({ balancerStop: 1 })
    for (const op of ['refineCollectionShardKey', 'reshardCollection']) {
      const cmd = { [op]: ns, key: { x: 1 } }
      await assert.rejects(reader.db('admin').command(cmd), { code: 13 })
      await assert.rejects(monitor.db('admin').command(cmd), { code: 13 })
      await manager.db('admin').command(cmd)
    }
    await manager.db('admin').command({ addShardToZone: 'shard1', zone: 'west' })
    await manager
      .db('admin')
      .command({ configureCollectionBalancing: ns, enableBalancing: false, chunkSize: 2 })
    assert.equal((await monitor.db('admin').command({ balancerStatus: 1 })).mode, 'off')
    assert.equal((await compliant(manager.db('admin'))).chunkSize, 2)
    await assert.rejects(compliant(monitor.db('admin')), { code: 13 })
    await assert.rejects(monitor.db('admin').command({ balancerStart: 1 }), { code: 13 })
    await assert.rejects(
      reader
        .db('admin')
        .command({ updateZoneKeyRange: ns, min: { x: 0 }, max: { x: 2 }, zone: 'west' }),
      { code: 13 },
    )
    await assert.rejects(
      reader.db('admin').command({ setAllowMigrations: ns, allowMigrations: false }),
      { code: 13 },
    )
    await root.db('shop').collection('items').insertOne({ _id: 12, x: 1 })
    await assert.rejects(
      reader.db('admin').command({ moveChunk: ns, find: { x: 1 }, to: 'shard1' }),
      { code: 13 },
    )
    await assert.rejects(reader.db('admin').command({ listShards: 1 }), { code: 13 })
    await root.db('private').collection('hidden').insertOne({ _id: 2 })
    await assert.rejects(reader.db('private').command({ dbStats: 1 }), { code: 13 })
    const granted = await reader.db('shop').command({ dbStats: 1 })
    assert.equal(granted.objects, 1)
    for (const nameOnly of [true, false]) {
      const visible = await reader.db('admin').command({ listDatabases: 1, nameOnly })
      assert.deepEqual(
        visible.databases.map((v) => v.name),
        ['shop'],
      )
      if (!nameOnly) assert.equal(visible.totalSize, granted.totalSize)
    }
    await assert.rejects(
      reader.db('admin').command({ listDatabases: 1, authorizedDatabases: false }),
      { code: 13 },
    )
    const distribution = [{ $shardedDataDistribution: {} }]
    await assert.rejects(reader.db('admin').aggregate(distribution).next(), { code: 13 })
    const report = await monitor.db('admin').aggregate(distribution).next()
    assert.equal(report.ns, ns)
    assert.equal(report.shards[0].numOwnedDocuments, 1)
    await assert.rejects(
      reader
        .db('shop')
        .collection('items')
        .aggregate([{ $indexStats: {} }])
        .next(),
      { code: 13 },
    )
    assert.equal((await reader.db('shop').collection('items').findOne({ x: 1 }))._id, 12)
    assert.deepEqual(await counts(cluster), [1, 0])
  } finally {
    await monitor.close()
    await manager.close()
    await root.close()
    await reader.close()
  }
})

async function compliant(admin) {
  return admin.command({ balancerCollectionStatus: ns })
}
async function chunks(client, namespace = ns) {
  const config = client.db('config')
  const { uuid } = await config.collection('collections').findOne({ _id: namespace })
  return config.collection('chunks').find({ uuid }).sort({ min: 1 }).toArray()
}
test('zone violations trigger automatic physical migration after restart and recovery', async (t) => {
  const failures = []
  const { admin, cluster, coll, close, open } = await setup(t, {
    balancerIntervalMS: 35,
    onBalancerError: (e) => failures.push(e),
  })
  await admin.command({ balancerStop: 1 })
  await admin.command({ shardCollection: ns, key: { x: 1 } })
  await coll.insertMany([-1, 0, 1, 2, 3, 4].map((x) => ({ _id: x, x })))
  await admin.command({ addShardToZone: 'shard1', zone: 'west' })
  const rule = { updateZoneKeyRange: ns, min: { x: 0 }, max: { x: 3 }, zone: 'west' }
  await admin.command(rule)
  await admin.command(rule)
  await assert.rejects(admin.command({ ...rule, min: { x: 1 } }), { code: 178 })
  await assert.rejects(admin.command({ removeShardFromZone: 'shard1', zone: 'west' }), {
    code: 163,
  })
  assert.equal((await compliant(admin)).firstComplianceViolation, 'zoneViolation')
  assert.equal(await cluster.runBalancerRound(), 0)
  assert.deepEqual(await counts(cluster), [6, 0])
  await close()
  const again = await open()
  assert.equal((await again.admin.command({ balancerStatus: 1 })).mode, 'off')
  assert.equal((await again.client.db('config').collection('tags').findOne({ ns })).tag, 'west')
  await again.cluster.shards[1].stop()
  await again.admin.command({ balancerStart: 1 })
  await again.cluster.runBalancerRound()
  assert.equal((await compliant(again.admin)).balancerCompliant, false)
  await again.cluster.shards[1].restart()
  const until = Date.now() + 10000
  while (!(await compliant(again.admin)).balancerCompliant && Date.now() < until)
    await new Promise((r) => setTimeout(r, 30))
  assert.deepEqual(await counts(again.cluster), [3, 3])
  assert.deepEqual(
    (await chunks(again.client)).map((c) => c.shard),
    ['shard0', 'shard1', 'shard0'],
  )
  assert.deepEqual(
    (
      await again.coll
        .find({ x: { $gte: 0, $lt: 3 } })
        .sort({ x: 1 })
        .toArray()
    ).map((r) => r.x),
    [0, 1, 2],
  )
  assert.ok((await again.admin.command({ balancerStatus: 1 })).numBalancerRounds >= 2)
  await again.admin.command({ ...rule, zone: null })
  await again.admin.command({ removeShardFromZone: 'shard1', zone: 'west' })
  assert.deepEqual(failures, [])
})
test('range size thresholds drive subrange moves and leave equal values on one owner', async (t) => {
  const { admin, cluster, client, coll, close, open } = await setup(t, {
    balancerIntervalMS: 600000,
  })
  await admin.command({ shardCollection: ns, key: { x: 1 } })
  const rows = Array.from({ length: 32 }, (_, i) => ({
    _id: i,
    x: i >> 1,
    payload: 'a'.repeat(126000),
  }))
  await coll.insertMany(rows)
  assert.equal((await compliant(admin)).chunkSize, 128)
  assert.equal(await cluster.runBalancerRound(), 0)
  await admin.command({ configureCollectionBalancing: ns, chunkSize: 1, enableBalancing: false })
  assert.equal((await compliant(admin)).firstComplianceViolation, 'chunksImbalance')
  assert.equal(await cluster.runBalancerRound(), 0)
  await admin.command({ configureCollectionBalancing: ns, enableBalancing: true })
  await admin.command({ setAllowMigrations: ns, allowMigrations: false })
  assert.equal(await cluster.runBalancerRound(), 0)
  await assert.rejects(admin.command({ moveChunk: ns, find: { x: 0 }, to: 'shard1' }), {
    code: 117,
  })
  await admin.command({ setAllowMigrations: ns, allowMigrations: true })
  assert.equal(await cluster.runBalancerRound(), 1)
  assert.deepEqual(await counts(cluster), [24, 8])
  assert.equal((await compliant(admin)).balancerCompliant, true)
  assert.equal((await chunks(client)).length, 2)
  const sorted = await coll
    .find({}, { projection: { payload: 0 } })
    .sort({ _id: 1 })
    .toArray()
  assert.deepEqual(
    sorted,
    rows.map(({ _id, x }) => ({ _id, x })),
  )
  await close()
  const again = await open()
  assert.deepEqual(await counts(again.cluster), [24, 8])
  assert.equal((await compliant(again.admin)).chunkSize, 1)
  await again.admin.command({ configureCollectionBalancing: ns, chunkSize: 0 })
  assert.equal((await compliant(again.admin)).chunkSize, 128)
})
test('zone placement before sharding and compound bounds survive drops and defragmentation', async (t) => {
  const { admin, cluster, client, coll } = await setup(t, { balancerIntervalMS: 600000 })
  await admin.command({ balancerStop: 1 })
  for (const [shard, zone] of [
    ['shard0', 'east'],
    ['shard1', 'west'],
  ])
    await admin.command({ addShardToZone: shard, zone })
  await admin.command({
    updateZoneKeyRange: ns,
    min: { x: new MinKey() },
    max: { x: 3 },
    zone: 'east',
  })
  await admin.command({
    updateZoneKeyRange: ns,
    min: { x: 3 },
    max: { x: new MaxKey() },
    zone: 'west',
  })
  await admin.command({ shardCollection: ns, key: { x: 1 } })
  assert.deepEqual(
    (await chunks(client)).map((c) => c.shard),
    ['shard0', 'shard1'],
  )
  await coll.insertMany([{ x: 2 }, { x: 3 }])
  assert.deepEqual(await counts(cluster), [1, 1])
  await admin.command({ split: ns, middle: { x: 7 } })
  await admin.command({ configureCollectionBalancing: ns, defragmentCollection: true })
  assert.equal((await compliant(admin)).firstComplianceViolation, 'defragmentingChunks')
  await admin.command({ balancerStart: 1 })
  await cluster.runBalancerRound()
  assert.equal((await chunks(client)).length, 2)
  assert.equal((await compliant(admin)).balancerCompliant, true)
  await coll.drop()
  assert.equal(await client.db('config').collection('tags').countDocuments({ ns }), 0)
  await admin.command({ shardCollection: ns, key: { x: 1, y: 1 } })
  await admin.command({ updateZoneKeyRange: ns, min: { x: 2 }, max: { x: 5 }, zone: 'west' })
  const tag = await client.db('config').collection('tags').findOne({ ns })
  assert.equal(tag.min.y._bsontype, 'MinKey')
  assert.equal(tag.max.y._bsontype, 'MinKey')
  await coll.insertMany([
    { x: 1, y: 4 },
    { x: 2, y: 1 },
    { x: 4, y: 2 },
    { x: 5, y: 0 },
  ])
  await cluster.runBalancerRound()
  await cluster.runBalancerRound()
  assert.deepEqual(await counts(cluster), [2, 2])
})
test('moveRange transfers exactly the requested rows and rejects overlapping source chunks', async (t) => {
  const { admin, cluster, coll, client } = await setup(t)
  await admin.command({ shardCollection: ns, key: { x: 1 } })
  await coll.insertMany(Array.from({ length: 10 }, (_, x) => ({ _id: x, x })))
  await admin.command({ moveRange: ns, min: { x: 2 }, max: { x: 8 }, toShard: 'shard1' })
  assert.deepEqual(await counts(cluster), [4, 6])
  await assert.rejects(
    admin.command({ moveRange: ns, min: { x: 1 }, max: { x: 6 }, toShard: 'shard1' }),
    { code: 13388 },
  )
  assert.equal((await chunks(client)).length, 3)
  await admin.command({ moveRange: ns, min: { x: 8 }, toShard: 'shard1' })
  await admin.command({ moveRange: ns, max: { x: 2 }, toShard: 'shard1' })
  assert.deepEqual(await counts(cluster), [0, 10])
  assert.equal(await coll.countDocuments(), 10)
})
test('indivisible jumbo ranges stay intact and can be reconsidered', async (t) => {
  const { admin, cluster, coll, client } = await setup(t, { balancerIntervalMS: 600000 })
  await admin.command({ shardCollection: ns, key: { x: 1 } })
  await admin.command({ configureCollectionBalancing: ns, chunkSize: 1 })
  await coll.insertMany(
    Array.from({ length: 4 }, (_, i) => ({ _id: i, x: 1, p: 'x'.repeat(810000) })),
  )
  assert.equal(await cluster.runBalancerRound(), 0)
  assert.deepEqual(await counts(cluster), [4, 0])
  assert.equal((await chunks(client))[0].jumbo, true)
  await admin.command({ clearJumboFlag: ns, find: { x: 1 } })
  assert.equal((await chunks(client))[0].jumbo, undefined)
  await coll.updateOne({ _id: 1, x: 1 }, { $set: { x: 2 } })
  assert.equal(await cluster.runBalancerRound(), 1)
  assert.deepEqual(await counts(cluster), [3, 1])
})
test('a third owner can be offline while a zone moves between healthy shards', async (t) => {
  const { admin, cluster, coll } = await setup(t, { shards: 3, balancerIntervalMS: 600000 })
  await split(admin)
  await admin.command({ split: ns, middle: { x: 10 } })
  await admin.command({ moveChunk: ns, find: { x: 10 }, to: 'shard2' })
  await coll.insertMany([-1, 0, 4, 10, 12].map((x) => ({ _id: x, x })))
  await admin.command({ addShardToZone: 'shard1', zone: 'east' })
  await admin.command({ updateZoneKeyRange: ns, min: { x: 0 }, max: { x: 10 }, zone: 'east' })
  await cluster.shards[2].stop()
  assert.equal(await cluster.runBalancerRound(), 1)
  assert.equal((await coll.findOne({ x: 4 }))._id, 4)
  assert.equal((await compliant(admin)).balancerCompliant, true)
  await cluster.shards[2].restart()
  assert.deepEqual(await counts(cluster), [1, 2, 2])
  assert.deepEqual(
    (await coll.find().sort({ x: 1 }).toArray()).map((d) => d.x),
    [-1, 0, 4, 10, 12],
  )
})

test('catalog metadata includes database primaries, views, physical buckets and stable configuration UUIDs', async (t) => {
  const { db, admin, client, close, open } = await setup(t)
  await admin.command({ enableSharding: 'shop', primaryShard: 'shard1' })
  await db.createCollection('v', { viewOn: 'plain' })
  await db.createCollection('ticks', { timeseries: { timeField: 't' } })
  await db.collection('ticks').insertOne({ t: new Date() })
  const pipeline = [{ $listClusterCatalog: { shards: true, tracked: true } }, { $sort: { ns: 1 } }]
  const visible = await db.aggregate(pipeline).toArray()
  assert.deepEqual(
    visible.map((r) => r.ns),
    ['shop.system.buckets.ticks', 'shop.system.views', 'shop.ticks', 'shop.v'],
  )
  for (const row of visible) {
    assert.deepEqual(row.shards, ['shard1'])
    assert.equal(row.tracked, false)
  }
  const config = await client.db('config').aggregate(pipeline).toArray()
  assert.equal(config.length, 6)
  for (const row of config) assert.deepEqual(row.shards, ['config'])
  const all = await admin.aggregate(pipeline).toArray()
  assert.deepEqual(
    all.filter((r) => r.db === 'config'),
    config,
  )
  assert.deepEqual(
    all.filter((r) => r.db === 'shop'),
    visible,
  )
  await close()
  const next = await open()
  assert.deepEqual(await next.admin.aggregate(pipeline).toArray(), all)
})

test('tracked unsharded placement survives elections, owner-only writes, renames and restarts', async (t) => {
  const { admin, coll, cluster, client, open, close } = await setup(t, {
    configServers: 3,
    replicasPerShard: 3,
  })
  await split(admin)
  await coll.insertMany([
    { _id: 1, x: -1 },
    { _id: 2, x: 1 },
  ])
  await admin.command({ moveChunk: ns, find: { x: 1 }, to: 'shard1' })
  const list = async (admin, ns) =>
    admin
      .aggregate([
        { $listClusterCatalog: { tracked: true, shards: true, balancingConfiguration: true } },
        { $match: { ns } },
      ])
      .next()
  const original = await list(admin, ns)
  await admin.command({ unshardCollection: ns, toShard: 'shard1' })
  const one = await list(admin, ns)
  assert.notDeepEqual(one.info.uuid, original.info.uuid)
  assert.deepEqual(one.shards, ['shard1'])
  assert.equal(one.tracked, true)
  assert.equal(one.sharded, false)
  assert(!('shardKey' in one || 'chunkSize' in one))
  await assert.rejects(admin.command({ split: ns, middle: { _id: 1 } }), { code: 118 })
  await assert.rejects(admin.command({ unshardCollection: ns, toShard: 'shard0' }), { code: 118 })
  await admin.command({ moveCollection: ns, toShard: 'shard1' })
  assert.deepEqual(await list(admin, ns), one)
  assert.deepEqual(await counts(cluster), [0, 2])
  await cluster.shards[1].stepDown()
  await cluster.shards[0].stop()
  await coll.insertOne({ x: 2 })
  assert.equal(await coll.countDocuments(), 3)
  await cluster.shards[0].restart()
  await coll.dropIndex('x_1')
  await coll.createIndex({ x: 1 }, { unique: true, name: 'byX' })
  const watch = coll.watch([], { fullDocument: 'updateLookup', maxAwaitTimeMS: 50 })
  assert.equal(await watch.tryNext(), null)
  await coll.updateOne({ _id: 2 }, { $set: { value: 1 } })
  const event = await watch.next()
  assert.deepEqual(event.documentKey, { _id: 2 })
  assert.equal(event.fullDocument.value, 1)
  await watch.close()
  await coll.rename('products')
  const renamed = 'shop.products'
  assert.equal(await list(admin, ns), null)
  assert.deepEqual((await list(admin, renamed)).info.uuid, one.info.uuid)
  assert.equal(
    (await client.db('config').collection('collections').findOne({ _id: renamed })).unsplittable,
    true,
  )
  await client.db('shop').collection('products').insertOne({ _id: 4, x: 4 })
  await close()
  const next = await open()
  const again = await list(next.admin, renamed)
  assert.deepEqual(again.shards, ['shard1'])
  const products = next.db.collection('products')
  assert.equal(await products.countDocuments(), 4)
  await assert.rejects(products.insertOne({ _id: 5, x: 4 }), { code: 11000 })
  await next.admin.command({ shardCollection: renamed, key: { x: 1 } })
  assert.equal((await list(next.admin, renamed)).sharded, true)
  assert.deepEqual((await list(next.admin, renamed)).shards, ['shard1'])
  await next.admin.command({ unshardCollection: renamed, toShard: 'shard0' })
  await products.drop()
  await next.db.createCollection('products')
  assert.equal((await list(next.admin, renamed)).tracked, false)
})

test('moving a time-series collection tracks the bucket namespace and keeps the logical view on the primary', async (t) => {
  const { db, admin, open, close, client } = await setup(t)
  await admin.command({ enableSharding: 'shop', primaryShard: 'shard0' })
  await db.createCollection('events', { timeseries: { timeField: 'ts', metaField: 'owner' } })
  await db.collection('events').insertOne({ ts: new Date(0), owner: 'a' })
  await admin.command({ moveCollection: 'shop.events', toShard: 'shard1' })
  await db.collection('events').insertOne({ ts: new Date(1000), owner: 'b' })
  const rows = await db
    .aggregate([{ $listClusterCatalog: { tracked: true, shards: true } }])
    .toArray()
  const logical = rows.find((r) => r.ns === 'shop.events'),
    bucket = rows.find((r) => r.ns === 'shop.system.buckets.events')
  assert.deepEqual(logical.shards, ['shard0'])
  assert.equal(logical.tracked, false)
  assert.deepEqual(bucket.shards, ['shard1'])
  assert.equal(bucket.tracked, true)
  assert.equal((await db.collection('system.buckets.events').find().toArray()).length, 2)
  const config = await client.db('config').collection('collections').findOne({ _id: bucket.ns })
  assert.deepEqual(config.uuid, bucket.info.uuid)
  await close()
  const next = await open()
  assert.equal(await next.db.collection('events').countDocuments(), 2)
  assert.equal(await next.db.collection('system.views').countDocuments(), 1)
})

test('a whole collection move enlists its owners while an unrelated shard is offline', async (t) => {
  const { cluster, admin, coll, db } = await setup(t, { shards: 3 })
  await coll.insertOne({ _id: 1, value: 10 })
  await cluster.shards[2].stop()
  const placement = () =>
    db
      .aggregate([{ $listClusterCatalog: { shards: true, tracked: true } }, { $match: { ns } }])
      .next()
  const before = await placement()
  assert.equal(before.tracked, false)
  await assert.rejects(admin.command({ moveCollection: ns, toShard: 'absent' }), { code: 70 })
  assert.deepEqual(await placement(), { ...before, tracked: true })
  await admin.command({ moveCollection: ns, toShard: 'shard1' })
  assert.deepEqual((await placement()).shards, ['shard1'])
  await coll.updateOne({ _id: 1 }, { $inc: { value: 2 } })
  await assert.rejects(admin.command({ moveCollection: ns, toShard: 'shard2' }), { code: 6 })
  assert.equal((await coll.findOne({ _id: 1 })).value, 12)
  await cluster.shards[2].restart()
  assert.deepEqual(await counts(cluster), [0, 1, 0])
})

test('refinement preserves chunk and zone identities and extends compound boundaries', async (t) => {
  const { admin, coll, client, cluster, close, open } = await setup(t)
  await split(admin)
  await admin.command({ moveChunk: ns, find: { x: 1 }, to: 'shard1' })
  await coll.insertMany([
    { _id: 1, x: -1, addr: { y: 5 } },
    { _id: 2, x: 0 },
    { _id: 3, x: 1, addr: { y: 1 } },
  ])
  const config = client.db('config'),
    route = () => config.collection('collections').findOne({ _id: ns })
  const before = await route(),
    chunks = () =>
      config.collection('chunks').find({ uuid: before.uuid }).sort({ min: 1 }).toArray()
  const old = await chunks()
  await admin.command({ addShardToZone: 'shard1', zone: 'east' })
  await admin.command({
    updateZoneKeyRange: ns,
    min: { x: 0 },
    max: { x: new MaxKey() },
    zone: 'east',
  })
  const zone = () => config.collection('tags').findOne({ ns }),
    original = await zone()
  const key = { x: 1, 'addr.y': 1 }
  const refine = () => admin.command({ refineCollectionShardKey: ns, key })
  await assert.rejects(refine(), { code: 72 })
  await coll.createIndex({ ...key, z: 1 })
  await assert.rejects(
    admin.command({ refineCollectionShardKey: ns, key: { 'addr.y': 1, x: 1 } }),
    { code: 72 },
  )
  assert.deepEqual(await chunks(), old)
  await refine()
  await refine()
  assert.deepEqual(await route(), { ...before, key })
  const bounds = [
    { x: new MinKey(), 'addr.y': new MinKey() },
    { x: 0, 'addr.y': new MinKey() },
    { x: new MaxKey(), 'addr.y': new MaxKey() },
  ]
  assert.deepEqual(
    await chunks(),
    old.map((chunk, i) => ({ ...chunk, min: bounds[i], max: bounds[i + 1] })),
  )
  assert.deepEqual(await zone(), { ...original, min: bounds[1], max: bounds[2] })
  assert.deepEqual(await counts(cluster), [1, 2])
  await admin.command({ split: ns, middle: { x: 1, 'addr.y': 0 } })
  await close()
  const reopened = await open()
  assert.deepEqual(await counts(reopened.cluster), [1, 2])
  assert.equal((await reopened.coll.findOne({ x: 1, 'addr.y': 1 }))._id, 3)
  assert.deepEqual(await reopened.client.db('config').collection('tags').findOne({ ns }), {
    ...original,
    min: bounds[1],
    max: bounds[2],
  })
})

test('resharding publishes new owners, indexes and UUID together and rolls back invalid plans', async (t) => {
  const { admin, coll, client, cluster, close, open } = await setup(t)
  await split(admin)
  const rows = [
    { _id: 1, x: -1, y: 4 },
    { _id: 2, x: -1, y: 2 },
    { _id: 3, x: 1, y: -4 },
    { _id: 4, x: 2, y: [4] },
  ]
  await coll.insertMany(rows)
  const cfg = client.db('config'),
    route = () => cfg.collection('collections').findOne({ _id: ns })
  const before = await route()
  const key = { y: 1 },
    min = { y: new MinKey() },
    max = { y: new MaxKey() }
  const shardDistribution = [
    { min, max: { y: 0 }, shard: 'shard1' },
    { min: { y: 0 }, max, shard: 'shard0' },
  ]
  const cmd = { reshardCollection: ns, key, shardDistribution }
  await assert.rejects(admin.command(cmd), { code: 61 })
  assert.deepEqual(await route(), before)
  assert.deepEqual(await coll.find().sort({ _id: 1 }).toArray(), rows)
  assert.deepEqual(
    (await coll.indexes()).map((i) => i.name),
    ['_id_', 'x_1'],
  )
  await coll.deleteOne({ _id: 4 })
  await assert.rejects(admin.command({ ...cmd, shardDistribution: [shardDistribution[0]] }), {
    code: 72,
  })
  await assert.rejects(admin.command({ reshardCollection: ns, key }), { code: 4952606 })
  assert.deepEqual(await counts(cluster), [3, 0])
  await coll.createIndex({ x: 1, y: 1 }, { unique: true })
  await assert.rejects(admin.command(cmd), { code: 72 })
  await coll.dropIndex('x_1_y_1')
  await admin.command({ ...cmd, collectionUUID: before.uuid })
  for (const op of ['refineCollectionShardKey', 'reshardCollection']) {
    await assert.rejects(admin.command({ [op]: ns, key, collectionUUID: before.uuid }), (e) => {
      assert.equal(e.code, 361)
      assert.equal(e.codeName, 'CollectionUUIDMismatch')
      assert.equal(e.errorResponse.expectedCollection, 'items')
      assert.equal(e.errorResponse.actualCollection, null)
      assert.deepEqual(e.errorResponse.collectionUUID, before.uuid)
      return true
    })
  }
  const next = await route()
  assert.notDeepEqual(next.uuid, before.uuid)
  assert.deepEqual(next.key, key)
  assert.equal(await cfg.collection('chunks').countDocuments({ uuid: before.uuid }), 0)
  assert.deepEqual(await counts(cluster), [2, 1])
  assert.deepEqual(
    (await coll.indexes()).map((i) => i.name),
    ['_id_', 'x_1', 'y_1'],
  )
  await admin.command({ reshardCollection: ns, key })
  assert.deepEqual(await route(), next)
  await admin.command({
    ...cmd,
    forceRedistribution: true,
    shardDistribution: [{ min, max, shard: 'shard1' }],
  })
  const forced = await route()
  assert.notDeepEqual(forced.uuid, next.uuid)
  await close()
  const again = await open()
  assert.deepEqual(await counts(again.cluster), [0, 3])
  assert.deepEqual(await again.coll.find().sort({ _id: 1 }).toArray(), rows.slice(0, 3))
  assert.deepEqual(
    await again.client.db('config').collection('collections').findOne({ _id: ns }),
    forced,
  )
})

test('sampled resharding respects zone edges, recipient filters and hashed keys', async (t) => {
  const { admin, coll, client, cluster } = await setup(t)
  await split(admin)
  await coll.insertMany(Array.from({ length: 100 }, (_, x) => ({ _id: x, x, y: 99 - x })))
  await admin.command({ addShardToZone: 'shard1', zone: 'west' })
  const zones = [{ min: { y: new MinKey() }, max: { y: 50 }, zone: 'west' }]
  const change = { reshardCollection: ns, key: { y: 1 }, numInitialChunks: 2, zones }
  await assert.rejects(admin.command({ ...change, shardDistribution: [{ shard: 'shard0' }] }), {
    code: 405,
  })
  const changes = coll.watch([], { showExpandedEvents: true, maxAwaitTimeMS: 50 })
  assert.equal(await changes.tryNext(), null)
  await admin.command(change)
  assert.deepEqual((await changes.tryNext()).operationDescription.zones, zones)
  await changes.close()
  assert.deepEqual(await counts(cluster), [50, 50])
  assert.equal((await client.db('config').collection('tags').findOne({ ns })).tag, 'west')
  const hash = { reshardCollection: ns, key: { x: 'hashed' }, numInitialChunks: 4 }
  await assert.rejects(admin.command(hash), { code: 2 })
  await admin.command({ ...hash, zones: [] })
  const cfg = client.db('config')
  assert.equal(await cfg.collection('tags').countDocuments({ ns }), 0)
  const { uuid } = await cfg.collection('collections').findOne({ _id: ns })
  const chunks = await cfg.collection('chunks').find({ uuid }).sort({ min: 1 }).toArray()
  assert.equal(chunks.length, 4)
  assert.deepEqual(
    chunks.map((c) => c.shard),
    ['shard0', 'shard1', 'shard0', 'shard1'],
  )
  for (const x of [0, 19, 64, 99]) assert.equal((await coll.findOne({ x })).y, 99 - x)
  await admin.command({
    ...hash,
    forceRedistribution: true,
    shardDistribution: [{ shard: 'shard1' }],
  })
  assert.deepEqual(await counts(cluster), [0, 100])
})

test('shard key changes contact their owners and reject multikey refinement indexes', async (t) => {
  const { cluster, coll, admin } = await setup(t, { shards: 3 })
  await split(admin)
  await coll.insertOne({ _id: 1, x: 5, y: 7, tags: ['a', 'b'] })
  await coll.createIndex({ x: 1, y: 1, tags: 1 })
  const refine = { refineCollectionShardKey: ns, key: { x: 1, y: 1 } }
  await assert.rejects(admin.command(refine), { code: 72 })
  await coll.createIndex(refine.key)
  await cluster.shards[2].stop()
  await admin.command(refine)
  const re = { reshardCollection: ns, key: { y: 1 }, numInitialChunks: 1 }
  await assert.rejects(admin.command({ ...re, shardDistribution: [{ shard: 'shard2' }] }), {
    code: 6,
  })
  await admin.command({ ...re, shardDistribution: [{ shard: 'shard1' }] })
  assert.equal((await coll.findOne({ y: 7 })).x, 5)
  await cluster.shards[2].restart()
  assert.deepEqual(await counts(cluster), [0, 1, 0])
})

test('distribution counts a shard once across ranges and reports the per-owner BSON estimate', async (t) => {
  const { admin, db, cluster, coll, close, open } = await setup(t, { shards: 3 })
  await split(admin)
  await admin.command({ split: ns, middle: { x: 10 } })
  await admin.command({ moveChunk: ns, find: { x: 1 }, to: 'shard1' })
  await coll.insertMany([
    { _id: 1, x: -1 },
    { _id: 2, x: 10, label: 'abc' },
    { _id: 3, x: 1 },
  ])
  await db.createCollection('plain')
  await admin.command({ moveCollection: 'shop.plain', toShard: 'shard2' })
  const totals = await cluster.shardedDataDistribution()
  const stats = await db.command({ collStats: 'items' })
  assert.equal(stats.sharded, true)
  assert.equal(stats.nchunks, 3)
  assert.equal(stats.count, 3)
  assert.deepEqual(Object.keys(stats.shards).sort(), ['shard0', 'shard1'])
  assert.equal(stats.size, stats.shards.shard0.size + stats.shards.shard1.size)
  assert.equal(
    stats.avgObjSize,
    (2 * stats.shards.shard0.avgObjSize + stats.shards.shard1.avgObjSize) / 3,
  )
  assert.deepEqual(totals, [
    {
      ns,
      shards: ['shard0', 'shard1'].map((shardName) => {
        const row = stats.shards[shardName]
        return {
          shardName,
          numOwnedDocuments: row.count,
          ownedSizeBytes: row.count * row.avgObjSize,
          numOrphanedDocs: 0,
          orphanedSizeBytes: 0,
        }
      }),
    },
  ])
  const plain = await db.command({ collStats: 'plain' })
  assert.equal(plain.primary, 'shard0')
  assert.deepEqual(Object.keys(plain.shards), ['shard2'])
  const stage = { $shardedDataDistribution: {} }
  assert.deepEqual(await admin.aggregate([stage]).toArray(), totals)
  const plan = await admin.command({
    explain: { aggregate: 1, pipeline: [stage, { $match: { ns } }], cursor: {} },
    verbosity: 'queryPlanner',
  })
  assert.deepEqual(plan.splitPipeline.shardsPart[0].$_internalAllCollectionStats.match, {
    ns: { $eq: ns },
  })
  assert.equal(plan.mergeType, 'specificShard')
  assert.deepEqual(Object.keys(plan.shards).sort(), ['shard0', 'shard1', 'shard2'])
  await cluster.shards[2].stop()
  assert.equal((await db.command({ collStats: 'items' })).count, 3)
  assert.equal((await coll.aggregate([{ $collStats: { count: {} } }]).toArray()).length, 2)
  await assert.rejects(cluster.shardedDataDistribution(), { code: 6 })
  await cluster.shards[2].restart()
  await close()
  const next = await open()
  assert.deepEqual(await next.cluster.shardedDataDistribution(), totals)
  await next.coll.deleteMany({ x: 1 })
  const [row] = await next.cluster.shardedDataDistribution()
  assert.deepEqual(
    row.shards.map((s) => s.numOwnedDocuments),
    [2, 0],
  )
  await next.admin.command({ unshardCollection: ns, toShard: 'shard0' })
  assert.deepEqual(await next.cluster.shardedDataDistribution(), [])
})

test('distribution validates stage arguments, placement, expanded length and snapshot scope', async (t) => {
  const { admin, db, coll } = await setup(t, { pipelineLengthLimit: 7 })
  const stage = { $shardedDataDistribution: {} }
  assert.deepEqual(await admin.aggregate([stage]).toArray(), [])
  for (const value of [1, null, [], { ns }])
    await assert.rejects(admin.aggregate([{ $shardedDataDistribution: value }]).next(), {
      code: 6789100,
    })
  for (const source of [db, coll])
    await assert.rejects(source.aggregate([stage]).next(), { code: 6789102 })
  await assert.rejects(admin.aggregate([stage, { $limit: 1 }]).next(), { code: 5054701 })
  await assert.rejects(admin.aggregate([stage], { readConcern: { level: 'snapshot' } }).next(), {
    code: 246,
  })
})

test('database counters preserve empty donors, index counts and owner changes through restart and drop', async (t) => {
  const { cluster, coll, db, admin, close, open } = await setup(t, { shards: 3 })
  await split(admin)
  const list = (cluster) => cluster.listDatabases({ filter: { name: 'shop' } })
  const types = await db.command({ dbStats: 1, freeStorage: true }, { promoteValues: false })
  assert.equal(types.collections._bsontype, 'Int32')
  assert.equal(types.raw.shard0.collections._bsontype, 'Long')
  assert.equal(types.freeStorageSize._bsontype, 'Double')
  assert.equal(types.raw.shard0.avgObjSize._bsontype, 'Double')
  assert.equal(types.raw.shard2.fsTotalSize.value, 0)
  assert.ok(types.raw.shard0.fsTotalSize.value > 0)
  assert.deepEqual(Object.keys((await list(cluster)).databases[0].shards), ['shard0'])
  await coll.insertMany([
    { _id: 1, x: 2 },
    { _id: 2, x: 3, z: 'abc' },
    { _id: 3, x: -1, z: 'd' },
  ])
  const move = (x, to) => admin.command({ moveChunk: ns, find: { x }, to })
  await move(1, 'shard1')
  const stats = await cluster.dbStats('shop', { scale: 8, freeStorage: true })
  assert.equal(stats.collections, 2)
  assert.equal(stats.objects, 3)
  assert.equal(stats.indexes, 4)
  assert.equal(stats.dataSize, 83 / 8)
  assert.equal(stats.avgObjSize, 83 / 3)
  assert.equal(stats.raw.shard1.objects.toNumber(), 2)
  assert.equal(stats.raw.shard0.objects.toNumber(), 1)
  assert.equal(stats.raw.shard2.objects.toNumber(), 0)
  assert.equal(stats.totalFreeStorageSize, 0)
  assert.equal(stats.scaleFactor, 8)
  const all = await list(cluster)
  assert.equal(all.totalSize.toNumber(), stats.totalSize * 8)
  const { shards } = all.databases[0]
  const chosen = await cluster.listDatabases({
    filter: { name: 'shop', sizeOnDisk: shards.shard1 },
  })
  assert.deepEqual(chosen.databases[0].shards, { shard1: shards.shard1 })
  assert.equal(chosen.totalSize.toNumber(), shards.shard1.toNumber())
  const combined = await cluster.listDatabases({
    filter: { name: 'shop', sizeOnDisk: all.totalSize },
  })
  assert.deepEqual(combined.databases, [])
  assert.deepEqual(await cluster.listDatabases({ nameOnly: true, filter: { name: 'shop' } }), {
    databases: [{ name: 'shop' }],
    ok: 1,
  })
  await move(-1, 'shard1')
  await coll.createIndex({ z: 1 })
  const donor = await db.command({ dbstats: 1 })
  assert.equal(donor.indexes, 5)
  assert.equal(donor.raw.shard0.indexes, 2)
  assert.equal(donor.raw.shard0.objects, 0)
  assert.equal(donor.raw.shard1.indexes, 3)
  assert.equal(donor.raw.shard1.objects, 3)
  assert.equal((await cluster.shardedDataDistribution())[0].shards.length, 1)
  await close()
  const again = await open()
  assert.equal((await again.cluster.dbStats('shop')).indexes, 5)
  await again.admin.command({ moveChunk: ns, find: { x: 1 }, to: 'shard0' })
  assert.equal((await again.cluster.dbStats('shop')).indexes, 6)
  await again.coll.drop()
  assert.deepEqual((await list(again.cluster)).databases, [])
  assert.equal((await again.cluster.dbStats('shop')).collections, 0)
  await again.coll.insertOne({ _id: 5 })
  assert.equal((await again.cluster.dbStats('shop')).indexes, 1)
  await again.cluster.shards[2].stop()
  await assert.rejects(again.cluster.dbStats('shop'), { code: 6 })
  await assert.rejects(again.cluster.listDatabases({ nameOnly: true }), { code: 6 })
})

test('database reports validate input and distinguish command scale rules from aggregation', async (t) => {
  const { cluster, db, admin, coll, client } = await setup(t)
  await coll.insertOne({ _id: 1 })
  await assert.rejects(cluster.dbStats('bad.name'), { code: 73 })
  await assert.rejects(cluster.dbStats('shop', { scale: 0 }), { code: 2 })
  await assert.rejects(cluster.listDatabases({ filter: 42 }), { code: 14 })
  await assert.rejects(db.command({ collStats: 'items', scale: '1' }), { code: 4390201 })
  await assert.rejects(db.command({ collStats: 'items', scale: 0 }), { code: 4390200 })
  await assert.rejects(coll.aggregate([{ $collStats: { storageStats: { scale: 0 } } }]).next(), {
    code: 2,
  })
  for (const cmd of [{ dbStats: 1 }, { collStats: 'items' }]) {
    await assert.rejects(db.command({ ...cmd, apiVersion: '1', apiStrict: true }), { code: 323 })
    await assert.rejects(db.command({ ...cmd, writeConcern: { w: 1 } }), { code: 72 })
  }
  assert.equal((await db.command({ collStats: 'items', scale: false })).scaleFactor, 1)
  assert.equal((await db.command({ dbStats: 1, scale: 2147483648 })).scaleFactor, -2147483648)
  const exact = await db.command({ dbStats: 1, scale: Long.fromString('9007199254740993') })
  assert.equal(exact.scaleFactor, 1)
  for (const row of Object.values(exact.raw)) assert.equal(Number(row.scaleFactor), 2 ** 53)
  const huge = await cluster.dbStats('shop', { scale: Infinity })
  assert.equal(huge.scaleFactor, -1)
  for (const row of Object.values(huge.raw)) assert.equal(row.scaleFactor.toBigInt(), -(2n ** 63n))
  for (const [where, command] of [
    [db, { dbStats: 1 }],
    [admin, { listDatabases: 1 }],
  ]) {
    await client.withSession(async (session) => {
      session.startTransaction()
      await assert.rejects(where.command(command, { session }), { code: 263 })
      await session.abortTransaction()
    })
  }
})
