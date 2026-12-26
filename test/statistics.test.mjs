import { test } from 'node:test'
import assert from 'node:assert/strict'
import { MongoClient } from 'mongodb'
import { mkdtemp, rm, statfs } from 'node:fs/promises'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
import { EmbeddedClient, MongoDB, Long, calculateObjectSize } from '../dist/index.js'
import { startServer } from '../dist/server.js'

function memory(t) {
  const db = MongoDB.memory({ databaseName: 'store', ttlMonitorIntervalMS: 0 })
  t.after(() => db.close())
  return db
}
async function items(db) {
  const c = db.collection('items')
  await c.insertMany([1, 2, 3, 4].map((i) => ({ _id: i, g: i % 2, n: i })))
  await c.createIndex({ g: 1, n: 1 }, { name: 'byGroup' })
  await c.createIndex({ n: -1 }, { unique: true, name: 'byNumber' })
  return c
}
const indexes = (c) => c.aggregate([{ $indexStats: {} }, { $sort: { name: 1 } }]).toArray()
const snapshot = async (c) =>
  Object.fromEntries((await indexes(c)).map((r) => [r.name, Number(r.accesses.ops)]))
const coll = (c, options) => c.aggregate([{ $collStats: options }]).next()
const scans = async (c) => {
  const { total, nonTailable } = (await coll(c, { queryExecStats: {} })).queryExecStats
    .collectionScans
  assert(total instanceof Long && nonTailable instanceof Long)
  return [Number(total), Number(nonTailable)]
}
test('usage counts executed plans once per cursor and per distinct index', async (t) => {
  const db = memory(t),
    c = await items(db)
  const page = c
    .find({ g: { $in: [0, 1] } })
    .sort({ n: 1 })
    .hint('byGroup')
    .batchSize(1)
  await page.explain('executionStats')
  await c.explainCount({ n: 3 })
  await c.explainDistinct('g')
  await c.aggregate([{ $match: { n: 1 } }]).explain()
  assert.deepEqual(await snapshot(c), { _id_: 0, byGroup: 0, byNumber: 0 })
  await page.next()
  await page.toArray()
  assert.deepEqual(await snapshot(c), { _id_: 0, byGroup: 1, byNumber: 0 })
  page.rewind()
  await page.next()
  await c.findOne({ _id: 100 })
  await c.count({ g: 1 }, { hint: 'byGroup' })
  await c.distinct('g', {}, { hint: 'byGroup' })
  await c.countDocuments({ n: 1 }, { hint: 'byNumber' })
  await c.updateMany({ g: 0 }, { $inc: { v: 1 } }, { hint: 'byGroup' })
  await c.deleteOne({ n: 40 }, { hint: 'byNumber' })
  await c.findOneAndUpdate({ _id: 2 }, { $inc: { v: 1 } })
  assert.deepEqual(await snapshot(c), { _id_: 2, byGroup: 5, byNumber: 2 })
  const before = await snapshot(c)
  await c.find({ $or: [{ g: 1 }, { n: 3 }] }).toArray()
  assert.deepEqual(await snapshot(c), { ...before, byGroup: 6, byNumber: 3 })
  assert.deepEqual(await scans(c), [0, 0])
  const row = (await indexes(c))[0]
  assert.equal(row.host, 'embedded')
  assert.deepEqual(row.spec, { v: 2, key: { _id: 1 }, name: '_id_' })
  assert(row.accesses.ops instanceof Long && row.accesses.since instanceof Date)
  row.accesses.since.setTime(0)
  row.key._id = -1
  assert.equal((await indexes(c))[0].key._id, 1)
  assert((await indexes(c))[0].accesses.since.getTime() > 0)
})

test('catalog changes reset only the affected index and snapshots share live counters', async (t) => {
  const db = memory(t),
    c = await items(db)
  await c.findOne({ g: 0 })
  await c.findOne({ _id: 1 })
  const tx = await db.beginTransaction()
  await tx.db.collection('items').findOne({ g: 1 })
  await tx.db.collection('items').insertOne({ _id: 7, g: 1, n: 7 })
  await tx.abort()
  assert.equal((await c.stats()).count, 4)
  assert.deepEqual(await snapshot(c), { _id_: 1, byGroup: 2, byNumber: 0 })
  await db.modifyCollection('items', { index: { name: 'byGroup', hidden: false } })
  assert.equal((await snapshot(c)).byGroup, 2)
  await db.modifyCollection('items', { index: { name: 'byGroup', hidden: true } })
  assert((await indexes(c)).find((r) => r.name === 'byGroup').spec.hidden)
  assert.deepEqual(await snapshot(c), { _id_: 1, byGroup: 0, byNumber: 0 })
  await db.modifyCollection('items', { index: { name: 'byGroup', hidden: false } })
  await c.findOne({ g: 1 })
  await c.dropIndex('byGroup')
  await c.createIndex({ g: 1, n: 1 }, { name: 'byGroup' })
  assert.deepEqual(await snapshot(c), { _id_: 1, byGroup: 0, byNumber: 0 })
  await db.transaction(async (tx) => {
    const target = tx.collection('items')
    for (const operation of [
      tx.stats(),
      target.stats(),
      indexes(target),
      coll(target, { count: {} }),
    ])
      await assert.rejects(operation, { code: 263 })
  })
})

test('logical index bytes reflect multikey postings, partial filters and cache invalidation', async (t) => {
  const db = memory(t),
    c = db.collection('parts')
  const docs = [
    { _id: 1, tags: ['tea', 'tea', 'é'], live: true },
    { _id: 2, tags: ['cup'], live: false },
  ]
  await c.insertMany(docs)
  await c.createIndex({ tags: 1 }, { partialFilterExpression: { live: true }, name: '__proto__' })
  const size = (values) => values.reduce((n, v) => n + calculateObjectSize({ k: [v] }), 0)
  const old = await c.stats()
  assert.equal(
    old.size,
    docs.reduce((n, d) => n + calculateObjectSize(d), 0),
  )
  assert.equal(old.indexSizes.__proto__, size(['tea', 'é']))
  assert.equal(old.totalIndexSize, size([1, 2, 'tea', 'é']))
  assert.equal(old.totalSize, old.storageSize + old.totalIndexSize)
  const scaled = await c.stats({ scale: Long.fromNumber(4) })
  assert.equal(scaled.totalSize, Math.floor(old.totalSize / 4))
  await c.updateOne({ _id: 2 }, { $set: { live: true } })
  assert.equal((await c.stats()).totalIndexSize, old.totalIndexSize + size(['cup']))
  await c.deleteOne({ _id: 1 })
  const storage = (await coll(c, { storageStats: {} })).storageStats
  assert.equal(storage.totalIndexSize, size([2, 'cup']))
  assert.equal(storage.count, 1)
  const stats = await db.stats({ scale: 4, freeStorage: true })
  assert.equal(stats.dataSize, storage.size / 4)
  assert.equal(stats.totalSize, storage.totalSize / 4)
  assert.equal(Number(stats.indexes), 2)
  assert.equal(stats.totalFreeStorageSize, 0)
  await c.deleteMany({})
  assert.equal((await c.stats()).totalSize, 0)
})

test('latency buckets add up and capped tails count once across batches', async (t) => {
  const db = memory(t)
  const c = await db.createCollection('logs', { capped: true, size: 4096, max: 3 })
  await c.insertMany([{ _id: 1 }, { _id: 2 }])
  const cursor = c.find({}, { tailable: true, batchSize: 1 })
  await cursor.next()
  await cursor.next()
  assert.deepEqual(await scans(c), [1, 0])
  await c.find({ v: 1 }).toArray()
  await c.count()
  await c.countDocuments()
  assert.deepEqual(await scans(c), [3, 2])
  await cursor.close()
  const latency = (await coll(c, { latencyStats: { histograms: true } })).latencyStats
  assert.equal(Number(latency.writes.ops), 1)
  assert(Number(latency.reads.ops) >= 4)
  for (const stat of Object.values(latency)) {
    assert(stat.latency instanceof Long && Number(stat.latency) >= 0)
    assert.equal(
      stat.histogram.reduce((n, v) => n + Number(v.count), 0),
      Number(stat.ops),
    )
    assert(stat.histogram.every((v, i, a) => !i || Number(v.micros) > Number(a[i - 1].micros)))
  }
  const basic = (await coll(c, { latencyStats: {} })).latencyStats
  assert.equal(basic.reads.histogram, undefined)
  assert.equal(Number(basic.reads.ops), Number(latency.reads.ops) + 1)
})

test('statistics are pipeline sources, including joins, views and empty namespaces', async (t) => {
  const db = memory(t),
    c = await items(db)
  const absent = db.collection('absent')
  assert.deepEqual(await indexes(absent), [])
  assert.equal((await coll(absent, {})).ns, 'store.absent')
  await assert.rejects(coll(absent, { count: {} }), { code: 26 })
  const alias = await db.createCollection('alias', { viewOn: 'items' })
  assert.deepEqual(await snapshot(alias), await snapshot(c))
  await assert.rejects(coll(alias, { storageStats: {} }), { code: 166 })
  const row = await c
    .aggregate([
      { $limit: 1 },
      {
        $lookup: {
          from: 'items',
          pipeline: [{ $indexStats: {} }, { $match: { name: 'byGroup' } }],
          as: 'details',
        },
      },
    ])
    .next()
  assert.equal(row.details[0].spec.name, 'byGroup')
  await c
    .aggregate([{ $indexStats: {} }, { $project: { name: 1 } }, { $out: 'observed' }])
    .toArray()
  assert.equal(await db.collection('observed').count(), 3)
  await assert.rejects(c.aggregate([{ $match: {} }, { $collStats: {} }]).next(), { code: 40602 })
  await assert.rejects(c.aggregate([{ $facet: { stats: [{ $indexStats: {} }] } }]).next(), {
    code: 40600,
  })
  await assert.rejects(db.aggregate([{ $indexStats: {} }]).next(), { code: 73 })
  await assert.rejects(c.aggregate([{ $indexStats: { key: 1 } }]).next(), { code: 28803 })
  await assert.rejects(coll(c, { count: { field: 'a' } }), { code: 31170 })
  await assert.rejects(coll(c, { latencyStats: { histograms: 1 } }), { code: 14 })
  await assert.rejects(coll(c, { storageStats: { scale: 0 } }), { code: 2 })
  await assert.rejects(db.stats({ freeStorage: 'yes' }), { code: 14 })
})

test('reopening restores data and starts a new usage interval, including TTL indexes', async (t) => {
  let image
  const storage = {
    async load() {
      return image
    },
    async save(bytes) {
      image = bytes
    },
  }
  const open = () => MongoDB.open({ storage, ttlMonitorIntervalMS: 0 })
  const db = await open(),
    c = await items(db)
  await c.createIndex({ expires: 1 }, { expireAfterSeconds: 0 })
  await c.updateOne({ _id: 1 }, { $set: { expires: new Date(1000) } })
  await db.runTTLPass(new Date(2000))
  assert.equal((await snapshot(c)).expires_1, 0)
  assert.equal((await snapshot(c))._id_, 1)
  const initial = await c.stats()
  await db.close()
  const restored = await open()
  t.after(() => restored.close())
  const r = restored.collection('items')
  assert.deepEqual(await r.stats(), initial)
  assert.deepEqual(await snapshot(r), { _id_: 0, byGroup: 0, byNumber: 0, expires_1: 0 })
})

test('driver statistics use the mounted namespace, actual port and BSON counter types', async (t) => {
  const db = memory(t),
    c = await items(db)
  const server = await startServer({ database: 'shop', db })
  const client = new MongoClient(server.uri)
  try {
    const remote = client.db(),
      orders = remote.collection('items')
    await orders.find({ g: 0 }).batchSize(1).toArray()
    assert.equal((await snapshot(c)).byGroup, 1)
    const result = await orders
      .aggregate([{ $indexStats: {} }, { $match: { name: 'byGroup' } }], { promoteLongs: false })
      .next()
    assert.equal(result.host, '127.0.0.1:' + server.port)
    assert.equal(result.accesses.ops._bsontype, 'Long')
    const stats = await remote.stats({ scale: 4 })
    assert.equal(stats.db, 'shop')
    assert.equal(stats.objects, 4)
    const raw = await remote.command({ dbstats: 1 }, { promoteValues: false })
    assert.equal(raw.objects._bsontype, 'Long')
    assert.equal(raw.dataSize._bsontype, 'Double')
    assert.equal((await remote.command({ collstats: 'items' })).ns, 'shop.items')
    assert.equal((await coll(orders, { count: {} })).ns, 'shop.items')
    await assert.rejects(remote.command({ dbStats: 1, typo: 1 }), { code: 40415 })
    for (const cmd of [{ dbStats: 1 }, { collStats: 'items' }]) {
      await assert.rejects(remote.command({ ...cmd, apiVersion: '1', apiStrict: true }), {
        code: 323,
      })
      await assert.rejects(remote.command({ ...cmd, writeConcern: { w: 1 } }), { code: 72 })
    }
    await assert.rejects(remote.command({ collStats: 'items', scale: '1' }), { code: 14 })
  } finally {
    await client.close()
    await server.close()
  }
})

test('statistics views follow current data and the namespace of each reader', async (t) => {
  const db = memory(t),
    c = await items(db)
  const inventory = await db.createCollection('inventory', {
    viewOn: 'items',
    pipeline: [{ $collStats: { count: {} } }, { $project: { ns: 1, count: 1, host: 1 } }],
  })
  const usage = await db.createCollection('usage', {
    viewOn: 'items',
    pipeline: [{ $indexStats: {} }, { $project: { name: 1 } }],
  })
  assert.deepEqual(await inventory.findOne(), { ns: 'store.items', count: 4, host: 'embedded' })
  await c.deleteOne({ _id: 1 })
  assert.equal((await inventory.aggregate([]).next()).count, 3)
  assert.equal(await usage.count(), 3)
  assert.equal(await usage.countDocuments(), 3)
  assert.deepEqual(await usage.distinct('name'), ['_id_', 'byGroup', 'byNumber'])
  await db.transaction(async (tx) => {
    await assert.rejects(tx.collection('usage').findOne(), { code: 263 })
  })
  const server = await startServer({ database: 'mounted', db })
  const client = new MongoClient(server.uri)
  try {
    const remote = client.db()
    const row = await remote.collection('inventory').findOne()
    assert.deepEqual(row, { ns: 'mounted.items', count: 3, host: '127.0.0.1:' + server.port })
    const cmd = {
      aggregate: 'items',
      pipeline: [{ $indexStats: {} }, { $match: { name: 'byGroup' } }, { $project: { name: 1 } }],
      cursor: {},
    }
    const before = await snapshot(c)
    const { stages } = await remote.command({ explain: cmd, verbosity: 'executionStats' })
    assert.deepEqual(
      stages.map((s) => s.nReturned),
      [3, 1, 1],
    )
    assert(stages.every((s) => s.executionTimeMillisEstimate >= 0))
    assert.deepEqual(
      (await remote.command({ explain: cmd, verbosity: 'queryPlanner' })).stages,
      cmd.pipeline,
    )
    assert.deepEqual(await snapshot(c), before)
  } finally {
    await client.close()
    await server.close()
  }
})

test('file-backed databases report scaled filesystem usage across embedded and driver reads', async (t) => {
  const folder = await mkdtemp(join(tmpdir(), 'db-size-'))
  const single = await MongoDB.open(join(folder, 'single'))
  const group = await EmbeddedClient.open({ path: join(folder, 'client'), incremental: true })
  const db = group.db('shop')
  const server = await startServer({ client: group })
  const client = new MongoClient(server.uri)
  t.after(async () => {
    await client.close()
    await server.close()
    await group.close()
    await single.close()
    await rm(folder, { recursive: true, force: true })
  })
  const { bsize, blocks } = await statfs(folder, { bigint: true })
  const total = Number(bsize * blocks)
  for (const d of [single, db]) {
    assert.equal((await d.stats()).fsTotalSize, 0)
    await d.createCollection('empty')
    const stats = await d.stats({ scale: 1024 })
    assert.equal(stats.fsTotalSize, total / 1024)
    assert.ok(stats.fsUsedSize > 0 && stats.fsUsedSize <= stats.fsTotalSize)
    assert.equal(stats.dataSize, 0)
  }
  for (const scale of [Infinity, 1e28, Long.MAX_VALUE]) {
    const stats = await db.stats({ scale })
    assert.equal(stats.scaleFactor.toBigInt(), -(2n ** 63n))
    assert.equal(stats.fsTotalSize, total / 2 ** 63)
    assert.equal((await db.collection('empty').stats({ scale })).scaleFactor, 2147483647)
  }
  await assert.rejects(db.stats({ scale: NaN }), { code: 2 })
  const out = await client.db('shop').command({ dbStats: 1, scale: 8 }, { promoteValues: false })
  assert.equal(out.fsTotalSize._bsontype, 'Double')
  assert.equal(Number(out.fsTotalSize), total / 8)
  assert.equal(Number((await group.db('unused').stats()).fsUsedSize), 0)
  const volatile = memory(t)
  await volatile.createCollection('items')
  assert.equal((await volatile.stats()).fsTotalSize, 0)
})
