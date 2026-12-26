import assert from 'node:assert/strict'
import { test } from 'node:test'
import { mkdtemp, rm } from 'node:fs/promises'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
import { MongoClient, Long, UUID as DriverUUID, Binary as DriverBinary } from 'mongodb'
import {
  MongoDB,
  EmbeddedClient,
  UUID,
  Binary,
  BulkWriteError,
  ClientBulkWriteError,
} from '../dist/index.js'
import { startServer, startShardedCluster } from '../dist/server.js'

async function uuid(db, name = 'items') {
  return (await db.listCollections({ name }).next()).info.uuid
}
function mismatch(collectionUUID, actualCollection = null, expectedCollection = 'items') {
  return (e) => {
    assert.equal(e.code, 361)
    const info = e.details ?? e.errorResponse ?? e
    if (e.details || e.errorResponse) assert.equal(info.codeName, 'CollectionUUIDMismatch')
    else assert(!Object.hasOwn(info, 'codeName'))
    assert.equal(info.db, 'shop')
    assert.equal(info.actualCollection, actualCollection)
    assert.equal(info.expectedCollection, expectedCollection)
    assert.deepEqual(info.collectionUUID, collectionUUID)
    return true
  }
}
test('a lazy cursor and queued writes check the same generation they use', async (t) => {
  const db = MongoDB.memory({ databaseName: 'shop' })
  t.after(() => db.close())
  const c = db.collection('items')
  await c.insertOne({ _id: 1 })
  const collectionUUID = await uuid(db),
    guard = { collectionUUID }
  const find = c.find({}, guard),
    aggregate = c.aggregate([], guard)
  const s = db.startSession({ snapshot: true })
  t.after(() => s.endSession())
  assert.deepEqual(await s.collection('items').findOne({}, guard), { _id: 1 })
  const move = c.rename('archive')
  const replace = c.insertOne({ _id: 2 })
  const stale = c.updateOne({}, { $set: { bad: true } }, guard)
  await Promise.all([move, replace, assert.rejects(stale, mismatch(collectionUUID, 'archive'))])
  for (const op of [
    () => find.next(),
    () => aggregate.next(),
    () => c.findOne({}, guard),
    () => c.countDocuments({}, guard),
    () => c.find({}, guard).explain(),
    () => c.explainUpdate({}, { $set: { n: 1 } }, guard),
    () => c.explainDelete({}, guard),
    () => c.aggregate([{ $out: 'output' }], guard).toArray(),
    () => c.aggregate([{ $merge: 'output' }], guard).toArray(),
    () => c.insertOne({ _id: 3 }, guard),
    () => c.updateMany({}, { $inc: { n: 1 } }, guard),
    () => c.replaceOne({}, { _id: 2, n: 3 }, guard),
    () => c.deleteOne({}, guard),
    () => c.deleteMany({}, guard),
    () => c.findOneAndDelete({}, guard),
    () => c.findOneAndUpdate({}, { $set: { n: 1 } }, guard),
    () => c.findOneAndReplace({}, { _id: 2 }, guard),
    () => c.createIndex({ n: 1 }, guard),
    () => c.createIndexes([{ key: { n: 1 } }], guard),
    () => c.dropIndex('n_1', guard),
    () => c.dropIndexes(guard),
    () => db.modifyCollection('items', { ...guard, validationLevel: 'off' }),
    () => db.dropCollection('items', guard),
    () => c.drop(guard),
  ])
    await assert.rejects(op(), mismatch(collectionUUID, 'archive'))
  assert.deepEqual(await s.collection('items').findOne({}, guard), { _id: 1 })
  assert.deepEqual(await s.collection('items').aggregate([], guard).toArray(), [{ _id: 1 }])
  await assert.rejects(s.collection('items').findOne({}, { collectionUUID: await uuid(db) }), {
    code: 361,
  })
  assert.equal(await db.listCollections({ name: 'output' }).next(), null)
  assert.deepEqual(await c.find().toArray(), [{ _id: 2 }])
  assert.deepEqual(await db.collection('archive').findOne({}, guard), { _id: 1 })
  assert.equal((await c.indexes()).length, 1)
})
test('matching identities survive reopen and protect index, schema and document changes', async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'collection-id-'))
  const path = join(dir, 'shop')
  let db = await MongoDB.open({ path, databaseName: 'shop' })
  t.after(async () => {
    await db.close()
    await rm(dir, { recursive: true, force: true })
  })
  await db.createCollection('items')
  const collectionUUID = await uuid(db),
    guard = { collectionUUID }
  await db.close()
  db = await MongoDB.open({ path, databaseName: 'shop' })
  const c = db.collection('items')
  await c.insertMany(
    [
      { _id: 1, n: 1 },
      { _id: 2, n: 3 },
    ],
    guard,
  )
  await c.createIndex({ n: 1 }, guard)
  await c.createIndexes([{ key: { s: 1 } }], guard)
  assert.equal(
    (await c.indexes()).some((x) => 'collectionUUID' in x),
    false,
  )
  await db.modifyCollection('items', { ...guard, validationLevel: 'moderate' })
  assert.equal('collectionUUID' in (await c.options()), false)
  await db.transaction(async (tx) => {
    await tx.collection('items').updateMany({}, { $inc: { n: 1 } }, guard)
  })
  assert.equal(
    (
      await c.findOneAndUpdate(
        { _id: 2 },
        { $inc: { n: 1 } },
        { ...guard, returnDocument: 'after' },
      )
    ).n,
    5,
  )
  assert.equal(await c.countDocuments({ n: { $gt: 1 } }, guard), 2)
  await c.dropIndex('s_1', guard)
  await c.dropIndexes(guard)
  await c.deleteOne({ _id: 2 }, guard)
  assert.equal(await c.drop(guard), true)
  for (const op of [
    () => c.insertOne({ _id: 3 }, guard),
    () => c.createIndex({ x: 1 }, guard),
    () => c.updateOne({}, { $set: { v: 1 } }, { ...guard, upsert: true }),
    () => c.drop(guard),
  ])
    await assert.rejects(op(), mismatch(collectionUUID))
  assert.equal(await db.listCollections({ name: 'items' }).next(), null)
})
test('collection and cross-database batches report identity failures by statement', async (t) => {
  const client = new EmbeddedClient()
  t.after(() => client.close())
  const db = client.db('shop'),
    c = await db.createCollection('items')
  const foreign = await client.db('different').createCollection('other')
  const collectionUUID = await uuid(client.db('different'), 'other')
  for (const ordered of [true, false]) {
    await assert.rejects(c.insertMany([{ a: 1 }, { b: 1 }], { ordered, collectionUUID }), (e) => {
      assert(e instanceof BulkWriteError)
      assert.equal(e.result.insertedCount, 0)
      assert.deepEqual(
        e.writeErrors.map((x) => x.index),
        ordered ? [0] : [0, 1],
      )
      for (const item of e.writeErrors) mismatch(collectionUUID)(item)
      return true
    })
  }
  await assert.rejects(
    client.bulkWrite(
      [
        { name: 'insertOne', namespace: 'shop.items', document: { _id: 1 }, collectionUUID },
        { name: 'insertOne', namespace: 'different.other', document: { _id: 2 }, collectionUUID },
        { name: 'deleteMany', namespace: 'shop.items', filter: {}, collectionUUID },
      ],
      { ordered: false },
    ),
    (e) => {
      assert(e instanceof ClientBulkWriteError)
      assert.equal(e.partialResult.insertedCount, 1)
      assert.deepEqual([...e.writeErrors.keys()], [0, 2])
      for (const err of e.writeErrors.values()) mismatch(collectionUUID)(err)
      return true
    },
  )
  await assert.rejects(
    client.transaction(async (tx) => {
      await tx.db('different').collection('other').insertOne({ _id: 3 }, { collectionUUID })
      await tx.db('shop').collection('items').insertOne({ _id: 4 }, { collectionUUID })
    }),
    mismatch(collectionUUID),
  )
  assert.deepEqual(await foreign.find().toArray(), [{ _id: 2 }])
  assert.equal(await c.countDocuments(), 0)
  for (const invalid of ['bad', new Binary(new Uint8Array(16))]) {
    await assert.rejects(c.insertOne({}, { collectionUUID: invalid }), { code: 14 })
    await assert.rejects(c.find({}, { collectionUUID: invalid }).next(), { code: 14 })
  }
})
test('bucket identity belongs to the physical namespace and views have no identity', async (t) => {
  const db = MongoDB.memory({ databaseName: 'shop' })
  t.after(() => db.close())
  const times = await db.createCollection('times', { timeseries: { timeField: 'at' } })
  await times.insertOne({ at: new Date() })
  const physical = 'system.buckets.times',
    collectionUUID = await uuid(db, physical)
  const guard = { collectionUUID }
  assert(collectionUUID instanceof UUID)
  assert(await db.collection(physical).findOne({}, guard))
  await assert.rejects(times.findOne({}, guard), mismatch(collectionUUID, physical, 'times'))
  await assert.rejects(times.drop(guard), { code: 72 })
  const view = await db.createCollection('view', { viewOn: 'times', pipeline: [] })
  await assert.rejects(view.aggregate([], guard).next(), mismatch(collectionUUID, physical, 'view'))
  assert.throws(() => db.aggregate([{ $documents: [] }], guard), { code: 4928901 })
  assert.throws(() => times.aggregate([{ $changeStream: {} }], guard), { code: 4928900 })
})

for (const router of [false, true])
  test(
    'driver UUID guards on ' + (router ? 'migrated namespaces' : 'retryable statements'),
    async (t) => {
      const dir = await mkdtemp(join(tmpdir(), 'uuid-commands-'))
      const server = router
        ? await startShardedCluster({ directory: dir, shards: 3 })
        : await startServer({ transactions: true })
      const client = new MongoClient(server.uri)
      t.after(async () => {
        await client.close()
        await server.close()
        await rm(dir, { recursive: true, force: true })
      })
      const db = client.db('shop'),
        admin = client.db('admin')
      if (router) await admin.command({ enableSharding: 'shop', primaryShard: 'shard0' })
      await db.createCollection('items')
      await db.createCollection('other')
      const right = await uuid(db),
        wrong = await uuid(db, 'other')
      if (router) {
        await admin.command({ shardCollection: 'shop.items', key: { _id: 1 } })
        await admin.command({ moveChunk: 'shop.items', find: { _id: 1 }, to: 'shard1' })
        await server.shards[2].stop()
        await assert.rejects(
          db.command({ find: 'other', collectionUUID: right }),
          mismatch(right, 'items', 'other'),
        )
      }
      const op = { insert: 'items', documents: [{ _id: 1 }], collectionUUID: right }
      const session = client.startSession()
      const call = (cmd) =>
        db.command({ ...cmd, ...(!router && { txnNumber: Long.fromNumber(1) }) }, { session })
      assert.equal((await call(op)).n, 1)
      if (!router) {
        const replay = await call({
          ...op,
          collectionUUID: wrong,
          documents: [{ _id: 1 }, { _id: 2 }],
        })
        assert.deepEqual(replay.retriedStmtIds, [0])
        assert.equal(replay.n, 1)
        assert.equal(replay.writeErrors[0].index, 1)
        mismatch(wrong, 'other')(replay.writeErrors[0])
      }
      await session.endSession()
      if (router) {
        const selected = await db.command({
          find: 'items',
          filter: { _id: 1 },
          collectionUUID: right,
        })
        assert.deepEqual(selected.cursor.firstBatch, [{ _id: 1 }])
        await assert.rejects(
          db.command({ find: 'items', filter: { _id: 1 }, collectionUUID: wrong }),
          mismatch(wrong, 'other'),
        )
        await server.shards[2].restart()
      }
      await assert.rejects(
        db.command({ find: 'items', collectionUUID: wrong }),
        mismatch(wrong, 'other'),
      )
      await assert.rejects(
        db.command({ find: 'items', collectionUUID: new DriverBinary(Buffer.alloc(16)) }),
        { code: 14 },
      )
      await assert.rejects(
        db.command({ find: 'items', collectionUUID: right, apiVersion: '1', apiStrict: true }),
        { code: 323 },
      )
      await assert.rejects(db.command({ count: 'items', collectionUUID: right }), { code: 40415 })
      const drop = { drop: 'items', collectionUUID: wrong }
      await assert.rejects(db.command(drop), mismatch(wrong, 'other'))
      const rows = await admin.command({
        bulkWrite: 1,
        ordered: false,
        nsInfo: [
          { ns: 'shop.items', collectionUUID: wrong },
          { ns: 'shop.other', collectionUUID: wrong },
        ],
        ops: [
          { delete: 0, filter: {}, multi: true },
          { insert: 1, document: { _id: 2 } },
        ],
      })
      assert.equal(rows.nErrors, 1)
      assert.equal(rows.nInserted, 1)
      mismatch(wrong, 'other')(rows.cursor.firstBatch[0])
      assert.equal(
        (await db.command({ find: 'items', collectionUUID: right })).cursor.firstBatch[0]._id,
        1,
      )
      const missing = new DriverUUID()
      await assert.rejects(
        db.command({ drop: 'items', collectionUUID: missing }),
        mismatch(missing),
      )
    },
  )
