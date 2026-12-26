import assert from 'node:assert/strict'
import { test } from 'node:test'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { MongoClient } from 'mongodb'
import { MongoDB, Long, Binary, Decimal128, ObjectId } from '../dist/index.js'
import { startServer } from '../dist/server.js'

const clusteredIndex = { key: { _id: 1 }, unique: true, name: 'byId' }
const opts = { clusteredIndex }
const rows = [9, 1, 5, 3, 7].map((_id) => ({ _id, group: 1 }))
function memory(t) {
  const db = MongoDB.memory({ databaseName: 'inventory', ttlMonitorIntervalMS: 0 })
  t.after(() => db.close())
  return db
}
const ids = async (cursor) => (await cursor.toArray()).map((d) => d._id)

test('clustered catalog, independent index stats and immutable primary definition', async (t) => {
  const db = memory(t)
  const c = await db.createCollection('a', opts)
  await c.insertMany(rows)
  const meta = await db.listCollections({ name: 'a' }).next()
  assert.deepEqual(meta.options.clusteredIndex, { v: 2, ...clusteredIndex })
  assert.ok(!Object.hasOwn(meta, 'idIndex'))
  assert.deepEqual(await c.indexes(), [{ ...clusteredIndex, clustered: true }])
  assert.deepEqual(await c.aggregate([{ $indexStats: {} }]).toArray(), [])
  assert.equal((await c.stats()).totalIndexSize, 0)
  assert.equal((await c.stats()).nindexes, 1)
  assert.deepEqual((await c.validate({ full: true })).keysPerIndex, {})
  await assert.rejects(c.dropIndex('byId'), { code: 5979800 })
  await assert.rejects(c.dropIndex({ _id: 1 }), { code: 5979800 })
  await assert.rejects(db.modifyCollection('a', { clusteredIndex }), { code: 40415 })
  await assert.rejects(db.modifyCollection('a', { index: { name: 'byId', hidden: true } }), {
    code: 6011800,
  })
  await assert.rejects(c.createIndex({ v: 1 }, { name: 'byId' }), { code: 6100906 })
  await assert.rejects(c.insertOne({ _id: Long.fromNumber(1) }), { code: 11000 })
  await c.createIndex({ group: 1 })
  const valid = await c.validate({ full: true })
  assert.equal(valid.valid, true)
  assert.deepEqual(valid.keysPerIndex, { group_1: 5 })
  assert.equal(valid.nIndexes, 1)
  assert.deepEqual(
    (await c.aggregate([{ $indexStats: {} }]).toArray()).map((i) => i.name),
    ['group_1'],
  )
  await c.dropIndexes()
  assert.deepEqual(await c.indexes(), [{ ...clusteredIndex, clustered: true }])
  for (const [options, code] of [
    [{ clusteredIndex: true }, 5979703],
    [{ clusteredIndex: { key: { _id: 1 } } }, 40414],
    [{ clusteredIndex: { ...clusteredIndex, unique: false } }, 5979700],
    [{ clusteredIndex: { ...clusteredIndex, key: { x: 1 } } }, 197],
    [{ ...opts, capped: true }, 6127800],
    [{ ...opts, viewOn: 'a' }, 6026500],
    [{ ...opts, timeseries: { timeField: 'at' } }, 72],
    [{ ...opts, expireAfterSeconds: -1 }, 72],
    [{ ...opts, capped: true, size: 300 }, 6049200],
  ]) {
    await assert.rejects(db.createCollection('rejected', options), { code })
  }
  assert.equal(await db.listCollections({ name: 'rejected' }).next(), null)
})

test('clustered ranges, hints, secondary ties and natural writes follow key order', async (t) => {
  const db = memory(t)
  const c = await db.createCollection('events', opts)
  await c.insertMany(rows)
  assert.deepEqual(await ids(c.find()), [1, 3, 5, 7, 9])
  assert.deepEqual(await ids(c.find().sort({ $natural: -1 })), [9, 7, 5, 3, 1])
  assert.deepEqual(await ids(c.find().hint('byId').min({ _id: 3 }).max({ _id: 9 })), [3, 5, 7])
  await assert.rejects(c.find().hint('byId').min({ _id: 3 }).sort({ _id: -1 }).toArray(), {
    code: 6137402,
  })
  const filter = { _id: { $gte: 3, $lt: 9 } }
  assert.deepEqual(await ids(c.find(filter).sort({ _id: -1 })), [7, 5, 3])
  assert.equal(await c.countDocuments(filter, { skip: 1, limit: 1 }), 1)
  assert.equal(await c.countDocuments(filter), 3)
  const p = await c.find(filter).explain('executionStats')
  assert.deepEqual(
    [p.stage, p.minRecord, p.maxRecord, p.totalDocsExamined, p.totalKeysExamined],
    ['CLUSTERED_IXSCAN', 3, 9, 4, 0],
  )
  const point = await c.find({ _id: 5 }).explain('executionStats')
  assert.deepEqual(
    [point.stage, point.totalDocsExamined, point.totalKeysExamined],
    ['EXPRESS_CLUSTERED_IXSCAN', 1, 0],
  )
  assert.deepEqual(await c.find(filter).returnKey().toArray(), [{}, {}, {}])
  await c.createIndex({ group: 1 })
  assert.deepEqual(await ids(c.find({ group: 1 }).hint('group_1')), [1, 3, 5, 7, 9])
  assert.equal(
    (await c.findOneAndUpdate({ group: 1 }, { $inc: { group: 1 } }, { hint: 'group_1' }))._id,
    1,
  )
  assert.equal((await c.findOneAndDelete({}, { hint: { $natural: -1 } }))._id, 9)
  assert.equal((await c.updateMany({ group: 1 }, { $inc: { group: 1 } })).modifiedCount, 3)
  assert.deepEqual(await ids(c.find({ group: 2 }).hint('group_1')), [1, 3, 5, 7])
  assert.deepEqual(
    await ids(c.aggregate([{ $match: { _id: { $gte: 3 } } }, { $limit: 2 }])),
    [3, 5],
  )
  await db.createCollection('filtered', { viewOn: 'events', pipeline: [{ $match: { group: 2 } }] })
  assert.deepEqual(await ids(db.collection('filtered').find()), [1, 3, 5, 7])
  assert.equal((await c.validate({ full: true })).valid, true)
})

test('clustered date keys and regular TTL indexes expire independently through collMod', async (t) => {
  const db = memory(t)
  const c = await db.createCollection('cache', { ...opts, expireAfterSeconds: 10 })
  await c.createIndex({ expires: 1 }, { expireAfterSeconds: 0 })
  const before = new Date(1000),
    later = new Date(1001)
  await c.insertMany([
    { _id: later },
    { _id: before, expires: before },
    { _id: 'keep' },
    { _id: 1 },
    { _id: 'remove', expires: before },
  ])
  assert.deepEqual(await db.runTTLPass(new Date(11000)), { deletedCount: 2 })
  assert.deepEqual(await ids(c.find()), [1, 'keep', later])
  await db.modifyCollection('cache', { expireAfterSeconds: 'off' })
  assert.equal((await c.indexes())[0].expireAfterSeconds, undefined)
  assert.deepEqual(await db.runTTLPass(new Date(20000)), { deletedCount: 0 })
  await db.modifyCollection('cache', { expireAfterSeconds: 2 })
  assert.equal((await c.indexes())[0].expireAfterSeconds, 2)
  assert.deepEqual(await db.runTTLPass(new Date(3001)), { deletedCount: 1 })
  assert.deepEqual(await ids(c.find()), [1, 'keep'])
})

test('clustered record metadata uses BSON key bytes, regular collections retain long locators', async (t) => {
  const db = memory(t)
  const c = await db.createCollection('mixed', opts)
  const cases = [
    [1, '2b02'],
    [-1, '27fd'],
    [128, '2c0100'],
    [0, '29'],
    [1.25, '2b0340000000000000'],
    [Decimal128.fromString('2.7'), '2b05b3333333333322'],
    [new Date(0), '788000000000000000'],
    ['A\0B', '3c4100ff4200'],
    [{ a: 1, b: 'x' }, '461e61002b023c62003c780000'],
    [new ObjectId('00112233445566778899aabb'), '6400112233445566778899aabb'],
  ]
  await c.insertMany(cases.map(([_id], i) => ({ _id, i })))
  for (const row of await c.find().showRecordId().toArray()) {
    assert.ok(row.$recordId instanceof Binary)
    assert.equal(Buffer.from(row.$recordId.value()).toString('hex'), cases[row.i][1])
  }
  await c.createIndex({ i: 1 })
  const covered = await c
    .find({}, { hint: 'i_1', projection: { _id: 0, i: 1 }, showRecordId: true })
    .toArray()
  for (const row of covered) {
    assert.equal(Object.hasOwn(row, '_id'), false)
    assert.equal(Buffer.from(row.$recordId.value()).toString('hex'), cases[row.i][1])
  }
  const ordinary = db.collection('flat')
  await ordinary.insertMany(rows)
  assert.deepEqual(
    await ids(ordinary.find()),
    rows.map((d) => d._id),
  )
  assert.ok((await ordinary.findOne({}, { showRecordId: true })).$recordId instanceof Long)
})

for (const incremental of [false, true])
  test(
    'clustered snapshots, rollback, rename and restart with incremental=' + incremental,
    async (t) => {
      const dir = await mkdtemp(join(tmpdir(), 'clustered-'))
      const options = { path: join(dir, 'db'), incremental, ttlMonitorIntervalMS: 0 }
      let db = await MongoDB.open(options)
      t.after(async () => {
        await db.close()
        await rm(dir, { recursive: true, force: true })
      })
      const c = await db.createCollection('a', opts)
      await c.createIndex({ group: 1 })
      await c.insertMany(rows)
      await assert.rejects(
        db.transaction(async (tx) => {
          await tx.collection('a').deleteOne({ _id: 1 })
          await tx.collection('a').insertOne({ _id: 0, group: 1 })
          throw Error('rollback')
        }),
        /rollback/,
      )
      await c.deleteOne({ _id: 3 })
      await c.updateOne({ _id: 5 }, { $inc: { n: 1 } })
      await c.insertOne({ _id: 0, group: 1 })
      await c.rename('b')
      await db.close()
      db = await MongoDB.open(options)
      const saved = db.collection('b')
      assert.deepEqual(await ids(saved.find()), [0, 1, 5, 7, 9])
      assert.deepEqual(await ids(saved.find().hint('group_1')), [0, 1, 5, 7, 9])
      assert.equal((await saved.findOne({ _id: 5 })).n, 1)
      assert.equal((await saved.validate({ full: true })).valid, true)
      assert.equal((await saved.options()).clusteredIndex.name, 'byId')
    },
  )

test('driver cursors resume after deletion of a clustered bookmark in either index', async (t) => {
  const server = await startServer({ database: 'inventory' })
  const client = new MongoClient(server.uri)
  t.after(async () => {
    await client.close()
    await server.close()
  })
  for (const [name, hint] of [
    ['main', { $natural: 1 }],
    ['secondary', { group: 1 }],
  ]) {
    const c = await client.db().createCollection(name, opts)
    await c.insertMany(rows)
    await c.createIndex({ group: 1 })
    const cursor = c.find({}, { hint, batchSize: 2 })
    assert.equal((await cursor.next())._id, 1)
    assert.equal((await cursor.next())._id, 3)
    await c.deleteOne({ _id: 3 })
    await c.insertMany([
      { _id: 2, group: 1 },
      { _id: 6, group: 1 },
    ])
    assert.deepEqual(await ids(cursor), [5, 6, 7, 9])
  }
})
