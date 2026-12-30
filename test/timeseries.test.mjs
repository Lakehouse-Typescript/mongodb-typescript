import { test } from 'node:test'
import assert from 'node:assert/strict'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import 'fake-indexeddb/auto'
import { MongoClient, Long as DriverLong } from 'mongodb'
import { decodeColumn } from '../dist/bson/bson-column.js'
import { MongoDB, EmbeddedClient, Long, BSONDate, Binary } from '../dist/index.js'
import { startServer } from '../dist/server.js'
const manual = { ttlMonitorIntervalMS: 0 }
const ts = { timeField: 't', metaField: 'm' }
const custom = { ...ts, bucketMaxSpanSeconds: 60, bucketRoundingSeconds: 60 }
const options = { timeseries: custom, expireAfterSeconds: 5 }
const row = (n, m = 'a') => ({ _id: 1, t: new Date(n), m, n })
const buckets = (db) => db.collection('system.buckets.s')
const counts = async (db) => (await buckets(db).find().toArray()).map((b) => b.control.count)
function memory(t) {
  const db = MongoDB.memory(manual)
  t.after(() => db.close())
  return db
}

test('measurements share normalized metadata, rounded windows and per-leaf bounds', async (t) => {
  const db = memory(t),
    c = await db.createCollection('s', options)
  const a = { zone: 2, unit: { b: 1, a: 2 } },
    b = { unit: { a: 2, b: 1 }, zone: 2 }
  await c.insertMany([
    { ...row(51000, a), v: { x: 2, y: 4 }, arr: [4, 2] },
    row(61000, b),
    { ...row(1000, b), v: { x: 4, y: 1 }, arr: [2, 3, 4] },
  ])
  await c.insertOne(row(2000, a))
  assert.deepEqual(
    (await c.find().toArray()).map((x) => x.n),
    [1000, 51000, 2000, 61000],
  )
  assert.deepEqual(await counts(db), [3, 1])
  const bucket = await buckets(db).findOne()
  assert.deepEqual(Object.keys(bucket.meta), ['unit', 'zone'])
  assert.deepEqual(Object.keys(bucket.meta.unit), ['a', 'b'])
  assert.equal(+bucket.control.min.t, 0)
  assert.equal(+bucket.control.max.t, 51000)
  assert.deepEqual(bucket.control.min.v, { x: 2, y: 1 })
  assert.deepEqual(bucket.control.max.arr, [4, 3, 4])
  assert.equal(bucket.control.version, 3)
  assert.equal(bucket.data.n.sub_type, Binary.SUBTYPE_COLUMN)
  assert.deepEqual(decodeColumn(bucket.data.n, 3), [1000, 51000, 2000])
  assert.equal(bucket.data.m, undefined)
  assert.equal(await buckets(db).estimatedDocumentCount(), 2)
  assert.equal(
    (
      await buckets(db)
        .aggregate([{ $group: { _id: null, size: { $sum: '$control.count' } } }])
        .next()
    ).size,
    4,
  )
  await assert.rejects(buckets(db).insertOne(bucket), { code: 20 })
  await assert.rejects(db.createCollection('system.buckets.other'), { code: 20 })
  const info = await db.listCollections().toArray()
  assert.deepEqual(
    info.map((x) => x.type),
    ['timeseries', 'collection', 'collection'],
  )
  assert.deepEqual(
    info.map((x) => x.name),
    [c.collectionName, 'system.views', 'system.buckets.' + c.collectionName],
  )
  assert.ok(info[0].options.expireAfterSeconds instanceof Long)
  assert.equal((await c.validate()).valid, true)
})

test('metadata, schemas and nested array types determine bucket membership', async (t) => {
  const db = memory(t),
    c = await db.createCollection('s', { timeseries: ts })
  await c.insertMany(
    [[1], [2], ['x'], { a: 1 }, { a: 3, b: 2 }, { b: 'x' }].map((v, n) => ({ ...row(n), v })),
  )
  await c.insertMany([{ _id: 1, t: new Date(0) }, row(2, null)])
  assert.deepEqual(await counts(db), [2, 1, 2, 1, 1, 1])
  assert.equal(await c.countDocuments(), 8)
  await assert.rejects(c.createIndex({ v: 1 }), { code: 5930501 })
  assert.deepEqual(
    (await c.indexes()).map((x) => x.name),
    ['m_1_t_1'],
  )
})

test('unordered and ordered inserts report invalid dates and arrays without losing valid duplicate ids', async (t) => {
  const db = memory(t),
    c = await db.createCollection('s', options)
  await c.createIndex({ n: 1 })
  await c.createIndex({ _id: 1 })
  const rows = [row(1), { _id: 1 }, row(3), { ...row(4), n: [1] }, row(5)]
  for (const ordered of [true, false]) {
    await assert.rejects(c.insertMany(rows, { ordered, bypassDocumentValidation: true }), (e) => {
      assert.deepEqual(
        e.writeErrors.map((x) => [x.index, x.code]),
        ordered
          ? [[1, 2]]
          : [
              [1, 2],
              [3, 5930501],
            ],
      )
      assert.equal(e.result.insertedCount, ordered ? 1 : 3)
      return true
    })
  }
  assert.equal((await c.updateMany({ m: 'a' }, { $set: { m: { site: 1 } } })).modifiedCount, 4)
  assert.equal((await c.findOneAndDelete({ n: 3 })).n, 3)
  assert.equal((await c.deleteOne({ n: 1 })).deletedCount, 1)
  assert.deepEqual(
    (await c.find({ _id: 1 }).hint('_id_1').sort({ n: 1 }).toArray()).map((d) => d.n),
    [1, 5],
  )
  assert.equal((await c.validate()).valid, true)
})

test('whole buckets expire at a rounded deadline with shorter metadata TTL and collMod off', async (t) => {
  const db = memory(t),
    c = await db.createCollection('s', options)
  await c.createIndex(
    { t: 1 },
    { hidden: true, expireAfterSeconds: 1, partialFilterExpression: { m: 'a' } },
  )
  await c.insertMany([row(1), row(59999), row(60000), row(1, 'b')])
  const pass = async (n) => (await db.runTTLPass(new Date(n))).deletedCount
  assert.equal(await pass(60999), 0)
  assert.equal(await pass(61000), 2)
  assert.equal(await pass(64999), 0)
  assert.equal(await pass(65000), 1)
  await db.modifyCollection('s', { expireAfterSeconds: 'off' })
  await c.insertOne(row(60000, 'b'))
  assert.equal(await pass(130000), 1)
  assert.equal((await c.findOne()).m, 'b')
  await db.modifyCollection('s', { timeseries: { granularity: 'minutes' }, expireAfterSeconds: 0 })
  assert.equal(await pass(86459999), 0)
  assert.equal(await pass(86460000), 1)
  assert.deepEqual(await counts(db), [])
})

test('TTL yields between whole buckets at the deletion budget', async (t) => {
  const db = memory(t),
    c = await db.createCollection('s', { timeseries: { timeField: 't' }, expireAfterSeconds: 0 })
  await c.insertMany(Array.from({ length: 5000 }, (_, n) => row(n)))
  assert.deepEqual(await counts(db), [1000, 1000, 1000, 1000, 1000])
  assert.equal((await db.runTTLPass(new Date(3600000))).deletedCount, 5000)
  assert.equal(db.ttlStats.subPasses, 1)
  assert.equal(await c.countDocuments(), 0)
})

for (const mode of ['file', 'indexedDB'])
  test(
    mode + ' restores bucket IDs, sparse columns, secondary indexes and late writes',
    async (t) => {
      const dir = await mkdtemp(join(tmpdir(), 'series-'))
      t.after(() => rm(dir, { recursive: true, force: true }))
      const config = {
        ...manual,
        ...(mode === 'file' ? { path: join(dir, 'readings') } : { indexedDB: crypto.randomUUID() }),
      }
      const db = await MongoDB.open(config),
        c = await db.createCollection('s', options)
      await c.dropIndexes()
      await c.createIndex({ n: -1 })
      await c.insertMany([row(5), { ...row(15000), value: Long.MAX_VALUE }, row(61000)])
      const before = await buckets(db).find().toArray()
      await db.close()
      const next = await MongoDB.open(config)
      t.after(() => next.close())
      const sensor = next.collection('s')
      assert.deepEqual(await buckets(next).find().toArray(), before)
      assert.deepEqual(
        (await sensor.indexes()).map((x) => x.name),
        ['n_-1'],
      )
      assert.equal((await sensor.findOne({ n: 5 })).value, undefined)
      assert.equal((await sensor.findOne({ n: 15000 })).value.toBigInt(), Long.MAX_VALUE.toBigInt())
      await sensor.insertOne(row(25000))
      assert.deepEqual(await counts(next), [3, 1])
      assert.equal((await next.runTTLPass(new Date(65000))).deletedCount, 3)
      assert.equal((await sensor.validate()).valid, true)
    },
  )

test('out replaces a series atomically, preserves indexes and works across databases and views', async (t) => {
  const client = new EmbeddedClient(manual)
  t.after(() => client.close())
  const db = client.db('main'),
    dest = client.db('reports')
  const run = (rows) =>
    db
      .aggregate([{ $documents: rows }, { $out: { db: 'reports', coll: 's', timeseries: ts } }])
      .toArray()
  await run([row(1), row(2)])
  const c = dest.collection('s')
  await c.createIndex({ n: 1 })
  await dest.modifyCollection('s', { expireAfterSeconds: 8 })
  const old = await buckets(dest).findOne()
  await assert.rejects(run([row(5), { _id: 1 }]), { code: 2 })
  assert.deepEqual(await buckets(dest).findOne(), old)
  await assert.rejects(c.aggregate([{ $merge: 's' }]).toArray(), { code: 166 })
  await c.aggregate([{ $match: { n: 2 } }, { $out: 's' }]).toArray()
  assert.deepEqual(
    (await c.indexes()).map((x) => x.name),
    ['m_1_t_1', 'n_1'],
  )
  const view = await dest.createCollection('recent', {
    viewOn: 's',
    pipeline: [{ $project: { n: 1 } }],
  })
  assert.deepEqual(await view.find().toArray(), [{ _id: 1, n: 2 }])
  assert.equal((await dest.runTTLPass(new Date(3608000))).deletedCount, 1)
})

test('time-series writes respect transaction snapshots and expanded namespace events', async (t) => {
  const db = memory(t),
    stream = db.watch([], { showExpandedEvents: true }),
    basic = db.watch()
  const c = await db.createCollection('s', { timeseries: ts })
  assert.throws(() => c.watch(), { code: 166 })
  const event = await stream.tryNext()
  assert.equal(event.nsType, 'timeseries')
  assert.deepEqual(event.operationDescription, {
    viewOn: 'system.buckets.s',
    pipeline: [{ $_internalUnpackBucket: { ...ts, bucketMaxSpanSeconds: 3600 } }],
  })
  await c.insertMany([row(1), row(2)])
  const tx = await db.beginTransaction()
  await tx.db.collection('s').deleteOne({ n: 1 })
  assert.equal(await c.countDocuments(), 2)
  assert.deepEqual(await counts(tx.db), [1])
  await tx.abort()
  await db.transaction(async (db) => {
    const s = db.collection('s')
    await assert.rejects(s.insertOne(row(3)), { code: 263 })
    await assert.rejects(s.updateMany({}, { $set: { m: 'b' } }), { code: 263 })
    await assert.rejects(db.createCollection('other', { timeseries: ts }), { code: 263 })
    await s.deleteOne({ n: 1 })
  })
  assert.deepEqual(await counts(db), [1])
  assert.equal(await stream.tryNext(), null)
  await c.drop()
  assert.equal((await stream.tryNext()).operationType, 'drop')
  assert.equal(await basic.tryNext(), null)
  assert.equal(await buckets(db).countDocuments(), 0)
  await stream.close()
  await basic.close()
})

test('oversized buckets reject a measurement before updating the index', async (t) => {
  const db = memory(t),
    c = await db.createCollection('s', { timeseries: ts })
  await c.insertOne(row(0))
  await assert.rejects(c.insertOne({ ...row(1), v: 'a'.repeat(5600000) }), { code: 10334 })
  assert.equal((await c.validate()).valid, true)
  assert.equal(await c.countDocuments(), 1)
})

test('driver retryable findAndModify uses time-series error codes', async (t) => {
  const server = await startServer({ transactions: true, ...manual })
  // Keep the manually numbered commands separate from automatic driver retries.
  const client = new MongoClient(server.uri, { retryWrites: false })
  t.after(async () => {
    await client.close()
    await server.close()
  })
  const db = client.db('ts')
  const c = await db.createCollection('s', { timeseries: ts })
  await c.insertOne(row(1))
  for (const [code, fields] of [
    [7308305, { remove: true }],
    [7314600, { update: { $set: { m: 'a' } } }],
  ])
    await assert.rejects(
      db.command({ findAndModify: 's', query: {}, ...fields, txnNumber: DriverLong.ONE }),
      { code },
    )
  assert.equal((await c.findOneAndDelete({ n: 1 })).n, 1)
})

test('negative and extended BSON dates retain exact values through bucket rounding', async (t) => {
  const db = memory(t),
    c = await db.createCollection('s', { timeseries: ts })
  await c.insertMany(
    [Long.MIN_VALUE.toBigInt(), -1n, Long.MAX_VALUE.toBigInt()].map((ms, n) => ({
      _id: n,
      t: new BSONDate(ms),
    })),
  )
  const visible = await buckets(db).find().toArray()
  assert.equal(visible.length, 3)
  assert.ok(visible.some((x) => +x.control.min.t === -60000))
  assert.equal((await c.findOne({ _id: 0 })).t.toBigInt(), Long.MIN_VALUE.toBigInt())
  assert.equal((await c.findOne({ _id: 2 })).t.toBigInt(), Long.MAX_VALUE.toBigInt())
})
