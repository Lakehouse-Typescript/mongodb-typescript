import assert from 'node:assert/strict'
import { test } from 'node:test'
import { MongoClient } from 'mongodb'
import { MongoDB, Long, Decimal128 } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { hashedIndexKey } from '../dist/indexes/hashed-key.js'

function fixture(t) {
  const db = MongoDB.memory()
  t.after(() => db.close())
  return db
}

test('hashed BSON normalization preserves nested field order, type families and int64 limits', async (t) => {
  const db = fixture(t)
  const vectors = [
    [null, '2338878944348059895'],
    [undefined, '2338878944348059895'],
    [0, '4854801880128277513'],
    [NaN, '4854801880128277513'],
    [1.7, '5902408780260971510'],
    [Long.ONE, '5902408780260971510'],
    [Decimal128.fromString('1.7'), '848411777775835583'],
    [Decimal128.fromString('2.5'), '848411777775835583'],
    [2 ** 63, '4532067210535695462'],
    [-Infinity, '4532067210535695462'],
    [Infinity, '921523596458303250'],
    ['🚲', '4365190441604775415'],
    [{ a: [1, 2] }, '6341073278760501284'],
    [[], '8849948234993459283'],
    [[1, 2], '8312708174902235769'],
  ]
  for (const [input, expected] of vectors) assert.equal(String(hashedIndexKey(input)), expected)
  assert.notEqual(String(hashedIndexKey({ a: 1, b: 2 })), String(hashedIndexKey({ b: 2, a: 1 })))
  const value = await db
    .aggregate([
      { $documents: [{ a: 1 }] },
      {
        $project: {
          hash: { $toHashedIndexKey: ['$a', 2] },
          missing: { $toHashedIndexKey: '$unknown' },
        },
      },
    ])
    .next()
  assert.ok(value.hash instanceof Long)
  assert.equal(String(value.hash), '8312708174902235769')
  assert.equal(String(value.missing), '2338878944348059895')
})
test('hashed equality verifies original values before pagination, updates, and deletes', async (t) => {
  const c = fixture(t).collection('scores')
  await c.insertMany([1.4, 1.75, 1, 1.25, 1.75, 2, 3].map((x, _id) => ({ _id, x })))
  const key = { x: 'hashed' }
  assert.equal(await c.createIndex(key), 'x_hashed')
  const plan = await c.find({ x: 1.75 }).explain('executionStats')
  assert.equal(plan.stage, 'IXSCAN')
  assert.equal(plan.totalKeysExamined, 5)
  assert.equal(plan.totalDocsExamined, 5)
  assert.equal(plan.nReturned, 2)
  assert.deepEqual(plan.indexBounds.x, ['[5902408780260971510, 5902408780260971510]'])
  assert.equal((await c.find({ x: 1.75 }).skip(1).limit(1).next())._id, 4)
  assert.equal((await c.find({ x: 1.75 }).project({ _id: 0, x: 1 }).next()).x, 1.75)
  assert.equal(await c.countDocuments({ x: { $in: [1.4, 1.75, 2] } }), 4)
  assert.equal(await c.count({ x: 1.7 }), 0)
  assert.deepEqual(await c.distinct('x', {}, { hint: key }), [1, 1.25, 1.4, 1.75, 2, 3])
  assert.equal(
    (await c.updateMany({ x: 1.75 }, { $inc: { x: 1 } }, { hint: key })).modifiedCount,
    2,
  )
  assert.equal((await c.deleteMany({ x: 1.4 }, { hint: key })).deletedCount, 1)
  assert.equal(await c.count({ x: 1.75 }), 0)
  assert.equal(await c.count({ x: 2.75 }), 2)
  assert.ok((await c.validate()).valid)
  await c.dropIndex(key)
  assert.equal((await c.find({ x: 1 }).explain()).stage, 'COLLSCAN')
})

test('compound hashed scans use ordinary suffix order and return the original field', async (t) => {
  const c = fixture(t).collection('orders')
  await c.insertMany(
    Array.from({ length: 110 }, (_, i) => ({ _id: i, tenant: i % 2, sku: i % 3, total: 110 - i })),
  )
  await c.createIndex({ tenant: 1, sku: 'hashed', total: -1 })
  const filter = { tenant: 0, sku: 1, total: { $gt: 15 } }
  const cursor = c.find(filter).sort({ total: 1 })
  const plan = await cursor.explain('executionStats')
  assert.equal(plan.direction, 'backward')
  assert.equal(plan.inMemorySort, false)
  assert.deepEqual(
    await cursor.toArray(),
    await c.find(filter).hint({ $natural: 1 }).sort({ total: 1 }).toArray(),
  )
  const page = c
    .find({ tenant: 1, sku: { $in: [0, 1] } })
    .sort({ total: 1 })
    .skip(2)
    .limit(5)
  assert.equal((await page.explain()).stage, 'SORT_MERGE')
  assert.deepEqual(
    await page.toArray(),
    await c
      .find({ tenant: 1, sku: { $in: [0, 1] } })
      .hint({ $natural: 1 })
      .sort({ total: 1 })
      .skip(2)
      .limit(5)
      .toArray(),
  )
  const g = c.find({ tenant: 0 }).project({ _id: 0, total: 1 })
  assert.equal((await g.explain('executionStats')).totalDocsExamined, 0)
  const ordered = c.find({ tenant: 1 }).project({ _id: 0, sku: 1 }).sort({ sku: 1 })
  assert.ok((await ordered.explain('executionStats')).inMemorySort)
  assert.deepEqual(
    (await ordered.toArray()).map((d) => d.sku),
    Array.from({ length: 55 }, (_, i) => (2 * i + 1) % 3).sort(),
  )
  await assert.rejects(c.find().sort({ sku: 'hashed' }).toArray(), { code: 2 })
})
test('hash indexes validate arrays on every key path and roll back failed builds and writes', async (t) => {
  const db = fixture(t),
    c = db.collection('items')
  await c.insertMany([
    { _id: 1, x: 1, p: { q: [1, 2] } },
    { _id: 2, x: { a: [1, 2] } },
  ])
  await assert.rejects(c.createIndexes([{ key: { x: 1 } }, { key: { x: 'hashed', 'p.q': -1 } }]), {
    code: 16766,
  })
  assert.deepEqual(
    (await c.indexes()).map((i) => i.name),
    ['_id_'],
  )
  await assert.rejects(c.createIndex({ x: 'hashed', p: 'hashed' }), { code: 31303 })
  await assert.rejects(c.createIndex({ x: 'hashed' }, { unique: true }), { code: 16764 })
  await c.createIndex({ x: 'hashed' })
  await assert.rejects(c.insertOne({ _id: 3, x: [] }), { code: 16766 })
  await assert.rejects(c.updateOne({ _id: 1 }, { $set: { x: [1, 2] } }), { code: 16766 })
  assert.equal(await c.count({ x: 1 }), 1)
  assert.equal(await c.countDocuments({ x: { a: [1, 2] } }), 1)
  assert.equal((await c.validate()).valid, true)
  await db.modifyCollection('items', {
    index: { keyPattern: { x: 'hashed' }, prepareUnique: true },
  })
  await assert.rejects(
    db.modifyCollection('items', { index: { name: 'x_hashed', unique: true } }),
    { code: 16764 },
  )
})
test('sparse and partial hash indexes preserve missing, null, hidden and nonmatching rows', async (t) => {
  const db = fixture(t),
    c = db.collection('sparse')
  await c.insertMany([{ x: null }, {}, { x: 'a' }, { x: 'a', active: true }])
  await c.createIndex({ x: 'hashed' }, { sparse: true })
  assert.equal(await c.count({ x: null }), 2)
  assert.equal(await c.count({ x: null }, { hint: 'x_hashed' }), 1)
  assert.equal(await c.count({}, { hint: 'x_hashed' }), 3)
  await c.dropIndex('x_hashed')
  await c.createIndex({ x: 'hashed' }, { partialFilterExpression: { active: true } })
  await c.insertOne({ x: [1], active: false })
  assert.equal(await c.countDocuments({ x: 'a' }), 2)
  assert.equal(await c.countDocuments({ x: 'a', active: true }), 1)
  await db.modifyCollection('sparse', { index: { name: 'x_hashed', hidden: true } })
  await assert.rejects(c.find({ x: 'a' }).hint('x_hashed').toArray(), { code: 2 })
})
test('collated hash keys remain equivalent across snapshots, updates, deletion and reload', async (t) => {
  let bytes
  const storage = {
    load: async () => bytes,
    save: async (b) => {
      bytes = b
    },
  }
  let db = await MongoDB.open({ storage })
  t.after(() => db.close())
  const collation = { locale: 'en', strength: 2 }
  const c = await db.createCollection('names', { collation })
  await c.createIndex({ name: 'hashed' })
  await c.insertMany([
    { _id: 1, name: 'Alice' },
    { _id: 2, name: 'ALICE' },
    { _id: 3, name: 'bob' },
  ])
  await assert.rejects(
    db.transaction(async (tx) => {
      const names = tx.collection('names')
      await names.deleteMany({ name: 'alice' })
      await names.insertOne({ name: 'aLiCe' })
      assert.equal(await names.count({ name: 'Alice' }), 1)
      throw Error('cancel')
    }),
    /cancel/,
  )
  assert.equal(await c.countDocuments({ name: 'alice' }), 2)
  await c.deleteOne({ _id: 1 })
  await c.updateOne({ _id: 3 }, { $set: { name: 'alice' } })
  assert.equal(await c.countDocuments({ name: 'aLiCe' }), 2)
  await db.close()
  db = await MongoDB.open({ storage })
  const reopened = db.collection('names')
  assert.equal(await reopened.countDocuments({ name: 'Alice' }), 2)
  assert.equal(
    await reopened.countDocuments({ name: 'alice' }, { collation: { locale: 'simple' } }),
    1,
  )
  assert.ok((await reopened.validate()).valid)
})
test('driver uses hashed index bounds and aggregation expressions with the same int64 keys', async (t) => {
  const server = await startServer()
  const client = new MongoClient(server.uri)
  t.after(async () => {
    await client.close()
    await server.close()
  })
  const c = client.db().collection('items')
  await c.insertMany([
    { _id: 1, x: 1 },
    { _id: 2, x: 1.5 },
    { _id: 3, x: 'x' },
  ])
  await c.createIndex({ x: 'hashed' })
  const plan = await c.find({ x: 1 }).hint({ x: 'hashed' }).explain('executionStats')
  assert.equal(plan.queryPlanner.winningPlan.stage, 'FETCH')
  const scan = plan.queryPlanner.winningPlan.inputStage
  assert.equal(scan.indexName, 'x_hashed')
  assert.deepEqual(scan.indexBounds.x, ['[5902408780260971510, 5902408780260971510]'])
  assert.equal(plan.executionStats.totalDocsExamined, 2)
  assert.equal(await c.countDocuments({ x: 1 }), 1)
  await c.updateMany({}, [{ $set: { key: { $toHashedIndexKey: '$x' } } }])
  assert.equal(String((await c.findOne({ _id: 2 })).key), '5902408780260971510')
  await c.dropIndex('x_hashed')
  assert.deepEqual(
    (await c.indexes()).map((i) => i.name),
    ['_id_'],
  )
})

test('hashed metadata indexes support time-series writes and measurement filters', async (t) => {
  const db = fixture(t)
  const c = await db.createCollection('readings', {
    timeseries: { timeField: 'at', metaField: 'source' },
  })
  await c.insertMany([
    { at: new Date(0), source: { station: 'A' }, n: 10 },
    { at: new Date(1), source: { station: 'B' }, n: 11 },
  ])
  await c.createIndex({ 'source.station': 'hashed', at: -1 })
  const filter = { 'source.station': 'A' }
  assert.equal((await c.find(filter).hint({ 'source.station': 'hashed', at: -1 }).next()).n, 10)
  assert.equal(await c.countDocuments(filter), 1)
  await assert.rejects(c.createIndex({ n: 'hashed' }), { code: 67 })
  await assert.rejects(c.createIndex({ at: 'hashed' }), { code: 67 })
  assert.ok((await c.validate()).valid)
})
