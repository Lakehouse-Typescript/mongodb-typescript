import { test } from 'node:test'
import assert from 'node:assert/strict'
import { MongoClient } from 'mongodb'
import { startServer } from '../dist/server.js'
import { MongoDB } from '../dist/index.js'

async function connect(t, options) {
  const server = await startServer(options)
  const client = new MongoClient(server.uri, { serverSelectionTimeoutMS: 3000 })
  t.after(async () => {
    await client.close()
    await server.close()
  })
  await client.connect()
  return { db: client.db(), server }
}
test('official driver handshake and cursor batches', async (t) => {
  const { db, server } = await connect(t, { database: 'shop' })
  assert.equal((await db.command({ ping: 1 })).ok, 1)
  const c = db.collection('items')
  await c.insertMany(Array.from({ length: 15 }, (_, i) => ({ _id: i, n: i })))
  assert.equal(await server.db.collection('items').countDocuments(), 15)
  const rows = await c
    .find({ n: { $gte: 2 } })
    .sort({ n: -1 })
    .skip(2)
    .limit(8)
    .batchSize(3)
    .toArray()
  assert.deepEqual(
    rows.map((x) => x.n),
    [12, 11, 10, 9, 8, 7, 6, 5],
  )
  const cursor = c.find().batchSize(1)
  await cursor.next()
  await cursor.close()
  assert.equal(await c.countDocuments({ n: { $lt: 4 } }), 4)
  assert.equal(await c.estimatedDocumentCount(), 15)
  assert.deepEqual(await c.aggregate([{ $group: { _id: null, n: { $sum: '$n' } } }]).toArray(), [
    { _id: null, n: 105 },
  ])
})
test('driver CRUD, ordered errors, index management, namespaces and explain', async (t) => {
  const { db } = await connect(t)
  const c = await db.createCollection('items')
  assert.deepEqual(
    (await db.listCollections().toArray()).map((d) => d.name),
    ['items'],
  )
  assert.equal(await c.createIndex({ name: 1 }, { unique: true }), 'name_1')
  assert.deepEqual(
    (await c.listIndexes().toArray()).map((x) => x.name),
    ['_id_', 'name_1'],
  )
  await c.insertOne({ _id: 1, name: 'Bob' })
  await assert.rejects(c.insertOne({ _id: 2, name: 'Bob' }), { code: 11000 })
  await assert.rejects(
    c.insertMany(
      [
        { _id: 3, name: 'Joe' },
        { _id: 4, name: 'Bob' },
        { _id: 5, name: 'Cat' },
      ],
      { ordered: false },
    ),
    (e) => e.code === 11000 && e.result.insertedCount === 2,
  )
  const upsert = await c.updateOne({ _id: 6 }, { $set: { name: 'Tom' } }, { upsert: true })
  assert.equal(upsert.upsertedId, 6)
  assert.equal((await c.updateMany({}, { $inc: { qty: 2 } })).modifiedCount, 4)
  assert.equal(
    (await c.findOneAndUpdate({ name: 'Bob' }, { $inc: { qty: 1 } }, { returnDocument: 'after' }))
      .qty,
    3,
  )
  assert.equal((await c.findOneAndReplace({ _id: 6 }, { name: 'Mary' })).name, 'Tom')
  assert.equal((await c.findOneAndDelete({ _id: 6 })).name, 'Mary')
  assert.equal((await c.deleteMany({ qty: 2 })).deletedCount, 2)
  assert.deepEqual(await c.distinct('name'), ['Bob'])
  assert.equal((await c.find({ name: 'Bob' }).explain()).executionStats.totalDocsExamined, 1)
  await c.dropIndex('name_1')
  await assert.rejects(db.command({ unimplemented: 1 }), { code: 59 })
  await c.drop()
  assert.equal((await db.listCollections().toArray()).length, 0)
})
test('server shutdown preserves caller-owned database', async () => {
  const db = await MongoDB.open()
  const server = await startServer({ db })
  await server.close()
  await db.collection('a').insertOne({})
  assert.equal(await db.collection('a').countDocuments(), 1)
  await db.close()
})
test('bulk write across namespaces with verbose partial results', async (t) => {
  const { EmbeddedClient } = await import('../dist/index.js')
  const local = new EmbeddedClient()
  const { server } = await connect(t)
  const driver = new MongoClient(server.uri)
  t.after(async () => {
    await driver.close()
    await local.close()
  })
  for (const client of [local, driver]) {
    const result = await client.bulkWrite(
      [
        { name: 'insertOne', namespace: 'sales.a', document: { _id: 1, n: 2 } },
        { name: 'insertOne', namespace: 'other.a', document: { _id: 1, n: 5 } },
        { name: 'updateOne', namespace: 'sales.a', filter: { _id: 1 }, update: { $inc: { n: 1 } } },
      ],
      { verboseResults: true },
    )
    assert.equal(result.insertedCount, 2)
    assert.equal(result.updateResults.get(2).modifiedCount, 1)
    const next = client.bulkWrite(
      [
        { name: 'insertOne', namespace: 'sales.a', document: { _id: 1 } },
        { name: 'deleteOne', namespace: 'other.a', filter: { _id: 1 } },
      ],
      { ordered: false, verboseResults: true },
    )
    await assert.rejects(
      next,
      (e) => e.writeErrors.get(0).code === 11000 && e.partialResult.deletedCount === 1,
    )
    assert.equal((await client.db('sales').collection('a').findOne()).n, 3)
    assert.equal(await client.db('other').collection('a').countDocuments(), 0)
  }
})
test('opt-in driver transactions isolate writes, commit, abort, and reject conflicts', async (t) => {
  const server = await startServer({ transactions: true })
  const driver = new MongoClient(server.uri, { serverSelectionTimeoutMS: 3000 })
  t.after(async () => {
    await driver.close()
    await server.close()
  })
  const c = driver.db().collection('items')
  await c.insertOne({ _id: 1, n: 0 })
  const session = driver.startSession()
  try {
    await session.withTransaction(async () => {
      await c.updateOne({ _id: 1 }, { $inc: { n: 1 } }, { session })
      assert.equal((await c.findOne({ _id: 1 }, { session })).n, 1)
      assert.equal((await c.findOne({ _id: 1 })).n, 0)
    })
    assert.equal((await c.findOne({ _id: 1 })).n, 1)
    session.startTransaction()
    await c.deleteOne({ _id: 1 }, { session })
    await session.abortTransaction()
    assert.equal(await c.countDocuments(), 1)
    session.startTransaction()
    await c.updateOne({ _id: 1 }, { $inc: { n: 10 } }, { session })
    await c.updateOne({ _id: 1 }, { $inc: { n: 2 } })
    await assert.rejects(session.commitTransaction(), { code: 112 })
    assert.equal((await c.findOne({ _id: 1 })).n, 3)
  } finally {
    await session.endSession()
  }
})

test('driver explains ordered pipelines, manages hidden indexes and validates contents', async (t) => {
  const { db } = await connect(t, { database: 'sales' })
  const c = await db.createCollection('names', { collation: { locale: 'en', strength: 2 } })
  await c.createIndex({ name: 1, n: -1 }, { name: 'lookup', hidden: true })
  await c.insertMany([
    { _id: 1, name: 'ADA', n: 1 },
    { _id: 2, name: 'Ada', n: 2 },
    { _id: 3, name: 'Bob', n: 4 },
  ])
  await assert.rejects(c.find({ name: 'ada' }).hint('lookup').toArray(), { code: 2 })
  await db.command({ collMod: 'names', index: { name: 'lookup', hidden: false } })
  const stages = [{ $match: { name: 'ada' } }, { $sort: { n: -1 } }, { $limit: 1 }]
  const plan = await c.aggregate(stages).explain('executionStats')
  const winner = plan.queryPlanner.winningPlan
  assert.equal(winner.stage, 'LIMIT')
  assert.equal(winner.inputStage.stage, 'FETCH')
  assert.equal(winner.inputStage.inputStage.indexName, 'lookup')
  assert.equal(plan.executionStats.totalDocsExamined, 1)
  assert.equal((await c.aggregate(stages).next())._id, 2)
  await c.aggregate([...stages, { $out: 'preview' }]).explain('queryPlanner')
  assert.equal((await db.listCollections({ name: 'preview' }).toArray()).length, 0)
  assert.equal((await db.command({ validate: 'names' })).keysPerIndex.lookup, 3)
  await db.command({ dropIndexes: 'names', index: { name: 1, n: -1 } })
  assert.equal((await c.indexes()).length, 1)
})

test('driver exposes branch scans and deduplicates documents across batches', async (t) => {
  const { db } = await connect(t)
  const c = db.collection('union')
  await c.insertMany([{ _id: 1, x: 1, y: 1 }, { _id: 2, x: 1 }, { _id: 3, y: 1 }, { _id: 4 }])
  await c.createIndex({ x: 1 })
  await c.createIndex({ y: -1 })
  const filter = { $or: [{ x: 1 }, { y: 1 }] }
  const explain = await c.find(filter).explain('executionStats')
  const root = explain.queryPlanner.winningPlan
  assert.equal(root.stage, 'SUBPLAN')
  assert.equal(root.inputStage.stage, 'FETCH')
  const plan = root.inputStage.inputStage
  assert.equal(plan.stage, 'OR')
  const union = explain.executionStats.executionStages.inputStage.inputStage
  assert.equal(union.dupsTested, 4)
  assert.equal(union.dupsDropped, 1)
  assert.deepEqual(
    plan.inputStages.map((x) => x.indexName),
    ['x_1', 'y_-1'],
  )
  assert.equal(explain.executionStats.totalDocsExamined, 3)
  assert.equal(explain.executionStats.totalKeysExamined, 4)
  assert.deepEqual(
    (await c.find(filter).batchSize(1).toArray()).map((x) => x._id).sort(),
    [1, 2, 3],
  )
})
