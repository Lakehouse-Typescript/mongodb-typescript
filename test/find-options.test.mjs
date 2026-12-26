import { test } from 'node:test'
import assert from 'node:assert/strict'
import { MongoClient } from 'mongodb'
import { MongoDB, Long, MaxKey, MinKey } from '../dist/index.js'
import { startServer } from '../dist/server.js'

function memory(t) {
  const db = MongoDB.memory()
  t.after(() => db.close())
  return db
}
const docs = [1, 2, 3, 4, 5, 6].map((x, i) => ({
  _id: 10 - i,
  g: i % 2,
  x,
  k: { z: 9 - i },
  arr: [x, 7 - x],
}))
async function items(t) {
  const c = memory(t).collection('items')
  await c.insertMany(docs)
  await c.createIndex({ x: 1 })
  await c.createIndex({ g: 1, x: -1 }, { name: 'groups' })
  await c.createIndex({ arr: 1 })
  return c
}

test('min and max scan a half-open interval in compound index order', async (t) => {
  const c = await items(t)
  const cursor = c.find().hint('groups').min({ g: 0, x: 5 }).max({ g: 1, x: 4 })
  const plan = await cursor.explain('executionStats')
  assert.deepEqual(plan.indexBounds, {})
  assert.equal(plan.indexName, 'groups')
  assert.equal(plan.totalKeysExamined, 4)
  assert.deepEqual(
    (await cursor.toArray()).map((r) => r.x),
    [5, 3, 1, 6],
  )
  assert.throws(() => cursor.min({ x: 1 }), { code: 2 })
  cursor.rewind()
  assert.deepEqual(await cursor.returnKey().skip(1).limit(2).toArray(), [
    { g: 0, x: 3 },
    { g: 0, x: 1 },
  ])
  const backward = c.find(
    {},
    { hint: { x: 1 }, min: { x: 2 }, max: { x: 6 }, sort: { x: -1 }, returnKey: true },
  )
  assert.deepEqual(await backward.toArray(), [{ x: 5 }, { x: 4 }, { x: 3 }, { x: 2 }])
  assert.equal((await backward.explain('executionStats')).totalDocsExamined, 0)
  const sorted = c.find().hint('groups').min({ g: 0, x: 4 }).max({ g: 1, x: 4 }).sort({ x: 1 })
  assert.deepEqual(
    (await sorted.toArray()).map((r) => r.x),
    [3, 1, 6],
  )
})
test('bounded filters run after multikey traversal and record deduplication', async (t) => {
  const c = await items(t)
  const query = c.find({ g: 1 }).hint('arr_1').min({ arr: 3 }).max({ arr: 6 }).returnKey()
  assert.deepEqual(await query.toArray(), [{ arr: 3 }, { arr: 5 }])
  const plan = await query.explain('executionStats')
  assert.equal(plan.totalKeysExamined, 6)
  assert.equal(plan.totalDocsExamined, 4)
  const differentWitness = c
    .find({ arr: 6 })
    .hint('arr_1')
    .min({ arr: 1 })
    .max({ arr: 2 })
    .returnKey()
  assert.deepEqual(await differentWitness.toArray(), [{ arr: 1 }, { arr: 1 }])
  const projected = c
    .find(
      {},
      {
        hint: 'x_1',
        min: { x: 2 },
        max: { x: 6 },
        projection: { _id: 0, x: 1 },
        showRecordId: true,
      },
    )
    .skip(2)
    .limit(1)
  assert.equal((await projected.explain('executionStats')).totalDocsExamined, 0)
  assert.deepEqual(await projected.next(), { x: 4, $recordId: Long.fromNumber(4) })
})
test('bound validation follows field order, BSON extremes, index types and collation', async (t) => {
  const c = await items(t)
  await c.createIndex({ 'k.$**': 1 }, { name: 'wc' })
  await c.createIndex({ name: 1 }, { name: 'ci', collation: { locale: 'en', strength: 2 } })
  for (const [options, code] of [
    [{ min: { x: 2 } }, 291],
    [{ max: { x: 1 }, hint: { $natural: 1 } }, 291],
    [{ hint: 'groups', min: { g: 1 } }, 51174],
    [{ hint: 'groups', min: { x: 3, g: 1 } }, 51174],
    [{ hint: 'x_1', min: { x: 3 }, max: { g: 4 } }, 51176],
    [{ hint: 'x_1', min: { x: 2 }, max: { x: 2 } }, 51175],
    [{ hint: 'x_1', min: { x: new MaxKey() } }, 51175],
    [{ hint: 'x_1', max: { x: new MinKey() } }, 51175],
    [{ hint: 'wc', min: { 'k.z': 1 } }, 51174],
    [{ hint: 'ci', min: { name: 'a' } }, 51174],
    [{ min: [1] }, 14],
    [{ max: 4 }, 14],
    [{ returnKey: 1 }, 14],
    [{ showRecordId: null }, 14],
  ])
    await assert.rejects(c.find({}, options).toArray(), { code })
  assert.equal((await c.find({}, { min: {}, max: {} }).toArray()).length, docs.length)
  await c.updateOne({ _id: 10 }, { $set: { name: 'BLUE' } })
  assert.equal(
    (
      await c
        .find()
        .hint('ci')
        .collation({ locale: 'en', strength: 2 })
        .min({ name: 'blue' })
        .next()
    )._id,
    10,
  )
})
test('returnKey preserves raw dotted, hashed, wildcard and branch-specific index tuples', async (t) => {
  const c = await items(t)
  await c.createIndex({ 'k.z': -1 }, { name: 'nested' })
  await c.createIndex({ 'k.$**': 1 }, { name: 'wc' })
  await c.createIndex({ x: 'hashed' })
  assert.deepEqual(await c.find().hint('nested').returnKey().limit(1).next(), { 'k.z': 9 })
  assert.deepEqual(await c.find({ 'k.z': 7 }).hint('wc').returnKey().next(), {
    $_path: 'k.z',
    'k.z': 7,
  })
  assert.deepEqual(await c.findOne({ x: 1 }, { hint: 'x_hashed', returnKey: true }), {
    x: Long.fromString('5902408780260971510'),
  })
  assert.deepEqual(await c.find().hint({ $natural: 1 }).returnKey().limit(2).toArray(), [{}, {}])
  const branches = c
    .find({ $or: [{ x: 1 }, { g: 1 }] })
    .returnKey()
    .sort({ x: 1 })
  assert.deepEqual(await branches.toArray(), [
    { x: 1 },
    { g: 1, x: 2 },
    { g: 1, x: 4 },
    { g: 1, x: 6 },
  ])
  assert.equal((await branches.explain('executionStats')).totalDocsExamined, 0)
  const sorted = c
    .find({ arr: { $gte: 3 } })
    .hint('arr_1')
    .sort({ arr: -1 })
    .project({ pos: { $meta: 'sortKey' }, key: { $meta: 'indexKey' }, _id: 1 })
  assert.deepEqual((await sorted.toArray()).at(-1), { _id: 7, pos: [4], key: { arr: 3 } })
})
test('record and index metadata stay attached through sorting and independent projections', async (t) => {
  const c = await items(t)
  const results = await c
    .find()
    .hint({ x: 1 })
    .sort({ g: -1, x: 1 })
    .skip(1)
    .limit(1)
    .project({
      _id: 1,
      key: { $meta: 'indexKey' },
      id: { $meta: 'recordId' },
      sort: { $meta: 'sortKey' },
    })
    .showRecordId()
    .next()
  assert.deepEqual(results, {
    _id: 7,
    key: { x: 4 },
    id: Long.fromNumber(4),
    sort: [1, 4],
    $recordId: Long.fromNumber(4),
  })
  const original = await c.findOne({ _id: 7 })
  assert.deepEqual(original, docs[3])
  const replacement = await c
    .find()
    .hint('x_1')
    .project({ _id: 0, k: { $meta: 'indexKey' } })
    .next()
  assert.deepEqual(Object.keys(replacement), ['g', 'x', 'k', 'arr'])
  assert.deepEqual(replacement.k, { x: 1 })
  assert.deepEqual(
    await c
      .find()
      .hint({ $natural: 1 })
      .project({ key: { $meta: 'indexKey' }, _id: 1 })
      .next(),
    { _id: 10 },
  )
  await assert.rejects(
    c
      .find()
      .project({ pos: { $meta: 'sortKey' } })
      .next(),
    { code: 2 },
  )
  await assert.rejects(
    c
      .find()
      .project({ meta: { $meta: 'unknown' } })
      .next(),
    { code: 17308 },
  )
})
test('record IDs survive delete gaps, replacements, aborted transactions and snapshot reopen', async (t) => {
  let bytes
  const storage = {
    load: async () => bytes,
    save: async (b) => {
      bytes = b
    },
  }
  let db = await MongoDB.open({ storage })
  t.after(() => db.close())
  let c = db.collection('items')
  await c.insertMany(docs)
  await c.createIndex({ x: 1 })
  await c.deleteMany({ _id: { $in: [10, 8, 5] } })
  await c.replaceOne({ _id: 7 }, { x: 77 })
  await assert.rejects(
    db.transaction(async (tx) => {
      const temp = tx.collection('items')
      await temp.deleteOne({ _id: 7 })
      await temp.insertOne({ _id: 7, x: 999 })
      assert.equal(Number((await temp.findOne({ _id: 7 }, { showRecordId: true })).$recordId), 7)
      throw Error('rollback')
    }),
    /rollback/,
  )
  const records = async () =>
    (await c.find().hint('x_1').showRecordId().toArray()).map((r) => [r._id, Number(r.$recordId)])
  assert.deepEqual(await records(), [
    [9, 2],
    [6, 5],
    [7, 4],
  ])
  await db.close()
  db = await MongoDB.open({ storage })
  c = db.collection('items')
  assert.deepEqual(await records(), [
    [9, 2],
    [6, 5],
    [7, 4],
  ])
  await c.insertOne({ _id: 5, x: 88 })
  assert.deepEqual((await records()).at(-1), [5, 7])
  await c.deleteMany({})
  await db.close()
  db = await MongoDB.open({ storage })
  c = db.collection('items')
  await c.insertOne({ _id: 11, x: 2 })
  assert.deepEqual(await records(), [[11, 8]])
  assert.ok((await c.validate()).valid)
})
test('tailable reads preserve record IDs across capped rollover and deferred batches', async (t) => {
  const c = await memory(t).createCollection('log', { capped: true, size: 4096, max: 2 })
  await c.insertMany(docs.slice(0, 3))
  const tail = c.find(
    {},
    { tailable: true, showRecordId: true, projection: { _id: 1 }, batchSize: 1 },
  )
  assert.deepEqual(await tail.tryNext(), { _id: 9, $recordId: Long.fromNumber(2) })
  assert.deepEqual(await tail.tryNext(), { _id: 8, $recordId: Long.fromNumber(3) })
  await c.insertOne(docs[3])
  assert.deepEqual(await tail.tryNext(), { _id: 7, $recordId: Long.fromNumber(4) })
  await tail.close()
})
test('official driver methods preserve index bounds and record metadata through getMore', async (t) => {
  const server = await startServer()
  const client = new MongoClient(server.uri, { promoteLongs: false })
  t.after(async () => {
    await client.close()
    await server.close()
  })
  const c = client.db().collection('items')
  await c.insertMany(docs)
  await c.createIndex({ g: 1, x: -1 }, { name: 'groups' })
  const page = () => c.find().hint('groups').min({ g: 0, x: 4 }).max({ g: 1, x: 2 }).batchSize(1)
  assert.deepEqual(await page().returnKey(true).toArray(), [
    { g: 0, x: 3 },
    { g: 0, x: 1 },
    { g: 1, x: 6 },
    { g: 1, x: 4 },
  ])
  const records = await page().showRecordId(true).project({ _id: 1 }).toArray()
  assert.deepEqual(
    records.map((d) => [d._id, d.$recordId.toNumber()]),
    [
      [8, 3],
      [10, 1],
      [5, 6],
      [7, 4],
    ],
  )
  const e = await page().returnKey(true).explain('executionStats')
  assert.equal(e.queryPlanner.winningPlan.stage, 'RETURN_KEY')
  assert.equal(e.queryPlanner.winningPlan.inputStage.stage, 'IXSCAN')
  assert.equal(Number(e.executionStats.totalDocsExamined), 0)
  await assert.rejects(c.find().min({ x: 1 }).toArray(), { code: 291 })
})

test('aggregation metadata is evaluated in the scan projection and in nested expressions', async (t) => {
  const c = await items(t)
  const r = { $meta: 'recordId' },
    i = { $meta: 'indexKey' },
    s = { $meta: 'sortKey' }
  assert.deepEqual(
    await c
      .aggregate([{ $match: { x: 3 } }, { $project: { i, r, following: { $add: [r, 1] } } }])
      .next(),
    { _id: 8, i: { x: 3 }, r: Long.fromNumber(3), following: Long.fromNumber(4) },
  )
  assert.deepEqual(
    await c.aggregate([{ $sort: { x: -1 } }, { $limit: 1 }, { $project: { i, r, s } }]).next(),
    { _id: 5, i: { x: 6 }, s: [6] },
  )
  assert.deepEqual(
    await c
      .find({ x: 3 })
      .project({ _id: 0, after: { $add: [r, 1] } })
      .next(),
    { after: Long.fromNumber(4) },
  )
  await assert.rejects(c.aggregate([{ $project: { s } }]).toArray(), { code: 2 })
  await assert.rejects(c.find().sort({ $natural: 1 }).project({ s }).toArray(), { code: 2 })
})
