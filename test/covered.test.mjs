import assert from 'node:assert/strict'
import { test } from 'node:test'
import { MongoClient } from 'mongodb'
import { MongoDB, Decimal128, Double, Long, serialize } from '../dist/index.js'
import { addIndex, select, store, table } from '../dist/indexes/indexes.js'
import { startServer } from '../dist/server.js'

const projection = { _id: 0, price: 1 }
function collection(t) {
  const db = MongoDB.memory()
  t.after(() => db.close())
  return db.collection('items')
}

test('a covered scan reads index entries without touching the records', () => {
  const data = table()
  addIndex(data, { sku: 1, price: -1 }, { name: 'prices' })
  for (let i = 0; i < 30; i++) store(data, { _id: i, sku: i % 2, price: i })
  data.docs.get = () => assert.fail('covered scan read the record store')
  const options = { projection, sort: { price: 1 }, limit: 3 }
  const { rows, plan } = select(data, { sku: 1 }, options, {}, options)
  assert.equal(plan.covered, true)
  assert.equal(plan.projectionStage, 'PROJECTION_COVERED')
  assert.equal(plan.totalKeysExamined, 3)
  assert.equal(plan.totalDocsExamined, 0)
  assert.equal(plan.direction, 'backward')
  assert.deepEqual(rows, [{ price: 1 }, { price: 3 }, { price: 5 }])
})

test('one comparison bucket retains the BSON type of each record through mutations and restore', async (t) => {
  let bytes
  const storage = {
    load: async () => bytes,
    save: async (data) => {
      bytes = data
    },
  }
  let db = await MongoDB.open({ storage })
  t.after(() => db.close())
  const price = Decimal128.fromString('1.00')
  const values = [1, Long.ONE, new Double(1), price]
  const c = db.collection('items')
  await c.insertMany(values.map((price, _id) => ({ _id, price, k: 1 })))
  await c.createIndex({ k: 1, price: 1 })
  async function verify(values) {
    const cursor = db.collection('items').find({ k: 1, price: 1 }, { projection })
    assert.equal((await cursor.explain('executionStats')).totalDocsExamined, 0)
    const rows = await cursor.toArray()
    assert.deepEqual(serialize({ rows }), serialize({ rows: values.map((price) => ({ price })) }))
  }
  await verify(values)
  await c.deleteOne({ _id: 3 })
  await c.updateOne({ _id: 0 }, { $set: { price } })
  await verify([price, Long.ONE, new Double(1)])
  await db.close()
  db = await MongoDB.open({ storage })
  await verify([price, Long.ONE, new Double(1)])
})

test('covered projections preserve index field order, missing keys, dotted values and expression inputs', async (t) => {
  const c = collection(t)
  await c.insertMany([
    { _id: 1, sku: 'pen', cost: { net: 3 }, price: 5, extra: 9 },
    { _id: 2, sku: 'pen', price: 6 },
  ])
  await c.createIndex({ sku: 1, price: 1, 'cost.net': 1, _id: 1 })
  const cursor = c.find({ sku: 'pen' }).project({ price: 1, sku: 1, 'cost.net': 1 })
  assert.equal((await cursor.explain('executionStats')).projectionStage, 'PROJECTION_DEFAULT')
  const rows = await cursor.toArray()
  assert.deepEqual(Object.keys(rows[0]), ['sku', 'price', 'cost', '_id'])
  assert.deepEqual(rows[1], { sku: 'pen', price: 6, cost: { net: null }, _id: 2 })
  rows[0].cost.net = 999
  const expression = { _id: 0, margin: { $subtract: ['$price', { $ifNull: ['$cost.net', 0] }] } }
  const aggregate = c.aggregate([{ $match: { sku: 'pen' } }, { $project: expression }])
  assert.equal((await aggregate.explain('executionStats')).totalDocsExamined, 0)
  assert.deepEqual(await aggregate.toArray(), [{ margin: 2 }, { margin: 6 }])
  for (const projection of [
    { _id: 0, doc: '$$ROOT' },
    { _id: 0, extra: 1 },
    { extra: 0 },
    { _id: 0, doc: '$cost' },
  ]) {
    const read = c.find({ sku: 'pen' }, { projection })
    assert.equal((await read.explain()).totalDocsExamined, 2)
    assert.deepEqual(
      await read.toArray(),
      await c.find({ sku: 'pen' }, { projection, hint: { $natural: 1 } }).toArray(),
    )
  }
})

test('multikey deduplication follows key predicates and keeps whole-array checks on the document', async (t) => {
  const c = collection(t)
  await c.createIndex({ sku: 1, tags: 1, price: 1 }, { name: 'tags' })
  await c.insertMany([
    { sku: 1, tags: ['a', 'b'], price: 5 },
    { sku: 1, tags: ['a', 'c'], price: 7 },
    { sku: 1, tags: ['c'], price: 6 },
  ])
  const query = c.find({ sku: { $gt: 0 }, tags: 'b' }, { projection })
  const plan = await query.explain('executionStats')
  assert.equal(plan.isMultiKey, true)
  assert.equal(plan.totalDocsExamined, 0)
  assert.deepEqual(await query.toArray(), [{ price: 5 }])
  const multiple = c.find({ sku: 1, tags: { $in: ['c', 'b', 'a'] } }, { projection })
  assert.deepEqual(await multiple.toArray(), [{ price: 5 }, { price: 7 }, { price: 6 }])
  const cross = c.find({ sku: 1, tags: { $gt: 'b', $lt: 'b' } }, { projection })
  assert.deepEqual(await cross.toArray(), [{ price: 7 }])
  assert((await cross.explain()).totalDocsExamined > 0)
  const whole = c.find({ sku: 1, tags: 'b' }).project({ tags: 1, _id: 0 })
  assert.equal((await whole.explain()).totalDocsExamined, 1)
  assert.deepEqual(await whole.next(), { tags: ['a', 'b'] })
})

test('null, missing fields and existence checks retain the fetch stage', async (t) => {
  const c = collection(t)
  await c.createIndex({ sku: 1, price: 1 })
  await c.insertMany([{ sku: 1, price: 3 }, { sku: null, price: 4 }, { price: 5 }])
  for (const [clause, expected] of [
    [null, [4, 5]],
    [{ $exists: false }, [5]],
    [{ $type: 'null' }, [4]],
    [{ $in: [1, null] }, [4, 5, 3]],
  ]) {
    const cursor = c.find({ sku: clause }, { projection })
    const plan = await cursor.explain('executionStats')
    assert.equal(plan.totalDocsExamined, clause?.$in ? 3 : 2)
    assert.deepEqual(
      (await cursor.toArray()).map((row) => row.price),
      expected,
    )
  }
  const nonNull = c.find({ sku: { $ne: null } }, { projection })
  assert.deepEqual(await nonNull.toArray(), [{ price: 3 }])
  assert.equal((await nonNull.explain()).totalDocsExamined, 0)
})

test('multiple index intervals seek across gaps, preserve ordering and stop at the limit', async (t) => {
  const c = collection(t)
  await c.createIndex({ sku: 1, price: -1 })
  await c.insertMany(Array.from({ length: 10 }, (_, sku) => ({ sku, price: sku + 2 })))
  for (const dir of [1, -1]) {
    const cursor = c.find({ sku: { $in: [1, 5, 3, 1, 7] } }, { projection }).sort({ sku: dir })
    const plan = await cursor.explain('executionStats')
    assert.equal(plan.totalKeysExamined, 8)
    assert.equal(plan.totalDocsExamined, 0)
    assert.deepEqual(
      (await cursor.toArray()).map((d) => d.price),
      dir === 1 ? [3, 5, 7, 9] : [9, 7, 5, 3],
    )
    const limit = c
      .find({ sku: { $in: [1, 3, 5, 7] } }, { projection })
      .sort({ sku: dir })
      .limit(2)
    assert.equal((await limit.explain('executionStats')).totalKeysExamined, 3)
  }
})

test('covering index wins an equal-cost choice and fetches after a drop or when required by collation', async (t) => {
  const c = collection(t)
  await c.insertMany([
    { sku: 'tea', price: 8 },
    { sku: 'TEA', price: 7 },
  ])
  await c.createIndex({ sku: 1 })
  await c.createIndex({ sku: 1, price: 1 }, { name: 'compound' })
  const query = c.find({ sku: 'tea' }, { projection })
  const plan = await query.explain('executionStats')
  assert.equal(plan.indexName, 'compound')
  assert.equal(plan.covered, true)
  const collation = { locale: 'en', strength: 2 }
  await c.createIndex({ sku: 1, price: 1 }, { name: 'folded', collation })
  const folded = c.find({ sku: 'Tea' }, { projection, collation })
  assert.equal((await folded.explain()).totalDocsExamined, 2)
  await c.dropIndex('compound')
  assert.equal((await c.find({ sku: 'tea' }, { projection }).explain()).totalDocsExamined, 1)
})

test('driver explains index-only pagination and document fetches including empty scans', async (t) => {
  const server = await startServer()
  const client = new MongoClient(server.uri)
  t.after(async () => {
    await client.close()
    await server.close()
  })
  const c = client.db().collection('items')
  await c.insertMany(Array.from({ length: 20 }, (_, i) => ({ _id: i, sku: i % 2, price: i })))
  await c.createIndex({ sku: 1, price: -1 })
  const cursor = c.find({ sku: 1 }, { projection }).sort({ price: 1 }).skip(2).limit(3)
  const { queryPlanner, executionStats } = await cursor.explain('executionStats')
  const chain = []
  for (let stage = queryPlanner.winningPlan; stage; stage = stage.inputStage)
    chain.push(stage.stage)
  assert.deepEqual(chain, ['LIMIT', 'PROJECTION_COVERED', 'SKIP', 'IXSCAN'])
  assert.equal(executionStats.totalDocsExamined, 0)
  assert.equal(executionStats.totalKeysExamined, 5)
  assert.deepEqual(await cursor.toArray(), [{ price: 5 }, { price: 7 }, { price: 9 }])
  const missing = await c.find({ sku: 77 }, { projection: { price: 1 } }).explain('executionStats')
  assert.equal(missing.queryPlanner.winningPlan.stage, 'PROJECTION_SIMPLE')
  assert.equal(missing.queryPlanner.winningPlan.inputStage.stage, 'FETCH')
})

test('pagination skips matching keys once and fetches only the requested page', async (t) => {
  const c = collection(t)
  await c.insertMany(
    Array.from({ length: 30 }, (_, i) => ({
      _id: i,
      tenant: i % 2,
      n: i,
      label: 'n' + i,
      ok: i % 3 === 0,
    })),
  )
  await c.createIndex({ tenant: 1, n: 1 })
  const filter = { tenant: 1, n: { $gte: 5 } }
  const cursor = c.find(filter).sort({ n: 1 }).skip(4).limit(3)
  const plan = await cursor.explain('executionStats')
  assert.equal(plan.skipBeforeFetch, true)
  assert.equal(plan.totalKeysExamined, 7)
  assert.equal(plan.totalDocsExamined, 3)
  assert.deepEqual(
    (await cursor.toArray()).map((d) => d.n),
    [13, 15, 17],
  )
  const pipeline = c.aggregate([
    { $match: filter },
    { $sort: { n: 1 } },
    { $skip: 4 },
    { $limit: 3 },
    { $project: { label: 1, _id: 0 } },
  ])
  assert.deepEqual(await pipeline.toArray(), [{ label: 'n13' }, { label: 'n15' }, { label: 'n17' }])
  assert.equal((await pipeline.explain()).totalDocsExamined, 3)
  const residual = c
    .find({ ...filter, ok: true })
    .sort({ n: 1 })
    .skip(1)
    .limit(2)
  assert.equal((await residual.explain('executionStats')).skipBeforeFetch, undefined)
  assert.deepEqual(
    (await residual.toArray()).map((d) => d.n),
    [15, 21],
  )
  const blocking = c.find(filter).sort({ label: 1 }).skip(2).limit(2)
  const docs = await c
    .find(filter)
    .hint({ $natural: 1 })
    .sort({ label: 1 })
    .skip(2)
    .limit(2)
    .toArray()
  assert.equal((await blocking.explain('executionStats')).skipBeforeFetch, undefined)
  assert.deepEqual(await blocking.toArray(), docs)
})

test('separate array witnesses and overlapping key intervals keep full-scan membership', async (t) => {
  const c = collection(t)
  const rows = Array.from({ length: 50 }, (_, i) => ({
    _id: i,
    tags: [i % 7, (i + 2) % 7],
    state: i % 3,
    price: i,
  }))
  await c.insertMany(rows)
  await c.createIndex({ state: -1, tags: 1, price: -1 })
  for (const tags of [
    { $gt: 4, $lt: 2 },
    { $ne: 2 },
    { $in: [2, 2, 5] },
    { $nin: [2, 5] },
    { $type: 'int' },
  ]) {
    const filter = { state: { $in: [1, 0] }, tags }
    const natural = await c.find(filter).hint({ $natural: 1 }).toArray()
    const indexed = await c.find(filter, { projection }).toArray()
    assert.deepEqual(
      indexed.map((d) => d.price).sort((a, b) => a - b),
      natural.map((d) => d.price),
    )
  }
})
