import assert from 'node:assert/strict'
import { test } from 'node:test'
import { MongoClient } from 'mongodb'
import { MongoDB, Long, Decimal128 } from '../dist/index.js'
import { startServer } from '../dist/server.js'
const spec = { from: 'stock', localField: 'key', foreignField: 'sku', as: 'hits' }
const stage = { $lookup: spec }
const ids = (rows) => rows.map((r) => r.hits.map((x) => x._id).sort((a, b) => a - b))
const stats = (c, steps = [stage], opts = {}) => c.aggregate(steps, opts).explain('executionStats')
async function fixture(t, keys, items) {
  const db = MongoDB.memory()
  t.after(() => db.close())
  const orders = db.collection('orders'),
    stock = db.collection('stock')
  await orders.insertMany(keys.map((key, _id) => ({ _id, ...(key !== undefined && { key }) })))
  await stock.insertMany(items.map((sku, _id) => ({ _id, ...(sku !== undefined && { sku }) })))
  return { db, orders, stock }
}
test('equality joins select a complete, visible index with matching collation', async (t) => {
  const { db, orders, stock } = await fixture(t, ['a', 'A', 'b', null], ['a', 'A', 'B', undefined])
  await stock.createIndex({ sku: 1 }, { name: 'sparse', sparse: true })
  await stock.createIndex({ sku: -1 }, { name: 'partial', partialFilterExpression: { sku: 'a' } })
  await stock.createIndex({ sku: 1, other: -1 }, { hidden: true })
  await stock.createIndex({ other: 1, sku: 1 })
  assert.equal((await stats(orders)).strategy, 'HashJoin')
  assert.deepEqual(ids(await orders.aggregate([stage]).toArray()), [[0], [1], [], [3]])
  const locale = { collation: { locale: 'en', strength: 2 } }
  await stock.createIndex({ sku: 1 }, { name: 'english', ...locale })
  assert.equal((await stats(orders, [stage], locale)).indexName, 'english')
  assert.deepEqual(ids(await orders.aggregate([stage], locale).toArray()), [
    [0, 1],
    [0, 1],
    [2],
    [3],
  ])
  await db.modifyCollection('stock', { index: { name: 'sku_1_other_-1', hidden: false } })
  assert.equal((await stats(orders)).indexName, 'sku_1_other_-1')
  await stock.createIndex({ sku: 1 }, { name: 'simple' })
  await stock.createIndex({ sku: -1 }, { name: 'reverse' })
  assert.equal((await stats(orders)).indexName, 'reverse')
  await stock.dropIndex('reverse')
  assert.equal((await stats(orders)).indexName, 'simple')
})
test('deduplicates multikey record fetches and rechecks array and regex candidates', async (t) => {
  const { orders, stock } = await fixture(
    t,
    [[1, 2, 1], [[1, 2]], [[]], [], null, undefined, /^a/],
    [[1, 2], 1, 2, [[1, 2]], [], [[]], null, undefined, [null], /^a/, 'a'],
  )
  const wanted = [[0, 1, 2], [0, 3], [4, 5], [6, 7, 8], [6, 7, 8], [6, 7, 8], [9]]
  assert.deepEqual(ids(await orders.aggregate([stage]).toArray()), wanted)
  await stock.createIndex({ sku: -1, rank: 1 })
  const p = await stats(orders)
  assert.equal(p.stage, 'EQ_LOOKUP')
  assert.equal(p.strategy, 'IndexedLoopJoin')
  assert.equal(p.inputStage.totalDocsExamined, 7)
  assert.equal(p.totalDocsExamined, 7 + 3 + 3 + 2 + 9 + 1)
  assert.equal(p.totalKeysExamined, 4 + 3 + 2 + 9 + 1)
  assert.deepEqual(ids(await orders.aggregate([stage]).toArray()), wanted)
  assert.deepEqual(
    ids(await orders.aggregate([{ $lookup: { ...spec, pipeline: [] } }]).toArray()),
    wanted,
  )
})
test('hashed probes recheck numeric collisions and preserve exact 64-bit boundaries', async (t) => {
  const max = Long.MAX_VALUE
  const { orders, stock } = await fixture(
    t,
    [1.25, 1.5, max],
    [1.25, 1.5, 1.9, max, Decimal128.fromString(max.toString()), Number(max)],
  )
  await stock.createIndex({ sku: 'hashed' })
  const p = await stats(orders)
  assert.equal(p.indexName, 'sku_hashed')
  assert(p.totalKeysExamined >= 8)
  assert.deepEqual(ids(await orders.aggregate([stage]).toArray()), [[0], [1], [3, 4]])
})
test('hash and nested loops count foreign reads and missing collections return empty arrays', async (t) => {
  const { orders, stock } = await fixture(t, [1, 2, 3], [2, 3, 4, 5])
  for (const [disk, strategy, examined] of [
    [true, 'HashJoin', 7],
    [false, 'NestedLoopJoin', 15],
  ]) {
    const opts = { allowDiskUse: disk }
    const p = await stats(orders, [stage], opts)
    assert.equal(p.strategy, strategy)
    assert.equal(p.totalDocsExamined, examined)
    assert.equal(p.totalKeysExamined, 0)
    assert.deepEqual(ids(await orders.aggregate([stage], opts).toArray()), [[], [0], [1]])
  }
  const {
    queryExecStats: { collectionScans },
  } = await stock.aggregate([{ $collStats: { queryExecStats: {} } }]).next()
  assert.equal(Number(collectionScans.total), 2)
  assert.equal(Number(collectionScans.nonTailable), 0)
  assert.throws(() => orders.aggregate([stage], { allowDiskUse: 'true' }), { code: 14 })
  await stock.drop()
  assert.equal((await stats(orders)).strategy, 'NonExistentForeignCollection')
  assert.deepEqual(ids(await orders.aggregate([stage]).toArray()), [[], [], []])
})
test('a paged join probes only selected outer rows and records a single index access', async (t) => {
  const { orders, stock } = await fixture(t, [1, 2, 3, 4], [4, 3, 2, 1])
  await stock.createIndex({ sku: 1 })
  const steps = [stage, { $sort: { _id: -1 } }, { $skip: 1 }, { $limit: 2 }]
  const p = await stats(orders, steps)
  assert.equal(p.totalKeysExamined - p.inputStage.totalKeysExamined, 2)
  assert.equal(p.totalDocsExamined - p.inputStage.totalDocsExamined, 2)
  const usage = async () =>
    Number(
      (await stock.aggregate([{ $indexStats: {} }, { $match: { name: 'sku_1' } }]).next()).accesses
        .ops,
    )
  assert.equal(await usage(), 0)
  assert.deepEqual(ids(await orders.aggregate(steps).toArray()), [[1], [2]])
  assert.equal(await usage(), 1)
  const dependent = [stage, { $sort: { 'hits._id': 1 } }, { $limit: 2 }]
  assert.deepEqual(ids(await orders.aggregate(dependent).toArray()), [[0], [1]])
  assert.equal((await stats(orders, dependent)).totalDocsExamined, 8)
})
test('the driver reports chained joins and distinguishes cursor rows from pipeline output', async (t) => {
  const server = await startServer()
  const client = new MongoClient(server.uri)
  t.after(async () => {
    await client.close()
    await server.close()
  })
  const db = client.db('shop'),
    orders = db.collection('orders')
  await orders.insertMany([
    { _id: 1, key: 'a' },
    { _id: 2, key: 'b' },
    { _id: 3, key: 'c' },
  ])
  await db.collection('stock').insertMany([
    { _id: 1, sku: 'a' },
    { _id: 2, sku: 'c' },
  ])
  await db.collection('stock').createIndex({ sku: 1 })
  const steps = [stage, { $lookup: { ...spec, as: 'again' } }, { $match: { 'hits._id': 2 } }]
  const result = await orders.aggregate(steps).explain('executionStats')
  const [{ $cursor: cursor }, filter] = result.stages
  const root = cursor.queryPlanner.winningPlan.queryPlan
  assert.equal(root.foreignCollection, 'shop.stock')
  assert.equal(root.strategy, 'IndexedLoopJoin')
  assert.deepEqual(root.indexKeyPattern, { sku: 1 })
  assert.equal(root.inputStage.stage, 'EQ_LOOKUP')
  assert.equal(root.inputStage.inputStage.stage, 'COLLSCAN')
  assert.equal(cursor.executionStats.totalDocsExamined, 7)
  assert.equal(cursor.executionStats.totalKeysExamined, 4)
  assert.equal(cursor.executionStats.nReturned, 3)
  assert.equal(filter.nReturned, 1)
  const page = await orders
    .aggregate([stage, { $skip: 1 }, { $limit: 1 }])
    .explain('executionStats')
  assert.equal(page.executionStats.nReturned, 1)
  assert.equal(page.queryPlanner.winningPlan.queryPlan.inputStage.stage, 'LIMIT')
  const planner = await orders.aggregate([stage]).explain('queryPlanner')
  assert.equal(planner.explainVersion, '2')
  assert(!('executionStats' in planner))
  const classic = await orders.aggregate([stage, { $unwind: '$hits' }]).explain('executionStats')
  assert.equal(classic.stages.length, 2)
  assert.deepEqual(classic.stages[1].$lookup.unwinding, { preserveNullAndEmptyArrays: false })
  assert.equal(classic.stages[1].nReturned, 2)
  assert.deepEqual(classic.stages[1].indexesUsed, ['sku_1'])
})

test('the planner splits conjunctions and retains disjunctions over the join result', async (t) => {
  const { orders, stock } = await fixture(t, [1, 2, 3, 4], [1, 2, 3, 4])
  await orders.createIndex({ key: 1 })
  await stock.createIndex({ sku: 1 })
  const joint = [stage, { $match: { $and: [{ key: { $gt: 2 } }, { 'hits.sku': 3 }] } }]
  const p = await stats(orders, joint)
  assert.equal(p.inputStage.indexName, 'key_1')
  assert.equal(p.totalDocsExamined, 4)
  assert.equal(p.totalKeysExamined, 4)
  assert.equal(p.joinReturned, 2)
  assert.equal(p.nReturned, 1)
  assert.deepEqual(ids(await orders.aggregate(joint).toArray()), [[2]])
  const mixed = [stage, { $match: { $or: [{ key: 1 }, { 'hits.sku': 4 }] } }]
  assert.deepEqual(ids(await orders.aggregate(mixed).toArray()), [[0], [3]])
  assert.equal((await stats(orders, mixed)).totalDocsExamined, 8)
  const rooted = [stage, { $match: { $expr: { $eq: ['$$ROOT.hits.sku', [3]] } } }]
  assert.deepEqual(ids(await orders.aggregate(rooted).toArray()), [[2]])
  assert.equal((await stats(orders, rooted)).totalDocsExamined, 8)
})
test('a missing outer collection returns EOF while an empty one can build a hash table', async (t) => {
  const db = MongoDB.memory()
  t.after(() => db.close())
  const stock = db.collection('stock'),
    orders = db.collection('orders')
  await stock.insertOne({ sku: 1 })
  const absent = await stats(orders)
  assert.equal(absent.stage, 'EOF')
  assert.equal(absent.totalDocsExamined, 0)
  await db.createCollection('orders')
  const empty = await stats(orders)
  assert.equal(empty.strategy, 'HashJoin')
  assert.equal(empty.totalDocsExamined, 1)
  assert.equal(empty.nReturned, 0)
})
