import assert from 'node:assert/strict'
import { test } from 'node:test'
import { MongoClient } from 'mongodb'
import { MongoDB, Long, Double, Decimal128 } from '../dist/index.js'
import { addIndex, store, table } from '../dist/indexes/indexes.js'
import { countQuery, countPrefix } from '../dist/commands/count.js'
import { TreeMap } from '../dist/storage/tree.js'
import { startServer } from '../dist/server.js'

function fixture(t) {
  const db = MongoDB.memory()
  t.after(() => db.close())
  return db
}

test('range counts use subtree record totals instead of walking duplicate keys or records', () => {
  const data = table()
  addIndex(data, { g: 1, n: -1 }, { name: 'by_group' })
  for (let i = 0; i < 4096; i++) store(data, { _id: i, g: i % 2, n: Math.floor(i / 8) })
  const state = new Map([['items', data]])
  const filter = { g: 1, n: { $gte: 64, $lt: 256 } }
  const index = data.indexes.get('by_group')
  const rank = index.buckets.rangeSize.bind(index.buckets)
  let comparisons = 0
  index.buckets.rangeSize = (position, weighted) =>
    rank((key) => {
      comparisons++
      return position(key)
    }, weighted)
  index.buckets.range = () => assert.fail('walked every key')
  data.docs.get = () => assert.fail('fetched a document')
  data.docs.range = () => assert.fail('scanned documents')
  const plan = countQuery(state, 'items', filter)
  assert.equal(plan.nCounted, 768)
  assert.equal(plan.totalKeysExamined, 769)
  assert.equal(plan.totalDocsExamined, 0)
  assert.equal(plan.stage, 'COUNT_SCAN')
  assert.ok(comparisons > 0 && comparisons < 80)
  const { rows } = countPrefix(
    data,
    [{ $match: filter }, { $skip: 4 }, { $limit: 7 }, { $count: 'n' }],
    {},
    {},
  )
  assert.deepEqual(rows, [{ n: 7 }])
  assert.equal(countQuery(state, 'items', {}).stage, 'RECORD_STORE_FAST_COUNT')
})

test('weighted ranks survive rotations, replacements, removals and snapshot forks', () => {
  const tree = new TreeMap((a, b) => a - b)
  const expected = new Map()
  for (let i = 0; i < 500; i++) {
    const k = (i * 103) % 137
    const n = (i % 9) + 1
    tree.set(k, n, n)
    expected.set(k, n)
    if (i % 3 === 0) {
      tree.delete(i % 137)
      expected.delete(i % 137)
    }
    const low = i % 57,
      high = low + 64
    const locate = (v) => (v < low ? -1 : v >= high ? 1 : 0)
    const matches = [...expected].filter(([key]) => locate(key) === 0)
    assert.equal(tree.rangeSize(locate), matches.length)
    assert.equal(
      tree.rangeSize(locate, true),
      matches.reduce((n, [, weight]) => n + weight, 0),
    )
  }
  const fork = tree.fork()
  const total = tree.rangeSize(() => 0, true)
  for (const [k] of fork) fork.delete(k)
  assert.equal(
    tree.rangeSize(() => 0, true),
    total,
  )
  assert.equal(
    fork.rangeSize(() => 0, true),
    0,
  )
})

test('updates, deletes, abort, commit and reopen preserve weighted index counts', async (t) => {
  let saved
  const storage = {
    load: async () => saved,
    save: async (bytes) => {
      saved = bytes
    },
  }
  let db = await MongoDB.open({ storage })
  t.after(() => db.close())
  const c = db.collection('items')
  await c.insertMany(Array.from({ length: 120 }, (_, i) => ({ _id: i, x: i % 12 })))
  await c.createIndex({ x: 1 })
  const query = { x: { $gte: 2, $lte: 5 } }
  assert.equal(await c.count(query), 40)
  await c.updateMany({ x: 4 }, { $set: { x: 5 } })
  await c.deleteMany({ x: 3 })
  await c.updateOne({ x: 2 }, { $set: { x: 10 } })
  assert.equal(await c.count(query), 29)
  await assert.rejects(
    db.transaction(async (tx) => {
      const inner = tx.collection('items')
      await inner.deleteMany({ x: 5 })
      assert.equal(await inner.countDocuments(query), 9)
      throw Error('rollback')
    }),
    /rollback/,
  )
  assert.equal(await c.countDocuments(query), 29)
  await db.transaction(async (tx) => {
    const inner = tx.collection('items')
    await inner.insertMany([{ x: 4 }, { x: 2 }])
    assert.equal(await inner.count(query), 31)
  })
  await db.close()
  db = await MongoDB.open({ storage })
  const restored = db.collection('items')
  assert.equal(await restored.count(query), 31)
  assert.equal(await restored.countDocuments(query), 31)
  assert.equal((await restored.explainCount(query)).totalDocsExamined, 0)
})

test('counts separate legacy skip and limit rules from aggregation pagination', async (t) => {
  const c = fixture(t).collection('items')
  await c.insertMany(Array.from({ length: 9 }, (_, x) => ({ x })))
  await c.createIndex({ x: 1 })
  assert.equal(await c.count({}, { skip: 2.8, limit: -4 }), 4)
  assert.equal(await c.count({}, { limit: 0 }), 9)
  assert.equal((await c.explainCount({}, { skip: 42 })).nSkipped, 42)
  const plan = await c.explainCount({ x: { $gt: 5 } }, { skip: 42 })
  assert.equal(plan.nCounted, 0)
  assert.equal(plan.nSkipped, 3)
  assert.equal(plan.totalKeysExamined, 4)
  for (const [opts, code] of [
    [{ limit: null }, 2],
    [{ limit: 1.5 }, 9],
    [{ skip: '2' }, 14],
    [{ skip: -2 }, 2],
    [{ hint: 'bad' }, 2],
  ])
    await assert.rejects(c.count({}, opts), { code })
  for (const [opts, code] of [
    [{ limit: 0 }, 15958],
    [{ limit: -1 }, 5107201],
    [{ skip: 0.1 }, 5107200],
  ])
    await assert.rejects(c.countDocuments({}, opts), { code })
  assert.equal(await c.countDocuments({}, { skip: 3, limit: 4 }), 4)
})

test('multikey counts deduplicate across values and branches before applying a page', async (t) => {
  const c = fixture(t).collection('items')
  await c.insertMany([
    { a: [1, 1, 2], b: 1 },
    { a: [], b: 1 },
    { a: [null, 2] },
    { a: null },
    {},
    { a: [0, 3] },
  ])
  await c.createIndex({ a: 1 })
  await c.createIndex({ b: 1 })
  assert.equal(await c.count({ a: null }), 3)
  assert.equal(await c.count({ a: { $in: [1, 2, null] } }), 4)
  assert.equal(await c.count({ a: { $gt: 1, $lt: 2 } }), 2)
  const query = { $or: [{ a: { $gte: 1 } }, { b: 1 }] }
  const plan = await c.explainCount(query)
  assert.equal(plan.stage, 'OR')
  assert.equal(plan.nCounted, 4)
  assert.equal(plan.totalDocsExamined, 0)
  assert.equal(plan.dupsDropped, 1)
  assert.equal(await c.countDocuments(query, { skip: 2, limit: 3 }), 2)
  assert.equal(
    (await c.explainCount({ a: { $elemMatch: { $gt: 1, $lt: 3 } } })).totalDocsExamined,
    2,
  )
})

test('count grouping keeps BSON types, downstream stages, output and validation intact', async (t) => {
  const db = fixture(t)
  const c = db.collection('items')
  await c.insertMany([Long.ONE, new Double(1), Decimal128.fromString('1.0'), 1].map((x) => ({ x })))
  await c.createIndex({ x: 1 })
  assert.equal(await c.count({ x: 1 }), 4)
  assert.equal(await c.count({ x: { $type: 'int' } }), 1)
  const stages = [
    { $match: { x: 1 } },
    { $group: { _id: null, total: { $sum: 1 }, rows: { $count: {} } } },
    { $set: { next: { $add: ['$total', 1] } } },
  ]
  assert.deepEqual(await c.aggregate(stages).next(), { _id: null, total: 4, rows: 4, next: 5 })
  assert.deepEqual(await c.aggregate([{ $match: { x: 2 } }, { $count: 'n' }]).toArray(), [])
  await c.aggregate([{ $count: 'total' }, { $out: 'summary' }]).toArray()
  assert.equal((await db.collection('summary').findOne()).total, 4)
  await assert.rejects(c.aggregate([{ $count: '_id' }]).next(), { code: 15948 })
  await assert.rejects(c.aggregate([{ $count: 'x.y' }]).next(), { code: 40160 })
  await assert.rejects(c.aggregate([{ $group: { _id: 1, n: { $count: 1 } } }]).next(), { code: 14 })
  const view = await db.createCollection('visible', { viewOn: 'items', pipeline: [{ $limit: 2 }] })
  assert.equal(await view.count({ x: 1 }, { skip: 1 }), 1)
  assert.equal(await view.countDocuments({ x: 1 }), 2)
})

test('driver reports COUNT, COUNT_SCAN, group pagination, and aggregate count projection', async (t) => {
  const server = await startServer()
  const client = new MongoClient(server.uri)
  t.after(async () => {
    await client.close()
    await server.close()
  })
  const db = client.db()
  const c = db.collection('items')
  await c.insertMany(Array.from({ length: 20 }, (_, i) => ({ x: i % 5 })))
  await c.createIndex({ x: -1 })
  const query = { x: { $gt: 1, $lte: 3 } }
  assert.equal(await c.count(query, { skip: 2, limit: -3 }), 3)
  assert.equal(await c.countDocuments(query, { skip: 2 }), 6)
  assert.equal(await c.estimatedDocumentCount(), 20)
  const exp = await db.command({
    explain: { count: 'items', query, skip: 2, limit: 3 },
    verbosity: 'executionStats',
  })
  const root = exp.queryPlanner.winningPlan
  assert.equal(root.stage, 'COUNT')
  assert.equal(root.inputStage.stage, 'COUNT_SCAN')
  assert.deepEqual(root.inputStage.indexBounds, {
    startKey: { x: 3 },
    startKeyInclusive: true,
    endKey: { x: 1 },
    endKeyInclusive: false,
  })
  assert.equal(exp.executionStats.totalKeysExamined, 5)
  assert.equal(exp.executionStats.executionStages.nCounted, 3)
  assert.equal(exp.executionStats.executionStages.nSkipped, 2)
  const agg = await c
    .aggregate([{ $match: query }, { $skip: 1 }, { $limit: 2 }, { $count: 'n' }])
    .explain('executionStats')
  const group = agg.stages[0].$cursor.queryPlanner.winningPlan.queryPlan
  assert.equal(group.stage, 'GROUP')
  assert.equal(group.inputStage.stage, 'LIMIT')
  assert.equal(group.inputStage.inputStage.stage, 'SKIP')
  assert.equal(group.inputStage.inputStage.inputStage.stage, 'IXSCAN')
  assert.deepEqual(agg.stages[1].$project, { n: true, _id: false })
  await assert.rejects(c.countDocuments({}, { limit: 0 }), { code: 15958 })
})

test('driver transaction counts read pending writes through aggregation', async (t) => {
  const server = await startServer({ transactions: true })
  const client = new MongoClient(server.uri)
  const session = client.startSession()
  t.after(async () => {
    await session.endSession()
    await client.close()
    await server.close()
  })
  const c = client.db().collection('items')
  await c.insertOne({ g: 1 })
  await c.createIndex({ g: 1 })
  session.startTransaction()
  await c.insertOne({ g: 1 }, { session })
  assert.equal(await c.countDocuments({ g: 1 }, { session }), 2)
  assert.equal(await c.countDocuments({ g: 1 }), 1)
  await session.abortTransaction()
  for (const run of [() => c.count({}, { session }), () => c.estimatedDocumentCount({ session })]) {
    session.startTransaction()
    await assert.rejects(run(), { code: 263 })
    await session.abortTransaction()
  }
})
