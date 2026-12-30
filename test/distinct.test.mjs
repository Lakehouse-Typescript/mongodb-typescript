import assert from 'node:assert/strict'
import { test } from 'node:test'
import { MongoClient } from 'mongodb'
import { MongoDB, Long, Double, Decimal128, serialize } from '../dist/index.js'
import { addIndex, store, table } from '../dist/indexes/indexes.js'
import { distinctQuery } from '../dist/commands/distinct.js'
import { startServer } from '../dist/server.js'

function fixture(t) {
  const db = MongoDB.memory()
  t.after(() => db.close())
  return db
}

test('distinct seeks once per leading value and bypasses duplicate records and trailing keys', () => {
  const data = table()
  addIndex(data, { group: -1, sequence: 1 }, { name: 'by_group' })
  for (let i = 0; i < 600; i++) store(data, { _id: i, group: i % 3, sequence: Math.floor(i / 6) })
  const index = data.indexes.get('by_group')
  const seek = index.buckets.seek.bind(index.buckets)
  let seeks = 0
  index.buckets.seek = (position) => {
    seeks++
    return seek(position)
  }
  index.buckets.range = () => assert.fail('walked every secondary key')
  data.docs.get = () => assert.fail('read a document')
  data.docs.range = () => assert.fail('scanned the document store')
  const result = distinctQuery(new Map([['items', data]]), 'items', 'group', {})
  assert.deepEqual(result.values, [0, 1, 2])
  assert.equal(seeks, 4)
  assert.equal(result.plan.totalKeysExamined, 3)
  assert.equal(result.plan.totalDocsExamined, 0)
  assert.equal(result.plan.stage, 'DISTINCT_SCAN')
})

test('compound distinct separates prefix groups and seeks to a qualifying suffix before advancing', async (t) => {
  const c = fixture(t).collection('items')
  await c.insertMany(
    Array.from({ length: 120 }, (_, i) => ({
      _id: i,
      g: i % 4,
      x: Math.floor(i / 4) % 5,
      n: i % 3,
    })),
  )
  await c.createIndex({ g: 1, x: -1, n: 1 })
  const filter = { g: { $in: [0, 2] } }
  const plan = await c.explainDistinct('x', filter)
  assert.equal(plan.nReturned, 10)
  assert.equal(plan.totalKeysExamined, 12)
  assert.equal(plan.totalDocsExamined, 0)
  assert.deepEqual(await c.distinct('x', filter), [0, 1, 2, 3, 4])
  const suffix = await c.explainDistinct('x', { g: 1, n: 1 })
  assert.equal(suffix.totalKeysExamined, 11)
  assert.equal(suffix.nReturned, 5)
  assert.deepEqual(await c.distinct('x', { g: 1, n: 1 }), [0, 1, 2, 3, 4])
  assert.equal((await c.explainDistinct('x')).stage, 'COLLSCAN')
})

test('numeric subpaths select array positions and dotted paths expand terminal arrays once', async (t) => {
  const c = fixture(t).collection('items')
  await c.insertMany([
    { x: [{ a: [1, 2] }, { a: [2, 3] }] },
    { x: [{ a: [[1], [2]] }] },
    { x: [[{ a: 5 }]] },
  ])
  assert.deepEqual(await c.distinct('x.a'), [1, 2, 3, [1], [2]])
  assert.deepEqual(await c.distinct('x.0.a'), [1, 2, 5, [1], [2]])
  assert.deepEqual(await c.distinct('x.a.0'), [1, 2])
  const p = fixture(t).collection('positions')
  await p.insertMany([{ x: [1, 2] }, { x: [1, 3] }, { x: [4, 2] }, {}])
  await p.createIndex({ 'x.0': 1 })
  assert.deepEqual(await p.distinct('x.0'), [1, 4])
  assert.equal((await p.explainDistinct('x.0')).totalDocsExamined, 3)
})

test('matching an indexed array element returns the other values on the same documents', async (t) => {
  const c = fixture(t).collection('items')
  await c.insertMany([{ x: [1, 2] }, { x: [2, 3] }, { x: [3, 4] }, { x: [] }, {}, { x: [[8, 9]] }])
  await c.createIndex({ x: 1 })
  assert.deepEqual(await c.distinct('x'), [undefined, null, 1, 2, 3, 4, 8, 9])
  assert.deepEqual(await c.distinct('x', {}, { hint: { $natural: 1 } }), [1, 2, 3, 4, [8, 9]])
  assert.deepEqual(await c.distinct('x', { x: 2 }), [1, 2, 3])
  const plan = await c.explainDistinct('x', { x: 2 })
  assert.equal(plan.stage, 'IXSCAN')
  assert.equal(plan.totalDocsExamined, 2)
})

test('collation, sparse indexes, partial filters and hidden indexes affect distinct selection', async (t) => {
  const db = fixture(t)
  const c = db.collection('items')
  await c.insertMany([{ x: 'A' }, { x: 'a' }, { x: 'B' }, { x: 'b' }])
  const collation = { locale: 'en', strength: 2 }
  await c.createIndex({ x: 1 }, { collation })
  assert.deepEqual(await c.distinct('x', {}, { collation }), ['A', 'B'])
  assert.equal((await c.explainDistinct('x', {}, { collation })).totalDocsExamined, 2)
  assert.equal((await c.explainDistinct('x')).stage, 'COLLSCAN')
  await c.dropIndex('x_1')
  await c.createIndex({ x: 1 }, { partialFilterExpression: { x: { $gte: 'B' } } })
  assert.equal((await c.explainDistinct('x')).stage, 'COLLSCAN')
  assert.equal((await c.explainDistinct('x', { x: 'a' })).stage, 'DISTINCT_SCAN')
  await c.dropIndex('x_1')
  await c.insertOne({})
  await c.createIndex({ x: 1 }, { sparse: true })
  assert.deepEqual(await c.distinct('x'), ['A', 'B', 'a', 'b'])
  await db.modifyCollection('items', { index: { name: 'x_1', hidden: true } })
  assert.equal((await c.explainDistinct('x')).stage, 'COLLSCAN')
  await assert.rejects(c.distinct('x', {}, { hint: 'x_1' }), { code: 2 })
})

test('a distinct bucket preserves the first live BSON type across deletion and restore', async (t) => {
  let saved
  const storage = {
    load: async () => saved,
    save: async (bytes) => {
      saved = bytes
    },
  }
  let db = await MongoDB.open({ storage })
  t.after(() => db.close())
  const c = db.collection('numbers')
  await c.insertMany(
    [Long.ONE, new Double(1), Decimal128.fromString('1.00')].map((x, _id) => ({ _id, x })),
  )
  await c.createIndex({ x: 1 })
  assert.deepEqual(serialize({ v: await c.distinct('x') }), serialize({ v: [Long.ONE] }))
  await c.deleteOne({ _id: 0 })
  await db.close()
  db = await MongoDB.open({ storage })
  const values = await db.collection('numbers').distinct('x')
  assert.deepEqual(serialize({ v: values }), serialize({ v: [new Double(1)] }))
})

test('view, transaction and validation paths use the collection read snapshot', async (t) => {
  const db = fixture(t)
  const c = db.collection('items')
  await c.insertMany([{ x: 1 }, { x: 2 }, { x: 2 }])
  await c.createIndex({ x: 1 })
  const view = await db.createCollection('visible', {
    viewOn: 'items',
    pipeline: [{ $match: { x: 2 } }],
  })
  assert.deepEqual(await view.distinct('x'), [2])
  await db.transaction(async (tx) => {
    const items = tx.collection('items')
    await items.insertOne({ x: 3 })
    assert.deepEqual(await items.distinct('x'), [1, 2, 3])
  })
  assert.deepEqual(await c.distinct('x'), [1, 2, 3])
  for (const [key, code] of [
    ['', 40352],
    ['a.', 40353],
    ['a..b', 15998],
    ['a.$.b', 31394],
    ['a.$bad', 16410],
    ['a\0b', 31032],
    [null, 40414],
    [2, 14],
  ])
    await assert.rejects(c.distinct(key), { code })
  assert.equal((await db.collection('missing').explainDistinct('x')).stage, 'EOF')
})

test('the official driver receives distinct explain stages, BSON undefined and null separately', async (t) => {
  const server = await startServer()
  const client = new MongoClient(server.uri)
  t.after(async () => {
    await client.close()
    await server.close()
  })
  const c = client.db().collection('items')
  await c.insertMany([{ x: [] }, {}, { x: null }, { x: [2, 1] }, { x: [2, 3] }])
  await c.createIndex({ x: 1 })
  assert.deepEqual(await c.distinct('x'), [undefined, null, 1, 2, 3])
  const exp = await c.distinct('x', {}, { explain: 'executionStats' })
  const plan = exp.queryPlanner.winningPlan
  assert.equal(plan.stage, 'PROJECTION_COVERED')
  assert.deepEqual(plan.transformBy, { _id: 0, x: 1 })
  assert.equal(plan.inputStage.stage, 'DISTINCT_SCAN')
  assert.equal(exp.executionStats.totalKeysExamined, 5)
  assert.equal(exp.executionStats.totalDocsExamined, 0)
  assert.deepEqual(await c.distinct('x', { x: 2 }), [1, 2, 3])
})

test('a scalar group can seek unique prefixes while arrays and sparse keys retain group semantics', async (t) => {
  const c = fixture(t).collection('items')
  await c.insertMany(Array.from({ length: 600 }, (_, i) => ({ _id: i, n: i % 4 })))
  await c.insertMany([{ _id: 600 }, { _id: 601, n: null }])
  await c.createIndex({ n: 1, _id: 1 })
  const group = { $group: { _id: '$n' } }
  const cursor = c.aggregate([group])
  const plan = await cursor.explain('executionStats')
  assert.equal(plan.stage, 'DISTINCT_SCAN')
  assert.equal(plan.totalDocsExamined, 0)
  assert.equal(plan.totalKeysExamined, 5)
  assert.deepEqual(
    (await cursor.toArray()).map((row) => row._id),
    [null, 0, 1, 2, 3],
  )
  for (const n of [
    { $gt: 1 },
    { $lt: 1 },
    null,
    { $in: [0, 3] },
    { $in: [] },
    { $gt: 3, $lt: 2 },
    { $ne: 2 },
    { $exists: true },
  ]) {
    const stages = [{ $match: { n } }, group, { $sort: { _id: 1 } }]
    assert.deepEqual(
      await c.aggregate(stages).toArray(),
      await c.aggregate(stages, { hint: { $natural: 1 } }).toArray(),
    )
  }
  await c.insertOne({ _id: 602, n: [1, 2] })
  assert.notEqual((await c.aggregate([group]).explain()).stage, 'DISTINCT_SCAN')
  assert.deepEqual(
    (await c.aggregate([group, { $sort: { _id: 1 } }]).toArray()).find((d) => Array.isArray(d._id)),
    { _id: [1, 2] },
  )
  await c.createIndex({ missing: 1 }, { sparse: true })
  assert.deepEqual(await c.aggregate([{ $group: { _id: '$missing' } }]).toArray(), [{ _id: null }])
})
