import { test } from 'node:test'
import assert from 'node:assert/strict'
import { MongoClient, Long as DriverLong } from 'mongodb'
import { MongoDB, MinKey, MaxKey, Long, Decimal128 } from '../dist/index.js'
import { startServer } from '../dist/server.js'

function database(t) {
  const db = MongoDB.memory()
  t.after(() => db.close())
  return db
}
const ids = async (cur) => (await cur.toArray()).map((d) => d._id)
const values = [
  new MinKey(),
  undefined,
  null,
  -2,
  1,
  2,
  'A',
  'b',
  { a: 1 },
  false,
  new Date(12),
  new MaxKey(),
]
async function fixture(t, key = { k: 1 }, options = {}) {
  const c = database(t).collection('mixed')
  await c.insertMany(values.map((k, _id) => ({ _id, g: 1, ...(k === undefined ? {} : { k }) })))
  await c.createIndex(key, options)
  return c
}

test('expression ranges cross BSON types and query comparisons stay type bracketed', async (t) => {
  const x = await fixture(t)
  assert.deepEqual(await ids(x.find({ k: { $gt: 1 } })), [5])
  const q = { $expr: { $lt: [{ $add: ['$$start', 1] }, '$$ROOT.k'] } }
  const opts = { let: { start: 0 } }
  const expected = [5, 6, 7, 8, 9, 10, 11]
  assert.deepEqual(await ids(x.find(q, opts)), expected)
  const stats = await x.find(q, opts).explain('executionStats')
  assert.deepEqual(stats.indexBounds, { k: ['(1, MaxKey]'] })
  assert.equal(stats.totalKeysExamined, expected.length)
  assert.equal(stats.totalDocsExamined, expected.length)
  assert.equal(await x.countDocuments(q, opts), expected.length)
  assert.equal((await x.explainCount(q, opts)).totalKeysExamined, expected.length)
  assert.deepEqual(await ids(x.aggregate([{ $match: q }], opts)), expected)
  assert.equal(
    (await x.explainUpdate(q, { $set: { flag: true } }, { ...opts, multi: true })).nWouldModify,
    expected.length,
  )
  assert.equal((await x.deleteMany(q, opts)).deletedCount, expected.length)
  assert.deepEqual(await ids(x.find()), [0, 1, 2, 3, 4])
})

test('a missing field shares a null index key and is checked after fetch', async (t) => {
  const x = await fixture(t)
  for (const [op, expected, count] of [
    ['$lt', [0, 1], 3],
    ['$lte', [0, 1, 2], 3],
    ['$eq', [2], 2],
  ]) {
    const q = { $expr: { [op]: ['$k', null] } }
    const stats = await x.find(q).explain('executionStats')
    assert.equal(stats.totalDocsExamined, count)
    assert.equal(stats.totalKeysExamined, count)
    assert.deepEqual(await ids(x.find(q)), expected)
  }
  const all = { $expr: { $gte: ['$k', new MinKey()] } }
  assert.equal(await x.count(all), 12)
  assert.equal(await x.countDocuments(all), 11)
  assert.equal(
    (await x.aggregate([{ $match: all }, { $group: { _id: 1, ids: { $push: '$_id' } } }]).next())
      .ids.length,
    11,
  )
  const miss = { $expr: { $lt: ['$k', '$$unbound'] } }
  const options = { let: { unbound: '$$REMOVE' } }
  assert.equal((await x.find(miss, options).explain()).stage, 'COLLSCAN')
  assert.deepEqual(await ids(x.find(miss, options)), [0])
  assert.equal(await x.countDocuments(miss, options), 0)
})

test('compound expression intervals intersect, split and resume in index order', async (t) => {
  const x = await fixture(t, { g: 1, k: -1 })
  const q = {
    g: 1,
    $expr: { $and: [{ $gt: ['$k', -2] }, { $lte: ['$k', 'A'] }, { $lt: ['$k', 'b'] }] },
  }
  const stats = await x.find(q).explain('executionStats')
  assert.deepEqual(stats.indexBounds, { g: ['[1, 1]'], k: ['["A", -2)'] })
  assert.equal(stats.totalDocsExamined, 3)
  assert.deepEqual(await ids(x.find(q).batchSize(1)), [6, 5, 4])
  const reverse = x.find(q).sort({ k: 1 }).limit(2)
  assert.deepEqual((await reverse.explain('executionStats')).indexBounds.k, ['(-2, "A"]'])
  assert.deepEqual(await ids(reverse), [4, 5])
  const empty = { g: 1, $expr: { $and: [{ $gt: ['$k', 2] }, { $lte: ['$k', 2] }] } }
  const none = await x.find(empty).explain('executionStats')
  assert.equal(none.totalKeysExamined, 0)
  assert.deepEqual(none.indexBounds, { g: ['[1, 1]'], k: [] })
  const disjoint = { g: 1, $expr: { $or: [{ $lt: ['$k', -2] }, { $gt: ['$k', 'b'] }] } }
  const branches = await x.find(disjoint).explain('executionStats')
  assert.equal(branches.stage, 'OR')
  assert.equal(branches.totalKeysExamined, 7)
  assert.equal(branches.inputStages.length, 2)
  assert.deepEqual(await ids(x.find(disjoint).batchSize(1)), [11, 10, 9, 8, 1, 2, 0])
})

test('row-dependent comparisons and multikey or sparse fields retain full-scan semantics', async (t) => {
  const x = await fixture(t)
  for (const expr of [
    { $eq: ['$k', '$_id'] },
    { $eq: ['$k', { $ifNull: [{ $getField: 'k' }, 9] }] },
    { $or: [{ $gt: ['$k', 2] }, { $eq: ['$g', 1] }] },
    { $gte: ['$k', [1]] },
  ]) {
    const q = { $expr: expr }
    assert.equal((await x.find(q).explain()).stage, 'COLLSCAN')
    assert.deepEqual(await ids(x.find(q)), await ids(x.find(q).hint({ $natural: 1 })))
  }
  const sparse = await fixture(t, { k: 1 }, { sparse: true })
  const q = { $expr: { $lt: ['$k', 2] } }
  assert.equal((await sparse.find(q).explain()).stage, 'COLLSCAN')
  assert.deepEqual(await ids(sparse.find(q)), [0, 1, 2, 3, 4])
  await x.insertOne({ _id: 20, k: [1, 5] })
  const array = { $expr: { $gt: ['$k', 20] } }
  assert.equal((await x.find(array).explain()).stage, 'COLLSCAN')
  assert.deepEqual(await ids(x.find(array)), [6, 7, 8, 9, 10, 11, 20])
})

test('ranges preserve exact integer boundaries, decimal values and collation', async (t) => {
  const x = database(t).collection('numbers')
  const edge = Long.fromString('9007199254740993')
  await x.insertMany([
    { _id: 1, k: 9007199254740992 },
    { _id: 2, k: edge },
    { _id: 3, k: Decimal128.fromString('9007199254740993.1') },
  ])
  await x.createIndex({ k: 1 })
  const query = { $expr: { $gt: ['$k', edge] } }
  assert.deepEqual(await ids(x.find(query)), [3])
  assert.equal((await x.find(query).explain()).totalDocsExamined, 1)
  const collation = { locale: 'en', strength: 2 }
  const words = await fixture(t, { k: 1 }, { collation })
  const filter = { $expr: { $and: [{ $gte: ['$k', 'a'] }, { $lt: ['$k', 'B'] }] } }
  assert.deepEqual(await ids(words.find(filter, { collation })), [6])
  assert.equal((await words.find(filter, { collation }).explain()).totalDocsExamined, 1)
  assert.equal((await words.find(filter).explain()).stage, 'COLLSCAN')
})

async function inventory(db) {
  const stock = db.collection('stock')
  await stock.insertMany([2, 1, 6, 3, 5, 4, 7, 8].map((n) => ({ _id: n, qty: n, item: n % 2 })))
  await stock.createIndex({ item: 1, qty: -1 })
  const orders = db.collection('orders')
  await orders.insertMany([
    { _id: 1, item: 1, min: 3 },
    { _id: 2, item: 0, min: 2 },
    { _id: 3, item: 1, min: 4 },
  ])
  return orders
}
const pipeline = [
  {
    $lookup: {
      from: 'stock',
      as: 'hits',
      localField: 'item',
      foreignField: 'item',
      let: { min: '$min' },
      pipeline: [
        { $match: { $expr: { $gte: ['$qty', '$$min'] } } },
        { $sort: { qty: 1 } },
        { $limit: 2 },
      ],
    },
  },
]

test('correlated lookups bind each outer row and stop after the indexed page', async (t) => {
  const db = database(t)
  const orders = await inventory(db)
  const plan = await orders.aggregate(pipeline).explain('executionStats')
  const [{ executionTimeMillisEstimate, ...usage }] = plan.lookupStats
  assert(executionTimeMillisEstimate >= 0)
  assert.deepEqual(
    [usage],
    [
      {
        stage: 0,
        totalKeysExamined: 6,
        totalDocsExamined: 6,
        collectionScans: 0,
        nReturned: 3,
        indexesUsed: ['item_1_qty_-1'],
      },
    ],
  )
  const out = await orders.aggregate(pipeline).toArray()
  assert.deepEqual(
    out.map((r) => r.hits.map((h) => h.qty)),
    [
      [3, 5],
      [2, 4],
      [5, 7],
    ],
  )
  const index = await db
    .collection('stock')
    .aggregate([{ $indexStats: {} }, { $match: { name: 'item_1_qty_-1' } }])
    .next()
  assert.equal(Number(index.accesses.ops), 6)
  const uncorrelated = [
    {
      $lookup: {
        from: 'stock',
        as: 'hits',
        let: { unused: '$item' },
        pipeline: [{ $match: { $expr: { $eq: ['$_id', 2] } } }],
      },
    },
  ]
  assert.equal(
    (await orders.aggregate(uncorrelated).explain('executionStats')).lookupStats[0]
      .totalDocsExamined,
    1,
  )
})

test('driver lookup counters have BSON int64 types and queryPlanner omits execution metrics', async (t) => {
  const server = await startServer()
  const client = new MongoClient(server.uri, { promoteLongs: false })
  t.after(async () => {
    await client.close()
    await server.close()
  })
  const orders = await inventory(client.db())
  const r = await orders.aggregate(pipeline).explain('executionStats')
  const stage = r.stages[1]
  assert.deepEqual(stage.indexesUsed, ['item_1_qty_-1'])
  for (const name of [
    'totalKeysExamined',
    'totalDocsExamined',
    'collectionScans',
    'nReturned',
    'executionTimeMillisEstimate',
  ])
    assert(stage[name] instanceof DriverLong)
  assert.equal(stage.totalKeysExamined.toNumber(), 6)
  const planned = await orders.aggregate(pipeline).explain('queryPlanner')
  assert.equal(planned.stages[1].indexesUsed, undefined)
  assert.equal(planned.stages[0].$cursor.executionStats, undefined)
})

test('a deterministic foreign prefix runs once while later stages retain per-row bindings', async (t) => {
  const db = database(t)
  const orders = await inventory(db)
  const match = { $match: { $expr: { $gte: ['$_id', 4] } } }
  const project = { $project: { value: { $add: ['$_id', '$$n'] } } }
  const run = (tail) =>
    orders.aggregate([
      { $lookup: { from: 'stock', as: 'hits', let: { n: '$min' }, pipeline: [match, ...tail] } },
    ])
  const prefix = run([{ $sort: { _id: -1 } }, { $limit: 2 }, project])
  assert.equal((await prefix.explain('executionStats')).lookupStats[0].totalKeysExamined, 2)
  assert.deepEqual(
    (await prefix.toArray()).map((row) => row.hits.map((r) => r.value)),
    [
      [11, 10],
      [10, 9],
      [12, 11],
    ],
  )
  const joint = run([{ $match: { $expr: { $lt: ['$_id', { $add: [5, '$$n'] }] } } }, project])
  assert.equal((await joint.explain('executionStats')).lookupStats[0].totalKeysExamined, 12)
  assert.deepEqual(
    (await joint.toArray()).map((row) => row.hits.length),
    [4, 3, 5],
  )
  for (const [limit, expected] of [
    [2, 15],
    [5, 15],
    [6, 5],
  ]) {
    const bounded = run([project, { $limit: limit }])
    assert.equal(
      (await bounded.explain('executionStats')).lookupStats[0].totalKeysExamined,
      expected,
    )
    assert.equal((await bounded.next()).hits.length, Math.min(limit, 5))
  }
  const sampled = run([{ $sample: { size: 2 } }])
  assert.equal((await sampled.explain('executionStats')).lookupStats[0].totalDocsExamined, 5)
})
