import assert from 'node:assert/strict'
import { test } from 'node:test'
import { MongoDB } from '../dist/index.js'
import { MongoClient } from 'mongodb'
import { startServer } from '../dist/server.js'

async function fixture(t) {
  const db = MongoDB.memory()
  t.after(() => db.close())
  const items = db.collection('items'),
    requests = db.collection('requests')
  await items.insertMany(
    Array.from({ length: 24 }, (_, n) => ({ _id: n, k: n % 4, n, next: (n + 1) % 4 })),
  )
  await items.createIndex({ k: 1, n: -1 })
  await requests.insertMany([
    { _id: 1, key: 1 },
    { _id: 2, key: 2 },
    { _id: 3, key: 1 },
  ])
  await db.createCollection('recent', {
    viewOn: 'items',
    pipeline: [{ $match: { n: { $gte: 4 } } }],
  })
  await db.createCollection('named', {
    viewOn: 'recent',
    pipeline: [{ $project: { code: '$k', n: 1, next: 1 } }],
  })
  return { db, items, requests }
}
const lookup = (from, foreignField = 'k', pipeline = []) => ({
  $lookup: { from, localField: 'key', foreignField, pipeline, as: 'rows' },
})
const walk = (from = 'named') => ({
  $graphLookup: {
    from,
    startWith: '$key',
    connectToField: 'code',
    connectFromField: 'next',
    depthField: 'depth',
    as: 'rows',
  },
})
test('foreign view predicates run before unrelated calculations through both join types', async (t) => {
  const { db, requests } = await fixture(t)
  await db.createCollection('ratios', {
    viewOn: 'named',
    pipeline: [{ $set: { ratio: { $divide: [1, '$code'] } } }],
  })
  const joined = await requests.aggregate([lookup('ratios', 'code')]).toArray()
  assert.deepEqual(
    joined.map((r) => r.rows.map((x) => Number(x.ratio))),
    [Array(5).fill(1), Array(5).fill(0.5), Array(5).fill(1)],
  )
  const graph = walk('ratios')
  graph.$graphLookup.maxDepth = 0
  const plan = await requests.aggregate([graph]).explain('executionStats')
  assert.equal(plan.graphStats[0].searches, 2)
  assert.equal(plan.graphStats[0].cacheHits, 1)
  assert.equal(plan.graphStats[0].totalKeysExamined, 10)
  await assert.rejects(requests.aggregate([walk('ratios')]).toArray(), { code: 2 })
})
test('an alias in an expression can use the index and leave a literal dollar string intact', async (t) => {
  const { requests } = await fixture(t)
  const step = {
    $lookup: {
      from: 'named',
      let: { v: '$key' },
      as: 'rows',
      pipeline: [
        {
          $match: {
            $expr: {
              $and: [
                { $eq: ['$code', '$$v'] },
                { $eq: [{ $literal: '$code' }, { $concat: [{ $literal: '$' }, 'code'] }] },
              ],
            },
          },
        },
        { $sort: { n: -1 } },
        { $limit: 1 },
      ],
    },
  }
  const plan = await requests.aggregate([step]).explain('executionStats')
  assert.deepEqual(plan.lookupStats[0].indexesUsed, ['k_1_n_-1'])
  assert.deepEqual(
    (await requests.aggregate([step]).toArray()).map((r) => r.rows[0].n),
    [21, 22, 21],
  )
})
test('a correlated pipeline caches the limited foreign input without moving its filter across the limit', async (t) => {
  const { db, requests } = await fixture(t)
  await db.createCollection('latest', {
    viewOn: 'items',
    pipeline: [{ $sort: { n: -1 } }, { $limit: 2 }],
  })
  const step = {
    $lookup: {
      from: 'latest',
      let: { v: '$key' },
      pipeline: [{ $match: { $expr: { $eq: ['$k', '$$v'] } } }],
      as: 'rows',
    },
  }
  const stats = (await requests.aggregate([step]).explain('executionStats')).lookupStats[0]
  assert.equal(stats.collectionScans, 1)
  assert.equal(stats.totalDocsExamined, 24)
  assert.deepEqual(
    (await requests.aggregate([step]).toArray()).map((r) => r.rows.map((v) => v.n)),
    [[], [22], []],
  )
})
test('a group key maps to the source field and accumulator filters stay after grouping', async (t) => {
  const { db, items, requests } = await fixture(t)
  const grouped = await db.createCollection('totals', {
    viewOn: 'items',
    pipeline: [{ $group: { _id: '$k', n: { $max: '$n' } } }],
  })
  const stage = lookup('totals', '_id', [{ $match: { n: { $gt: 21 } } }])
  const stats = (await requests.aggregate([stage]).explain('executionStats')).lookupStats[0]
  assert.equal(stats.totalDocsExamined, 0)
  assert.equal(stats.totalKeysExamined, 18)
  assert.deepEqual(
    (await requests.aggregate([stage]).toArray()).map((x) => x.rows),
    [[], [{ _id: 2, n: 22 }], []],
  )
  await items.insertOne({ _id: 30, n: 30 })
  assert.equal((await grouped.find({ _id: { $exists: true } }).toArray()).length, 5)
  assert.equal(await grouped.findOne({ _id: { $exists: false } }), null)
  assert.deepEqual(await grouped.findOne({ _id: null }), { _id: null, n: 30 })
})
test('foreign views share the transaction snapshot, command variables and view collation', async (t) => {
  const { db, requests } = await fixture(t)
  const stage = lookup('named', 'code', [{ $match: { $expr: { $gt: ['$n', '$$threshold'] } } }])
  const count = async (c) =>
    (await c.aggregate([stage], { let: { threshold: 22 } }).next()).rows.length
  await db.transaction(async (tx) => {
    await tx.collection('items').insertOne({ _id: 25, k: 1, n: 25 })
    assert.equal(await count(tx.collection('requests')), 1)
    assert.equal(await count(requests), 0)
  })
  assert.equal(await count(requests), 1)
  const collation = { locale: 'en', strength: 2 }
  await db.createCollection('english', { viewOn: 'items', collation })
  await assert.rejects(requests.aggregate([lookup('english')]).toArray(), { code: 167 })
  assert.equal((await requests.aggregate([lookup('english')], { collation }).next()).rows.length, 7)
})
test('driver and embedded explain expose foreign reads from a view over another view', async (t) => {
  const { db } = await fixture(t)
  const subset = await db.createCollection('subset', {
    viewOn: 'requests',
    pipeline: [{ $match: { key: 1 } }],
  })
  const server = await startServer({ db })
  const client = new MongoClient(server.uri)
  try {
    const step = lookup('named', 'code', [{ $limit: 1 }])
    const pipeline = [step, { $unwind: '$rows' }]
    const local = await subset.aggregate(pipeline).explain('executionStats')
    assert.equal(local.lookupStats[0].totalKeysExamined, 2)
    const remote = client.db().collection('subset')
    const plan = await remote.aggregate(pipeline).explain('executionStats')
    const stage = plan.stages.find((s) => s.$lookup)
    assert.equal(stage.totalKeysExamined, 2)
    assert.deepEqual(stage.indexesUsed, ['k_1_n_-1'])
    assert.equal(stage.$lookup.unwinding.preserveNullAndEmptyArrays, false)
    assert.equal(plan.stages.length, 2)
    assert.deepEqual(
      await remote.aggregate(pipeline).toArray(),
      await subset.aggregate(pipeline).toArray(),
    )
  } finally {
    await client.close()
    await server.close()
  }
})
