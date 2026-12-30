import assert from 'node:assert/strict'
import { test } from 'node:test'
import { MongoClient } from 'mongodb'
import { MongoDB, Long, Decimal128 } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { TreeMap } from '../dist/storage/tree.js'

const sample = (size) => ({ $sample: { size } })
const score = { $meta: 'randVal' }
async function fixture(t, n = 400) {
  const db = MongoDB.memory()
  t.after(() => db.close())
  const c = db.collection('events')
  await c.insertMany(
    Array.from({ length: n }, (_, i) => ({ _id: i, bucket: i % 5, pair: [i, -i] })),
  )
  return { db, c }
}
test('sampling switches at five percent only above one hundred records', async (t) => {
  const { c } = await fixture(t, 100)
  const plan = (size, tail = []) => c.aggregate([sample(size), ...tail]).explain('executionStats')
  assert.equal((await plan(5)).stage, 'COLLSCAN')
  await c.insertOne({ _id: 100 })
  assert.equal((await plan(5)).stage, 'MULTI_ITERATOR')
  assert.equal((await plan(6)).stage, 'COLLSCAN')
  assert.equal((await plan(0)).totalDocsExamined, 0)
  assert.equal((await plan(6, [sample(0)])).totalDocsExamined, 0)
  const short = await plan(5, [{ $skip: 1 }, { $limit: 2 }])
  assert.equal(short.nReturned, 2)
  assert.equal(short.sample.pipeline.executorReturned, 32)
  assert.equal(short.sample.pipeline.nReturned, 3)
  assert.equal(short.sample.pipeline.stages[0].nReturned, 3)
})
test('a random cursor samples each remaining rank only once despite gaps and repeated random values', async (t) => {
  const { c } = await fixture(t)
  await c.deleteMany({ bucket: 0 })
  let at = 0
  const rank = TreeMap.prototype.at
  t.mock.method(TreeMap.prototype, 'at', function (i) {
    at++
    return rank.call(this, i)
  })
  t.mock.method(Math, 'random', () => 0.9999999)
  const rows = await c.aggregate([sample(12)]).toArray()
  assert.equal(rows.length, 12)
  assert.equal(new Set(rows.map((r) => r._id)).size, 12)
  assert(rows.every((r) => r.bucket !== 0))
  assert.equal(rows[0]._id, 399)
  assert.equal(at, 32)
  const before = at
  await c.aggregate([sample(3)]).explain('queryPlanner')
  assert.equal(at, before)
  await c.aggregate([sample(3), sample(0)]).toArray()
  assert.equal(at, before)
})
test('scan sampling assigns descending uniform order statistics and preserves them through row transforms', async (t) => {
  const { c } = await fixture(t, 4)
  t.mock.method(Math, 'random', () => 0.5)
  const rows = await c
    .aggregate([
      sample(2),
      { $set: { before: score } },
      { $unwind: '$pair' },
      { $project: { before: 1, pair: 1, after: score } },
    ])
    .toArray()
  assert.equal(rows.length, 4)
  const highest = Math.pow(0.5, 1 / 4)
  assert.equal(Number(rows[0].before), highest)
  assert.equal(Number(rows[2].before), highest * Math.pow(0.5, 1 / 3))
  for (const doc of rows) assert.equal(Number(doc.before), Number(doc.after))
  assert.equal(rows[0]._id, rows[1]._id)
  assert.notEqual(rows[0]._id, rows[2]._id)
  const constants = await c
    .aggregate([sample(4), { $replaceWith: { $literal: { x: 1 } } }, { $set: { value: score } }])
    .toArray()
  assert.equal(new Set(constants.map((d) => Number(d.value))).size, 4)
  assert.deepEqual(
    await c.aggregate([sample(4), { $group: { _id: null } }, { $set: { value: score } }]).toArray(),
    [{ _id: null }],
  )
})
test('sample metadata is local to the pipeline and independent between facets', async (t) => {
  const { c } = await fixture(t, 40)
  const [parts] = await c
    .aggregate([
      { $facet: { first: [sample(3), { $set: { score } }], second: [{ $set: { score } }] } },
    ])
    .toArray()
  assert.equal(parts.first.length, 3)
  assert(parts.first.every((v) => Number(v.score) >= 0 && Number(v.score) < 1))
  assert(parts.second.every((v) => !('score' in v)))
  const [retained] = await c
    .aggregate([
      sample(6),
      { $facet: { all: [{ $project: { score } }], subset: [sample(2), { $project: { score } }] } },
    ])
    .toArray()
  assert.equal(retained.all.length, 6)
  assert.equal(retained.subset.length, 2)
  assert(retained.all.every((v) => 'score' in v))
  assert.equal((await c.findOne({}, { projection: { score } })).score, undefined)
})
test('random metadata requests validate at planning time and literal values stay literal', async (t) => {
  const { c } = await fixture(t)
  for (const run of [
    (q) => q.explain('queryPlanner'),
    (q) => q.explain('executionStats'),
    (q) => q.toArray(),
  ]) {
    await assert.rejects(run(c.aggregate([sample(2), { $project: { score } }])), { code: 40218 })
    await assert.rejects(
      run(c.aggregate([sample(2), { $facet: { samples: [{ $set: { score } }] } }])),
      { code: 40218 },
    )
  }
  const row = await c.aggregate([sample(1), { $project: { literal: { $literal: score } } }]).next()
  assert.deepEqual(row.literal, score)
  const before = await c
    .aggregate([{ $match: { bucket: 1 } }, sample(5), { $project: { score } }])
    .toArray()
  assert(before.every((v) => Number(v.score) >= 0))
})
test('an indexed sample can use covered rows or count a bounded population directly', async (t) => {
  const { c } = await fixture(t)
  await c.createIndex({ bucket: 1 })
  const match = { $match: { bucket: 3 } }
  const page = await c
    .aggregate([match, sample(4), { $project: { _id: 0, bucket: 1 } }])
    .explain('executionStats')
  assert.equal(page.totalDocsExamined, 0)
  assert.equal(page.totalKeysExamined, 80)
  for (const size of [0, 1, 10, 90]) {
    const count = () => c.aggregate([match, sample(size), { $count: 'n' }])
    const plan = await count().explain('executionStats')
    assert.equal(plan.stage, 'COUNT_SCAN')
    assert.equal(plan.totalKeysExamined, size ? 81 : 0)
    assert.equal(plan.totalDocsExamined, 0)
    assert.deepEqual(await count().toArray(), size ? [{ n: Math.min(size, 80) }] : [])
  }
})
test('small foreign samples run independently and use the local transaction snapshot', async (t) => {
  const { db } = await fixture(t)
  const outer = db.collection('requests')
  await outer.insertMany([{ _id: 1 }, { _id: 2 }])
  const step = { $lookup: { from: 'events', pipeline: [sample(1)], as: 'items' } }
  let draws = 0
  t.mock.method(Math, 'random', () => (draws++ < 32 ? 0 : 0.9999999))
  const joined = await outer.aggregate([step]).toArray()
  assert.deepEqual(
    joined.map((d) => d.items[0]._id),
    [0, 399],
  )
  const usage = (await outer.aggregate([step]).explain('executionStats')).lookupStats[0]
  assert.equal(usage.collectionScans, 0)
  assert.equal(usage.totalDocsExamined, 0)
  await db.transaction(async (tx) => {
    await tx.collection('events').insertOne({ _id: 999 })
    const result = await tx.collection('requests').aggregate([step]).next()
    assert.equal(result.items[0]._id, 999)
    assert.equal((await outer.aggregate([step]).next()).items[0]._id, 399)
  })
})
test('BSON sample sizes round decimals to even and truncate doubles without wrapping', async (t) => {
  const { c } = await fixture(t, 12)
  for (const [value, n] of [
    [1.9, 1],
    [-0.5, 0],
    [NaN, 0],
    [Infinity, 12],
    [Long.MAX_VALUE, 12],
    [Decimal128.fromString('2.5'), 2],
    [Decimal128.fromString('3.5'), 4],
  ])
    assert.equal((await c.aggregate([sample(value)]).toArray()).length, n)
  for (const [arg, code] of [
    [null, 28745],
    [{ size: 'a' }, 28746],
    [{ size: -2 }, 28747],
    [{ n: 1 }, 28748],
    [{}, 28749],
  ])
    await assert.rejects(c.aggregate([{ $sample: arg }]).toArray(), { code })
})
test('driver sample batches keep unique rows and report BSON long stage sizes', async (t) => {
  const { db } = await fixture(t, 2000)
  const server = await startServer({ db }),
    client = new MongoClient(server.uri, { promoteLongs: false })
  try {
    const c = client.db().collection('events')
    const pipeline = [sample(83)]
    const plan = await c.aggregate(pipeline).explain('executionStats')
    assert.equal(plan.stages[0].$cursor.queryPlanner.winningPlan.stage, 'MULTI_ITERATOR')
    assert.equal(plan.stages[0].$cursor.executionStats.nReturned, 96)
    assert.equal(plan.stages[1].$sampleFromRandomCursor.size.toBigInt(), 83n)
    const docs = await c.aggregate(pipeline, { batchSize: 3 }).toArray()
    assert.equal(new Set(docs.map((r) => r._id)).size, 83)
    await assert.rejects(c.aggregate([...pipeline, { $set: { score } }]).next(), { code: 40218 })
  } finally {
    await client.close()
    await server.close()
  }
})
