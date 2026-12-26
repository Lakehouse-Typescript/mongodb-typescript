import assert from 'node:assert/strict'
import { test } from 'node:test'
import { MongoDB } from '../dist/index.js'

const path = 'a.0.x'
const natural = { hint: { $natural: 1 } }
const ids = async (cursor) => (await cursor.toArray()).map((row) => row._id).sort((a, b) => a - b)
const docs = Array.from({ length: 50 }, (_, _id) => ({ _id, a: [{ x: _id < 8 ? 2 : 1 }] }))
async function fixture(t, rows = docs, opts = {}) {
  const db = MongoDB.memory()
  t.after(() => db.close())
  const c = db.collection('items')
  await c.insertMany(structuredClone(rows))
  await c.createIndex({ [path]: -1 }, { name: 'byX', ...opts })
  return c
}

test('a blocking positional scan and an ordered _id scan compete for null matches', async (t) => {
  const c = await fixture(t)
  const missing = { [path]: null },
    either = { [path]: { $in: [null, 2] } }
  const ordered = (q) => c.find(q).sort({ _id: 1 })
  assert.equal((await ordered(missing).explain()).indexName, '_id_')
  assert.equal((await ordered(either).explain()).indexName, 'byX')
  for (let i = 0; i < 4; i++) {
    assert.equal((await ids(ordered(missing))).length, 50)
    assert.deepEqual(await ids(ordered(either)), [0, 1, 2, 3, 4, 5, 6, 7])
  }
  assert.deepEqual(await ids(c.find(missing)), [])
  assert.equal((await ids(c.find(either, natural))).length, 50)
  assert.equal(await c.countDocuments(either), 8)
  assert.equal(await c.countDocuments(either, natural), 50)
  assert.equal((await c.updateMany(either, { $set: { marked: true } })).matchedCount, 8)
  assert.deepEqual(await ids(c.find({ marked: true })), [0, 1, 2, 3, 4, 5, 6, 7])
  assert.equal((await c.deleteMany(either)).deletedCount, 8)
  assert.equal((await c.deleteMany(either, natural)).deletedCount, 42)
})

test('a scalar positional count can use null keys that a fetch rejects', async (t) => {
  const c = await fixture(t, [
    { _id: 0 },
    { _id: 1, a: [1] },
    { _id: 2, a: [null] },
    { _id: 3, a: [{ x: null }] },
    { _id: 4, a: [{ x: 1 }] },
  ])
  for (const clause of [null, { $eq: null }, { $gte: null }, { $lte: null }, { $in: [null, 2] }]) {
    const q = { [path]: clause }
    assert.deepEqual(await ids(c.find(q)), [0, 3])
    assert.equal(await c.count(q), 4)
    assert.equal(await c.countDocuments(q), 4)
    assert.equal(await c.countDocuments(q, natural), 3)
  }
  await c.insertOne({ _id: 5, a: [{ x: [null, 1] }] })
  assert.deepEqual(await ids(c.find({ [path]: null })), [0, 3, 5])
  assert.equal(await c.countDocuments({ [path]: null }), 3)
})

test('exact positional exclusions keep unrelated predicates and respect multikey changes', async (t) => {
  const c = await fixture(t)
  for (const clause of [
    { $ne: null },
    { $not: { $eq: null } },
    { $nin: [null, 2] },
    { $not: { $in: [null, 2] } },
  ]) {
    const q = { [path]: clause }
    const expected = clause.$nin || clause.$not?.$in ? 42 : 50
    assert.equal((await ids(c.find(q))).length, expected)
    assert.equal(await c.countDocuments(q), expected)
    assert.equal(await c.countDocuments(q, natural), 0)
    assert.deepEqual(
      await ids(c.find({ $and: [q, { _id: { $gte: 48 } }] }, { hint: 'byX' })),
      [48, 49],
    )
  }
  const nonNull = { [path]: { $ne: null } }
  await c.insertOne({ _id: 50, a: [{ x: [1, 2] }] })
  assert.deepEqual(await ids(c.find(nonNull)), [])
  assert.deepEqual(await ids(c.find(nonNull, { hint: 'byX' })), [])
})

test('sparse indexes leave missing positions eligible for an automatic scan', async (t) => {
  const c = await fixture(t, [...docs, { _id: 50 }], { sparse: true })
  const q = { [path]: { $in: [null, 2] } }
  assert.equal((await ids(c.find(q))).length, 51)
  assert.equal((await ids(c.find(q, { hint: 'byX' }))).length, 50)
  assert.equal(await c.countDocuments(q, { hint: 'byX' }), 50)
})

test('cached multikey plans bind the winning operator after predicates change order', async (t) => {
  const c = await fixture(t, [
    ...docs,
    { _id: 50, a: [] },
    ...Array.from({ length: 15 }, (_, i) => ({ _id: 51 + i, a: [{ x: null }] })),
  ])
  const point = { [path]: null },
    list = { [path]: { $in: [2, 3] } }
  for (let i = 0; i < 3; i++) assert.equal(await c.count({ $and: [point, list] }), 8)
  const entries = await c.planCacheStats().toArray()
  assert.ok(entries.some((e) => e.isActive))
  const changed = { $and: [{ [path]: { $in: [null, 3] } }, { [path]: 2 }] }
  const cacheFlags = async (query) => {
    const plan = await c.find(query).explain('allPlansExecution')
    return [plan.isCached, ...plan.rejectedPlans.map((p) => p.isCached)]
  }
  assert.deepEqual(await cacheFlags({ $and: [list, point] }), [true, false])
  assert.deepEqual(await cacheFlags({ $and: [{ [path]: 2 }, { [path]: { $in: [1, 3] } }] }), [
    false,
    true,
  ])
  assert.deepEqual(await cacheFlags(changed), [false, false])
  assert.equal(await c.count(changed), 0)
  await c.planCacheClear()
  assert.equal(await c.count(changed), 8)
})
