import assert from 'node:assert/strict'
import { test } from 'node:test'
import { MongoDB } from '../dist/index.js'

async function fixture(t, values) {
  const db = MongoDB.memory()
  t.after(() => db.close())
  const c = db.collection('rows')
  await c.insertMany(values.map((a, _id) => ({ _id, a })))
  return c
}
async function ids(cursor) {
  return (await cursor.toArray()).map((row) => row._id).sort((a, b) => a - b)
}

test('numeric paths visit named fields and nested array positions', async (t) => {
  const c = await fixture(t, [[[{ v: 1 }, { v: 2 }], { 0: { v: 3 } }], [{ 0: { v: 4 }, v: 5 }]])
  for (const value of [1, 2, 3]) assert.deepEqual(await ids(c.find({ 'a.0.v': value })), [0])
  for (const value of [4, 5]) assert.deepEqual(await ids(c.find({ 'a.0.v': value })), [1])
})

test('$all validates the first field and preserves literal objects and regex terms', async (t) => {
  const c = await fixture(t, [
    [1, 2],
    ['alpha', 'beta'],
    [{ $not: { $eq: 1 } }],
    [{ x: 1, $gt: 3 }],
    [{ x: 2 }],
    [{ $unknown: 1 }],
  ])
  await c.createIndex({ a: 1 })
  const read = (arg) => ids(c.find({ a: { $all: arg } }))
  assert.deepEqual(await read([/alp/, 'beta']), [1])
  assert.deepEqual(await read([{ $not: { $eq: 1 } }]), [2])
  assert.deepEqual(await read([{ x: 1, $gt: 3 }]), [3])
  assert.deepEqual(await read([{ $unknown: 1 }]), [5])
  assert.deepEqual(await read([{ $elemMatch: { x: 2 }, ignored: 1 }]), [4])
  for (const arg of [
    1,
    null,
    {},
    [{ $eq: 1 }],
    [{ $regex: 'alp' }],
    [{ $gte: 1 }],
    [{ $elemMatch: 1 }],
    [1, { $elemMatch: { x: 2 } }],
    [{ $elemMatch: { x: 2 } }, 1],
  ]) {
    await assert.rejects(read(arg), { code: 2 })
    await assert.rejects(c.deleteMany({ a: { $all: arg } }), { code: 2 })
  }
  assert.equal(await c.countDocuments(), 6)
})

test('object-form $elemMatch sees array positions as fields and keeps logical predicates scoped', async (t) => {
  const c = await fixture(t, [[[1, 2]], [{ x: 1 }], [[{ x: 1 }]], [[]], [{}], [1], null])
  const find = (arg) => c.find({ a: { $elemMatch: arg } })
  assert.deepEqual(await ids(find({})), [0, 1, 2, 3, 4])
  assert.deepEqual(await ids(find({ x: null })), [0, 2, 3, 4])
  assert.deepEqual(await ids(find({ x: 1 })), [1])
  assert.deepEqual(await ids(find({ '0.x': 1 })), [2])
  assert.deepEqual(await ids(find({ $or: [{ 0: 1 }, { x: 1 }] })), [0, 1])
  assert.deepEqual(await ids(find({ $elemMatch: { x: 1 } })), [2])
  for (const arg of [{ $expr: true }, { $and: [{ $expr: true }] }, { $or: [{ $expr: true }] }])
    await assert.rejects(ids(find(arg)), { code: 2 })
})

test('$all uses selective multikey entries, loads changed literals and leaves empty lists unsatisfied', async (t) => {
  const c = await fixture(t, [[1, 2], [1, 2, 3], [1], [1], [1], [3], [1, 4], []])
  await c.createIndex({ a: 1 }, { name: 'values' })
  const find = (values) => c.find({ a: { $all: values } })
  const plan = await find([1, 2]).explain('executionStats')
  assert.equal(plan.indexName, 'values')
  assert.deepEqual(plan.indexBounds, { a: ['[2, 2]'] })
  assert.equal(plan.totalDocsExamined, 2)
  for (let i = 0; i < 3; i++) assert.deepEqual(await ids(find([1, 2])), [0, 1])
  assert.deepEqual(await ids(find([1, 4])), [6])
  assert.deepEqual(await ids(find([1, 1])), [0, 1, 2, 3, 4, 6])
  assert.deepEqual(await ids(find([1, 3])), [1])
  const empty = await find([]).hint('values').explain('executionStats')
  assert.equal(empty.stage, 'EOF')
  assert.equal(empty.totalDocsExamined, 0)
  assert.equal((await c.explainCount({ a: { $all: [] } })).stage, 'EOF')
  assert.equal(await c.countDocuments({ a: { $not: { $all: [] } } }), 8)
  assert.equal(await c.countDocuments({ $or: [{ a: { $all: [] } }, { _id: 2 }] }), 1)
  await assert.rejects(find([]).hint('absent').toArray(), { code: 2 })
})

test('array equality includes complete arrays, nested arrays and empty array keys', async (t) => {
  const c = await fixture(t, [[1, 2], [[1, 2]], [1], [2, 1], [], [[]], [null], null])
  await c.createIndex({ a: -1 }, { name: 'values' })
  for (const [value, expected] of [
    [
      [1, 2],
      [0, 1],
    ],
    [[], [4, 5]],
    [[null], [6]],
  ]) {
    for (const v of [value, { $eq: value }, { $in: [value] }, { $all: [value] }]) {
      const q = { a: v }
      assert.equal((await c.find(q).explain()).indexName, 'values')
      assert.deepEqual(await ids(c.find(q)), expected)
      assert.deepEqual(await ids(c.find(q).hint({ $natural: 1 })), expected)
      assert.equal(await c.countDocuments(q), expected.length)
    }
  }
  const q = { a: { $all: [[1, 2]] } }
  assert.equal((await c.updateMany(q, { $set: { matched: true } })).matchedCount, 2)
  assert.deepEqual(await ids(c.find({ matched: true })), [0, 1])
  assert.equal((await c.deleteMany(q)).deletedCount, 2)
})

test('disjoint compound intervals account for keys between array groups in either direction', async (t) => {
  const c = await fixture(
    t,
    Array.from({ length: 25 }, (_, i) => [{ x: Math.floor(i / 5), y: i % 5 }]),
  )
  for (const direction of [1, -1]) {
    const key = { 'a.x': direction, 'a.y': direction }
    await c.createIndex(key)
    for (const [x, y, keys, docs] of [
      [{ $in: [1, 2] }, 1, 5, 2],
      [{ $in: [1, 2, 3] }, { $in: [1, 3] }, 14, 6],
      [{ $in: [1, 2] }, { $gte: 1, $lte: 2 }, 7, 4],
    ]) {
      const q = { a: { $elemMatch: { x, y } } }
      const f = c.find(q).hint(key)
      const e = await f.explain('executionStats')
      assert.equal(e.totalKeysExamined, keys)
      assert.equal(e.totalDocsExamined, docs)
      assert.deepEqual(await ids(f), await ids(c.find(q).hint({ $natural: 1 })))
    }
  }
})
