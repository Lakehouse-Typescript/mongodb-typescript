import assert from 'node:assert/strict'
import { test } from 'node:test'
import { MongoDB } from '../dist/index.js'

const seed = {
  _id: 1,
  a: [
    { x: 1, y: 4, b: [3, 4] },
    { x: 2, y: 3, b: [1, 2] },
    { x: 3, y: 1, b: [0] },
  ],
  z: [7, 8, 9, 10],
  scores: [3, 9, 4],
  words: ['a', 'B', 'c'],
  short: [6],
  nested: [[1, 2], [3, 4], []],
}
const projection = { 'a.$': 1, _id: 0 }
async function fixture(t, rows = [seed]) {
  const db = MongoDB.memory()
  t.after(() => db.close())
  const c = db.collection('rows')
  await c.insertMany(structuredClone(rows))
  return c
}

test('projections and writes select the same position in canonical predicate order', async (t) => {
  const c = await fixture(t)
  await c.createIndex({ 'a.x': 1 })
  for (const [query, index] of [
    [{ $and: [{ _id: 1 }, { 'a.x': 2 }] }, 1],
    [{ 'a.x': 2, 'a.y': 1 }, 2],
    [{ 'a.y': 1, 'a.x': 2 }, 2],
    [{ $and: [{ 'a.y': 1 }, { 'a.x': 2 }] }, 2],
    [{ 'a.x': { $gt: 2, $lt: 2 } }, 2],
    [{ 'a.x': { $all: [1, 2, 1] } }, 1],
    [{ $and: [{ 'a.x': 1 }, { 'a.x': 2 }, { 'a.x': 1 }] }, 1],
    [{ $and: [{ 'a.x': { $all: [1, 2] } }, { 'a.x': 3 }] }, 1],
    [{ $and: [{ 'a.x': 2 }, { 'a.x': { $all: [1, 2] } }] }, 0],
    [
      {
        $and: [
          { a: { $elemMatch: { x: 1 } } },
          { a: { $elemMatch: { x: 2 } } },
          { a: { $elemMatch: { x: 1 } } },
        ],
      },
      1,
    ],
    [{ 'a.x': { $all: [3, 2] } }, 1],
    [{ 'a.x': { $all: [2, 3] } }, 2],
    [{ a: { $all: [{ $elemMatch: { y: 1 } }, { $elemMatch: { x: 2 } }] } }, 2],
    [{ a: { $all: [{ $elemMatch: { x: 2 } }, { $elemMatch: { x: 1 } }] } }, 0],
    [{ a: { $elemMatch: { x: 2, y: 3 } } }, 1],
    [{ scores: { $elemMatch: { $ne: 3 } } }, 1],
    [{ scores: { $gt: 7, $lt: 4 } }, 1],
    [{ 'a.x': 2, scores: { $size: 3 } }, 1],
    [{ 'a.x': 2, z: 7 }, 0],
    [{ $or: [{ 'a.x': 3 }, { 'a.x': 2 }] }, 1],
    [{ $or: [{ words: 'c' }, { words: { $regex: 'b', $options: 'i' } }] }, 1],
    [{ 'a.x': 2, $or: [{ 'a.y': 1 }, { _id: 4 }] }, 1],
    [{ words: /b/i }, 1],
    [{ nested: { $type: 'array' } }, 0],
    [{ 'nested.1': { $elemMatch: { $eq: 4 } } }, 1],
  ]) {
    const before = await c.findOneAndUpdate(
      query,
      { $set: { 'a.$.selected': true } },
      { projection },
    )
    assert.deepEqual(before, { a: [seed.a[index]] }, JSON.stringify(query))
    const expected = structuredClone(seed)
    expected.a[index].selected = true
    assert.deepEqual(await c.findOne(), expected, JSON.stringify(query))
    await c.replaceOne({ _id: 1 }, structuredClone(seed))
  }
})

test('dotted inclusion uses the outermost projected array and the original query fields', async (t) => {
  const c = await fixture(t)
  const result = (filter, path) => c.findOne(filter, { projection: { [path + '.$']: 1, _id: 0 } })
  assert.deepEqual(await result({ 'a.b': 2 }, 'a.b'), { a: [{ b: [1, 2] }] })
  assert.deepEqual(await result({ 'a.b': 4 }, 'a.x'), { a: [{ x: 1 }] })
  assert.deepEqual(await result({ 'a.0.b': 4 }, 'a.x'), { a: [{ x: 2 }] })
  assert.deepEqual(await result({ 'a.b.0': 1 }, 'a.x'), { a: [{ x: 2 }] })
  assert.deepEqual(await result({ 'a.b': { $size: 1 } }, 'a.x'), { a: [{ x: 3 }] })
  assert.deepEqual(await result({ 'a.x': 2 }, 'a.missing'), { a: [{}] })
  assert.deepEqual(await result({}, 'missing'), {})
  await assert.rejects(result({ 'a.x': 2 }, 'short'), { code: 51247 })
  await assert.rejects(result({ 'a.1.x': 2 }, 'a'), { code: 51246 })
})

test('a matching explicit index stops traversal before later numbered fields', async (t) => {
  const c = await fixture(t, [
    {
      _id: 1,
      a: [
        { 0: { x: 2 }, x: 1 },
        { 0: { x: 1 }, x: 2 },
      ],
      z: [1, 2],
    },
  ])
  await assert.rejects(c.findOne({ 'a.0.x': 1 }, { projection }), { code: 51246 })
  await assert.rejects(c.updateOne({ 'a.0.x': 1 }, { $set: { 'a.$.changed': true } }), { code: 2 })
  assert.deepEqual(await c.findOne({ 'a.0.x': 2 }, { projection }), { a: [{ 0: { x: 2 }, x: 1 }] })
  assert.deepEqual(await c.findOne({ 'a.0.x': 1, z: 2 }, { projection }), {
    a: [{ 0: { x: 1 }, x: 2 }],
  })
})

test('whole-array matches and negated predicates leave the position unbound', async (t) => {
  const c = await fixture(t)
  for (const query of [
    {},
    { a: { $size: 3 } },
    { a: { $type: 'array' } },
    { scores: [3, 9, 4] },
    { 'a.x': { $ne: 4 } },
    { 'a.x': { $not: { $ne: 2 } } },
    { $nor: [{ z: 99 }] },
    { $or: [{ 'a.y': 1 }, { 'a.x': 2 }] },
  ]) {
    await assert.rejects(c.findOne(query, { projection }), { code: 51246 })
    await assert.rejects(c.updateOne(query, { $set: { changed: true, 'a.$': 7 } }), { code: 2 })
  }
  assert.deepEqual(await c.findOne(), seed)
  assert.equal((await c.updateOne({ _id: 2 }, { $set: { 'a.$': 7 } })).matchedCount, 0)
  for (const path of ['$.a', 'a.$.$', 'a.$.b.$'])
    await assert.rejects(c.updateOne({ _id: 2 }, { $set: { [path]: 7 } }), { code: 2 })
  await assert.rejects(
    c.updateOne({ _id: 2, z: [7, 8] }, { $set: { 'a.$': 7 } }, { upsert: true }),
    { code: 2 },
  )
  assert.equal(await c.countDocuments(), 1)
})

test('one match supplies all update paths and can extend another array', async (t) => {
  const c = await fixture(t)
  await c.updateOne({ z: 10 }, { $set: { 'short.$': 42, 'newField.$': 8, 'z.$': 11 } })
  const row = await c.findOne()
  assert.deepEqual(row.short, [6, null, null, 42])
  assert.deepEqual(row.newField, { 3: 8 })
  assert.deepEqual(row.z, [7, 8, 9, 11])
  await assert.rejects(c.updateOne({ z: 8 }, { $set: { 'a.$.x': 5, 'a.1.x': 7 } }), { code: 40 })
  assert.deepEqual(await c.findOne(), row)
})

test('bulk and multi updates compute one position per original document using collation', async (t) => {
  const c = await fixture(t, [
    { _id: 1, words: ['a', 'B'], ids: [1, 2] },
    { _id: 2, words: ['b', 'c'], ids: [3, 4] },
  ])
  const collation = { locale: 'en', strength: 2 }
  const r = await c.updateMany(
    { $and: [{ words: 'b' }, { _id: { $gt: 0 } }] },
    { $set: { 'words.$': 'saved' }, $inc: { 'ids.$': 10 } },
    { collation },
  )
  assert.equal(r.modifiedCount, 2)
  const bulk = await c.bulkWrite([
    { updateOne: { filter: { _id: 1, words: 'saved' }, update: { $unset: { 'ids.$': 1 } } } },
  ])
  assert.equal(bulk.modifiedCount, 1)
  assert.deepEqual(await c.find().sort({ _id: 1 }).toArray(), [
    { _id: 1, words: ['a', 'saved'], ids: [1, null] },
    { _id: 2, words: ['saved', 'c'], ids: [13, 4] },
  ])
})

test('projection validation precedes writes while a runtime projection error follows the write', async (t) => {
  const c = await fixture(t)
  for (const query of [
    { $and: [{ $expr: true }, { 'a.x': 2 }] },
    { $jsonSchema: { required: ['a'] }, 'a.x': 2 },
  ]) {
    await assert.rejects(c.findOneAndUpdate(query, { $set: { early: true } }, { projection }), {
      code: 224,
    })
  }
  assert.deepEqual(await c.findOne(), seed)
  await assert.rejects(c.findOneAndUpdate({ z: 10 }, { $set: { late: true } }, { projection }), {
    code: 51247,
  })
  assert.equal((await c.findOne()).late, true)
  await c.updateOne(
    { $jsonSchema: { allOf: [{ required: ['z'] }] }, 'a.x': 2 },
    { $inc: { 'a.$.x': 10 } },
  )
  assert.equal((await c.findOne()).a[0].x, 11)
  await c.updateOne({ $expr: true, 'a.x': 2 }, { $inc: { 'a.$.x': 100 } })
  assert.equal((await c.findOne()).a[1].x, 102)
})
