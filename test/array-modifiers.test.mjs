import assert from 'node:assert/strict'
import { test } from 'node:test'
import { Decimal128, Double, Int32, Long, MongoDB } from '../dist/index.js'

async function fixture(t, a) {
  const db = MongoDB.memory()
  t.after(() => db.close())
  const c = db.collection('items')
  await c.insertOne({ _id: 1, a })
  return c
}

test('array modifiers validate before matching documents or filtered elements', async (t) => {
  const c = await fixture(t, [1, 2, 3])
  for (const [op, value, code] of [
    ['$push', { $each: null }, 2],
    ['$push', { $each: [], extra: 1 }, 2],
    ['$push', { $each: [], $sort: {} }, 2],
    ['$push', { $each: [], $position: null }, 2],
    ['$push', { $each: [], $slice: 1.2 }, 2],
    ['$addToSet', { $each: 42 }, 14],
    ['$addToSet', { $each: [1], $slice: 1 }, 2],
    ['$pop', 0, 9],
    ['$pop', true, 9],
    ['$pop', Decimal128.fromString('1.00000000000000000000001'), 9],
    ['$pullAll', {}, 2],
    ['$pull', { $bad: true }, 2],
    ['$pull', { $not: { $eq: 1 } }, 2],
    ['$pull', { $or: [{ x: 1 }, { $expr: true }] }, 224],
    ['$pull', { $jsonSchema: {} }, 224],
    ['$pull', { $elemMatch: { $jsonSchema: {} } }, 224],
    ['$pull', { $regex: '[' }, 51091],
  ]) {
    await assert.rejects(c.updateOne({ _id: 99 }, { [op]: { a: value } }), { code })
    await assert.rejects(
      c.updateOne({}, { [op]: { 'a.$[i]': value } }, { arrayFilters: [{ i: 99 }] }),
      { code },
    )
    await assert.rejects(c.updateOne({}, { [op]: { missing: value } }), { code })
  }
  assert.deepEqual(await c.findOne(), { _id: 1, a: [1, 2, 3] })
})

test('$push applies position, sort and slice in order with signed BSON integers', async (t) => {
  const c = await fixture(t, [8, 2, 5])
  await c.updateOne({}, { $push: { a: { $position: Long.fromNumber(-1), $each: [6, 1] } } })
  assert.deepEqual((await c.findOne()).a, [8, 2, 6, 1, 5])
  await c.updateOne(
    {},
    {
      $push: {
        a: {
          $slice: Decimal128.fromString('-3.0'),
          $sort: new Double(-1),
          $each: [7, 0],
          $position: new Int32(1),
        },
      },
    },
  )
  assert.deepEqual((await c.findOne()).a, [2, 1, 0])
  await c.updateOne(
    {},
    { $push: { a: { $each: [4], $position: Long.MIN_VALUE, $slice: Long.MAX_VALUE } } },
  )
  assert.deepEqual((await c.findOne()).a, [4, 2, 1, 0])
  await c.updateOne({}, { $pop: { a: Decimal128.fromString('-1.0') } })
  await c.updateOne({}, { $pop: { a: Long.ONE } })
  assert.deepEqual((await c.findOne()).a, [2, 1])
})

test('sort patterns read numeric keys from documents and explicit indexes inside fields', async (t) => {
  const a = [
    [3, 1],
    [1, 2],
    [2, 0],
  ]
  const c = await fixture(t, a)
  await c.updateOne({}, { $push: { a: { $each: [], $sort: { 0: 1 } } } })
  assert.deepEqual((await c.findOne()).a, a)
  await c.updateOne({}, { $set: { a: a.map((k) => ({ k })) } })
  await c.updateOne({}, { $push: { a: { $each: [], $sort: { 'k.1': 1 } } } })
  assert.deepEqual(
    (await c.findOne()).a.map((x) => x.k),
    [a[2], a[0], a[1]],
  )
})

test('$pull separates literal, query, and embedded-document matching', async (t) => {
  const a = [1, 2, [1, 2], [1], [[1, 2]], { x: 1 }, { x: [1, 2] }, [{ x: 1 }], {}, null]
  const c = await fixture(t, a)
  for (const [arg, removed] of [
    [1, [0]],
    [[1, 2], [2]],
    [{ $eq: 1 }, [0, 2, 3]],
    [{ $in: [1, 2] }, [0, 1, 2, 3]],
    [{ $eq: [1, 2] }, [2, 4]],
    [{ $gt: 1, $lt: 2 }, [2]],
    [{ $size: 2 }, [2]],
    [{ x: 1 }, [5, 6]],
    [{}, [5, 6, 8]],
    [{ $elemMatch: { x: 1 } }, [7]],
    [{ x: null }, [8]],
  ]) {
    await c.updateOne({}, { $set: { a } })
    await c.updateOne({}, { $pull: { a: arg } })
    assert.deepEqual(
      (await c.findOne()).a,
      a.filter((_, i) => !removed.includes(i)),
      JSON.stringify(arg),
    )
  }
})

test('$addToSet distinguishes a leading $each and preserves collation and input order', async (t) => {
  const c = await fixture(t, ['Blue', 'BLUE'])
  const collation = { locale: 'en', strength: 2 }
  const literal = { kind: 'box', $each: [1, 2] }
  await c.updateOne({}, { $addToSet: { a: literal } })
  const items = [
    'blue',
    'Red',
    'RED',
    Long.ONE,
    1,
    [1],
    [1],
    { x: 1, y: 2 },
    { y: 2, x: 1 },
    literal,
    ...Array(12).fill('red'),
  ]
  await c.updateOne({}, { $addToSet: { a: { $each: items } } }, { collation })
  const row = await c.findOne()
  assert.deepEqual(row.a, [
    'Blue',
    'BLUE',
    literal,
    'Red',
    Long.ONE,
    [1],
    { x: 1, y: 2 },
    { y: 2, x: 1 },
  ])
  const same = await c.updateOne({}, { $addToSet: { a: { $each: items } } }, { collation })
  assert.equal(same.modifiedCount, 0)
  await c.updateOne(
    {},
    { $pullAll: { a: ['blue', 1, [1], { x: 1, y: 2 }, ...Array(20).fill(1)] } },
    { collation },
  )
  assert.deepEqual((await c.findOne()).a, [literal, 'Red', { y: 2, x: 1 }])
})

test('compiled operations remain independent across filtered arrays and multiple rows', async (t) => {
  const c = await fixture(t, [
    [1, 2],
    [2, 3],
  ])
  await c.insertOne({ _id: 2, a: [[3], [2]] })
  await c.updateMany({}, { $addToSet: { 'a.$[]': { $each: [1, 2, 3] } } })
  await c.updateMany(
    {},
    { $pull: { 'a.$[list]': { $gte: 3 } } },
    { arrayFilters: [{ 'list.0': { $gt: 1 } }] },
  )
  assert.deepEqual(await c.find().sort({ _id: 1 }).toArray(), [
    {
      _id: 1,
      a: [
        [1, 2, 3],
        [2, 1],
      ],
    },
    {
      _id: 2,
      a: [
        [1, 2],
        [2, 1],
      ],
    },
  ])
})

test('failed modifiers keep the document and its indexes intact', async (t) => {
  const c = await fixture(t, [[1, 2], 7])
  await c.createIndex({ a: 1 })
  const stream = c.watch()
  await assert.rejects(c.updateOne({}, { $push: { 'a.$[]': 3 } }), { code: 2 })
  await assert.rejects(c.updateOne({}, { $pop: { 'a.$[]': 1 } }), { code: 14 })
  assert.deepEqual((await c.findOne()).a, [[1, 2], 7])
  assert.equal(await c.countDocuments({ a: 3 }, { hint: { a: 1 } }), 0)
  assert.equal(await stream.tryNext(), null)
  await stream.close()
})
