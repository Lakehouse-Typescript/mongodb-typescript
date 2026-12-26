import { test } from 'node:test'
import assert from 'node:assert/strict'
import { MongoClient } from 'mongodb'
import { MongoDB, Long } from '../dist/index.js'
import { startServer } from '../dist/server.js'

function database(t) {
  const db = MongoDB.memory()
  t.after(() => db.close())
  return db
}

test('dotted and nested assignments traverse all array levels against the original input', async (t) => {
  const db = database(t)
  const row = {
    _id: 1,
    lines: [{ sku: 'A', qty: 2 }, { qty: 3 }, [null, { sku: 'B', qty: 1 }], 4, []],
    batch: 5,
  }
  const c = db.collection('orders')
  await c.insertOne(row)
  const result = await c
    .aggregate([
      { $set: { 'lines.batch': '$batch', lines: { qty: '$lines.qty' }, copy: '$lines', batch: 7 } },
    ])
    .next()
  assert.deepEqual(result, {
    _id: 1,
    lines: [
      { sku: 'A', qty: [2, 3], batch: 5 },
      { qty: [2, 3], batch: 5 },
      [
        { batch: 5, qty: [2, 3] },
        { sku: 'B', qty: [2, 3], batch: 5 },
      ],
      { batch: 5, qty: [2, 3] },
      [],
    ],
    batch: 7,
    copy: row.lines,
  })
  result.lines[0].qty.push(9)
  assert.deepEqual(result.lines[1].qty, [2, 3])
  assert.deepEqual(await c.findOne({}), row)
  assert.deepEqual(
    await c
      .aggregate([{ $set: { 'lines.0': 1 } }, { $project: { first: { $first: '$lines' } } }])
      .next(),
    { _id: 1, first: { sku: 'A', qty: 2, 0: 1 } },
  )
})

test('object syntax preserves siblings, explicit literals replace values and empty objects reset them', async (t) => {
  const c = database(t).collection('items')
  await c.insertOne({ _id: 1, x: { a: 3, b: 4 }, z: 7 })
  const add = (fields) => c.aggregate([{ $addFields: fields }]).next()
  const result = await add({ x: { a: 1 }, 'x.c': 2, 'm.x.y': 1, q: 3, 'm.z': true })
  assert.deepEqual(result.x, { a: 1, b: 4, c: 2 })
  assert.deepEqual(Object.keys(result), ['_id', 'x', 'z', 'm', 'q'])
  assert.deepEqual(result.m, { x: { y: 1 }, z: true })
  assert.deepEqual((await add({ x: { $literal: { a: '$z' } } })).x, { a: '$z' })
  assert.deepEqual((await add({ x: {} })).x, {})
  assert.deepEqual((await add({ x: {}, 'x.c': 2 })).x, { a: 3, b: 4, c: 2 })
  assert.deepEqual((await add({ 'x.b': '$x.a', 'x.a': '$x.b' })).x, { a: 4, b: 3 })
})

test('$$REMOVE builds missing parents while $unset preserves scalar children and empty arrays', async (t) => {
  const db = database(t)
  const source = { $documents: [{ x: [4, null, { k: 1, v: 2 }, [{ k: 3 }], []] }] }
  assert.deepEqual(await db.aggregate([source, { $unset: ['x.k', 'y.k'] }]).next(), {
    x: [4, null, { v: 2 }, [{}], []],
  })
  assert.deepEqual(
    await db.aggregate([source, { $set: { 'x.k': '$$REMOVE', 'y.k': '$missing' } }]).next(),
    { x: [{}, {}, { v: 2 }, [{}], []], y: {} },
  )
  assert.deepEqual(
    await db.aggregate([source, { $set: { 'x.k': { $cond: [false, 1, '$$REMOVE'] } } }]).next(),
    { x: [{}, {}, { v: 2 }, [{}], []] },
  )
})

test('mergeObjects accepts a single array, ignores nulls and preserves object order', async (t) => {
  const db = database(t)
  const source = {
    $documents: [{ parts: [null, { v: 2, a: 1 }, { b: 3, v: null }, null, { a: Long.MAX_VALUE }] }],
  }
  const row = await db.aggregate([source, { $replaceWith: { $mergeObjects: '$parts' } }]).next()
  assert.deepEqual(row, { v: null, a: Long.MAX_VALUE, b: 3 })
  assert.deepEqual(Object.keys(row), ['v', 'a', 'b'])
  assert.deepEqual(
    await db
      .aggregate([
        source,
        {
          $replaceRoot: {
            newRoot: { $mergeObjects: [{ a: 5 }, { a: '$$REMOVE', b: '$missing' }] },
          },
        },
      ])
      .next(),
    { a: 5 },
  )
  await assert.rejects(db.aggregate([source, { $replaceWith: '$missing' }]).toArray(), {
    code: 40228,
  })
})

test('field assignment paths are own properties, including special JavaScript names', async (t) => {
  const db = database(t)
  const out = await db
    .aggregate([
      { $documents: [{}] },
      { $set: { '__proto__.tag': 3, 'constructor.prototype.value': 2, 'toString.k': 'a' } },
    ])
    .next()
  assert.equal(Object.getPrototypeOf(out), Object.prototype)
  assert.equal(Object.hasOwn(out, '__proto__'), true)
  assert.equal(out.__proto__.tag, 3)
  assert.deepEqual(out.constructor, { prototype: { value: 2 } })
  assert.deepEqual(out.toString, { k: 'a' })
  assert.equal(Object.hasOwn(Object.prototype, 'tag'), false)
})

test('syntax validation on empty sources covers collisions, conditionals and replacements', async (t) => {
  const c = database(t).collection('empty')
  for (const [stage, code] of [
    [{ $set: { x: 1, 'x.y': 2 } }, 40176],
    [{ $addFields: { 'x.y': 2, x: { y: 3 } } }, 40176],
    [{ $set: { x: { 'a.b': 1 } } }, 40183],
    [{ $set: { a: { b: 1, $literal: 2 } } }, 40181],
    [{ $set: { x: { $cond: [false, { $unknown: 1 }, 2] } } }, 168],
    [{ $addFields: { x: { $cond: { if: true, then: 1 } } } }, 17082],
    [{ $project: { a: { $ifNull: ['$x'] } } }, 1257300],
    [{ $set: { a: { $eq: ['$a'] } } }, 16020],
    [{ $replaceWith: { 'a.b': 1 } }, 16412],
    [{ $replaceRoot: null }, 40229],
    [{ $replaceRoot: {} }, 40414],
    [{ $replaceRoot: { newRoot: '$x', z: 1 } }, 40415],
    [{ $project: {} }, 51272],
    [{ $unset: [] }, 31119],
    [{ $unset: ['x', false] }, 31120],
    [{ $unset: ['x', 'x'] }, 31250],
    [{ $unset: ['x', 'x.a'] }, 31249],
    [{ $unset: ['x.a', 'x'] }, 31250],
    [{ $set: { k: { $switch: { branches: [{ case: false, then: 2 }] } } } }, 40069],
    [
      {
        $set: {
          k: {
            $switch: {
              branches: [
                { case: true, then: 1 },
                { case: false, then: '$$unknown' },
              ],
            },
          },
        },
      },
      17276,
    ],
  ])
    await assert.rejects(c.aggregate([stage]).toArray(), { code })
  assert.deepEqual(await c.aggregate([{ $replaceRoot: { newRoot: '$missing' } }]).toArray(), [])
})
test('constant errors differ between aggregation planning and lazy update expressions', async (t) => {
  const c = database(t).collection('items')
  const bad = { $mergeObjects: [null, 1] }
  for (const op of ['$project', '$set', '$replaceWith']) {
    const stages = [{ [op]: { v: bad } }]
    await assert.rejects(c.aggregate(stages).toArray(), { code: 40400 })
    assert.equal((await c.updateOne({}, stages)).matchedCount, 0)
  }
  await c.insertOne({ _id: 1 })
  const stages = [{ $set: { v: { $cond: [false, { $divide: [1, 0] }, 'ok'] } } }]
  await assert.rejects(c.aggregate(stages).toArray(), { code: 2 })
  assert.equal((await c.updateOne({}, stages)).modifiedCount, 1)
  assert.equal((await c.findOne({})).v, 'ok')
  const skip = {
    $switch: {
      branches: [
        { case: false, then: bad },
        { case: true, then: 2 },
      ],
    },
  }
  assert.equal((await c.aggregate([{ $set: { v: skip } }]).next()).v, 2)
})

test('pipeline upserts retain a query identifier and count edits before restoring it', async (t) => {
  const c = database(t).collection('items')
  const result = await c.updateOne({ _id: 42 }, [{ $replaceWith: { name: 'apple' } }], {
    upsert: true,
  })
  assert.equal(result.upsertedId, 42)
  assert.equal((await c.updateOne({}, [{ $unset: '_id' }])).modifiedCount, 1)
  assert.equal((await c.updateOne({}, [{ $replaceWith: '$$ROOT' }])).modifiedCount, 0)
  assert.equal(
    (await c.updateOne({}, [{ $replaceWith: { name: '$name', _id: '$_id' } }])).modifiedCount,
    1,
  )
  await assert.rejects(c.updateOne({}, [{ $match: {} }]), { code: 72 })
  await assert.rejects(
    c.updateOne({}, [{ $set: { name: 'b' } }], { arrayFilters: [{ 'i.a': 1 }] }),
    { code: 9 },
  )
  await assert.rejects(c.updateOne({}, [{ $set: { _id: 43 } }]), { code: 66 })
  await assert.rejects(c.updateOne({}, [{ $set: { _id: [] } }]), { code: 53 })
  await assert.rejects(c.updateOne({ _id: 43 }, [{ $set: { _id: [] } }], { upsert: true }), {
    code: 54,
  })
  assert.deepEqual(await c.find().toArray(), [{ _id: 42, name: 'apple' }])
})

test('driver updates, multikey indexes, views and transaction rollback share the same traversal', async (t) => {
  const server = await startServer()
  const client = new MongoClient(server.uri)
  t.after(async () => {
    await client.close()
    await server.close()
  })
  const db = client.db(),
    c = db.collection('orders')
  await c.insertOne({
    _id: 1,
    lines: [
      { sku: 'a', price: 3 },
      { sku: 'b', price: 5 },
    ],
  })
  await c.createIndex({ 'lines.approved': 1 })
  const after = await c.findOneAndUpdate(
    { _id: 1 },
    [{ $set: { 'lines.approved': '$$value' } }, { $unset: 'lines.price' }],
    { let: { value: true }, returnDocument: 'after' },
  )
  assert.deepEqual(after.lines, [
    { sku: 'a', approved: true },
    { sku: 'b', approved: true },
  ])
  assert.equal(
    (await c.find({ 'lines.approved': true }).hint({ 'lines.approved': 1 }).toArray()).length,
    1,
  )
  const v = await db.createCollection('summary', {
    viewOn: 'orders',
    pipeline: [{ $set: { lines: { order: '$_id' } } }],
  })
  assert.deepEqual(
    (await v.findOne({})).lines,
    after.lines.map((item) => ({ ...item, order: 1 })),
  )
  await assert.rejects(
    server.db.transaction(async (tx) => {
      const orders = tx.collection('orders')
      await orders.updateOne({}, [{ $set: { 'lines.approved': false } }])
      assert.equal((await orders.findOne({})).lines[1].approved, false)
      throw Error('roll back')
    }),
    /roll back/,
  )
  assert.deepEqual(await c.findOne({}), after)
})
