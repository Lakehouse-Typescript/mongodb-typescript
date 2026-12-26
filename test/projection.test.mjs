import { test } from 'node:test'
import assert from 'node:assert/strict'
import { MongoClient } from 'mongodb'
import { MongoDB, serialize } from '../dist/index.js'
import { startServer } from '../dist/server.js'

async function sample(t) {
  const db = MongoDB.memory()
  t.after(() => db.close())
  const c = db.collection('rows')
  await c.insertOne({
    _id: 1,
    z: 9,
    x: 1,
    y: 2,
    box: { z: 1, a: 2, b: 4 },
    a: 7,
    arr: [{ z: 2, a: 1, b: 3 }, 42, null, [{ b: 4, a: 1 }, 9], { b: 1 }],
    end: 99,
  })
  return c
}
test('inclusion keeps source order and appends computed fields in expression order', async (t) => {
  const c = await sample(t)
  const spec = { x: '$z', a: 1, 'box.a': 1, 'box.z': 1, y: 1, original: '$x', _id: 1 }
  const expected = { _id: 1, y: 2, box: { z: 1, a: 2 }, a: 7, x: 9, original: 1 }
  for (const row of [
    await c.findOne({}, { projection: spec }),
    await c.aggregate([{ $project: spec }]).next(),
  ]) {
    assert.deepEqual(serialize(row), serialize(expected))
  }
  const result = await c
    .aggregate([{ $project: { end: 1, box: { a: 1, z: 1, computed: '$a' }, x: 1 } }])
    .next()
  assert.deepEqual(Object.keys(result), ['_id', 'x', 'box', 'end'])
  assert.deepEqual(Object.keys(result.box), ['z', 'a', 'computed'])
  assert.equal(result.box.computed, 7)
})
test('nested selections preserve array shape and compute against the original input', async (t) => {
  const c = await sample(t)
  const projected = await c.findOne({}, { projection: { _id: 0, 'arr.a': 1, 'arr.z': 1 } })
  assert.deepEqual(projected, { arr: [{ z: 2, a: 1 }, [{ a: 1 }], {}] })
  const row = await c
    .aggregate([{ $project: { _id: 0, arr: { n: '$x', b: 1 }, 'missing.value': '$gone' } }])
    .next()
  assert.deepEqual(row, {
    arr: [{ b: 3, n: 1 }, { n: 1 }, { n: 1 }, [{ b: 4, n: 1 }, { n: 1 }], { b: 1, n: 1 }],
    missing: {},
  })
  const excluded = await c.findOne({}, { projection: { 'arr.b': 0 } })
  assert.deepEqual(excluded.arr, [{ z: 2, a: 1 }, 42, null, [{ a: 1 }, 9], {}])
})
test('computed and selected fields named like inherited properties remain ordinary data', async (t) => {
  const c = await sample(t)
  const projection = {
    _id: 0,
    ['__proto__.tag']: '$z',
    'constructor.value': '$a',
    'toString.x': '$y',
  }
  const row = await c.aggregate([{ $project: projection }]).next()
  assert.deepEqual(row, {
    ['__proto__']: { tag: 9 },
    constructor: { value: 7 },
    toString: { x: 2 },
  })
  assert.equal(Object.hasOwn({}, 'tag'), false)
})
test('find slices differ from expression slices and element matches return one array item', async (t) => {
  const c = await sample(t)
  const sliced = await c.findOne({}, { projection: { arr: { $slice: -1 }, end: 1 } })
  assert.deepEqual(serialize(sliced), serialize({ _id: 1, arr: [{ b: 1 }], end: 99 }))
  assert.deepEqual((await c.findOne({}, { projection: { arr: { $slice: [1, 2] } } })).arr, [
    42,
    null,
  ])
  const row = await c.findOne({}, { projection: { arr: { $elemMatch: { b: 1 } }, end: 1 } })
  assert.deepEqual(serialize(row), serialize({ _id: 1, end: 99, arr: [{ b: 1 }] }))
  const computed = await c
    .aggregate([{ $project: { arr: { $slice: ['$arr', -1] }, end: 1 } }])
    .next()
  assert.deepEqual(serialize(computed), serialize(row))
})
test('positional find projections use the matching element before removing fields', async (t) => {
  const c = await sample(t)
  const projection = { 'arr.$': 1, end: 1 }
  assert.deepEqual(await c.find({ 'arr.b': 1 }).project(projection).next(), {
    _id: 1,
    arr: [{ b: 1 }],
    end: 99,
  })
  assert.deepEqual(
    (await c.findOne({ $and: [{ x: 1 }, { arr: { $elemMatch: { a: 1 } } }] }, { projection })).arr,
    [{ z: 2, a: 1, b: 3 }],
  )
  await assert.rejects(c.findOne({}, { projection }), { code: 51246 })
  await assert.rejects(c.aggregate([{ $project: projection }]).next(), { code: 31324 })
  const previous = await c.findOneAndUpdate({ 'arr.b': 1 }, { $set: { end: 100 } }, { projection })
  assert.deepEqual(previous, { _id: 1, arr: [{ b: 1 }], end: 99 })
})
test('invalid modes, duplicate paths and slice arguments have separate error codes', async (t) => {
  const c = await sample(t)
  for (const [projection, code] of [
    [{ x: 0, y: 1 }, 31253],
    [{ x: 1, y: 0 }, 31254],
    [{ x: 0, y: '$a' }, 31310],
    [{ x: {} }, 51270],
    [{ 'box.a': 1, box: 1 }, 31250],
    [{ box: 1, 'box.a': 1 }, 31249],
    [{ box: { a: 1 }, 'box.a': 1 }, 31250],
    [{ a: { $slice: [1, 2] } }, 28724],
    [{ a: { $slice: ['$arr', 2.5] } }, 28726],
    [{ a: { $slice: ['$arr', 1, 0] } }, 28729],
  ])
    await assert.rejects(c.aggregate([{ $project: projection }]).next(), { code })
})
test('driver projections keep the same order across cursor batches and collated array matches', async (t) => {
  const server = await startServer()
  const driver = new MongoClient(server.uri)
  t.after(async () => {
    await driver.close()
    await server.close()
  })
  const c = driver.db().collection('items')
  await c.insertMany([
    { _id: 1, b: 1, lines: [{ code: 'abc' }, { code: 'DEF' }], a: 2 },
    { _id: 2, a: 4, lines: [{ code: 'def' }], b: 3 },
  ])
  const rows = await c
    .find(
      { 'lines.code': 'def' },
      {
        projection: { a: 1, 'lines.$': 1, b: 1, copy: '$a' },
        collation: { locale: 'en', strength: 2 },
        batchSize: 1,
      },
    )
    .toArray()
  assert.deepEqual(rows.map(Object.keys), [
    ['_id', 'b', 'lines', 'a', 'copy'],
    ['_id', 'a', 'lines', 'b', 'copy'],
  ])
  assert.deepEqual(
    rows.map((r) => r.lines),
    [[{ code: 'DEF' }], [{ code: 'def' }]],
  )
})
