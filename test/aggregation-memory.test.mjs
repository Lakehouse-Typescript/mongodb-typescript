import assert from 'node:assert/strict'
import { test } from 'node:test'
import { MongoClient } from 'mongodb'
import { MongoDB, EmbeddedClient, Binary, Decimal128 } from '../dist/index.js'
import { startServer } from '../dist/server.js'

const range = 'internalQueryMaxRangeBytes',
  push = 'internalQueryMaxPushBytes'
const exceeded = (promise) => assert.rejects(promise, { code: 146 })
const group = (op, arg, id = null) => ({ $group: { _id: id, values: { [op]: arg } } })
const page = [{ $project: { _id: 0, v: { $range: [0, 2] } } }]
function database(t, aggregationLimits) {
  const db = MongoDB.memory({ aggregationLimits })
  t.after(() => db.close())
  return db
}
async function fixture(db, values) {
  const c = db.collection('items')
  await c.insertMany(values.map((x, _id) => ({ _id, x })))
  return c
}
async function wire(t, opts) {
  const server = await startServer(opts)
  const client = new MongoClient(server.uri, { serverSelectionTimeoutMS: 3000 })
  t.after(async () => {
    await client.close()
    await server.close()
  })
  return { client, admin: client.db('admin'), db: server.db }
}
test('limits validate before opening a database, client or server and keep caller settings immutable', async (t) => {
  for (const aggregationLimits of [
    null,
    [],
    { other: 1 },
    { pushBytes: 0 },
    { rangeBytes: '18' },
    { addToSetBytes: -1 },
    { topNBytes: 1.5 },
    { facetBytes: Infinity },
    { lookupBytes: 16793599 },
  ]) {
    assert.throws(() => MongoDB.memory({ aggregationLimits }))
    assert.throws(() => new EmbeddedClient({ aggregationLimits }))
    await assert.rejects(startServer({ aggregationLimits }))
  }
  const limits = { rangeBytes: 72 }
  const a = database(t, limits),
    b = database(t, { rangeBytes: 73 })
  limits.rangeBytes = 1024
  const ca = await fixture(a, [1]),
    cb = await fixture(b, [1])
  await exceeded(ca.aggregate(page).toArray())
  assert.deepEqual(await cb.aggregate(page).toArray(), [{ v: [0, 1] }])
  await assert.rejects(startServer({ db: a, aggregationLimits: limits }))
})
test('each group and each accumulator gets an independent budget, including when disk use is enabled', async (t) => {
  const db = database(t, { pushBytes: 19, addToSetBytes: 10 })
  const c = await fixture(db, [1, 1, 2, 2])
  const split = {
    $group: { _id: '$x', a: { $push: '$x' }, b: { $push: '$x' }, unique: { $addToSet: '$x' } },
  }
  assert.deepEqual(await c.aggregate([split, { $sort: { _id: 1 } }]).toArray(), [
    { _id: 1, a: [1, 1], b: [1, 1], unique: [1] },
    { _id: 2, a: [2, 2], b: [2, 2], unique: [2] },
  ])
  for (const op of ['$push', '$addToSet'])
    for (const allowDiskUse of [true, false]) {
      await exceeded(c.aggregate([group(op, '$x'), { $count: 'n' }], { allowDiskUse }).toArray())
    }
  assert.equal(await c.countDocuments(), 4)
})
test('slot values account for BSON payload, UTF-8 bytes, computed arrays and short strings', async (t) => {
  const db = database(t, { pushBytes: 25 })
  const c = await fixture(db, [
    'é'.repeat(5),
    'é'.repeat(6),
    new Binary(new Uint8Array(10)),
    new Binary(new Uint8Array(11)),
    Decimal128.fromString('1'),
    [1],
    [1, 2],
  ])
  for (const [x, ok] of [
    [0, true],
    [1, false],
    [2, true],
    [3, false],
    [4, false],
    [5, true],
    [6, false],
  ]) {
    const p = c.aggregate([{ $skip: x }, { $limit: 1 }, group('$push', '$x')]).toArray()
    if (ok) assert.equal((await p)[0].values.length, 1)
    else await exceeded(p)
  }
  await exceeded(c.aggregate([{ $limit: 1 }, group('$push', { $literal: [1] })]).toArray())
})
test('ranked and positional accumulators release the old payload on replacement', async (t) => {
  const db = database(t, { topNBytes: 45 })
  const c = await fixture(db, [30, 20, 10, 0, -1, -2])
  for (const [op, expected] of [
    ['$firstN', [30, 20]],
    ['$lastN', [-1, -2]],
    ['$minN', [-2, -1]],
    ['$maxN', [30, 20]],
    ['$topN', [-2, -1]],
    ['$bottomN', [20, 30]],
  ]) {
    const arg =
      op === '$topN' || op === '$bottomN'
        ? { sortBy: { x: 1 }, output: '$x', n: 2 }
        : { input: '$x', n: 2 }
    const [{ values }] = await c.aggregate([group(op, arg)]).toArray()
    assert.deepEqual(values, expected)
  }
  await exceeded(c.aggregate([group('$topN', { output: '$x', sortBy: { x: 1 }, n: 3 })]).toArray())
  await exceeded(c.aggregate([group('$firstN', { input: '$x', n: 5 })]).toArray())
})
test('classic groups, automatic buckets, facets and growing windows apply their own accounting', async (t) => {
  const db = database(t, { pushBytes: 103, facetBytes: 266 })
  const c = await fixture(db, [1, 2, 3])
  assert.equal((await c.aggregate([group('$push', '$x')]).next()).values.length, 3)
  await exceeded(c.aggregate([{ $facet: { all: [group('$push', '$x')] } }]).toArray())
  await exceeded(
    c
      .aggregate([{ $bucketAuto: { groupBy: '$x', buckets: 1, output: { a: { $push: '$x' } } } }])
      .toArray(),
  )
  await exceeded(c.aggregate([{ $setWindowFields: { output: { a: { $push: '$x' } } } }]).toArray())
  const rolling = await c
    .aggregate([
      {
        $setWindowFields: {
          sortBy: { x: 1 },
          output: { a: { $push: '$x', window: { documents: [-1, 0] } } },
        },
      },
    ])
    .toArray()
  assert.deepEqual(
    rolling.map((x) => x.a),
    [[1], [1, 2], [2, 3]],
  )
  const branch = [{ $limit: 1 }]
  assert.equal((await c.aggregate([{ $facet: { a: branch, b: branch } }]).next()).a[0].x, 1)
  await assert.rejects(
    c
      .aggregate([{ $facet: { a: branch, b: branch, c: branch } }, { $count: 'n' }], {
        allowDiskUse: true,
      })
      .toArray(),
    { code: 4031700 },
  )
})
test('array expressions charge the mapped output and current reduction, and check range before allocation', async (t) => {
  const db = database(t, { rangeBytes: 73, mapReduceBytes: 48 })
  const c = await fixture(db, [2])
  const project = (expr) => c.aggregate([{ $project: { _id: 0, a: expr } }]).next()
  assert.deepEqual(await project({ $range: [0, '$x'] }), { a: [0, 1] })
  await exceeded(project({ $range: [0, 2000000000] }))
  assert.deepEqual(await project({ $map: { input: [1, 2, 3], in: '$$this' } }), { a: [1, 2, 3] })
  await exceeded(project({ $map: { input: [1, 2, 3, 4], in: '$$this' } }))
  const reduce = (input, initialValue, expr) =>
    project({ $reduce: { input, initialValue, in: expr } })
  assert.deepEqual(await reduce([1, 2, 3, 4], 0, { $add: ['$$value', '$$this'] }), { a: 10 })
  await exceeded(reduce(['abc', 'def', 'ghijklmnop'], '', { $concat: ['$$value', '$$this'] }))
  assert.deepEqual(await project({ $filter: { input: [1, 2, 3, 4], cond: true } }), {
    a: [1, 2, 3, 4],
  })
  await exceeded(c.updateMany({}, [{ $set: { a: { $range: [0, 100] } } }]))
  assert.equal((await c.findOne()).a, undefined)
})
test('runtime parameter changes are shared with the client, new databases and transactions', async (t) => {
  const owner = await EmbeddedClient.open({ aggregationLimits: { rangeBytes: 73 } })
  t.after(() => owner.close())
  const { client, admin } = await wire(t, { client: owner, transactions: true })
  const c = await fixture(owner.db('test'), [2])
  assert.equal((await admin.command({ getParameter: 1, [range]: 1 }))[range], 73)
  assert.deepEqual(await c.aggregate(page).toArray(), [{ v: [0, 1] }])
  assert.equal((await admin.command({ setParameter: 1, [range]: 72 })).was, 73)
  await exceeded(c.aggregate(page).toArray())
  await assert.rejects(client.db('test').collection('items').aggregate(page).toArray(), {
    code: 146,
    codeName: 'ExceededMemoryLimit',
  })
  await exceeded(
    owner.transaction((tx) => tx.db('test').collection('items').aggregate(page).toArray()),
  )
  await exceeded((await fixture(owner.db('new'), [1])).aggregate(page).toArray())
  await assert.rejects(admin.command({ setParameter: 1, [range]: 73, [push]: 0 }), { code: 2 })
  assert.equal((await admin.command({ getParameter: 1, [range]: 1 }))[range], 72)
  await admin.command({ setParameter: 1, [range]: 73 })
  assert.deepEqual(await c.aggregate(page).toArray(), [{ v: [0, 1] }])
})
test('single database transactions, inline documents, nested lookups and views inherit limits', async (t) => {
  const db = database(t, { rangeBytes: 72 })
  const c = await fixture(db, [1])
  await exceeded(db.transaction((tx) => tx.collection('items').aggregate(page).toArray()))
  await exceeded(db.aggregate([{ $documents: [{}] }, ...page]).toArray())
  await exceeded(c.aggregate([{ $lookup: { from: 'items', pipeline: page, as: 'r' } }]).toArray())
  await db.createCollection('tooMany', {
    viewOn: 'items',
    pipeline: [{ $project: { v: { $range: [0, { $add: ['$x', 1] }] } } }],
  })
  await exceeded(db.collection('tooMany').find().toArray())
})
test('failed pipelines leave output collections unchanged and the connection reusable', async (t) => {
  const { client, admin } = await wire(t, { aggregationLimits: { pushBytes: 18 } })
  const db = client.db('test')
  const c = await fixture(db, [1, 2])
  await db.collection('output').insertOne({ _id: 'original' })
  await assert.rejects(c.aggregate([group('$push', '$x'), { $out: 'output' }]).toArray(), {
    code: 146,
    codeName: 'ExceededMemoryLimit',
  })
  assert.deepEqual(await db.collection('output').find().toArray(), [{ _id: 'original' }])
  await admin.command({ setParameter: 1, [push]: 19 })
  await c.aggregate([group('$push', '$x'), { $out: 'output' }]).toArray()
  assert.deepEqual(await db.collection('output').findOne(), { _id: null, values: [1, 2] })
})

test('change stream expressions use the limits in force at stream creation', async (t) => {
  const { db, admin } = await wire(t, { aggregationLimits: { rangeBytes: 72 } })
  const items = db.collection('items')
  const pipeline = [{ $addFields: { part: { $range: [0, '$fullDocument.n'] } } }]
  const stream = items.watch(pipeline)
  await admin.command({ setParameter: 1, [range]: 73 })
  const next = items.watch(pipeline)
  try {
    await items.insertOne({ _id: 1, n: 2 })
    await exceeded(stream.next())
    assert.deepEqual((await next.next()).part, [0, 1])
  } finally {
    await stream.close()
    await next.close()
  }
})
test('constant ranges are validated on empty input and positional array expressions respect limits', async (t) => {
  const db = database(t, { rangeBytes: 72, topNBytes: 167 })
  const c = await fixture(db, [1, 2])
  await exceeded(c.aggregate([{ $match: { x: 99 } }, ...page]).toArray())
  await exceeded(c.aggregate([{ $project: { a: { $firstN: { input: [1], n: 1 } } } }]).toArray())
  assert.equal((await c.findOne({ _id: 1 })).x, 2)
})
