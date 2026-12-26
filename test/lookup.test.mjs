import { test } from 'node:test'
import assert from 'node:assert/strict'
import { MongoClient } from 'mongodb'
import { MongoDB, Long, Decimal128 } from '../dist/index.js'
import { startServer } from '../dist/server.js'

function database(t) {
  const db = MongoDB.memory()
  t.after(() => db.close())
  return db
}
const base = { from: 'stock', localField: 'keys', foreignField: 'sku', as: 'hits' }
const lookup = (db, docs, spec = base, opts = {}) =>
  db.aggregate([{ $documents: { $literal: docs } }, { $lookup: spec }], opts).toArray()
const ids = (rows) => rows.map((r) => r.hits.map((item) => item._id))
test('joins flatten terminal keys once, match nulls and deduplicate by foreign position', async (t) => {
  const db = database(t)
  await db
    .collection('stock')
    .insertMany([
      { _id: 1, sku: [1, 2, 1] },
      { _id: 2 },
      { _id: 3, sku: [null, 2] },
      { _id: 4, sku: null },
      { _id: 5, sku: [] },
      { _id: 6, sku: [[1, 2]] },
      { _id: 7, sku: [1, 2] },
      { _id: 8, sku: 1 },
    ])
  const keys = [[], null, [2, 1, 2], [[1, 2]], [[]], 2, [1, 1, 1], false]
  assert.deepEqual(ids(await lookup(db, [{}, ...keys.map((keys) => ({ keys }))])), [
    [2, 3, 4],
    [2, 3, 4],
    [2, 3, 4],
    [1, 3, 7, 8],
    [6, 7],
    [5],
    [1, 3, 7],
    [1, 7, 8],
    [],
  ])
  const docs = [{ keys: [{ k: [2] }, {}] }, { keys: [{}, {}] }, { keys: [{ k: [null, 1] }] }]
  assert.deepEqual(ids(await lookup(db, docs, { ...base, localField: 'keys.k' })), [
    [1, 3, 7],
    [2, 3, 4],
    [1, 2, 3, 4, 7, 8],
  ])
  assert.deepEqual(ids(await lookup(db, docs, { ...base, localField: 'keys.0.k' })), [
    [1, 3, 7],
    [2, 3, 4],
    [1, 2, 3, 4, 7, 8],
  ])
})

test('regex keys are literal and numeric equality preserves 64-bit boundaries', async (t) => {
  const db = database(t)
  await db.collection('stock').insertMany([
    { _id: 1, sku: /red/i },
    { _id: 2, sku: 'RED' },
    { _id: 3, sku: /red/ },
    { _id: 4, sku: Long.MAX_VALUE },
    { _id: 5, sku: Decimal128.fromString('9223372036854775807') },
    { _id: 6, sku: Number(Long.MAX_VALUE) },
  ])
  const rows = await lookup(
    db,
    [{ keys: /red/i }, { keys: [/red/, 'red'] }, { keys: Long.MAX_VALUE }],
    base,
    { collation: { locale: 'en', strength: 2 } },
  )
  assert.deepEqual(ids(rows), [[1], [2, 3], [4, 5]])
})

test('nested joins inherit outer variables, shadow names and bind siblings against the parent', async (t) => {
  const db = database(t)
  await db.collection('stock').insertMany([
    { _id: 10, sku: 'tea', qty: 8 },
    { _id: 11, sku: 'tea', qty: 1 },
    { _id: 12, sku: 'lime', qty: 9 },
  ])
  const rows = await lookup(
    db,
    [
      { keys: 'tea', qty: 5 },
      { keys: 'lime', qty: 10 },
    ],
    {
      ...base,
      let: { needed: '$qty', label: '$$label' },
      pipeline: [
        { $match: { $expr: { $gte: ['$qty', '$$needed'] } } },
        {
          $lookup: {
            let: { needed: '$qty', prev: '$$needed' },
            pipeline: [
              { $documents: [{ order: '$$prev', available: '$$needed', label: '$$label' }] },
            ],
            as: 'summary',
          },
        },
        { $project: { summary: 1, n: '$$needed', id: '$$ROOT._id' } },
      ],
    },
    { let: { label: 'order' } },
  )
  assert.deepEqual(
    rows.map((r) => r.hits),
    [[{ _id: 10, summary: [{ order: 5, available: 8, label: 'order' }], n: 5, id: 10 }], []],
  )
})

test('inline document sources accept let variables and preserve explicit literals', async (t) => {
  const db = database(t)
  const input = [{ sku: 2 }, { sku: 1 }]
  const rows = await db
    .aggregate(
      [
        { $documents: { $literal: input } },
        { $sort: { sku: 1 } },
        {
          $lookup: {
            as: 'matched',
            localField: 'sku',
            foreignField: 'id',
            let: { price: { $multiply: ['$sku', 5] } },
            pipeline: [
              {
                $documents: [
                  { id: 1, price: '$$price' },
                  { id: 2, price: '$$price' },
                ],
              },
            ],
          },
        },
        { $unionWith: { pipeline: [{ $documents: '$$extras' }] } },
      ],
      { let: { extras: { $literal: [{ sku: '$literal' }] } } },
    )
    .toArray()
  assert.deepEqual(rows, [
    { sku: 1, matched: [{ id: 1, price: 5 }] },
    { sku: 2, matched: [{ id: 2, price: 10 }] },
    { sku: '$literal' },
  ])
  assert.deepEqual(input, [{ sku: 2 }, { sku: 1 }])
})
test('unwind keeps BSON index types and field order when output paths overlap', async (t) => {
  const db = database(t)
  const docs = [{ x: [], z: 1 }, { x: [1, 2] }, { x: 's' }, { x: null }, {}]
  const run = (path, includeArrayIndex) =>
    db
      .aggregate([
        { $documents: docs },
        { $unwind: { path, includeArrayIndex, preserveNullAndEmptyArrays: true } },
      ])
      .toArray()
  const rows = await run('$x', 'pos')
  assert.deepEqual(rows, [
    { z: 1, pos: null },
    { x: 1, pos: Long.ZERO },
    { x: 2, pos: Long.ONE },
    { x: 's', pos: null },
    { x: null, pos: null },
    { pos: null },
  ])
  const overlap = await run('$x', 'x.pos')
  assert.deepEqual(Object.keys(overlap[0]), ['x', 'z'])
  assert.deepEqual(overlap[0].x, { pos: null })
  assert.deepEqual(overlap[2].x, { pos: Long.ONE })
  assert.equal((await run('$x.0', 'pos')).length, 5)
})
test('invalid join stages fail even without input and validate nested view dependencies', async (t) => {
  const db = database(t)
  for (const [spec, code] of [
    [{ from: 'stock', as: 'hits' }, 9],
    [{ ...base, let: {} }, 9],
    [{ ...base, pipeline: [1] }, 14],
    [{ ...base, let: { a: 1, b: '$$a' }, pipeline: [] }, 17276],
    [{ ...base, pipeline: [{ $match: { $expr: '$$unbound' } }] }, 17276],
    [{ ...base, pipeline: [{ $out: 'saved' }] }, 51047],
    [{ ...base, as: 'a.' }, 40353],
    [
      {
        as: 'a',
        pipeline: [
          { $documents: [] },
          { $unionWith: { coll: 'stock', pipeline: [{ $merge: 'saved' }] } },
        ],
      },
      31441,
    ],
  ])
    await assert.rejects(lookup(db, [], spec), { code })
  await assert.rejects(
    db.createCollection('loop', {
      viewOn: 'empty',
      pipeline: [{ $lookup: { ...base, from: 'loop' } }],
    }),
    { code: 166 },
  )
  await db.createCollection('v', { viewOn: 'stock', pipeline: [] })
  await assert.rejects(lookup(db, [], { ...base, from: 'v' }, { collation: { locale: 'en' } }), {
    code: 167,
  })
  let pipeline = []
  for (let i = 0; i < 21; i++) pipeline = [{ $lookup: { from: 'stock', as: 'hit', pipeline } }]
  await assert.rejects(db.collection('empty').aggregate(pipeline).toArray(), { code: 232 })
})
test('uncorrelated random subqueries draw independently and sample without replacement', async (t) => {
  const db = database(t)
  await db.collection('stock').insertMany(Array.from({ length: 10 }, (_, i) => ({ _id: i })))
  const docs = [{}, {}]
  let draws = 0
  t.mock.method(Math, 'random', () => (draws++ % 2 ? 0.9 : 0))
  const sub = (pipeline) => lookup(db, docs, { from: 'stock', as: 'hits', pipeline })
  assert.deepEqual(ids(await sub([{ $sample: { size: 1 } }])), [[0], [9]])
  const sampled = await sub([{ $sample: { size: Long.MAX_VALUE } }])
  for (const group of ids(sampled)) assert.equal(new Set(group).size, 10)
  const values = await sub([{ $limit: 1 }, { $project: { value: { $rand: {} } } }])
  assert.deepEqual(
    values.map((x) => x.hits[0].value),
    [0, 0.9],
  )
  const selected = await sub([{ $limit: 1 }, { $match: { $sampleRate: 0.5 } }])
  assert.deepEqual(ids(selected), [[0], []])
})
test('driver batches, transactions, duplicate view results and embedded reads agree', async (t) => {
  const server = await startServer()
  const client = new MongoClient(server.uri, { promoteLongs: false })
  t.after(async () => {
    await client.close()
    await server.close()
  })
  const db = client.db()
  await db.collection('stock').insertMany([
    { _id: 1, sku: 'red', sizes: [2, 2] },
    { _id: 2, sku: 'blue', sizes: [4] },
  ])
  await db.createCollection('sizes', { viewOn: 'stock', pipeline: [{ $unwind: '$sizes' }] })
  await db.collection('orders').insertMany([
    { _id: 1, keys: ['red', 'red'] },
    { _id: 2, keys: 'blue' },
  ])
  const stages = [
    { $lookup: { ...base, from: 'sizes' } },
    { $unwind: { path: '$hits', includeArrayIndex: 'i' } },
  ]
  const rows = await db.collection('orders').aggregate(stages, { batchSize: 1 }).toArray()
  assert.deepEqual(
    rows.map((r) => [r.hits._id, r.i.toBigInt()]),
    [
      [1, 0n],
      [1, 1n],
      [2, 0n],
    ],
  )
  await server.db.transaction(async (tx) => {
    await tx.collection('stock').insertOne({ _id: 3, sku: 'blue', sizes: [6] })
    const after = await tx.collection('orders').aggregate(stages).toArray()
    assert.deepEqual(
      after.map((r) => r.hits.sizes),
      [2, 2, 4, 6],
    )
  })
  assert.equal((await db.collection('orders').aggregate(stages).toArray()).length, 4)
})
