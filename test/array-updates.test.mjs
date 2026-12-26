import assert from 'node:assert/strict'
import { test } from 'node:test'
import { MongoClient } from 'mongodb'
import { MongoDB } from '../dist/index.js'
import { startServer } from '../dist/server.js'

async function fixture(t, rows = []) {
  const db = MongoDB.memory()
  t.after(() => db.close())
  const c = db.collection('rows')
  if (rows.length) await c.insertMany(structuredClone(rows))
  return c
}

test('nested filters select from the original elements once and share disjoint writes', async (t) => {
  const row = {
    _id: 1,
    a: [
      { k: 'A', b: [{ n: 1 }, { n: 2 }, { n: 3 }] },
      { k: 'B', b: [{ n: 2 }] },
      { k: 'a', b: [] },
    ],
  }
  const c = await fixture(t, [row])
  const result = await c.findOneAndUpdate(
    {},
    { $inc: { 'a.$[i].b.$[low].n': 1 }, $set: { 'a.$[j].b.$[high].flag': true, 'a.$[i].k': 'C' } },
    {
      arrayFilters: [
        { 'i.k': 'a' },
        { 'j.k': 'a' },
        { 'low.n': { $lte: 2 } },
        { 'high.n': { $gte: 2 } },
      ],
      collation: { locale: 'en', strength: 2 },
      returnDocument: 'after',
    },
  )
  assert.deepEqual(result.a, [
    { k: 'C', b: [{ n: 2 }, { n: 3, flag: true }, { n: 3, flag: true }] },
    row.a[1],
    { k: 'C', b: [] },
  ])
})

test('overlapping branches conflict before visiting an empty or missing inner array', async (t) => {
  const rows = [
    { _id: 1, a: [{ b: [] }] },
    { _id: 2, a: [{}] },
    { _id: 3, a: [{ b: [{ n: 1 }] }] },
  ]
  const c = await fixture(t, rows)
  const stream = c.watch()
  const arrayFilters = [{ i: { $exists: true } }, { j: { $exists: true } }]
  for (const { _id } of rows)
    for (const [p, q] of [
      ['a.$[i].b.$[].n', 'a.$[j].b.$[].n'],
      ['a.$[i].b.$[].n', 'a.$[j].b.0.other'],
      ['a.$[i].b', 'a.$[j].b.$[].n'],
    ])
      await assert.rejects(c.updateOne({ _id }, { $set: { [p]: 4, [q]: 7 } }, { arrayFilters }), {
        code: 40,
      })
  assert.deepEqual(await c.find().sort({ _id: 1 }).toArray(), rows)
  assert.equal(await stream.tryNext(), null)
  await stream.close()
})

test('change events count selected parents even when a child filter has no matches', async (t) => {
  const c = await fixture(t, [{ _id: 1, a: [{ b: [] }, { b: [1] }] }])
  const raw = c.watch([], { showRawUpdateDescription: true })
  const expanded = c.watch()
  await c.updateOne({}, { $set: { 'a.$[].b.$[item]': 8 } }, { arrayFilters: [{ item: 1 }] })
  assert.deepEqual((await raw.tryNext()).rawUpdateDescription.diff, {
    sa: { a: true, u1: { b: [8] } },
  })
  assert.deepEqual((await expanded.tryNext()).updateDescription.updatedFields, {
    'a.1': { b: [8] },
  })
  await raw.close()
  await expanded.close()
})

test('different inner identifiers conflict only on a shared element', async (t) => {
  const c = await fixture(t, [{ _id: 1, a: [{ b: [1, 2] }] }])
  const u = { $set: { 'a.$[i].b.$[k]': 8, 'a.$[j].b.$[l]': 9 } }
  const shared = [{ i: { $exists: true } }, { j: { $exists: true } }, { k: 1 }]
  await assert.rejects(c.updateOne({}, u, { arrayFilters: [...shared, { l: 1 }] }), { code: 40 })
  await c.updateOne({}, u, { arrayFilters: [...shared, { l: 2 }] })
  assert.deepEqual((await c.findOne()).a, [{ b: [8, 9] }])
})

test('ordered execution reports the first element error and rolls back just its document', async (t) => {
  const rows = [
    { _id: 1, a: [{ b: [2] }] },
    { _id: 2, a: [{ b: [1] }, { b: ['x'] }, {}] },
    { _id: 3, a: [{ b: [1] }, {}] },
  ]
  const c = await fixture(t, rows)
  const u = { $inc: { 'a.$[].b.$[]': 1 } }
  await assert.rejects(c.updateMany({}, u), { code: 14 })
  assert.deepEqual(await c.find().sort({ _id: 1 }).toArray(), [
    { _id: 1, a: [{ b: [3] }] },
    ...rows.slice(1),
  ])
  await assert.rejects(c.updateOne({ _id: 3 }, { $set: { 'a.$[].b.$[].x': 1 } }), { code: 28 })
  await assert.rejects(c.updateOne({ _id: 3 }, u), { code: 2, message: /a\.1\.b/ })
  assert.deepEqual(await c.findOne({ _id: 3 }), rows[2])
})

test('filter syntax errors precede matching while literal dollar names remain writable', async (t) => {
  const c = await fixture(t, [{ _id: 1, a: [{}, {}], meta: {}, obj: { '01': 3 } }])
  for (const [path, filters, code] of [
    ['$[].x', [], 2],
    ['$[i]', [{ i: 1 }], 2],
    ['a.$[i]', [{ $jsonSchema: {} }], 224],
    ['a.$[i]', [{ $and: [{ i: 1 }, { $expr: true }] }], 224],
    ['a.$[i]', [{}], 9],
    ['a.$[i]', [{ i: 1 }, { i: 2 }], 9],
    ['a.$[i]', [{ i: 1, j: 2 }], 9],
    ['a.$[]', [{ i: 1 }], 9],
    ['a.$[i]', [{ j: 1 }], 2],
    ['a.$[i]', [1], 14],
  ])
    await assert.rejects(
      c.updateOne({ _id: 7 }, { $set: { [path]: 9 } }, { arrayFilters: filters }),
      { code },
    )
  await c.updateOne(
    {},
    {
      $set: { 'a.$[i].$price': 7, 'meta.$[i]suffix': 5, 'meta.$[i': 4 },
      $rename: { 'obj.01': 'obj.saved' },
    },
    { arrayFilters: [{ $sampleRate: 1, i: { $exists: true } }] },
  )
  await c.updateOne({}, { $rename: { 'meta.$[i': 'meta.$price' } })
  assert.deepEqual(await c.findOne(), {
    _id: 1,
    a: [{ $price: 7 }, { $price: 7 }],
    meta: { '$[i]suffix': 5, $price: 4 },
    obj: { saved: 3 },
  })
  await assert.rejects(c.updateOne({}, { $set: { $price: 1 } }), { code: 52 })
  await assert.rejects(c.updateOne({}, { $rename: { 'a.01.$price': 'old' } }), { code: 2 })
  assert.equal((await c.updateOne({}, { $rename: { 'a.01.missing': 'old' } })).modifiedCount, 0)
})

test('filtered upserts use exact array equalities and report ambiguous seeds', async (t) => {
  const c = await fixture(t)
  const u = { $inc: { 'a.$[i]': 10 } }
  const opts = { upsert: true, arrayFilters: [{ i: { $gte: 2 } }] }
  for (const [n, query] of [
    { a: [1, 2] },
    { a: { $eq: [1, 2] } },
    { a: { $in: [[1, 2]] } },
    {
      a: {
        $in: [
          [1, 2],
          [1, 2],
        ],
      },
    },
    { a: { $all: [[1, 2]] } },
    { $or: [{ a: [1, 2] }] },
    { $and: [{ a: [1, 2] }, { n: 1 }] },
  ].entries()) {
    const result = await c.updateOne({ _id: n, ...query }, u, opts)
    assert.equal(result.upsertedId, n)
    assert.deepEqual((await c.findOne({ _id: n })).a, [1, 12])
  }
  for (const [query, code] of [
    [{ a: { $all: [1, 2] } }, 54],
    [{ a: [1, 2], 'a.0': 1 }, 54],
    [{ $and: [{ a: [1] }, { a: [1] }] }, 54],
    [{ a: { $in: [[1], [2]] } }, 2],
    [{ a: { $gt: 1 } }, 2],
    [{}, 2],
  ])
    await assert.rejects(c.updateOne({ _id: 8, ...query }, u, opts), { code })
  await assert.rejects(c.updateOne({ _id: 1, $expr: true }, u, opts), { code: 224 })
  assert.equal(await c.countDocuments(), 7)
})

test('pipeline and replacement upserts distinguish equality fields from immutable paths', async (t) => {
  const c = await fixture(t)
  await c.updateOne({ _id: 1, a: { $in: [7] } }, [{ $set: { x: '$a' } }], { upsert: true })
  assert.deepEqual(await c.findOne({ _id: 1 }), { _id: 1, a: 7, x: 7 })
  await c.replaceOne({ _id: { $in: [2] }, a: 1, 'a.b': 2 }, { z: true }, { upsert: true })
  assert.deepEqual(await c.findOne({ _id: 2 }), { _id: 2, z: true })
  await assert.rejects(c.replaceOne({ '_id.x': 3 }, { z: true }, { upsert: true }), { code: 111 })
  await assert.rejects(
    c.updateOne({ _id: 3, a: 1, 'a.x': 2 }, [{ $set: { n: 1 } }], { upsert: true }),
    { code: 54 },
  )
})

test('bulkWrite rejects invalid filter types before writes and keeps semantic errors per statement', async (t) => {
  const s = await startServer({ database: 'arrays' }),
    client = new MongoClient(s.uri)
  t.after(async () => {
    await client.close()
    await s.close()
  })
  const admin = client.db('admin'),
    c = client.db().collection('rows')
  await c.insertOne({ _id: 1, a: [1, 2] })
  const update = { update: 0, filter: { _id: 1 }, updateMods: { $set: { 'a.$[i]': 9 } } }
  const cmd = (arrayFilters) => ({
    bulkWrite: 1,
    ordered: false,
    ops: [
      { ...update, arrayFilters: [{ i: 2 }] },
      { ...update, arrayFilters },
    ],
    nsInfo: [{ ns: 'arrays.rows' }],
  })
  await assert.rejects(admin.command(cmd([1])), { code: 14 })
  assert.deepEqual((await c.findOne()).a, [1, 2])
  const result = await admin.command(cmd([{ i: 1, j: 2 }]))
  assert.equal(result.nErrors, 1)
  assert.equal(result.cursor.firstBatch.find((r) => r.idx === 1).code, 9)
  assert.deepEqual((await c.findOne()).a, [1, 9])
})
