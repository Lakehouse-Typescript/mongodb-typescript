import { test } from 'node:test'
import assert from 'node:assert/strict'
import {
  MongoDB,
  ObjectId,
  Long,
  Decimal128,
  Binary,
  MongoError,
  BulkWriteError,
} from '../dist/index.js'

test('collections isolate input, output and BSON values', async () => {
  const db = await MongoDB.open()
  const c = db.collection('events')
  const input = {
    person: { name: 'Ada' },
    tags: ['a'],
    at: new Date(1),
    amount: Decimal128.fromString('9.75'),
    big: Long.fromString('9007199254740995'),
    data: new Binary(Uint8Array.of(42)),
  }
  const { insertedId } = await c.insertOne(input)
  assert.ok(insertedId instanceof ObjectId)
  const doc = await c.findOne({ _id: insertedId })
  assert.deepEqual(doc, { _id: insertedId, ...input })
  doc.tags.push('changed')
  doc.at.setTime(4)
  input.person.name = 'changed'
  const stored = await c.findOne()
  assert.equal(stored.person.name, 'Ada')
  assert.equal(stored.at.getTime(), 1)
  assert.deepEqual(stored.tags, ['a'])
  assert.equal((await c.find({ _id: insertedId }).explain()).stage, 'IXSCAN')
  await db.close()
  await assert.rejects(c.findOne(), { code: 91 })
})
test('query operators, nested array traversal and projection', async () => {
  const c = (await MongoDB.open()).collection('a')
  await c.insertMany([
    {
      _id: 1,
      name: 'Ana',
      x: [
        { n: 1, m: 3 },
        { n: 4, m: 1 },
      ],
    },
    { _id: 2, name: 'Ben', x: [{ n: 2, m: 3 }] },
    { _id: 3, x: null },
    { _id: 4 },
  ])
  assert.equal(await c.countDocuments({ 'x.n': 1, 'x.m': 1 }), 1)
  assert.equal(await c.countDocuments({ x: { $elemMatch: { n: 1, m: 1 } } }), 0)
  assert.equal(await c.countDocuments({ x: null }), 2)
  assert.equal(await c.countDocuments({ x: { $exists: false } }), 1)
  assert.deepEqual(await c.find({ name: /^an/i }).project({ 'x.n': 1, _id: 0 }).toArray(), [
    { x: [{ n: 1 }, { n: 4 }] },
  ])
  assert.equal(await c.countDocuments({ $or: [{ name: 'Ben' }, { x: { $size: 2 } }] }), 2)
  assert.deepEqual(
    await c.find({}).sort({ 'x.n': -1 }).skip(1).limit(1).project({ _id: 1 }).toArray(),
    [{ _id: 2 }],
  )
  await assert.rejects(c.find({ x: { $unknown: 1 } }).toArray(), MongoError)
  await assert.rejects(c.find().project({ x: 1, name: 0 }).toArray(), { code: 31254 })
})
test('cursor iteration, re-execution and stable results', async () => {
  const c = (await MongoDB.open()).collection('a')
  await c.insertMany([{ _id: 1 }, { _id: 2 }])
  const cursor = c.find().sort({ _id: 1 })
  assert.equal((await cursor.next())._id, 1)
  await c.insertOne({ _id: 3 })
  assert.deepEqual(await cursor.toArray(), [{ _id: 2 }])
  assert.equal(await cursor.next(), null)
  cursor.rewind()
  const ids = []
  for await (const row of cursor) ids.push(row._id)
  assert.deepEqual(ids, [1, 2, 3])
  assert.equal(await cursor.hasNext(), false)
})
test('unique multikey, sparse, partial, compound and numeric index keys', async () => {
  const c = (await MongoDB.open()).collection('a')
  await c.createIndex({ tags: 1 }, { unique: true, sparse: true })
  await c.createIndex(
    { tenant: 1, email: 1 },
    { unique: true, partialFilterExpression: { active: true } },
  )
  await c.insertMany([
    { _id: 1, tags: [1, 1, 2], tenant: 5, active: true, email: 'a' },
    { _id: 2, tenant: 5, email: 'a' },
    { _id: 3 },
  ])
  await assert.rejects(c.insertOne({ _id: 4, tags: [Long.fromNumber(1)] }), { code: 11000 })
  await assert.rejects(c.updateOne({ _id: 2 }, { $set: { active: true } }), { code: 11000 })
  assert.equal((await c.findOne({ _id: 2 })).active, undefined)
  assert.deepEqual(await c.find({ tags: Decimal128.fromString('2.0') }).explain(), {
    stage: 'IXSCAN',
    indexName: 'tags_1',
    totalDocsExamined: 1,
    nReturned: 1,
  })
  await c.deleteOne({ _id: 1 })
  await c.insertOne({ _id: 4, tags: [1] })
  await c.createIndex({ tenant: 1, email: -1 })
  assert.equal((await c.find({ tenant: 5, email: 'a' }).explain()).stage, 'IXSCAN')
  await assert.rejects(c.createIndex({ x: 1 }, { unique: true }), { code: 11000 })
  assert.ok(!(await c.indexes()).some((i) => i.name === 'x_1'))
  await c.dropIndexes()
  assert.deepEqual(
    (await c.indexes()).map((i) => i.name),
    ['_id_'],
  )
})
test('positional, pipeline, replace, upsert and atomic find-and-modify', async () => {
  const c = (await MongoDB.open()).collection('a')
  const r = await c.updateOne(
    { _id: 1, 'info.a': 3 },
    { $setOnInsert: { items: [{ n: 2 }, { n: 4 }] }, $inc: { count: 1 } },
    { upsert: true },
  )
  assert.equal(r.upsertedId, 1)
  await c.updateOne({ 'items.n': 2 }, { $set: { 'items.$.flag': true } })
  await c.updateOne({}, { $inc: { 'items.$[i].n': 3 } }, { arrayFilters: [{ 'i.n': { $gte: 4 } }] })
  assert.deepEqual((await c.findOne()).items, [{ n: 2, flag: true }, { n: 7 }])
  const doc = await c.findOneAndUpdate(
    {},
    [{ $set: { count: { $add: ['$count', 2] }, old: '$count' } }],
    { returnDocument: 'after' },
  )
  assert.equal(doc.old, 1)
  assert.equal(doc.count, 3)
  await assert.rejects(c.updateOne({}, { $set: { _id: 2 } }), { code: 66 })
  await assert.rejects(c.updateOne({}, { $set: { info: 1, 'info.a': 3 } }), { code: 40 })
  const prev = await c.findOneAndReplace({}, { text: 'new' })
  assert.equal(prev.info.a, 3)
  assert.deepEqual(await c.findOneAndDelete({}), { _id: 1, text: 'new' })
  assert.equal(await c.findOne(), null)
})
test('ordered and unordered bulk operations retain successful statements', async () => {
  const c = (await MongoDB.open()).collection('a')
  await assert.rejects(
    c.insertMany([{ _id: 1 }, { _id: 1 }, { _id: 2 }]),
    (e) =>
      e instanceof BulkWriteError && e.result.insertedCount === 1 && e.writeErrors[0].index === 1,
  )
  assert.equal(await c.countDocuments(), 1)
  await assert.rejects(
    c.bulkWrite(
      [
        { insertOne: { document: { _id: 1 } } },
        { insertOne: { document: { _id: 2 } } },
        { updateMany: { filter: {}, update: { $inc: { n: 1 } } } },
      ],
      { ordered: false },
    ),
    (e) => e.result.modifiedCount === 2,
  )
  assert.equal(await c.countDocuments({ n: 1 }), 2)
})
test('grouping, lookup with scoped variables, facets and array expressions', async () => {
  const db = await MongoDB.open(),
    c = db.collection('people')
  await db.collection('teams').insertMany([
    { _id: 5, t: 'A' },
    { _id: 6, t: 'B' },
  ])
  await c.insertMany([
    { _id: 1, t: 'A', scores: [2, 4] },
    { _id: 2, t: 'A', scores: [1] },
    { _id: 3, t: 'B', scores: [] },
  ])
  const result = await c
    .aggregate([
      {
        $lookup: {
          from: 'teams',
          let: { name: '$t' },
          pipeline: [{ $match: { $expr: { $eq: ['$t', '$$name'] } } }],
          as: 'teams',
        },
      },
      { $set: { team: { $first: '$teams._id' }, points: { $sum: '$scores' } } },
      {
        $facet: {
          totals: [{ $group: { _id: '$team', total: { $sum: '$points' } } }, { $sort: { _id: 1 } }],
          count: [{ $count: 'n' }],
        },
      },
    ])
    .toArray()
  assert.deepEqual(result, [
    {
      totals: [
        { _id: 5, total: 7 },
        { _id: 6, total: 0 },
      ],
      count: [{ n: 3 }],
    },
  ])
  await assert.rejects(c.aggregate([{ $unknown: {} }]).toArray(), { code: 40324 })
})
test('document paths treat inherited names as data', async () => {
  const c = (await MongoDB.open()).collection('docs')
  await c.insertOne({ _id: 1 })
  await c.updateOne({}, { $set: { '__proto__.example': 1, 'constructor.value': 2 } })
  assert.equal({}.example, undefined)
  assert.equal((await c.findOne())['__proto__'].example, 1)
  assert.equal((await c.findOne()).constructor.value, 2)
})
test('query options carry collation, let bindings and explicit hints', async () => {
  const c = MongoDB.memory().collection('docs')
  await c.insertMany([
    { _id: 1, name: 'PING' },
    { _id: 2, name: 'ping' },
  ])
  const collation = { locale: 'en_US', strength: 2 }
  await c.createIndex({ name: 1 })
  assert.equal(await c.countDocuments({ name: 'Ping' }, { collation }), 2)
  assert.deepEqual(await c.distinct('name', {}, { collation }), ['PING'])
  await c.updateOne({ $expr: { $eq: ['$_id', '$$id'] } }, [{ $set: { name: '$$value' } }], {
    let: { id: 1, value: { $literal: '$Ping' } },
  })
  assert.equal((await c.findOne({ _id: 1 })).name, '$Ping')
  assert.equal((await c.find({}, { hint: 'name_1' }).explain()).indexName, 'name_1')
  await assert.rejects(c.findOne({}, { hint: 'invalid' }), { code: 2 })
})
test('aggregate output replaces content while keeping unique indexes and rolls back failed writes', async () => {
  const db = MongoDB.memory()
  const c = db.collection('summaries')
  await c.createIndex({ code: 1 }, { unique: true })
  await c.insertOne({ _id: 0, code: 'old' })
  const input = [
    { _id: 1, code: 'x' },
    { _id: 2, code: 'y' },
  ]
  await db.aggregate([{ $documents: input }, { $out: 'summaries' }]).toArray()
  assert.deepEqual(await c.find().toArray(), input)
  await assert.rejects(
    db
      .aggregate([
        {
          $documents: [
            { _id: 3, code: 'z' },
            { _id: 4, code: 'z' },
          ],
        },
        { $out: 'summaries' },
      ])
      .toArray(),
    { code: 11000 },
  )
  assert.deepEqual(await c.find().toArray(), input)
  await db
    .aggregate([{ $documents: [{ _id: 1, n: 4 }] }, { $merge: { into: 'summaries' } }])
    .toArray()
  assert.deepEqual(await c.findOne({ _id: 1 }), { _id: 1, code: 'x', n: 4 })
  await assert.rejects(
    db
      .aggregate([
        { $documents: [{ _id: 1 }] },
        { $merge: { into: 'summaries', whenMatched: 'fail' } },
      ])
      .toArray(),
    { code: 11000 },
  )
})
test('invalid filters never turn into collection-wide writes', async () => {
  const c = MongoDB.memory().collection('a')
  await c.insertOne({ _id: 1 })
  await assert.rejects(c.deleteMany(undefined))
  await assert.rejects(c.updateOne(null, { $set: { oops: true } }))
  await assert.rejects(c.replaceOne({ _id: 4 }, { _id: 20 }, { upsert: true }), { code: 66 })
  assert.deepEqual(await c.find().toArray(), [{ _id: 1 }])
})
