import assert from 'node:assert/strict'
import { reference } from './reference.mjs'
import { startServer } from '../dist/server.js'
import { MongoClient } from 'mongodb'
import { Collection, MongoDB, serialize, deserialize } from '../dist/index.js'
import {
  ObjectId,
  Long,
  Decimal128,
  Binary,
  EJSON,
  serialize as referenceEncode,
  deserialize as referenceDecode,
} from 'bson'

const { client, close } = await reference()
const local = await MongoDB.open()
const embeddedServer = await startServer({ database: 'compare' })
const driver = new MongoClient(embeddedServer.uri, {
  promoteLongs: false,
  serverSelectionTimeoutMS: 5000,
})
const databases = [client.db('compare'), local, driver.db()]
const cases = []
const docs = [
  {
    _id: 1,
    name: 'Ana',
    age: 24,
    tags: ['a', 'b'],
    score: [2, 7],
    a: [
      { x: 2, y: 1 },
      { x: 7, y: 2 },
    ],
    address: { city: 'LA', zip: 90210 },
    flag: true,
  },
  {
    _id: 2,
    name: 'Ben',
    age: 35,
    tags: ['a'],
    score: [8, 4],
    a: [{ x: 3 }, { y: 4 }],
    address: { city: 'NY' },
    flag: false,
  },
  { _id: 3, name: 'Cara', age: null, tags: [], score: [], a: [], flag: null },
  { _id: 4, name: 'Dan', score: [4], tags: ['z', 'z'], a: { x: null }, address: null },
  {
    _id: 5,
    name: 'Éva',
    age: 18,
    tags: ['b', 'z'],
    score: [-1, 2],
    a: { x: 5 },
    address: { city: 'LA' },
  },
  { _id: 6, age: '18', tags: null, a: [2, 4], score: null },
  { _id: 7, age: 19.5, score: [10, 20], a: [{ x: [4, 5] }], tags: [['a', 'b']] },
]
function run(name, fn) {
  cases.push({ name, fn })
}
const order = { _id: 1 }
const find = (c, q = {}, opts = {}) => c.find(q, opts).sort(order).toArray()
const match = (q) => run('find ' + JSON.stringify(q), (c) => find(c, q, { projection: { _id: 1 } }))
for (const path of ['age', 'score', 'a.x', 'tags', 'flag', 'address.city', 'a.0.x']) {
  for (const cond of [
    null,
    { $ne: null },
    { $exists: false },
    { $exists: true },
    { $gt: 3 },
    { $lte: 4 },
    { $lt: null },
    { $gte: null },
    { $in: [null, 2, 'b'] },
    { $nin: [null, 4] },
    { $type: 'number' },
    { $type: 'array' },
    { $type: 'null' },
    { $not: { $gt: 1 } },
    { $eq: 2 },
    { $size: 2 },
    { $all: [2, 7] },
    { $elemMatch: { $gt: 1, $lt: 7 } },
  ])
    match({ [path]: cond })
  for (const dir of [1, -1])
    run('sort ' + path + ' ' + dir, (c) =>
      c
        .find({}, { projection: { _id: 1 } })
        .sort({ [path]: dir, _id: 1 })
        .toArray(),
    )
}
for (const q of [
  { a: { $elemMatch: { x: 2, y: 2 } } },
  { 'a.x': 2, 'a.y': 2 },
  { age: { $mod: [2, 0] } },
  { name: /^a/i },
  { name: { $regex: 'an', $options: 'i' } },
  { tags: ['a', 'b'] },
  { tags: { $in: [/^z/] } },
  { $nor: [{ age: null }, { flag: true }] },
  { $expr: { $and: [{ $isNumber: '$age' }, { $gte: ['$age', 18] }] } },
])
  match(q)
for (const projection of [
  { name: 1, age: 1 },
  { _id: 0, 'address.city': 1 },
  { 'a.x': 1 },
  { 'a.x': 0 },
  { 'a.x': 1, 'a.y': 1 },
  { _id: 0 },
  { score: { $slice: 1 } },
  { a: { $elemMatch: { x: 2 } } },
  { name: 1, age: { $ifNull: ['$age', 0] } },
])
  run('project ' + JSON.stringify(projection), (c) => find(c, {}, { projection }))
const stages = [
  [
    {
      $group: {
        _id: '$address.city',
        sum: { $sum: '$age' },
        avg: { $avg: '$age' },
        n: { $count: {} },
        names: { $push: '$name' },
      },
    },
    { $sort: order },
  ],
  [
    { $unwind: { path: '$score', preserveNullAndEmptyArrays: true } },
    { $sort: { _id: 1, score: 1 } },
  ],
  [
    {
      $addFields: { changed: { $cond: [{ $isNumber: '$age' }, { $multiply: ['$age', 2] }, null] } },
    },
    { $project: { changed: 1 } },
  ],
  [
    {
      $project: {
        filtered: { $filter: { input: '$score', as: 'n', cond: { $gte: ['$$n', 4] } } },
        mapped: { $map: { input: '$score', in: { $add: ['$$this', 1] } } },
      },
    },
  ],
  [{ $facet: { a: [{ $count: 'all' }], b: [{ $sort: order }, { $limit: 2 }] } }],
  [{ $lookup: { from: 'teams', localField: 'address.city', foreignField: 'city', as: 'members' } }],
  [
    {
      $lookup: {
        from: 'teams',
        let: { city: '$address.city' },
        pipeline: [{ $match: { $expr: { $eq: ['$$city', '$city'] } } }],
        as: 'members',
      },
    },
  ],
  [{ $project: { x: '$a.x', len: { $size: { $ifNull: ['$tags', []] } } } }],
  [
    {
      $project: {
        val: { $reduce: { input: '$score', initialValue: 0, in: { $add: ['$$this', '$$value'] } } },
      },
    },
  ],
  [{ $sort: order }, { $skip: 2 }, { $limit: 3 }, { $unset: ['a', 'tags'] }],
]
for (const pipeline of stages)
  run('aggregate ' + JSON.stringify(pipeline), (c) => c.aggregate(pipeline).toArray())
for (const [q, update, options] of [
  [{ _id: 1 }, { $inc: { age: 5 }, $set: { 'address.city': 'X' } }],
  [{ _id: 2 }, { $push: { score: { $each: [1, 7], $sort: -1, $slice: 3 } } }],
  [{ _id: 3 }, { $addToSet: { tags: { $each: ['x', 'x', 'y'] } } }],
  [{ _id: 1 }, { $inc: { 'a.$[item].x': 1 } }, { arrayFilters: [{ 'item.x': { $gt: 2 } }] }],
  [{ _id: 1, 'a.y': 2 }, { $set: { 'a.$.y': 5 } }],
  [{ _id: 2 }, { $inc: { 'score.$[]': 1 } }],
  [{ _id: 1 }, { $pull: { a: { x: { $lt: 4 } } } }],
  [{ _id: 4 }, { $rename: { name: 'username' }, $min: { n: 3 }, $max: { m: 4 } }],
  [{ _id: 5 }, [{ $set: { age: { $add: ['$age', 3] }, old: '$age' } }]],
  [
    { _id: 20, 'address.city': 'Berlin' },
    { $setOnInsert: { name: 'New' }, $inc: { age: 1 } },
    { upsert: true },
  ],
  [{ _id: 20 }, { $setOnInsert: { name: 'Other' }, $inc: { age: 1 } }, { upsert: true }],
  [{ _id: 1 }, { $unset: { 'score.0': 1 } }],
])
  run('update ' + JSON.stringify(update), async (c) => {
    const res = await c.updateOne(q, update, options)
    return [res.matchedCount, res.modifiedCount, res.upsertedId, await find(c)]
  })
run('multi update', async (c) => {
  await c.updateMany({ age: { $gte: 18 } }, { $set: { adult: true } })
  return find(c)
})
run('replace', async (c) => {
  await c.replaceOne({ _id: 2 }, { updated: true })
  return find(c)
})
run('delete', async (c) => {
  await c.deleteMany({ age: null })
  return find(c)
})
run('BSON', async (c) => {
  const value = {
    _id: 43,
    id: new ObjectId('0123456789abcdef01234567'),
    val: Long.fromString('9007199254740993'),
    d: Decimal128.fromString('7.61'),
    bin: new Binary(new Uint8Array([1, 2])),
    date: new Date(0),
  }
  await c.insertOne(
    c instanceof Collection ? deserialize(referenceEncode(value), { promoteLongs: false }) : value,
  )
  return c.findOne({ _id: 43 })
})
run('unique index', async (c) => {
  await c.createIndex({ name: 1 }, { unique: true, sparse: true })
  try {
    await c.insertOne({ _id: 44, name: 'Ana' })
  } catch (e) {
    return e.code
  }
})
for (const [a, b] of [
  [2147483647, 2],
  ['$val', 3],
  ['$d', 2],
  ['$d', '$d'],
  [5, 2],
  [2.5, 2],
  [10, 4],
  [-2.5, 1],
]) {
  for (const op of ['$add', '$subtract', '$multiply', '$divide', '$mod']) {
    const e = { [op]: [a, b] }
    run(op + ' ' + a + ' ' + b, (c) =>
      c
        .aggregate([{ $match: { _id: 43 } }, { $project: { value: e, kind: { $type: e } } }])
        .toArray(),
    )
  }
}
for (const op of ['$sum', '$avg', '$min', '$max']) {
  for (const field of ['$d', '$val']) {
    run(op + ' ' + field, (c) =>
      c
        .aggregate([
          { $match: { _id: 43 } },
          { $group: { _id: null, n: { [op]: field } } },
          { $set: { kind: { $type: '$n' } } },
        ])
        .toArray(),
    )
  }
}
for (const field of ['d', 'val']) {
  for (const op of ['$inc', '$mul']) {
    run(op + ' ' + field, async (c) => {
      await c.updateOne({ _id: 43 }, { [op]: { [field]: 2 } })
      return c.findOne({ _id: 43 }, { projection: { [field]: 1 } })
    })
  }
}
let failures = 0
try {
  for (const db of databases) {
    await db.collection('people').insertMany(structuredClone(docs))
    await db.collection('teams').insertMany([
      { _id: 1, city: 'LA' },
      { _id: 2, city: 'NY' },
    ])
  }
  for (const { name, fn } of cases) {
    const results = []
    for (const db of databases) {
      try {
        const value = await fn(db.collection('people'))
        const normalized =
          db === local
            ? referenceDecode(serialize({ value }), { promoteLongs: false }).value
            : value
        results.push(EJSON.serialize(normalized, { relaxed: false }))
      } catch (e) {
        results.push({ error: e.code ?? String(e) })
      }
    }
    try {
      assert.deepEqual(results[1], results[0])
      assert.deepEqual(results[2], results[0])
      assert.ok(!results[0]?.error)
    } catch (e) {
      failures++
      console.error(name, e.message.slice(0, 600))
    }
  }
  console.log(cases.length - failures, '/', cases.length, 'matched for embedded and driver APIs')
  if (failures) process.exitCode = 1
} finally {
  await driver.close()
  await embeddedServer.close()
  await close()
  await local.close()
}
