import assert from 'node:assert/strict'
import { MongoClient } from 'mongodb'
import { MongoDB } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'

const oracle = await reference()
const server = await startServer({ database: 'positional' })
const driver = new MongoClient(server.uri)
const local = MongoDB.memory()
const collections = [oracle.client.db('positional'), local, driver.db()].map((db) =>
  db.collection('rows'),
)
let checked = 0,
  errors = 0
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

const queries = [
  { 'a.x': 2 },
  { $and: [{ 'a.x': 2 }] },
  { $and: [{ _id: 1 }, { 'a.x': 2 }] },
  { $or: [{ 'a.x': 2 }, { 'a.y': 77 }] },
  { $or: [{ 'a.x': 2 }] },
  { 'a.x': 2, 'a.y': 1 },
  { 'a.y': 1, 'a.x': 2 },
  { $and: [{ 'a.x': 2 }, { 'a.y': 1 }] },
  { $and: [{ 'a.y': 1 }, { 'a.x': 2 }] },
  { a: { $elemMatch: { x: 2 } } },
  { a: { $all: [{ $elemMatch: { x: 2 } }, { $elemMatch: { y: 1 } }] } },
  { 'a.x': { $all: [2, 3] } },
  { 'a.x': { $all: [1, 2, 1] } },
  { $and: [{ 'a.x': 1 }, { 'a.x': 2 }, { 'a.x': 1 }] },
  { $and: [{ 'a.x': { $all: [1, 2] } }, { 'a.x': 3 }] },
  { $and: [{ 'a.x': 2 }, { 'a.x': { $all: [1, 2] } }] },
  {
    $and: [
      { a: { $elemMatch: { x: 1 } } },
      { a: { $elemMatch: { x: 2 } } },
      { a: { $elemMatch: { x: 1 } } },
    ],
  },
  { 'a.x': { $all: [3, 2] } },
  { 'a.x': { $gt: 2, $lt: 2 } },
  { 'a.x': { $lt: 2, $gt: 2 } },
  { 'a.x': { $ne: 4 } },
  { 'a.x': { $exists: true } },
  { 'a.x': { $type: 'number' } },
  { a: { $type: 'array' } },
  { a: { $size: 3 } },
  { 'a.1.x': 2 },
  { 'a.b': 2 },
  { 'a.b': { $elemMatch: { $eq: 2 } } },
  { 'a.b': { $size: 1 } },
  { 'a.x': null },
  { z: 9 },
  { z: 10 },
  { z: 7, 'a.x': 2 },
  { 'a.x': 2, z: 7 },
  { 'a.x': 2, scores: 4 },
  { scores: { $gt: 7, $lt: 4 } },
  { scores: { $all: [4, 9] } },
  { scores: [3, 9, 4] },
  { _id: 1 },

  { a: { $all: [{ $elemMatch: { y: 1 } }, { $elemMatch: { x: 2 } }] } },
  { a: { $all: [{ $elemMatch: { x: 2 } }, { $elemMatch: { x: 1 } }] } },
  { $or: [{ 'a.x': 2 }, { 'a.x': 3 }] },
  { $or: [{ 'a.x': 2 }, { 'a.y': 1 }] },
  { $or: [{ words: 'c' }, { words: { $regex: 'b', $options: 'i' } }] },
  { words: /b/i },
  { words: { $regex: 'b', $options: 'i' } },
  { words: { $in: ['c', /b/i] } },
  { nested: { $type: 'array' } },
  { nested: { $elemMatch: { $size: 0 } } },
  { 'nested.1': { $elemMatch: { $eq: 4 } } },
  { 'a.0.b': 4 },
  { 'a.1.b': 2 },
  { 'a.2.b': 0 },
  { 'a.1.b.0': 1 },
  { 'a.b.0': 1 },
  { 'a.b.1': 4 },
  { 'a.x': { $not: { $ne: 2 } } },
  { $nor: [{ 'a.x': 22 }] },
  { $nor: [{ 'a.x': { $ne: 2 } }] },
  { $expr: true, 'a.x': 2 },
  { $jsonSchema: { required: ['a'] }, 'a.x': 2 },
  { scores: { $elemMatch: { $ne: 3 } } },
  { scores: { $exists: true } },
  { scores: { $type: 'number' } },
  { scores: { $type: 'array' } },
  { 'a.x': 2, scores: { $size: 3 } },
  { 'a.x': 2, 'a.y': { $exists: true } },
  { scores: { $bitsAllSet: 4 } },
  { scores: { $mod: [4, 0] } },
  { _id: 2 },
  {},
]

async function compare(query, operation, write = false) {
  const results = await Promise.all(
    collections.map(async (c) => {
      let result
      try {
        result = { value: await operation(c) }
      } catch (e) {
        if (!Number.isInteger(e.code)) throw e
        result = { code: e.code }
      }
      if (write) {
        result.rows = await c.find().sort({ _id: 1 }).toArray()
        await c.replaceOne({ _id: 1 }, structuredClone(seed))
        if (result.rows.length > 1) await c.deleteMany({ _id: { $ne: 1 } })
      }
      return result
    }),
  )
  try {
    assert.deepEqual(results[1], results[0])
    assert.deepEqual(results[2], results[0])
  } catch (error) {
    console.dir({ query, results }, { depth: 8 })
    throw error
  }
  checked++
  if (results[0].code) errors++
}
async function write(c, q, path, options = {}) {
  const r = await c.updateOne(q, { $set: { [path]: 99 } }, options)
  return [r.matchedCount, r.modifiedCount, r.upsertedCount]
}
try {
  for (const c of collections) await c.insertOne(structuredClone(seed))
  const projection = { 'a.$': 1, _id: 0 }
  for (const q of queries) {
    await compare(q, (c) => c.findOne(q, { projection }))
    await compare(q, (c) => write(c, q, 'a.$'), true)
    await compare(
      q,
      (c) => c.findOneAndUpdate(q, { $set: { 'a.$.ok': true } }, { projection }),
      true,
    )
  }
  for (const path of ['a.b', 'a.x', 'a.foo', 'a.1.b', 'missing', 'short', '_id']) {
    for (const q of [{ 'a.b': 2 }, { 'a.x': 2 }, { z: 9 }, {}])
      await compare({ path, q }, (c) => c.findOne(q, { projection: { [path + '.$']: 1, _id: 0 } }))
  }
  for (const path of ['a.$.$', '$.a', 'a.$.b.$', 'newField.$', 'short.$', 'short.$.key', 'a.b.$']) {
    for (const q of [{ _id: 2 }, { z: 9 }, {}])
      await compare({ path, q }, (c) => write(c, q, path), true)
  }
  for (const q of [{ _id: 1 }, { z: 10 }])
    await compare(q, (c) => c.findOneAndUpdate(q, { $set: { done: true } }, { projection }), true)
  const collation = { locale: 'en', strength: 2 }
  await compare({ collation }, (c) => c.findOne({ words: 'b' }, { projection, collation }))
  await compare({ collation }, (c) => write(c, { words: 'b' }, 'a.$', { collation }), true)
  await compare('upsert', (c) => write(c, { _id: 2, z: [7, 8] }, 'a.$', { upsert: true }), true)
  for (const c of collections) await c.createIndex({ 'a.x': 1 })
  for (const q of [
    { $and: [{ 'a.x': 2 }, { _id: 1 }] },
    { 'a.y': 1, 'a.x': 2 },
    { 'a.x': { $all: [3, 2] } },
  ]) {
    await compare(q, (c) => c.findOne(q, { projection, hint: { 'a.x': 1 } }))
    await compare(q, (c) => write(c, q, 'a.$', { hint: { 'a.x': 1 } }), true)
  }
  const numbered = [
    [
      { 0: { x: 2 }, x: 1 },
      { 0: { x: 1 }, x: 2 },
    ],
    [{ x: [2, 1] }, { 0: { x: 1 }, x: [3, 1] }],
    [{ x: null }, { x: [1, 2], 0: { x: 1 } }, { x: 3 }],
    [1, { x: 2 }, 3, { x: 4 }],
    [{ x: 1 }, { x: 2 }, {}],
    [[1, 2], [], [3]],
  ]
  for (const a of numbered) {
    for (const c of collections)
      await c.replaceOne({ _id: 1 }, { ...structuredClone(seed), a: structuredClone(a) })
    for (const path of ['a.0', 'a.0.x', 'a.1.x', 'a.x', 'a.x.0'])
      for (const value of [
        1,
        2,
        null,
        { $exists: true },
        { $type: 'array' },
        { $in: [null, 1] },
        { $elemMatch: { $eq: 2 } },
      ]) {
        const q = { [path]: value }
        await compare({ a, q }, (c) => c.findOne(q, { projection: { 'z.$': 1 } }))
      }
  }
  console.log({ checked, errors })
} finally {
  await driver.close()
  await server.close()
  await local.close()
  await oracle.close()
}
