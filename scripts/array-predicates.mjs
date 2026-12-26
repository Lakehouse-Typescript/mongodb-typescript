import assert from 'node:assert/strict'
import { MongoClient } from 'mongodb'
import { MongoDB } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'

const oracle = await reference()
const server = await startServer({ database: 'array_queries' })
const driver = new MongoClient(server.uri)
const local = MongoDB.memory()
const databases = [oracle.client.db('array_queries'), local, driver.db()]
let checked = 0,
  errors = 0,
  plans = 0,
  writes = 0
const ids = (rows) => rows.map((row) => row._id).sort((a, b) => a - b)

async function setup(name, rows, keys) {
  const collections = databases.map((db) => db.collection(name))
  for (const c of collections) {
    await c.insertMany(structuredClone(rows))
    for (const key of keys) await c.createIndex(key)
  }
  return collections
}
async function compare(collections, query, hint, operation) {
  const results = await Promise.all(
    collections.map(async (c) => {
      try {
        return await operation(c, query, hint)
      } catch (error) {
        if (!Number.isInteger(error.code)) throw error
        return { code: error.code }
      }
    }),
  )
  try {
    assert.deepEqual(results[1], results[0])
    assert.deepEqual(results[2], results[0])
  } catch (error) {
    console.error({ query, hint, results })
    throw error
  }
  checked++
  if (results[0].code) errors++
}
async function read(c, q, hint) {
  const rows = await c.find(q, { hint }).toArray()
  return { ids: ids(rows), count: await c.countDocuments(q, { hint }) }
}
async function plan(c, q, hint) {
  const e = await c.find(q, { hint }).explain('executionStats')
  let leaf = e.queryPlanner?.winningPlan?.queryPlan ?? e.queryPlanner?.winningPlan ?? e
  while (leaf.inputStage) leaf = leaf.inputStage
  const s = e.executionStats ?? e
  return {
    stage: leaf.stage,
    index: leaf.indexName,
    bounds: leaf.indexBounds,
    keys: s.totalKeysExamined,
    docs: s.totalDocsExamined,
    ids: ids(await c.find(q, { hint }).toArray()),
  }
}
async function update(c, q, hint) {
  const changed = await c.updateMany(q, { $set: { hit: true } }, { hint })
  const rows = await c.find({ hit: true }).toArray()
  await c.updateMany({ hit: true }, { $unset: { hit: 1 } })
  return { matched: changed.matchedCount, modified: changed.modifiedCount, ids: ids(rows) }
}

async function mixed() {
  const docs = [
    {},
    { a: null },
    { a: [] },
    { a: 1 },
    { a: [1] },
    { a: [2, 1] },
    { a: [[1, 2]] },
    { a: [1, 2, 3] },
    { a: [null] },
    { a: [{ x: 1 }] },
    { a: [{ x: 2 }, { x: 1 }] },
    { a: [{ x: 3 }] },
    { a: ['a'] },
    {
      a: [
        { x: 1, y: 2 },
        { x: 2, y: 1 },
      ],
    },
    { a: [{}] },
    { a: [[]] },
    { a: { x: 1 } },
    { a: [[{}]] },
    { a: [{ x: 2 }, 1] },
  ].map((d, _id) => ({ _id, ...d }))

  const collections = await setup('mixed', docs, [{ a: 1 }, { 'a.x': 1, 'a.y': 1 }])
  const lists = [
    [],
    1,
    {},
    null,
    [1],
    [null],
    [1, 2],
    [[1, 2]],
    [[1, 2], 1],
    [/a/],
    [{ $regex: 'a' }],
    [{ $eq: 1 }],
    [{ $gt: 1 }],
    [{ $not: { $eq: 1 } }],
    [{ $in: [1, 2] }],
    [{ $size: 1 }],
    [{ $and: [{ x: 1 }] }],
    [{ $unknown: 2 }],
    [{ $elemMatch: { x: 1 } }],
    [{ $elemMatch: { x: 1 } }, 2],
    [1, { $elemMatch: { x: 2 } }],
    [{ $elemMatch: { x: 1 } }, { $elemMatch: { y: 1 } }],
    [{ $elemMatch: { $gt: 1 } }, { $elemMatch: { $lt: 3 } }],
    [{ $elemMatch: { $gt: 1 }, x: 2 }],
    [{ x: 2, $elemMatch: { y: 1 } }],
    [{ $elemMatch: 2 }],
    ['a', /a/],
    [{ x: 1, $gt: 1 }],
    [{ $expr: true }],
    [{ $all: [1] }],
  ]
  for (const list of lists) {
    await compare(collections, { a: { $all: list } }, undefined, plan)
    plans++
  }
  const values = [
    null,
    1,
    2,
    3,
    [],
    [1],
    [1, 2],
    [[1, 2]],
    [null],
    [{ x: 1 }],
    {},
    { x: 1 },
    { x: 1, y: 2 },
    'a',
    /a/,
    { $elemMatch: { x: 1 } },
    { $elemMatch: { x: 2, y: 1 } },
    { $elemMatch: { $gt: 1 } },
    { $elemMatch: { $lt: 2 } },
    { $elemMatch: { $elemMatch: { $gt: 1 } } },
    { $elemMatch: { $all: [1, 2] } },
    { $elemMatch: { 0: 1 } },
    { $elemMatch: { 0: null } },
    { $elemMatch: { x: null } },
    { $elemMatch: { $ne: 1 } },
  ]
  const filters = []
  for (const value of values) {
    const v = value?.$elemMatch ? value : { $eq: value }
    filters.push({ a: v }, { a: { $all: [value] } }, { a: { $not: { $all: [value] } } })
    if (!value?.$elemMatch)
      filters.push(
        { a: { $in: [value, 2] } },
        { a: { $all: [value, 1] } },
        { a: { $all: [2, value] } },
      )
    else
      for (const other of [
        { $elemMatch: { x: 1 } },
        { $elemMatch: { x: 2 } },
        { $elemMatch: { $gte: 1 } },
      ])
        filters.push({ a: { $all: [value, other] } })
  }

  for (const query of filters)
    for (const hint of [undefined, 'a_1', 'a.x_1_a.y_1', { $natural: 1 }])
      await compare(collections, query, hint, read)
  for (const inner of [
    {},
    { x: null },
    { x: { $exists: false } },
    { $expr: true },
    { $and: [{ $expr: true }] },
    { $or: [{ 0: 1 }] },
    { $jsonSchema: { required: ['x'] } },
    { $comment: 'sample' },
  ])
    await compare(collections, { a: { $elemMatch: inner } }, undefined, read)
  for (const list of lists) {
    await compare(collections, { a: { $all: list } }, undefined, update)
    writes++
  }
  for (const list of [
    [1, 2],
    [[1, 2]],
    [{ $elemMatch: { x: 1 } }, { $elemMatch: { y: 1 } }],
    [],
    [{ $gt: 1 }],
  ]) {
    await compare(collections, { a: { $all: list } }, undefined, async (c, q) => {
      const res = await c.deleteMany(q)
      return { deleted: res.deletedCount, remaining: ids(await c.find().toArray()) }
    })
    writes++
  }
}
function generated() {
  let seed = 234

  const rand = (n) => {
    seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0
    return seed % n
  }
  return Array.from({ length: 36 }, (_, i) => ({
    _id: i,
    a: Array.from({ length: 1 + rand(3) }, () => ({
      b: Array.from({ length: 1 + rand(3) }, () => ({ x: rand(5), y: rand(4) })),
    })),
  }))
}
async function nested() {
  const small = [
    {
      _id: 1,
      a: [
        {
          b: [
            { x: 1, y: 2 },
            { x: 2, y: 1 },
          ],
        },
      ],
    },
    { _id: 2, a: [{ b: [{ x: 1, y: 1 }] }] },
    { _id: 3, a: [{ b: [{ x: 1, y: 2 }] }, { b: [{ x: 2, y: 1 }] }] },
  ]
  for (const [i, rows] of [small, generated()].entries()) {
    for (const dir of [1, -1]) {
      const key = { 'a.b.x': dir, 'a.b.y': -dir }
      const collections = await setup('nested_' + i + '_' + dir, rows, [key])
      for (const x of [
        1,
        2,
        { $in: [1, 2] },
        { $gte: 1 },
        { $gt: 1 },
        { $lte: 1 },
        { $gt: 0, $lt: 2 },
        { $gte: 1, $lte: 2 },
      ])
        for (const y of [1, 2, { $gt: 1 }, { $lte: 1 }])
          for (const query of [
            { 'a.b': { $elemMatch: { x, y } } },
            { a: { $elemMatch: { b: { $elemMatch: { x, y } } } } },
            { a: { $elemMatch: { 'b.x': x, 'b.y': y } } },
            { 'a.b': { $all: [{ $elemMatch: { x, y } }] } },
            { 'a.b': { $all: [{ $elemMatch: { x } }, { $elemMatch: { y } }] } },
          ]) {
            await compare(collections, query, key, plan)
            plans++
          }
    }
  }
}
try {
  await mixed()
  await nested()
  console.log({ checked, plans, writes, errors })
} finally {
  await driver.close()
  await server.close()
  await local.close()
  await oracle.close()
}
