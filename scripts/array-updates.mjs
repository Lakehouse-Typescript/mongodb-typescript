import assert from 'node:assert/strict'
import { MongoClient } from 'mongodb'
import { MongoDB } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'

const oracle = await reference()
const server = await startServer({ database: 'array_updates' })
const driver = new MongoClient(server.uri)
const local = MongoDB.memory()
const collections = [oracle.client.db('array_updates'), local, driver.db()].map((db) =>
  db.collection('rows'),
)
let checked = 0,
  errors = 0

// Compare the stored image even on error. This catches partial mutations
// within a document and unintended writes when a filter fails validation.
async function check(doc, update, arrayFilters, filter = {}, options = {}, method = 'updateOne') {
  const results = await Promise.all(
    collections.map(async (c) => {
      await c.deleteMany({})
      await c.insertOne(structuredClone({ _id: 1, ...doc }))
      const opts = { ...options, ...(arrayFilters !== undefined && { arrayFilters }) }
      let outcome
      try {
        const r = await c[method](filter, update, opts)
        outcome =
          method === 'findOneAndUpdate'
            ? { image: r }
            : { matched: r.matchedCount, modified: r.modifiedCount, inserted: r.upsertedCount }
      } catch (e) {
        if (!Number.isInteger(e.code)) throw e
        outcome = { code: e.code }
      }
      const rows = await c.find().sort({ _id: 1 }).toArray()
      return { outcome, rows }
    }),
  )
  try {
    assert.deepEqual(results[1], results[0])
    assert.deepEqual(results[2], results[0])
  } catch (error) {
    console.dir({ method, doc, update, arrayFilters, filter, options, results }, { depth: 9 })
    throw error
  }
  checked++
  if (results[0].outcome.code) errors++
}

async function paths() {
  for (const path of [
    'a.$[]',
    'a.$[i]',
    'a.$[].n',
    'a.$[].b.$[]',
    'a.$[].$[]',
    'a.3.$[]',
    'a.0.b.$[]',
    'a.0.$[]',
    'a.b.$[]',
    'a.$[i].b.$[j]',
    'a.$[].b.$[j].ok',
  ]) {
    const af = [
      ...(path.includes('$[i]') ? [{ i: { $type: 'object' } }] : []),
      ...(path.includes('$[j]') ? [{ j: { $gt: 1 } }] : []),
    ]
    for (const a of [
      undefined,
      null,
      1,
      {},
      [],
      [1, 2],
      [[1, 2], 3],
      [{}, {}],
      [{ b: [2, 3] }, { b: [] }],
      [{ b: [1, 2] }, {}],
      [{ b: null }],
      { b: 2 },
    ]) {
      const doc = a === undefined ? {} : { a }
      for (const op of ['$set', '$unset', '$setOnInsert']) {
        await check(doc, { [op]: { [path]: 9 } }, af)
      }
    }
  }
}

async function overlap() {
  const cases = [
    ['a.$[i].b.$[k].x', 'a.$[j].b.0.y'],
    ['a.$[i].b.$[k].x', 'a.$[j].b.$[l].x'],
    ['a.$[i].b.$[].x', 'a.$[j].b.$[].x'],
    ['a.$[i].b.$[k]', 'a.$[j].b'],
    ['a.$[i].b.$[k]', 'a.$[j].b.n'],
    ['a.$[i].b.$[]', 'a.$[j].b.$[].n'],
    ['a.$[i].b.x', 'a.$[].b.x'],
    ['a.$[i].b', 'a.$[j].b.0'],
    ['a.$[i].b.$[k].x', 'a.$[j].b.$[].y'],
    ['a.$[i].b.$', 'a.$[j].b.$[]'],
    ['a.$[i].b.$[]', 'a.$[i].b.$[]x'],
    ['a.$[i].b.$[]', 'a.$[j].c.$[]'],
    ['a.$[i].b.x', 'a.$[j].c.$[]'],
    ['a.$[i].b.$[].x', 'a.$[j].c.$[]'],
    ['a.$[i].b', 'a.$[j].b.$[]'],
  ]
  for (const [p1, p2] of cases) {
    for (const a of [
      [],
      [{}],
      [1],
      [{ b: [] }],
      [{ b: [{}] }],
      [{ b: [1] }],
      [{ b: 1 }],
      [{ b: [{ k: 1 }, { l: 1 }] }],
      [{ b: [{ k: 1, l: 1 }] }],
      [{ b: [1] }, {}],
      [{ b: 1, c: [] }],
    ]) {
      const filters = [
        { i: { $exists: true } },
        { j: { $exists: true } },
        { 'k.k': 1 },
        { 'l.l': 1 },
      ].filter((f) => (p1 + p2).includes('$[' + Object.keys(f)[0][0] + ']'))
      await check({ a }, { $set: { [p1]: 7, [p2]: 8 } }, filters)
    }
  }
}

async function order() {
  for (const a of [
    [1, 2, 3],
    ['x', 2],
    [
      { x: 1, b: [1, 2] },
      { x: 2, b: [] },
    ],
    [{ x: 1, b: [2] }, {}],
    [{ x: 'hi', b: [1] }, {}],
    [{}, {}],
  ]) {
    for (const [ops, af] of [
      [{ $inc: { 'a.$[].x': 1 }, $set: { 'a.$[].z.$[]': 5 } }],
      [{ $inc: { 'a.$[].b.$[].t': 1 }, $set: { 'a.$[].z.$[]': 5 } }],
      [{ $inc: { 'a.$[].x': 1 }, $set: { 'a.$[].b.$[]': 5 } }],
      [{ $inc: { 'a.$[].x': 1 }, $set: { 'z.$[]': 5 } }],
      [
        { $set: { 'a.$[i].x': 1, 'a.$[j].x': 2 } },
        [{ i: { $exists: true } }, { j: { $exists: true } }],
      ],
      [{ $set: { 'a.$[i].x': 2, 'a.$[j].z': 5 } }, [{ 'i.x': 1 }, { 'j.x': 2 }]],
      [
        { $set: { 'a.$[i].b.$[k]': 1, 'a.$[j].b.$[l]': 2 } },
        [{ 'i.x': 1 }, { 'j.x': 1 }, { k: 1 }, { l: 2 }],
      ],
      [
        { $set: { 'a.$[i].b.$[k]': 1, 'a.$[j].b.$[l]': 2 } },
        [{ 'i.x': 1 }, { 'j.x': 1 }, { k: 1 }, { l: 1 }],
      ],
    ])
      await check({ a }, ops, af)
  }
}

async function predicates() {
  const doc = {
    a: [
      1,
      2,
      null,
      {},
      [1],
      [1, 2],
      [3, 4],
      [],
      { x: [1, 2] },
      { x: 1 },
      { x: null },
      [{ x: 1 }],
      { 0: 2 },
    ],
  }
  for (const path of ['i', 'i.x', 'i.0', 'i.0.x', 'i.x.0'])
    for (const pred of [
      1,
      2,
      null,
      { $ne: 1 },
      { $exists: true },
      { $exists: false },
      { $gt: 1 },
      { $eq: [1, 2] },
      { $type: 'number' },
      { $type: 'array' },
      { $type: 'object' },
      { $size: 2 },
      { $elemMatch: { $eq: 1 } },
      { $all: [1, 2] },
      { $in: [null, 1] },
    ]) {
      await check(doc, { $set: { 'a.$[i]': '*' } }, [{ [path]: pred }])
    }
  const base = { a: [1, 2, 3] }

  for (const [path, af] of [
    ['a.$[i]', undefined],
    ['a.$[i]', []],
    ['a.$[i]', [{}]],
    ['a.$[i]', [{ i: 1 }, { i: 2 }]],
    ['a.$[i]', [{ j: 1 }]],
    ['a.$[i]', [{ i: 1, j: 1 }]],
    ['a.$[i]', [{ $or: [{ i: 1 }, { j: 2 }] }]],
    ['a.$[i]', [{ $comment: 'hi' }]],
    ['a.$[i]', [{ $expr: true }]],
    ['a.$[i]', [{ $jsonSchema: {} }]],
    ['a.$[i]', [{ $text: { $search: 'x' } }]],
    ['a.$[i]', [{ $where: 'true' }]],
    ['a.$[i]', [{ $sampleRate: 1, i: 2 }]],
    ['a.$[]', [{ i: 1 }]],
    ['a.$[I]', [{ I: 1 }]],
    ['a.$[i_]', [{ i_: 2 }]],
    ['a.$[0]', [{ 0: 1 }]],
    ['a.$[abc-def]', [{ 'abc-def': 1 }]],
    ['a.$[i]', [{ i: { $eq: 1 }, $comment: 'x' }]],
    ['$[].a', []],
    ['$[i].a', [{ i: 2 }]],
    ['$[]', []],
    ['$[i]', [{ i: 2 }]],
    ['a.$[i', []],
    ['a.$[i]extra', []],
    ['a.$thing', []],
    ['a.$[i].$[i]', [{ i: 2 }]],
    ['a.$[i]', [{ $and: [] }]],
    ['a.$[i]', [{ $or: [{ i: 1 }, {}] }]],
    ['a.$[i]', [{ $and: [{ i: 1 }, { 'i.a': 2 }] }]],
    ['a.$[i]', [{ $and: [{ i: 1 }, { $jsonSchema: {} }] }]],
    ['a.$[i]', [{ 'i.x': 1, 'i.y': 2 }]],
    ['a.$[i]', [{ 'i.': 1 }]],
    ['a.$[i]', [{ 'i..x': 1 }]],
    ['a.$[i]', [{ 'i.$x': 1 }]],
    ['a.$[i]', [{ i: { $bad: 1 } }]],
  ])
    for (const _id of [1, 2]) await check(base, { $set: { [path]: 9 } }, af, { _id })
  for (const path of [
    'a.$price',
    'a.$[i',
    'a.$[i]more',
    'a.$[i.thing]',
    'a.$[]x',
    'a.$$',
    'a.$id',
  ]) {
    for (const a of [{}, [], [{ x: 1 }]]) await check({ a }, { $set: { [path]: 3 } })
  }
  const update = { $set: { 'a.$[i].b.$[j].seen': true }, $inc: { 'a.$[i].b.$[j].n': 1 } }
  for (const method of ['updateOne', 'updateMany', 'findOneAndUpdate'])
    for (const a of [
      [{ k: 'A', b: [{ n: 1 }, { n: 2 }] }],
      [{ k: 'a', b: [] }],
      [{ k: 'A' }],
      [{ k: 'a', b: [1] }],
    ])
      await check(
        { a },
        update,
        [{ 'i.k': 'a' }, { 'j.n': { $gte: 2 } }],
        {},
        {
          collation: { locale: 'en', strength: 2 },
          ...(method === 'findOneAndUpdate' && { returnDocument: 'after' }),
        },
        method,
      )
}

async function upserts() {
  for (const q of [
    {},
    { a: [1, 2] },
    { a: { $eq: [1, 2] } },
    { a: { $in: [[1, 2]] } },
    { a: { $all: [1, 2] } },
    { a: { $all: [[1, 2]] } },
    { $and: [{ a: [1, 2] }, { n: 1 }] },
    { $or: [{ a: [1, 2] }] },
    { a: 1 },
    { a: { $gt: 1 } },
    { a: { $size: 2 } },
    { a: [] },
    { a: [{ b: [2, 3] }] },
  ]) {
    for (const path of ['a.$[]', 'a.$[i]', 'a.$[].b.$[i]']) {
      await check(
        {},
        { $set: { [path]: 8 } },
        path.includes('[i]') ? [{ i: { $gt: 1 } }] : [],
        { _id: 2, ...q },
        { upsert: true },
      )
    }
  }

  for (const filter of [
    { a: { $all: [1] } },
    { a: { $all: [1, 1] } },
    { a: { $in: [1, 1] } },
    { a: { $in: [1, 2] } },
    { $or: [{ a: 3 }] },
    { $or: [{ a: 1 }, { a: 1 }] },
    {
      $or: [
        { a: 1, b: 2 },
        { a: 1, c: 3 },
      ],
    },
    { $and: [{ a: 1 }, { a: 1 }] },
    { $and: [{ a: 1 }, { a: 2 }] },
    { a: 1, 'a.x': 2 },
    { a: [1], 'a.0': 1 },
    { a: { $eq: 2, $gt: 1 } },
    { a: { $not: { $ne: 3 } } },
    { a: { $all: [{ $elemMatch: { x: 1 } }] } },
    { a: { $in: [null] } },
    { $and: [{ $expr: true }, { a: 1 }] },
  ]) {
    for (const update of [{ $set: { done: true } }, [{ $set: { done: true } }]])
      await check({}, update, undefined, { _id: 2, ...filter }, { upsert: true })
    await check(
      {},
      { done: true },
      undefined,
      { _id: 2, ...filter },
      { upsert: true },
      'replaceOne',
    )
  }
}
try {
  await paths()
  await overlap()
  await order()
  await predicates()
  await upserts()
  console.log({ checked, errors })
} finally {
  await driver.close()
  await server.close()
  await local.close()
  await oracle.close()
}
