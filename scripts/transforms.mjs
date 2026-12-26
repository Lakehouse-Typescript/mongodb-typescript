import assert from 'node:assert/strict'
import { MongoClient } from 'mongodb'
import {
  serialize as encode,
  deserialize as decode,
  EJSON,
  Decimal128,
  Long,
  Double,
  BSONRegExp,
  ObjectId,
} from 'bson'
import { MongoDB, serialize, deserialize } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'

const { client, close } = await reference()
const embedded = MongoDB.memory()
const server = await startServer()
const driver = new MongoClient(server.uri, { serverSelectionTimeoutMS: 10000 })
const sources = [client.db('transforms'), embedded, driver.db()]
const local = (v) =>
  deserialize(encode({ v }), { promoteLongs: false, preserveDoubles: 'integral', bsonRegExp: true })
    .v
const options = { promoteValues: false, bsonRegExp: true }
const decimal = Decimal128.fromString('10.0004')
const oid = new ObjectId('6456a155a4015a55c1a70004')
const values = [
  undefined,
  null,
  [],
  1,
  true,
  'abc',
  [{ a: 1 }, { a: 2, b: 3 }, 4, [null, { b: [1, 2] }]],
  [[], [{}, 1, 2]],
  { a: 1, b: 2 },
  { b: 2, a: 3 },
  { a: [{ c: 3 }, null, [1, 2]], b: [{ a: 3 }] },
  { a: { c: 4, d: 2 } },
  { a: [], b: {} },
  [{ 0: { a: 3 } }, { 0: 5 }, false],
  decimal,
  Long.MAX_VALUE,
  oid,
  new Date(0),
  new BSONRegExp('abc', 'i'),
  new Double(1),
]
const docs = values.map((x, i) => ({ _id: i, ...(x === undefined ? {} : { x }), g: i % 3, n: 2 }))
let passed = 0,
  failed = 0,
  errors = 0,
  checkedRows = 0,
  writes = 0
const raw = (db, v) => Buffer.from(db === embedded ? serialize(v) : encode(v)).toString('hex')
async function compare(label, fn) {
  const results = await Promise.all(
    sources.map(async (db) => {
      try {
        return await fn(db, db === embedded ? local : (v) => v)
      } catch (e) {
        if (!Number.isInteger(Number(e.code))) throw e
        return { error: Number(e.code) }
      }
    }),
  )
  try {
    assert.deepEqual(results[1], results[0])
    assert.deepEqual(results[2], results[0])
    passed++
    if (results[0].error) errors++
    checkedRows += results[0].rows?.length ?? 0
  } catch {
    failed++
    if (failed <= 25) {
      const j =
        results[0].rows?.findIndex(
          (v, i) => results[1].rows?.[i] !== v || results[2].rows?.[i] !== v,
        ) ?? 0
      const sample = (r) =>
        r.error ??
        (r.rows[j]
          ? EJSON.stringify(decode(Buffer.from(r.rows[j], 'hex'), { promoteValues: false })).slice(
              0,
              155,
            )
          : JSON.stringify(r.counts))
      console.error(EJSON.stringify(label).slice(0, 220), j, ...results.map(sample))
    }
  }
}
const run = (stages, source = 'rows', opts = {}) =>
  compare([source, stages, opts], async (db, input) => {
    const rows = await db
      .collection(source)
      .aggregate(input(stages), { ...options, ...input(opts) })
      .toArray()
    return { rows: rows.map((doc) => raw(db, doc)) }
  })
async function write(stages, mode = 'updateOne', opts = {}) {
  writes++
  return compare([mode, stages, opts], async (db, input) => {
    const c = db.collection('writes')
    await c.deleteMany({})
    if (mode !== 'upsert') await c.insertMany(input(mode === 'updateMany' ? docs : [docs[6]]))
    let result, error
    try {
      result = await c[mode === 'upsert' ? 'updateOne' : mode](
        mode === 'updateMany' ? {} : { _id: 6 },
        input(stages),
        { ...options, upsert: mode === 'upsert', ...input(opts) },
      )
    } catch (e) {
      if (!Number.isInteger(Number(e.code))) throw e
      error = Number(e.code)
    }
    const rows = await c.find({}, options).sort({ _id: 1 }).toArray()
    if (error !== undefined) return { error, rows: rows.map((row) => raw(db, row)) }
    return {
      rows: rows.map((row) => raw(db, row)),
      counts: [
        Number(result.matchedCount),
        Number(result.modifiedCount),
        Number(result.upsertedCount),
      ],
      upserted: raw(db, { id: result.upsertedId }),
    }
  })
}
const paths = [
  'x',
  'x.a',
  'x.b',
  'x.a.c',
  'x.0',
  'x.0.a',
  'x.a.0.c',
  'x.01',
  'x.$id',
  'y',
  'y.z',
  'y.z.a',
  'g.a',
  'constructor.a',
  '__proto__.field',
]
const operands = [
  null,
  0,
  1,
  '$$REMOVE',
  '$missing',
  '$x',
  '$x.a',
  '$g',
  '$$ROOT',
  {},
  { a: 2 },
  { b: '$n', a: '$$REMOVE' },
  { a: { c: '$x.b' } },
  { $literal: { a: '$g' } },
  [1, '$g', { z: '$n' }],
  { $cond: [{ $eq: ['$g', 0] }, '$$REMOVE', '$n'] },
  { $ifNull: ['$missing', '$x', '$n'] },
  { $switch: { branches: [{ case: '$g', then: '$x' }], default: '$$REMOVE' } },
]
const invalid = {
  $set: [
    null,
    false,
    'a',
    [],
    {},
    1,
    { '': 1 },
    { $x: 1 },
    { $ref: 1 },
    { $id: 1 },
    { $db: 1 },
    { 'a.': 1 },
    { '.a': 1 },
    { 'a..x': 1 },
    { 'a.$b': 1 },
    { 'a.0': 1 },
    { a: 1, 'a.b': 2 },
    { 'a.b': 2, a: 1 },
    { 'a.b': 2, a: { b: 2 } },
    { a: { c: 1 }, 'a.b': 2 },
    { 'a.b': 2, a: { c: 3 } },
    { a: { 'b.c': 2 } },
    { a: { '': 1 } },
    { a: { b: 2, $x: 1 } },
    { a: { $oops: 1 } },
    { a: { $literal: 1, b: 2 } },
    { a: { $literal: { $bad: 1 } } },
    { a: { $unknown: 1, b: 2 } },
    { a: { $literal: 'a', $add: 1 } },
    { a: { b: '$$missing' } },
    { a: { $cond: [false, { $oops: 1 }, 1] } },
    { a: { b: {} } },
    { a: { b: { 'c.d': 3 } } },
    { a: { b: 2 }, 'a.b.c': 3 },
    { x: {}, 'x.c': 1 },
    { 'x.a.b': 4, x: {} },
    { x: { $id: 'hi' } },
    { x: { $ref: 'hi', $id: 2 } },
    { 'x.$id': 1 },
    { x: { b: 1, $ref: 2 } },
    { a: '$$ROOT', u: 1, 'a.v': 1 },
    { a: { $literal: { x: 1 } }, 'a.a': 3 },
    { x: { a: { $strange: 3 } } },
    { x: [{ 'a.b': 2 }] },
    { x: [{ '': 2 }] },
    { x: [{ a: 2, $x: 1 }] },
    { x: [{ $x: 1, a: 2 }] },
  ],
  $unset: [
    null,
    false,
    {},
    1,
    [],
    ['a', 1],
    ['a', {}],
    ['a', 'a'],
    ['a', 'a.b'],
    ['a.b', 'a'],
    ['a.b', 'a.b'],
    ['a', 'a.'],
    ['x', '_id'],
    '_id',
    '',
    '$x',
    'a.$',
    'a..b',
    'a.',
    'a.$.b',
    'a.$b',
    'a\0b',
  ],
  $replaceRoot: [
    null,
    1,
    [],
    {},
    'x',
    { a: 1 },
    { newRoot: '$missing' },
    { newRoot: '$$ROOT', x: 1 },
    { newRoot: 1 },
    { newRoot: null },
    { newRoot: { a: 1 } },
    { newRoot: { $bad: 1 } },
  ],
  $replaceWith: [
    null,
    1,
    [],
    {},
    'x',
    { a: 1 },
    '$missing',
    '$x',
    '$$ROOT',
    { newRoot: '$$ROOT', x: 1 },
    { 'a.b': 1 },
    { a: '$$REMOVE' },
    { $unknown: 1 },
    { a: 1, $b: 2 },
    { $foo: 2, b: 1 },
    { '': 1 },
    { a: { 'b.c': 2 } },
    { $literal: { 'a.b': 1 } },
    '$$REMOVE',
    { a: '$$REMOVE', b: 1 },
    { a: '$missing' },
    { $mergeObjects: ['$x', { z: 1 }] },
    { $mergeObjects: '$missing' },
    { $mergeObjects: [] },
    { $mergeObjects: [null, 4] },
  ],
  $project: [null, false, 4, 'a', [], {}, { a: { $bad: 1 } }, { a: { $literal: 1, b: 2 } }],
}
const expressions = {
  $cond: [
    null,
    false,
    [],
    [true, 1],
    [1, 2, 3, 4],
    {},
    { test: 1 },
    { if: 1 },
    { if: 1, then: 1 },
    { if: true, then: 1, else: 2, a: 4 },
    { if: '$g', then: 1, else: 2 },
  ],
  $switch: [
    null,
    false,
    [],
    {},
    { a: 1 },
    { branches: 4 },
    { branches: [] },
    { branches: [false] },
    { branches: [{}] },
    { branches: [{ case: 1 }] },
    { branches: [{ then: 1 }] },
    { branches: [{ case: 1, then: 2, z: 1 }] },
    { branches: [{ case: false, then: 2 }] },
    { branches: [{ case: '$y', then: 2 }] },
    { default: 1 },
    { branches: [{ case: 1, then: 3 }], default: 4 },
  ],
  $ifNull: [null, [], [1], [null, 1], [1, 2, 3]],
  $mergeObjects: [
    [],
    [null],
    '$missing',
    '$x',
    [[{ a: 1 }, { b: 2 }]],
    [[1, 2]],
    { $literal: [{ a: 1 }, { b: 2 }] },
    [null, [{ a: 1 }, { b: 2 }]],
    [{ a: 3 }, { a: '$$REMOVE' }],
  ],
  $trunc: [[], [1, 2, 3]],
  $not: [[], [1, 2]],
  $and: [[], true],
  $or: [[], true],
  $eq: [[], [1], [1, 2, 3]],
}
try {
  for (const db of sources)
    await db.collection('rows').insertMany(db === embedded ? local(docs) : docs)
  for (const op of ['$set', '$addFields']) {
    for (const path of paths) for (const v of operands) await run([{ [op]: { [path]: v } }])
    for (const fields of [
      { 'x.b': 2, 'x.a': 1 },
      { 'x.a': '$x.b', 'x.b': '$x.a' },
      { x: { a: { b: 1 } }, 'x.a.c': 2 },
      { 'x.a': '$x', 'x.b': '$$ROOT' },
      { 'x.a': '$g', saved: '$x', g: '$$REMOVE', n: '$g' },
      { 'new.k': 2, z: 1, 'new.c': 3 },
      { 'new.k': 2, z: 1, new: { q: 1 } },
      { a: 1, 'x.c': 2, z: 3, 'x.a.d': 4 },
      { 'x.b': 2, x: { a: 3 }, 'x.c': 4 },
      { x: { $literal: {} }, d: decimal, oid },
    ])
      await run([{ [op]: fields }])
  }
  for (const a of paths) {
    await run([{ $unset: a }])
    for (const b of paths) await run([{ $unset: [a, b] }])
  }
  for (const [op, args] of Object.entries({ ...invalid, $addFields: invalid.$set }))
    for (const arg of args)
      for (const source of ['rows', 'empty']) await run([{ [op]: arg }], source)
  for (const [op, args] of Object.entries(expressions))
    for (const arg of args)
      for (const stage of ['$project', '$set', '$replaceWith'])
        for (const source of ['rows', 'empty'])
          await run([{ [stage]: { v: { [op]: arg } } }], source)
  for (const v of [
    '$$ROOT',
    {},
    { $mergeObjects: [{ a: 3 }, '$$ROOT', { n: 4 }] },
    { $mergeObjects: [{ x: null }, '$$ROOT'] },
    { a: { $ifNull: ['$x', '$$REMOVE'] }, b: '$_id' },
    { $literal: { 'a.b': 3 } },
  ]) {
    await run([{ $replaceWith: v }])
    await run([{ $replaceRoot: { newRoot: v } }])
  }
  for (const bad of [{ $divide: [1, 0] }, { $divide: ['$n', 0] }]) {
    for (const value of [
      { $trim: { input: null, chars: bad } },
      { $convert: { input: 1, to: 'long', onError: bad, onNull: bad } },
      { $zip: { inputs: [['$n'], ['$n']], useLongestLength: true, defaults: [bad, 1] } },
    ]) {
      const stages = [{ $project: { result: value } }]
      await run(stages)
      await run(stages, 'empty')
      await write(stages)
    }
  }
  const conditionals = [
    { $mergeObjects: [1, '$x'] },
    { $mergeObjects: ['$x', 1] },
    { $mergeObjects: [null, 1] },
    { $cond: [false, { $mergeObjects: [1] }, {}] },
    { $cond: ['$x', {}, { $mergeObjects: [1] }] },
    { $ifNull: ['$x', { $mergeObjects: [1] }] },
    { $ifNull: [true, { $mergeObjects: [1] }] },
    {
      $switch: {
        branches: [
          { case: true, then: {} },
          { case: false, then: { $mergeObjects: [1] } },
        ],
      },
    },
    {
      $switch: {
        branches: [
          { case: true, then: 1 },
          { case: true, then: { $bad: 1 } },
        ],
      },
    },
    { $switch: { branches: [{ case: false, then: { $divide: [1, 0] } }], default: 1 } },
    { $switch: { branches: [{ case: true, then: 2 }], default: { $divide: [1, 0] } } },
    { $cond: [1, 3, { $divide: [2, 0] }] },
    { $ifNull: [1, { $divide: [1, 0] }] },
    { $cond: [0, { $divide: [1, 0] }, 'ok'] },
  ]
  for (const value of conditionals) {
    const stages = [{ $set: { v: value } }]
    await run(stages)
    await run(stages, 'empty')
    await write(stages)
  }
  for (const path of paths)
    for (const v of [1, '$$REMOVE', '$g', { q: '$n' }, { $literal: { q: '$n' } }])
      await write([{ $set: { [path]: v } }], 'updateMany')
  for (const mode of ['updateOne', 'upsert']) {
    for (const stages of [
      [{ $unset: '_id' }],
      [{ $project: { _id: 0, x: 1 } }],
      [{ $replaceWith: { a: 1 } }],
      [{ $replaceWith: { a: 1, _id: '$_id' } }],
      [{ $replaceWith: { b: 4, _id: 6, c: 'a' } }],
      [{ $set: { _id: '$$REMOVE' } }],
      [{ $set: { _id: 2 } }],
      [{ $set: { _id: new Double(6) } }],
      [{ $set: { _id: [1] } }],
      [{ $set: { _id: null } }],
      [{ $unset: '_id' }, { $set: { m: '$_id' } }],
      [{ $match: {} }],
      [{ $skip: 1 }],
      [{ $limit: 1 }],
      [{ $unwind: '$x' }],
      [{ $group: { _id: 1 } }],
      [{ $out: 'other' }],
      [{ $replaceRoot: null }],
      [{ $addFields: null }],
      [{ $addFields: { x: 1, 'x.a': 1 } }],
      [{ $documents: [] }],
      [{ $wrong: 1 }],
      [{ $set: { x: 1 }, $unset: 'x' }],
      [{ $set: { a: '$missing' } }],
      [{ $project: {} }],
      [{ $set: { a: { $unknown: 1 } } }],
      [{ $set: { x: { $literal: { 'p.q': 2 } } } }],
      [{ $replaceWith: { $literal: { $bad: 1 } } }],
      [
        { $set: { 'x.a': 2 } },
        { $unset: 'x.b' },
        { $replaceRoot: { newRoot: { $mergeObjects: [{ q: '$n' }, '$$ROOT'] } } },
      ],
      [{ $set: { _id: /a/ } }],
      [{ $set: { _id: { $literal: { $bad: 2 } } } }],
      [{ $replaceWith: '$$ROOT' }],
    ])
      await write(stages, mode)
    await write([{ $set: { 'x.a': '$$v' } }], mode, { let: { v: 4 } })
    await write([{ $set: { x: 1 } }], mode, { arrayFilters: [{ 'i.a': 1 }] })
  }
  const width = 200,
    n = 5000
  const assignments = Object.fromEntries(
    Array.from({ length: width }, (_, j) => ['records.f' + j, '$value']),
  )
  const source = Array.from({ length: n }, (_, i) => ({ index: i, keep: true }))
  const wide = await embedded
    .aggregate([
      { $documents: { $literal: [{ records: source, value: 7 }] } },
      { $set: assignments },
      { $unset: 'records.keep' },
    ])
    .next()
  assert.equal(wide.records.length, n)
  for (const [i, record] of wide.records.entries()) {
    assert.equal(record.index, i)
    assert.equal(record.keep, undefined)
    assert.equal(Object.keys(record).length, width + 1)
    for (let j = 0; j < width; j++) assert.equal(record['f' + j], 7)
    assert.deepEqual(source[i], { index: i, keep: true })
  }
  console.log({ passed, failed, errors, checkedRows, writes })
  console.log(n * width, 'nested assignments verified in a wide document')
  if (failed) process.exitCode = 1
} finally {
  await driver.close()
  await server.close()
  await embedded.close()
  await close()
}
