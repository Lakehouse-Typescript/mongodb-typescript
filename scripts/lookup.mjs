import assert from 'node:assert/strict'
import { MongoClient, ObjectId, Timestamp, Long, Decimal128, Double, Binary } from 'mongodb'
import { serialize as encode, deserialize as decode, EJSON, BSONRegExp } from 'bson'
import { MongoDB, deserialize, serialize } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'
const { client, close } = await reference()
const embedded = MongoDB.memory()
const server = await startServer()
const driver = new MongoClient(server.uri, { serverSelectionTimeoutMS: 15000 })
const sources = [client.db('joins'), embedded, driver.db()]
const local = (v) =>
  deserialize(encode({ v }), { promoteLongs: false, preserveDoubles: 'integral', bsonRegExp: true })
    .v
let passed = 0,
  failed = 0,
  errors = 0,
  checkedRows = 0
async function check(label, makeCursor) {
  const results = await Promise.all(
    sources.map(async (c, i) => {
      try {
        const rows = await makeCursor(c, i === 1 ? local : (x) => x).toArray()
        return rows.map((row) =>
          Buffer.from(i === 1 ? serialize(row) : encode(row)).toString('hex'),
        )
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
    else checkedRows += results[0].length
  } catch {
    failed++
    if (failed <= 20) {
      const j = Array.isArray(results[0])
        ? results[0].findIndex((v, i) => results[1][i] !== v || results[2][i] !== v)
        : 0
      const sample = (r) =>
        r.error ??
        (r[j] ? EJSON.stringify(decode(Buffer.from(r[j], 'hex'))).slice(0, 180) : 'empty')
      console.error(label.slice(0, 320), j, ...results.map(sample))
    }
  }
}
const run = (stages, opts = {}, source = 'original') =>
  check(EJSON.stringify({ source, stages, opts }), (db, input) =>
    (source ? db.collection(source) : db).aggregate(input(stages), {
      promoteValues: false,
      bsonRegExp: true,
      ...input(opts),
    }),
  )
const base = { from: 'other', as: 'out', localField: 'x', foreignField: 'x' }
const sub = { from: 'other', as: 'out', pipeline: [] }
const join = (spec, opts, source, ...tail) => run([{ $lookup: spec }, ...tail], opts, source)
const ids = { $project: { hits: '$out._id' } }
const collations = [{}, { collation: { locale: 'en', strength: 2, numericOrdering: true } }]
const oid = new ObjectId('6456a155a4015a55c1a70001')
const keys = [
  undefined,
  null,
  [],
  [1],
  1,
  [1, 2],
  2,
  [[1, 2]],
  [[1]],
  [[1], [2]],
  {},
  { k: 1 },
  { k: [1, 2] },
  [{ k: 1 }, {}],
  [{ k: [1, 2] }],
  [{ k: null }],
  [{}],
  [1, {}],
  [null],
  [{ k: [] }],
  { k: [] },
  [[]],
  new BSONRegExp('abc', 'i'),
  'abc',
  [new BSONRegExp('abc', 'i'), 1],
  [{ 0: 'hey' }, { 0: 1 }],
  'ABC',
  'abc2',
  'aBc02',
  'hey',
  new BSONRegExp('abc'),
  [1, 2, 1, 2, 2],
  [{ k: [1, 2] }, { k: [null, 2] }],
  { k: [{ k: 2 }, { k: [1] }] },
  new Double(1),
  Long.ONE,
  Decimal128.fromString('1.00'),
  Long.MAX_VALUE,
  Decimal128.fromString('9223372036854775807'),
  new Date(0),
  oid,
  new Binary(Uint8Array.of(7)),
  new Timestamp({ t: 5, i: 2 }),
  false,
  true,
  NaN,
  Infinity,
  -Infinity,
  { a: 1, b: 2 },
  { b: 2, a: 1 },
  [1, new BSONRegExp('abc', 'i')],
  { k: [null] },
  [[{ k: 1 }]],
  [[null]],
  [{ k: { k: 1 } }, {}],
]
const docs = keys.map((x, i) => ({ _id: i, ...(x === undefined ? {} : { x }), qty: i % 5 }))
const paths = ['x', 'x.k', 'x.k.k', 'x.0', 'x.1', 'x.0.k', 'x.k.0', 'absent', 'qty']
try {
  for (const db of sources) {
    for (const name of ['original', 'other', 'one']) {
      const input = name === 'one' ? [{ _id: 55, x: 1, qty: 2 }] : docs
      await db.collection(name).insertMany(db === embedded ? local(input) : input)
    }
    await db.createCollection('reversed', {
      viewOn: 'other',
      pipeline: [{ $match: { qty: 1 } }, { $sort: { _id: -1 } }],
    })
  }
  for (const opts of collations) {
    for (const localField of paths)
      for (const foreignField of paths)
        for (const pipeline of [undefined, [], [{ $sort: { _id: -1 } }, { $limit: 4 }]]) {
          await join(
            { ...base, localField, foreignField, ...(pipeline ? { pipeline } : {}) },
            opts,
            'original',
            ids,
          )
        }
    for (const from of ['other', 'reversed', 'missing']) {
      for (const as of ['out', 'x', 'x.items', 'x.0.rows', 'nested.rows', 'qty.k'])
        await join({ ...base, from, as }, opts)
      for (const pipeline of [
        [{ $match: { $expr: { $eq: ['$x', '$$key'] } } }],
        [{ $match: { $expr: { $gte: ['$qty', '$$min'] } } }, { $sort: { _id: 1 } }, { $limit: 2 }],
        [
          {
            $project: {
              x: 1,
              k: '$$key',
              n: '$$min',
              owner: '$$owner._id',
              current: '$$CURRENT._id',
            },
          },
        ],
        [{ $count: 'n' }],
        [{ $group: { _id: null, total: { $sum: '$qty' } } }],
        [{ $facet: { first: [{ $limit: 1 }], total: [{ $count: 'n' }] } }],
        [
          { $limit: 1 },
          {
            $lookup: {
              from: 'one',
              let: { key: '$qty', outer: '$$key' },
              pipeline: [{ $project: { x: '$$key', y: '$$outer', z: '$$owner._id' } }],
              as: 'next',
            },
          },
        ],
        [{ $limit: 1 }, { $unionWith: { pipeline: [{ $documents: [{ extra: '$$min' }] }] } }],
      ]) {
        for (const spec of [base, sub])
          await join(
            { ...spec, from, let: { key: '$x', owner: '$$ROOT', min: '$qty' }, pipeline },
            opts,
          )
      }
    }
  }
  for (const as of ['a', 'x', 'x.items', 'x.k.z'])
    for (const preserveNullAndEmptyArrays of [true, false])
      for (const includeArrayIndex of [undefined, 'idx', 'x', 'x.idx', 'a.n']) {
        await join({ ...base, as }, {}, 'original', {
          $unwind: {
            path: '$' + as,
            preserveNullAndEmptyArrays,
            ...(includeArrayIndex ? { includeArrayIndex } : {}),
          },
        })
      }
  for (const path of paths)
    for (const preserveNullAndEmptyArrays of [true, false])
      for (const includeArrayIndex of [undefined, 'idx', 'x', 'x.idx', 'a.n'])
        await run([
          {
            $unwind: {
              path: '$' + path,
              preserveNullAndEmptyArrays,
              ...(includeArrayIndex ? { includeArrayIndex } : {}),
            },
          },
        ])
  for (const val of [
    null,
    '$x',
    42,
    1,
    0,
    true,
    false,
    [],
    {},
    [{ a: '$$v', z: '$x', r: '$$ROOT' }],
    [2],
    ['$$v'],
    '$$v',
    { $literal: [{ d: '$x' }] },
    [{ a: { $add: [1, 2] } }],
    { a: 1 },
    [{ a: 0 }],
    [{ x: 1 }, { x: 2 }, { x: null }, {}],
  ]) {
    const pipeline = [{ $documents: val }],
      bindings = { v: [{ k: 1 }] }
    await run(pipeline, { let: bindings }, null)
    await run([{ $unionWith: { pipeline } }], { let: bindings }, 'one')
    for (const spec of [{ as: 'out' }, { as: 'out', localField: 'x', foreignField: 'x' }])
      await join({ ...spec, let: bindings, pipeline }, {}, 'one')
  }
  await join({ as: 'out', let: { v: [{ key: '$qty' }] }, pipeline: [{ $documents: '$$v' }] })
  await join({
    ...sub,
    let: { CURRENT: { x: 9 } },
    pipeline: [{ $limit: 1 }, { $project: { a: '$x', b: '$$ROOT', c: '$$CURRENT' } }],
  })
  await join(
    { ...sub, let: { k: '$$v' }, pipeline: [{ $limit: 2 }, { $project: { x: '$$k', v: '$$v' } }] },
    { let: { v: 2 } },
  )
  const invalid = [
    null,
    [],
    4,
    '',
    {},
    { from: 'other' },
    { from: 'other', as: 'a' },
    { localField: 'x', as: 'a', foreignField: 'y' },
    { as: 'a', pipeline: [] },
    { as: 'a', pipeline: [{ $match: {} }] },
    { ...base, let: {} },
    { ...base, bad: 'a' },
    { ...base, bad: 2 },
    { ...base, bad: {} },
    { ...base, from: {} },
    { ...sub, from: { db: 'ref', coll: 'other' } },
    { ...base, from: { a: 3 } },
    { ...base, from: { coll: 3 } },
    { ...sub, let: 3 },
    ...['X', '', 'invalid-name', '1a', '_key', 'a.b'].map((k) => ({ ...sub, let: { [k]: 1 } })),
    { ...sub, let: { x: 1, y: '$$x' } },
    { ...sub, let: { x: '$$unknown' } },
  ]
  for (const pipeline of [
    3,
    null,
    [3],
    [{}],
    [{ $out: 'x' }],
    [{ $merge: 'x' }],
    [{ $documents: [] }],
    [{ $match: {} }, { $documents: [] }],
    [{ $unknown: 1 }],
    [{ $match: { $expr: '$$bad' } }],
    [{ $project: { v: '$$undefined' } }],
    [{ $facet: { a: [{ $out: 'x' }] } }],
  ])
    invalid.push({ ...sub, pipeline })
  for (const k of ['as', 'from', 'foreignField', 'localField'])
    for (const v of [undefined, null, 3, {}, [], '', '.a', 'a.', 'a..b', '$a', '\0']) {
      const spec = { ...base, [k]: v }
      if (v === undefined) delete spec[k]
      invalid.push(spec)
    }
  for (const source of ['one', 'empty']) {
    for (const spec of invalid) await join(spec, {}, source)
    for (const arg of [
      42,
      null,
      [],
      {},
      '',
      'abc',
      '$$abc',
      '$',
      '$.x',
      '$x.',
      '$x..y',
      { path: '$x', key: 1 },
      { path: 2 },
      { path: 'x' },
      { path: '$x', includeArrayIndex: 1 },
      { path: '$x', includeArrayIndex: '' },
      { path: '$x', includeArrayIndex: '$a' },
      { path: '$x', preserveNullAndEmptyArrays: 1 },
    ])
      await run([{ $unwind: arg }], {}, source)
    for (const v of [
      null,
      {},
      4,
      [],
      'other',
      'missing',
      '',
      '.x',
      { coll: 'other' },
      { coll: 'other', pipeline: 2 },
      { coll: 1 },
      { pipeline: [{ $match: {} }] },
      { pipeline: [{ $documents: [{ a: 1 }] }] },
      { coll: 'other', pipeline: [{ $documents: [] }] },
      { pipeline: [] },
      { coll: 'other', x: 1 },
      { coll: 'other', pipeline: [{ $out: 'x' }] },
      { coll: 'other', pipeline: [{ $merge: 'x' }] },
    ])
      await run([{ $unionWith: v }], {}, source)
  }
  const sizes = [
    null,
    '1',
    -1,
    -0.5,
    0,
    1,
    2,
    1.5,
    Long.ONE,
    Long.MAX_VALUE,
    NaN,
    Infinity,
    -Infinity,
    Decimal128.fromString('1.5'),
    Decimal128.fromString('2.5'),
    Decimal128.fromString('1.00'),
  ]
  for (const [op, args] of Object.entries({
    $sample: [
      null,
      false,
      1,
      'a',
      [],
      {},
      { count: 2 },
      { size: 1, z: 2 },
      ...sizes.map((size) => ({ size })),
    ],
    $facet: [
      null,
      false,
      1,
      [],
      {},
      { '': [] },
      { 'f.g': [] },
      { $x: [] },
      { x: 4 },
      { x: [1] },
      { x: [{}] },
      { x: [{ $documents: [] }] },
      { x: [{ $facet: { x: [] } }] },
      { x: [{ $lookup: { ...sub, pipeline: [{ $facet: { a: [] } }] } }] },
    ],
    $limit: sizes,
    $skip: sizes,
    $count: [null, '', 0, '.a', 'a.b', '$x', 'a\0'],
    $match: [0, 1, 1.1, -1, 'a', null, NaN].map(($sampleRate) => ({ $sampleRate })),
  }))
    for (const arg of args) {
      const pipeline = [{ [op]: arg }, { $count: 'n' }]
      await run(pipeline)
      await join({ ...sub, pipeline }, {}, 'one')
    }
  for (const val of [
    '$$',
    '$$1',
    '$$bad-name',
    '$$.x',
    '$$x.',
    '$$ROOT.',
    '$.a',
    '$x.',
    '$x..q',
    '$a.$b',
    { $bad: 1 },
    { $eq: [1, 2], a: 1 },
    { $rand: null },
    { $rand: { k: 1 } },
  ])
    await join({ ...sub, let: { v: val } }, {}, 'one')
  for (const n of [19, 20, 21]) {
    let stages = []
    for (let i = 0; i < n; i++) stages = [{ $lookup: { from: 'one', as: 'hit', pipeline: stages } }]
    await run(stages, {}, 'one')
  }
  const n = 20000
  const stock = embedded.collection('inventory')
  await stock.insertMany(
    Array.from({ length: n }, (_, i) => ({ _id: i, sku: [i, i, (i + 1) % n] })),
  )
  const orderKeys = Array.from({ length: n }, (_, i) => ({ key: [(i + 1) % n, i, i] }))
  const rows = await embedded
    .aggregate([
      { $documents: { $literal: orderKeys } },
      { $lookup: { from: 'inventory', localField: 'key', foreignField: 'sku', as: 'out' } },
      ids,
    ])
    .toArray()
  assert.equal(rows.length, n)
  for (const [i, row] of rows.entries())
    assert.deepEqual(
      row.hits,
      [(i + n - 1) % n, i, (i + 1) % n].sort((a, b) => a - b),
    )
  console.log({ passed, failed, errors, checkedRows })
  console.log(n, 'orders matched three distinct stock records each')
  if (failed) process.exitCode = 1
} finally {
  await driver.close()
  await server.close()
  await embedded.close()
  await close()
}
