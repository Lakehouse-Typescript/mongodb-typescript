import assert from 'node:assert/strict'
import {
  BSON,
  Binary,
  BSONRegExp,
  Code,
  Decimal128,
  Long,
  Double,
  Int32,
  ObjectId,
  Timestamp,
  MaxKey,
  MinKey,
  MongoClient,
} from 'mongodb'
import { MongoDB, deserialize } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'

const oracle = await reference()
const server = await startServer({ database: 'hashed_test' })
const client = new MongoClient(server.uri)
const local = MongoDB.memory()
const dbs = [oracle.client.db('hashed_test'), local, client.db()]
let hashes = 0,
  queries = 0,
  errors = 0,
  failed = 0
function compare(label, expected, a, b) {
  try {
    assert.deepEqual(a, expected)
    assert.deepEqual(b, expected)
  } catch {
    if (++failed <= 14 || process.env.HASH_DETAILS)
      console.log(JSON.stringify([label, expected, a, b]).slice(0, 720))
  }
}
const adapt = (db, doc) =>
  db === local
    ? deserialize(BSON.serialize(doc), {
        promoteLongs: false,
        preserveDoubles: 'integral',
        bsonRegExp: true,
      })
    : doc
async function setup(name, docs, key, options = {}) {
  for (const db of dbs) {
    const c = db.collection(name)
    if (docs.length) await c.insertMany(adapt(db, { docs }).docs)
    if (key) await c.createIndex(key, { name: 'h', ...options })
  }
}
async function testHashes() {
  const values = [
    null,
    0,
    -0,
    1,
    1.1,
    1.5,
    1.75,
    -1.7,
    NaN,
    Infinity,
    -Infinity,
    Number.MIN_VALUE,
    Number.MAX_VALUE,
    2 ** 63,
    -(2 ** 63),
    2 ** 63 - 1024,
    2 ** 63 + 2048,
    Long.MAX_VALUE,
    Long.MIN_VALUE,
    new Int32(-1),
    new Double(1),
    true,
    false,
    '',
    'text',
    'tea☕',
    'a\0b',
    '東京',
    'ä',
    '𝒜',
    new Date(-1),
    new Date(8640000000000000),
    new Timestamp({ t: 12345, i: 43 }),
    new ObjectId('1234567890abcdef12345678'),
    new MinKey(),
    new MaxKey(),
    new BSONRegExp('abc', 'im'),
    new BSONRegExp('a|b', 'sx'),
    new Binary(Buffer.from([0, 255, 1])),
    new Binary(Buffer.from([1, 2, 3]), 2),
    new Binary(Buffer.alloc(16, 4), 4),
    new Code('v'),
    new Code('f(x)', { a: 1, b: 2 }),
    {},
    [],
    [null],
    [1, 2],
    { a: 1, b: 2 },
    { b: 2, a: 1 },
    { nested: [1.5, 'a', {}, [true, 2.1]] },
    ...[
      '-0',
      '1.5',
      '2.5',
      '-3.5',
      '0.5000000000000000000000000000000001',
      '1e-400',
      '1e400',
      '1e-6176',
      'NaN',
      'Infinity',
      '-Infinity',
      '9223372036854775807',
      '-9223372036854775808',
      '9223372036854775808',
      '-9223372036854775809',
    ].map((s) => Decimal128.fromString(s)),
  ]
  for (let i = 0; i < 194; i++) {
    values.push('x'.repeat(i), new Binary(Buffer.alloc(i, i)), {
      a: 'x'.repeat(i),
      sub: [i, -i / 2, { b: i / 3 }],
    })
  }
  let seed = 11
  const next = () => (seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0)
  for (let i = 0; i < 400; i++) {
    const a = next(),
      b = next()
    values.push(
      Long.fromBits(a, b),
      new Double((a - 2 ** 31) / 2 ** (b % 38)),
      Decimal128.fromString(a - 2 ** 31 + '.' + b),
      [a, { i, word: '☃'.repeat(b % 28) }, null],
    )
  }
  values.push('Z'.repeat(1024 * 1024 + 17))
  const docs = values.map((x, _id) => ({ _id, x }))
  docs.push({ _id: docs.length })
  await setup('keys', docs)
  const all = await Promise.all(
    dbs.map((db) =>
      db
        .collection('keys')
        .aggregate([{ $project: { k: { $toHashedIndexKey: '$x' } } }, { $sort: { _id: 1 } }])
        .toArray(),
    ),
  )
  for (const [i, doc] of docs.entries()) {
    const [expected, a, b] = all.map((rows) => rows[i].k?.toString())
    compare('hash ' + i + ' ' + String(doc.x).slice(0, 30), expected, a, b)
    hashes++
  }
  for (const arg of [
    [],
    [1],
    [1, 2],
    ['$x', null],
    { a: '$x' },
    '$missing',
    '$$ROOT',
    { $literal: [1, '$x'] },
    { $add: [1.1, 0.1] },
  ]) {
    const results = await Promise.all(
      dbs.map(async (db) =>
        String(
          (
            await db
              .collection('keys')
              .aggregate([{ $limit: 1 }, { $project: { v: { $toHashedIndexKey: arg } } }])
              .next()
          ).v,
        ),
      ),
    )
    compare(JSON.stringify(arg), ...results)
    hashes++
  }
}
const docs = [
  { x: 1.1 },
  { x: 1.7 },
  { x: 2 },
  { x: 1 },
  { x: 1.5 },
  { x: null },
  {},
  { x: 'hello' },
  { x: 'Hello' },
  { x: { a: [1, 2] } },
  { x: 0 },
  { x: -0.5 },
  { x: 3 },
  { x: true },
  { x: false },
  { x: new Date(0) },
].map((d, i) => ({ _id: i, ...d, g: i % 2, n: 100 - i }))
async function query(name, filter, options = {}) {
  const results = await Promise.all(
    dbs.map(async (db) => {
      const c = db.collection(name)
      const f = adapt(db, filter)
      const cur = c.find(f, options)
      const e = await cur.explain('executionStats')
      const st = e.executionStats ?? e
      let p = e.queryPlanner?.winningPlan ?? e
      p = p.queryPlan ?? p
      while (p.inputStage) p = p.inputStage
      const rows = await c.find(f, options).toArray()
      const { sort, ...settings } = options
      const n = await c.countDocuments(f, settings)
      const legacy = await c.count(f, settings)
      return {
        ids: rows.map((r) => r._id),
        stage: p.stage,
        keys: st.totalKeysExamined,
        docs: st.totalDocsExamined,
        n: Number(n),
        legacy: Number(legacy),
      }
    }),
  )
  compare([name, filter, options], ...results)
  queries++
}
async function testQueries() {
  const filters = [
    {},
    { x: 1.1 },
    { x: 1.2 },
    { x: 1 },
    { x: 0 },
    { x: 2 },
    { x: -0.5 },
    { x: null },
    { x: { $eq: 'hello' } },
    { x: { a: [1, 2] } },
    { x: { $in: [1.1, 1.5, 2] } },
    { x: { $in: [0, 1, 1.5, 'hello', null] } },
    { x: { $ne: 1 } },
    { x: { $gt: 1 } },
    { x: { $exists: true } },
    { x: { $exists: false } },
    { x: { $type: 'number' } },
    { $expr: { $eq: ['$x', 1] } },
    { x: true },
    { x: new Date(0) },
    { g: 0 },
    { g: 0, x: 1.1 },
    { g: 0, x: 1.1, n: { $gte: 1 } },
    { g: 0, x: { $gt: 1 } },
    { x: { $eq: 2 }, n: { $lte: 100 } },
  ]
  for (const [i, key] of [
    { x: 'hashed' },
    { g: 1, x: 'hashed', n: -1 },
    { x: 'hashed', g: 1, n: -1 },
  ].entries()) {
    const name = 'q' + i
    await setup(name, docs, key)
    for (const f of filters) {
      await query(name, f)
      await query(name, f, { hint: 'h' })
      await query(name, f, { hint: 'h', skip: 1, limit: 2 })
      await query(name, f, { hint: key, sort: { _id: 1 } })
    }
  }
  const numeric = [
    new Double(1.75),
    Decimal128.fromString('1.75'),
    new Int32(2),
    Long.fromNumber(2),
    Decimal128.fromString('2.0'),
    Long.MAX_VALUE,
    Long.MIN_VALUE,
    NaN,
    Infinity,
    -Infinity,
  ]
  await setup(
    'numeric',
    numeric.map((x, _id) => ({ _id, x })),
    { x: 'hashed' },
  )
  for (const x of numeric) await query('numeric', { x })
  await setup('identifiers', docs, { _id: 'hashed' })
  for (const _id of [0, 3, 12, 200]) await query('identifiers', { _id }, { hint: 'h' })
  await setup('sparse', docs, { x: 'hashed' }, { sparse: true })
  for (const f of [{}, { x: 1 }, { x: null }, { x: { $exists: true } }, { x: { $exists: false } }])
    await query('sparse', f)
  await setup('partial', docs, { x: 'hashed' }, { partialFilterExpression: { g: 1 } })
  for (const f of [{}, { x: 1 }, { x: null }, { x: 1, g: 1 }, { x: 1, g: 0 }])
    await query('partial', f)
  const collation = { locale: 'en', strength: 2 }
  await setup('locale', docs, { x: 'hashed' }, { collation })
  for (const x of ['HELLO', 'Hello', 'hello', 'other']) await query('locale', { x }, { collation })
}
async function stress() {
  let checked = 0
  const values = [
    null,
    undefined,
    1,
    1.25,
    1.5,
    1.99,
    2,
    2.25,
    3,
    0,
    -0.5,
    'x',
    'X',
    'y',
    false,
    true,
    { nested: [1, 2] },
    new Date(0),
  ]
  const data = Array.from({ length: 137 }, (_, i) => ({
    _id: i,
    x: values[i % values.length],
    g: i % 3,
    n: 500 - i,
  }))
  const filters = [
    ...values.filter((x) => x !== undefined),
    { $gt: 0 },
    { $lte: 1.5 },
    { $ne: 1.25 },
    { $exists: true },
    { $exists: false },
    { $in: [1, 1.5, 2, 'x', null] },
    { $in: [0, 2, 3] },
    { $not: { $eq: 1 } },
    { $nin: [1, 1.25] },
    /^x/i,
  ]
  for (const [i, key] of [
    { x: 'hashed', g: -1, n: 1 },
    { g: 1, x: 'hashed', n: -1 },
    { g: -1, n: 1, x: 'hashed' },
  ].entries()) {
    const c = local.collection('stress' + i)
    await c.insertMany(data)
    await c.createIndex(key)
    for (const x of filters) {
      for (const f of [
        { x },
        { g: 1, x },
        { g: { $in: [0, 1] }, x, n: { $gt: 390 } },
        { $or: [{ x }, { g: 0, x: 1.5 }] },
      ]) {
        const expected = await c.find(f).hint({ $natural: 1 }).toArray()
        for (const hint of [undefined, key]) {
          const settings = hint ? { hint } : {}
          assert.equal(await c.countDocuments(f, settings), expected.length)
          for (const sort of [{ n: 1 }, { x: -1, n: 1 }, { g: 1, n: -1 }]) {
            const page = async (options) =>
              c.find(f, options).sort(sort).skip(2).limit(8).project({ _id: 1, x: 1 }).toArray()
            assert.deepEqual(
              await page(settings),
              await page({ hint: { $natural: 1 } }),
              JSON.stringify([key, f, hint, sort]),
            )
            checked++
          }
        }
      }
    }
  }
  console.log(checked, 'hashed pages matched full scans')
}
async function testErrors() {
  let id = 0
  for (const [key, options = {}, bad] of [
    [{ x: 'hashed', y: 'hashed' }],
    [{ x: 'hashed' }, { unique: true }],
    [{ x: 'hashed' }, { seed: 1 }],
    [{ x: 'hashed' }, { hashVersion: 1 }],
    [{ x: 'hashed' }, {}, { x: [1] }],
    [{ x: 'hashed' }, {}, { x: [] }],
    [{ x: 'hashed', y: -1 }, {}, { x: 1, y: [1] }],
    [{ y: 1, x: 'hashed' }, {}, { y: [], x: 2 }],
    [{ 'x.0': 'hashed' }, {}, { x: [2] }],
    [{ 'x.a': 'hashed' }, {}, { x: [{ a: 1 }] }],
  ]) {
    for (const build of bad ? [true, false] : [true]) {
      const name = 'errors' + id++
      const results = await Promise.all(
        dbs.map(async (db) => {
          const c = db.collection(name)
          try {
            if (bad && build) await c.insertOne({ ...bad })
            await c.createIndex(key, options)
            if (!build) await c.insertOne({ ...bad })
            return 0
          } catch (e) {
            if (!e.code) throw e
            return e.code
          }
        }),
      )
      assert.ok(results[0])
      compare([key, options, bad, build], ...results)
      errors++
    }
  }
}
try {
  await testHashes()
  await testQueries()
  await testErrors()
  await stress()
  console.log({ hashes, queries, errors, failed })
  assert.equal(failed, 0)
} finally {
  await client.close()
  await server.close()
  await local.close()
  await oracle.close()
}
