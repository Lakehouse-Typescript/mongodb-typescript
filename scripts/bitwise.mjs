import assert from 'node:assert/strict'
import {
  MongoClient,
  Binary,
  Decimal128,
  Double,
  Long,
  Timestamp,
  Code,
  BSONSymbol,
  MinKey,
  MaxKey,
  ObjectId,
} from 'mongodb'
import { serialize as encode, EJSON } from 'bson'
import { MongoDB, serialize, deserialize } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'

const { client, close } = await reference()
const embedded = MongoDB.memory()
const server = await startServer()
const driver = new MongoClient(server.uri, { serverSelectionTimeoutMS: 15000 })
const sources = [client.db('bitwise'), embedded, driver.db()]
const local = (v) =>
  deserialize(encode({ v }), { promoteLongs: false, preserveDoubles: 'integral' }).v
const raw = { promoteValues: false }
let passed = 0,
  failed = 0,
  errors = 0,
  conditions = 0,
  expressions = 0,
  updates = 0
async function compare(label, read) {
  const results = await Promise.all(
    sources.map(async (db, i) => {
      try {
        return await read(db, i === 1 ? local : (v) => v, (v) =>
          Buffer.from(i === 1 ? serialize(v) : encode(v)).toString('hex'),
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
    if (results[0]?.error) errors++
  } catch {
    failed++
    if (failed <= 30) console.error(label, ...results.map((r) => JSON.stringify(r).slice(0, 480)))
  }
}
const D = (v) => Decimal128.fromString(String(v)),
  L = (v) => Long.fromString(String(v)),
  B = (...args) => new Binary(Uint8Array.from(args)),
  F = (n) => new Double(n),
  str = (v) => EJSON.stringify(v, { relaxed: false })
const vals = [
  null,
  0,
  1,
  2,
  3,
  4,
  5,
  8,
  127,
  128,
  255,
  256,
  257,
  2147483647,
  -1,
  -2,
  -3,
  -2147483648,
  L('9007199254740993'),
  Long.MAX_VALUE,
  Long.MIN_VALUE,
  F(3),
  F(-3),
  2.8,
  -2.5,
  0.5,
  NaN,
  Infinity,
  -Infinity,
  F(2 ** 63),
  F(-(2 ** 63)),
  D(3),
  D(-2),
  D(1.5),
  D('9223372036854775807'),
  D('9223372036854775808'),
  D('1.000000000000000000000001'),
  D('NaN'),
  D('Infinity'),
  D('1E-3000'),
  false,
  true,
  'abc',
  new Date(0),
  new Timestamp({ t: 0, i: 1 }),
  {},
  [],
  [1, 2],
  [null, -1],
  [[3]],
  B(),
  B(0),
  B(1),
  B(2),
  B(3),
  B(255),
  B(0, 1),
  B(255, 255),
  B(0, 0, 0, 0, 0, 0, 0, 128),
  B(0, 0, 0, 0, 0, 0, 0, 0, 1),
  B(0, 0, 0, 0, 0, 0, 0, 0, 2),
  B(3, 0, 0, 0, 0, 0, 0, 0, 16),
]

const rows = vals.map((x, _id) => ({ _id, x })).concat({ _id: vals.length })
const masks = ['$bitsAllSet', '$bitsAllClear', '$bitsAnySet', '$bitsAnyClear']
const ops = ['$bitAnd', '$bitOr', '$bitXor', '$bitNot']
let name = 'fields'
async function fixture(docs) {
  for (const [i, db] of sources.entries())
    await db.collection(name).insertMany(i === 1 ? local(docs) : docs)
}
async function query(filter, hint) {
  conditions++
  await compare(str(filter) + (hint ? ' index' : ''), async (db, input) => {
    const result = await db
      .collection(name)
      .find(input(filter), { projection: { _id: 1 }, ...(hint ? { hint } : {}) })
      .sort({ _id: 1 })
      .toArray()
    return result.map((r) => r._id)
  })
}
const q = (op, arg) => query({ x: { [op]: arg } })
async function ag(op, arg, id = 4) {
  expressions++
  const pipeline = [{ $match: { _id: id } }, { $project: { _id: 0, v: { [op]: arg } } }]
  await compare(str({ [op]: arg }) + ' #' + id, async (db, input, bytes) =>
    (await db.collection(name).aggregate(input(pipeline), raw).toArray()).map(bytes),
  )
}
async function upd(arg, init = 2, match = true) {
  updates++
  const doc = { _id: 0, ...(init === 'missing' ? {} : { x: init }) }
  await compare(
    '$bit ' + str(arg) + ' on ' + str(init) + ' match ' + match,
    async (db, input, bytes) => {
      const c = db.collection('updates')
      await c.replaceOne({ _id: 0 }, input(doc), { upsert: true })
      let counts
      try {
        const result = await c.updateOne({ _id: match ? 0 : -1 }, input({ $bit: { x: arg } }))
        counts = [result.matchedCount, result.modifiedCount]
      } catch (e) {
        if (!Number.isInteger(Number(e.code))) throw e
        counts = { error: Number(e.code) }
      }
      const row = await c.findOne({ _id: 0 }, raw)
      return { ...counts, bytes: bytes(row) }
    },
  )
}
try {
  await fixture(rows)

  for (const arg of [
    0,
    1,
    3,
    -1,
    2.5,
    NaN,
    Infinity,
    F(3),
    L(3),
    Long.MAX_VALUE,
    Long.MIN_VALUE,
    F(2 ** 63),
    D(3),
    D('3.00000000000000001'),
    D('9223372036854775807'),
    D('9223372036854775808'),
    D('NaN'),
    true,
    null,
    'x',
    {},
    new Timestamp({ t: 1, i: 1 }),
    [],
    [0],
    [0, 1],
    [0, 0],
    [31],
    [32],
    [53],
    [63],
    [64],
    [65],
    [68],
    [5000],
    [2147483647],
    [2147483648],
    [-1],
    [0.1],
    [1.0001],
    [F(1)],
    [L(1)],
    [D(1)],
    ['0'],
    [null],
    [[1]],
    B(),
    B(0),
    B(3),
    B(0, 0, 0, 0, 0, 0, 0, 0, 1),
    B(0, 0, 0, 0, 0, 0, 0, 0, 2),
  ])
    await q('$bitsAllSet', arg)
  for (const op of ['$bitsAllClear', '$bitsAnySet', '$bitsAnyClear'])
    for (const arg of [[], 0, 1, 3, [63], [64], [65], [0, 64], B(0, 0, 0, 0, 0, 0, 0, 0, 2)])
      await q(op, arg)
  for (const op of ['$bitAnd', '$bitOr', '$bitXor', '$bitNot'])
    for (const arg of [
      [],
      [1],
      [-1, 3],
      [2, L(3)],
      ['$x', 1],
      ['$missing', 4],
      [true],
      ['a'],
      [null],
      [D(1)],
      [F(1)],
      [1.5],
      [[]],
      [B(2)],
      [null, 1.5],
      [1.5, null],
      ['$missing', { $divide: ['$x', 0] }],
      [Long.MIN_VALUE],
      Long.MAX_VALUE,
      {},
      '$x',
    ])
      await ag(op, arg)

  for (const arg of [
    null,
    [],
    {},
    1,
    { or: true },
    { or: 1.5 },
    { or: F(1) },
    { or: D(1) },
    { or: 'a' },
    { OR: 2 },
    { add: 1 },
    { and: 1, or: 2, xor: 3 },
    { xor: Long.MAX_VALUE },
    { or: L(0) },
  ])
    for (const match of [true, false]) await upd(arg, 2, match)
  for (const v of [
    null,
    'missing',
    0,
    1,
    -1,
    F(1),
    D(1),
    Long.MAX_VALUE,
    B(2),
    [],
    {},
    true,
    'a',
    new Timestamp({ t: 1, i: 2 }),
  ])
    for (const arg of [{ or: 1 }, { and: L(-1) }]) await upd(arg, v)
  for (const arg of [
    1,
    {},
    [],
    [1],
    [1, 2, 3],
    [0, 2],
    [2, 0],
    [2, 1],
    [-2, 1],
    [2, -1],
    [2.9, 1.1],
    [0.9, 0],
    [1.9, 1],
    [D(2), D(1.8)],
    [0, 0],
    [NaN, 0],
    [Infinity, 0],
    [2, NaN],
    [2, Infinity],
    [2, null],
    ['2', 1],
    [true, 0],
    [2, '0'],
    [Long.MAX_VALUE, 0],
    [Long.MIN_VALUE, 0],
    [F(2 ** 63), 0],
    [2, F(2 ** 63)],
    [D('9223372036854775808'), 1],
    [D('9223372036854775807.1'), 0],
    [D('1E-1000'), 0],
    [-1, 0],
  ])
    await q('$mod', arg)
  for (const arg of [
    0,
    1,
    2,
    2.1,
    -1,
    1e11,
    2147483648,
    NaN,
    Infinity,
    L(2),
    D(2),
    D('2.000000000000000000001'),
    F(2),
    '2',
    null,
    [],
    {},
    true,
  ])
    await q('$size', arg)
  for (const arg of [
    0,
    1,
    2,
    2.1,
    -1,
    1e11,
    2147483648,
    NaN,
    Infinity,
    L(2),
    D(2),
    D('2.000000000000000000001'),
    F(2),
    '2',
    null,
    [],
    {},
    true,
    'number',
    'object',
    'array',
    'missing',
    'foo',
    'regex',
    'symbol',
    'undefined',
    6,
    12,
    13,
    14,
    15,
    19,
    20,
    127,
    ['number', 'foo'],
    ['double', 16],
    ['number', 'number'],
    [['number']],
  ])
    await q('$type', arg)
  for (const op of ['$type', '$isNumber', '$bsonSize', '$binarySize'])
    for (const v of [
      [],
      ['$x', 1],
      null,
      '$missing',
      '$x',
      false,
      'abc',
      '𐐷🚀é\0',
      {},
      [[]],
      { a: 'abc' },
      B(0, 1, 2),
      new Binary(Uint8Array.from([1, 2]), 2),
      new Binary(new Uint8Array(16), 4),
      new Date(0),
    ])
      await ag(op, v)

  for (const op of ['$type', '$isNumber', '$binarySize', '$bsonSize']) {
    for (let id = 0; id <= vals.length; id++) await ag(op, '$x', id)
    await ag(op, [], -1)
  }
  await ag('$bsonSize', '$$ROOT')
  await ag('$bsonSize', {
    a: '$x',
    z: '$missing',
    nested: { arr: [1, 2, B(1, 2, 3)], uuid: new Binary(new Uint8Array(16), 4) },
  })
  name = 'types'
  const samples = [
    new Binary(Uint8Array.from([3, 0]), 2),
    new Binary(Uint8Array.from([1, 255]), 128),
    D('-9223372036854775808.9'),
    D('-9223372036854775809'),
    D('9223372036854775807.99'),
    D('2.9999999999999999999999999999'),
    D('0E+100'),
    D('-0.0'),
    D('0.10000000000000000000'),
    F(-0),
    F(2 ** 62),
    L(2147483648),
    D('0E-6176'),
    D('1E+6000'),
    D('1E-6176'),
    new Code('x'),
    new Code('f', { a: 1 }),
    new BSONSymbol('test'),
    new ObjectId(),
    /mongo/i,
    new MinKey(),
    new MaxKey(),
  ]
  await fixture(samples.map((x, _id) => ({ _id, x })))
  for (const type of [
    'double',
    'string',
    'object',
    'array',
    'binData',
    'undefined',
    'objectId',
    'bool',
    'date',
    'null',
    'regex',
    'dbPointer',
    'javascript',
    'symbol',
    'javascriptWithScope',
    'int',
    'timestamp',
    'long',
    'decimal',
    'minKey',
    'maxKey',
    -1,
    127,
    ...Array.from({ length: 19 }, (_, i) => i + 1),
  ])
    await q('$type', type)
  for (const op of ['$bitsAllSet', '$bitsAllClear'])
    for (const mask of [
      [0],
      [1],
      [2],
      [8],
      [32],
      [33],
      [63],
      new Binary(Uint8Array.from([1, 0]), 2),
    ])
      await q(op, mask)
  for (const mask of [
    [-1, 0],
    [2, 0],
    [2, 1],
    [-2, -1],
    [2, -1],
    [2, D('0.99')],
  ])
    await q('$mod', mask)
  for (const op of ['$bitAnd', '$bitOr', '$bitXor'])
    for (const args of [
      [null, '$x'],
      ['$x', null],
      ['$missing', 1.2],
      ['$missing', 1.2, 1.3],
      ['$x', null, 1.5],
      [null, '$x', 1.2],
      [1.2, '$missing'],
      [null, { $divide: [1, 0] }],
    ])
      await ag(op, args)

  for (let i = 0; i < samples.length; i++) {
    await ag('$type', '$x', i)
    await ag('$bsonSize', '$$ROOT', i)
    await ag('$binarySize', '$x', i)
  }
  await query({ x: 'test' })
  await query({ x: new BSONSymbol('test') })
  await query({ x: new Code('x') })
  await query({ x: new Code('f', { a: 1 }) })
  name = 'fields'
  for (const op of ops)
    for (let i = 0; i <= vals.length; i++) await ag(op, op === '$bitNot' ? '$x' : ['$x', L(-1)], i)
  for (const op of ops)
    for (const v of [
      L(0),
      Long.MAX_VALUE,
      Long.MIN_VALUE,
      L('9007199254740993'),
      2147483647,
      -2147483648,
    ]) {
      await ag(op, op === '$bitNot' ? [v] : ['$x', v, -1])
      await ag(op, op === '$bitNot' ? [v] : [v, 0], -1)
    }
  for (const arg of [
    { and: 1, xor: 2, or: 3 },
    { xor: 3, and: 1, or: 2 },
    { xor: Long.MIN_VALUE, or: L(3) },
    { and: L(-1), or: 0 },
    { or: 0, xor: L(0) },
    { and: 0 },
  ])
    for (const value of [
      0,
      1,
      -1,
      'missing',
      Long.MIN_VALUE,
      Long.MAX_VALUE,
      L('9007199254740993'),
    ])
      await upd(arg, value)
  let seed = 19537
  function draw(n) {
    seed = (Math.imul(1664525, seed) + 1013904223) >>> 0
    return seed % n
  }
  const randomBytes = () => Uint8Array.from({ length: draw(26) }, () => draw(256))
  const generated = []
  for (let i = 0; i < 110; i++) {
    const n = (BigInt(draw(4294967296)) << 32n) | BigInt(draw(4294967296))
    const x =
      i % 3 === 0
        ? new Binary(randomBytes())
        : i % 3 === 1
          ? Long.fromBigInt(n)
          : D(BigInt.asIntN(64, n))
    generated.push({ _id: rows.length + i, x })
  }
  await fixture(generated)
  for (const db of sources) await db.collection(name).createIndex({ x: 1 }, { name: 'bits' })
  for (let i = 0; i < 90; i++) {
    const mask =
      i % 3 === 0
        ? Array.from({ length: draw(13) }, () => draw(180))
        : i % 3 === 1
          ? new Binary(randomBytes())
          : Long.fromBits(draw(4294967296), draw(2147483648))
    for (const op of masks) {
      const filter = { x: { [op]: mask } }
      await query(filter)
      await query(filter, 'bits')
    }
  }
  for (const op of masks)
    for (const mask of [[], [1], [1, 0], [0, 63, 64], 1, L(2), B(255), [2147483647]]) {
      await query({ x: { $not: { [op]: mask } } })
      await query({ x: { $elemMatch: { [op]: mask } } })
      await query({ x: { $gte: 0, [op]: mask } }, 'bits')
      await query({ $or: [{ x: { [op]: mask } }, { x: { $mod: [7, -2] } }] })
    }
  for (const n of [2, 3, 0.9, 3.5, D('2.5'), Long.MAX_VALUE, Long.MIN_VALUE, L('9007199254740993')])
    for (const r of [0, 1, -1, 2, -3]) await q('$mod', [n, r])
  console.log({ passed, failed, errors, conditions, expressions, updates })
  if (failed) process.exitCode = 1
} finally {
  await driver.close()
  await server.close()
  await embedded.close()
  await close()
}
