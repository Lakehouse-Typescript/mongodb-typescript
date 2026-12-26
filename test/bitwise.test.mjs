import assert from 'node:assert/strict'
import { test } from 'node:test'
import { MongoClient, Long as DriverLong, Double as DriverDouble } from 'mongodb'
import {
  Binary,
  BSONSymbol,
  Code,
  DBPointer,
  Decimal128,
  Double,
  Int32,
  Long,
  MongoDB,
  ObjectId,
  Timestamp,
  calculateObjectSize,
} from '../dist/index.js'
import { startServer } from '../dist/server.js'

async function table(t, values = []) {
  const db = MongoDB.memory()
  t.after(() => db.close())
  const c = db.collection('flags')
  if (values.length) await c.insertMany(values.map((x, _id) => ({ _id, x })))
  return c
}
async function ids(c, test, options = {}) {
  return (await c.find({ x: test }, options).sort({ _id: 1 }).toArray()).map((r) => r._id)
}
const decimal = (s) => Decimal128.fromString(s)
const binary = (...bytes) => new Binary(Uint8Array.from(bytes))

test('bit masks distinguish sign extension from zero padding for BSON binary fields', async (t) => {
  const c = await table(t, [
    -1,
    Long.MIN_VALUE,
    Long.MAX_VALUE,
    0,
    binary(3),
    binary(0, 0, 0, 0, 0, 0, 0, 128),
    binary(0, 0, 0, 0, 0, 0, 0, 0, 1),
    [1, 2],
    [[3]],
    null,
  ])
  await c.createIndex({ x: 1 }, { name: 'flags' })
  assert.deepEqual(await ids(c, { $bitsAllSet: [63] }), [0, 1, 5])
  assert.deepEqual(await ids(c, { $bitsAllSet: [64] }), [0, 1, 6])
  assert.deepEqual(await ids(c, { $bitsAllSet: [2147483647] }), [0, 1])
  assert.deepEqual(await ids(c, { $bitsAllClear: [63, 64] }, { hint: 'flags' }), [2, 3, 4, 7])
  assert.deepEqual(await ids(c, { $bitsAnySet: binary(0, 0, 0, 0, 0, 0, 0, 0, 1) }), [0, 1, 6])
  assert.deepEqual(await ids(c, { $bitsAnyClear: 3 }), [1, 3, 5, 6, 7])
  assert.deepEqual(await ids(c, { $bitsAllSet: [0, 0, 1] }), [0, 2, 4])
  assert.deepEqual(await ids(c, { $bitsAllSet: Long.MAX_VALUE }), [0, 2])
  assert.deepEqual(await ids(c, { $elemMatch: { $bitsAllSet: 3 } }), [])
  assert.deepEqual(await ids(c, { $not: { $bitsAnySet: 1 } }), [1, 3, 5, 6, 8, 9])
})

test('empty masks, numeric field eligibility, and legacy binary layout', async (t) => {
  const c = await table(t, [
    1,
    new Double(1),
    decimal('1.000'),
    decimal('1.000000000000000001'),
    decimal('1E-6176'),
    1.5,
    NaN,
    Infinity,
    2 ** 63,
    -(2 ** 63),
    true,
    'a',
    new Timestamp(1n),
    binary(),
    new Binary(Uint8Array.of(3, 0), 2),
  ])
  assert.deepEqual(await ids(c, { $bitsAllSet: [] }), [0, 1, 2, 9, 13, 14])
  assert.deepEqual(await ids(c, { $bitsAllClear: 0 }), [0, 1, 2, 9, 13, 14])
  assert.deepEqual(await ids(c, { $bitsAnySet: [] }), [])
  assert.deepEqual(await ids(c, { $bitsAnyClear: binary() }), [])
  assert.deepEqual(await ids(c, { $bitsAllSet: decimal('1.0') }), [0, 1, 2])
  assert.deepEqual(await ids(c, { $bitsAllSet: [32, 33] }), [14])
  assert.deepEqual(await ids(c, { $bitsAllSet: [63, 64, 65] }), [9])
  assert.deepEqual(await ids(c, { $bitsAllSet: Uint8Array.of(2) }), [14])
})

test('bitwise expressions preserve integer widths and evaluate dynamic operands lazily', async (t) => {
  const c = await table(t, [Long.MAX_VALUE])
  const row = await c
    .aggregate([
      {
        $project: {
          _id: 0,
          mask: { $bitAnd: ['$x', -2] },
          sign: { $bitOr: ['$x', Long.MIN_VALUE] },
          flip: { $bitNot: '$x' },
          low: { $bitXor: [new Int32(-1), 2147483647] },
          identity: [{ $bitAnd: [] }, { $bitOr: [] }, { $bitXor: [] }],
          skipped: { $bitOr: ['$absent', { $divide: ['$x', 0] }] },
          nested: { $map: { input: [0, 1, 2], in: { $bitAnd: ['$$this', 1] } } },
        },
      },
    ])
    .next()
  assert.deepEqual(row, {
    mask: new Long(9223372036854775806n),
    sign: new Long(-1n),
    flip: Long.MIN_VALUE,
    low: -2147483648,
    identity: [-1, 0, 0],
    skipped: null,
    nested: [0, 1, 0],
  })
  for (const [v, code] of [
    [{ $bitNot: 'text' }, 28765],
    [{ $bitAnd: [new Double(2)] }, 14],
    [{ $bitXor: ['$x', decimal('1')] }, 14],
    [{ $bitOr: [true] }, 14],
    [{ $bitNot: [1, 2] }, 16020],
  ])
    await assert.rejects(c.aggregate([{ $project: { v } }]).toArray(), { code })
})

test('$bit promotes equal values, reports changes, and preserves update and array filter order', async (t) => {
  const c = await table(t, [1, null, [1, 2, 3], new Double(1)])
  const stream = c.watch()
  t.after(() => stream.close())
  const promote = await c.updateOne({ _id: 0 }, { $bit: { x: { or: Long.ZERO } } })
  assert.equal(promote.modifiedCount, 1)
  assert.deepEqual((await stream.tryNext()).updateDescription.updatedFields, { x: Long.ONE })
  assert.equal((await c.updateOne({ _id: 0 }, { $bit: { x: { or: 1 } } })).modifiedCount, 0)
  assert.equal(await stream.tryNext(), null)
  await c.updateOne({ _id: 0 }, { $bit: { x: { xor: 3, and: 1, or: Long.MIN_VALUE } } })
  assert.deepEqual((await c.findOne({ _id: 0 })).x, Long.MIN_VALUE)
  await c.updateOne(
    { _id: 2 },
    { $bit: { 'x.$[odd]': { xor: Long.MIN_VALUE } } },
    { arrayFilters: [{ odd: { $bitsAllSet: 1 } }] },
  )
  assert.deepEqual((await c.findOne({ _id: 2 })).x, [
    new Long(-(2n ** 63n) + 1n),
    2,
    new Long(-(2n ** 63n) + 3n),
  ])
  for (const _id of [1, 3])
    await assert.rejects(c.updateOne({ _id }, { $bit: { x: { or: 1 } } }), { code: 2 })
  await c.updateOne({ _id: 7 }, { $bit: { 'path.new': { and: Long.MAX_VALUE } } }, { upsert: true })
  assert.deepEqual((await c.findOne({ _id: 7 })).path, { new: Long.ZERO })
})

test('invalid bit masks and modifiers fail before matching any rows', async (t) => {
  const c = await table(t)
  for (const [mask, code] of [
    [-1, 9],
    [2.5, 9],
    [decimal('9223372036854775808'), 9],
    [true, 2],
    [[-1], 2],
    [[1.1], 2],
    [[2147483648], 2],
    [[null], 2],
  ])
    await assert.rejects(ids(c, { $bitsAllSet: mask }), { code })
  for (const arg of [
    {},
    null,
    { or: true },
    { and: decimal('2') },
    { xor: new Double(1) },
    { OR: 1 },
  ])
    await assert.rejects(c.updateOne({}, { $bit: { x: arg } }), { code: 2 })
  await assert.rejects(c.aggregate([{ $project: { v: { $bitNot: [] } } }]).toArray(), {
    code: 16020,
  })
})

test('modulo truncates decimal and double values while retaining all signed integer bits', async (t) => {
  const c = await table(t, [
    Long.MIN_VALUE,
    Long.MAX_VALUE,
    new Long(9007199254740993n),
    2.7,
    -3.9,
    decimal('9223372036854775807.9'),
    decimal('1E-6176'),
    NaN,
    Infinity,
    2 ** 63,
    '1',
    [1, 2],
  ])
  assert.deepEqual(await ids(c, { $mod: [2.9, decimal('1.2')] }), [1, 2, 5, 11])
  assert.deepEqual(await ids(c, { $mod: [-2, -1] }), [4])
  assert.deepEqual(await ids(c, { $mod: [-1, 0] }), [0, 1, 2, 3, 4, 5, 6, 11])
  assert.deepEqual(await ids(c, { $mod: [Long.MAX_VALUE, 0] }), [1, 5, 6])
  for (const pair of [
    [0.9, 0],
    [1, NaN],
    [1, '0'],
    [2 ** 63, 1],
    [0, 1],
    [1, 2, 3],
  ])
    await assert.rejects(ids(c, { $mod: pair }), { code: 2 })
})

test('type and size queries recognize exact BSON aliases and integer representations', async (t) => {
  const c = await table(t, [
    new Code('x'),
    new Code('x', { n: 1 }),
    new BSONSymbol('a'),
    'a',
    { n: 1 },
    [1, 2],
    new DBPointer('db.rows', new ObjectId()),
  ])
  assert.deepEqual(await ids(c, { $type: ['symbol', new Long(15n)] }), [1, 2])
  assert.deepEqual(await ids(c, { $type: decimal('13') }), [0])
  assert.deepEqual(await ids(c, { $type: 12 }), [6])
  assert.deepEqual(await ids(c, { $type: 'object' }), [4])
  assert.deepEqual(await ids(c, { $eq: 'a' }), [2, 3])
  assert.deepEqual(await ids(c, { $size: decimal('2.00') }), [5])
  for (const [arg, code] of [
    [[], 9],
    ['missing', 2],
    [20, 2],
    [true, 14],
    [['int', null], 14],
  ])
    await assert.rejects(ids(c, { $type: arg }), { code })
  for (const v of [decimal('2.000000000000000001'), 2147483648, -1])
    await assert.rejects(ids(c, { $size: v }), { code: 2 })
})

test('binary size counts UTF-8 bytes and bson size includes the document envelope', async (t) => {
  const c = await table(t, [new Binary(Uint8Array.of(1, 2), 2)])
  const row = await c.findOne()
  assert.deepEqual(
    await c
      .aggregate([
        {
          $project: {
            _id: 0,
            text: { $binarySize: '🚀é\0' },
            data: { $binarySize: '$x' },
            absent: { $binarySize: '$z' },
            doc: { $bsonSize: '$$ROOT' },
            empty: { $bsonSize: {} },
          },
        },
      ])
      .next(),
    { text: 7, data: 6, absent: null, doc: calculateObjectSize(row), empty: 5 },
  )
  for (const [v, code] of [
    [{ $bsonSize: '$x' }, 31393],
    [{ $binarySize: {} }, 51276],
    [{ $binarySize: [] }, 16020],
  ])
    await assert.rejects(c.aggregate([{ $project: { v } }]).next(), { code })
})

test('the official driver can update, filter and project signed 64-bit flags', async (t) => {
  const server = await startServer()
  const client = new MongoClient(server.uri, { promoteLongs: false })
  t.after(async () => {
    await client.close()
    await server.close()
  })
  const c = client.db().collection('rows')
  await c.insertOne({ _id: 1, x: 3 })
  const result = await c.findOneAndUpdate(
    { x: { $bitsAllSet: [0, 1] } },
    { $bit: { x: { or: DriverLong.MIN_VALUE } } },
    { returnDocument: 'after' },
  )
  assert.equal(result.x.toBigInt(), -(2n ** 63n) + 3n)
  const row = await c
    .aggregate([
      { $match: { x: { $bitsAllSet: [63, 80] } } },
      { $project: { v: { $bitAnd: ['$x', 7] } } },
    ])
    .next()
  assert.equal(row.v.toBigInt(), 3n)
  await assert.rejects(c.updateOne({}, { $bit: { x: { xor: new DriverDouble(1) } } }), { code: 2 })
})
