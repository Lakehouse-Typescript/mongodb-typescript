import { test } from 'node:test'
import assert from 'node:assert/strict'
import { MongoClient } from 'mongodb'
import {
  MongoDB,
  Binary,
  Double,
  Long,
  Decimal128,
  ObjectId,
  Timestamp,
  UUID,
} from '../dist/index.js'
import { startServer } from '../dist/server.js'

function evaluate(t) {
  const db = MongoDB.memory()
  t.after(() => db.close())
  return async (expr, doc = {}) => {
    const result = await db
      .aggregate([{ $documents: [doc] }, { $project: { _id: 0, v: expr } }])
      .next()
    return result.v
  }
}
test('conversions resolve per-row targets, return BSON types and evaluate fallbacks lazily', async (t) => {
  const run = evaluate(t)
  const spec = {
    input: '$raw',
    to: '$target',
    onNull: '$missingValue',
    onError: { $concat: ['bad: ', '$raw'] },
  }
  assert.equal(await run({ $convert: spec }, { raw: '-21', target: 16 }), -21)
  assert.equal(await run({ $convert: spec }, { raw: '21.5', target: 'int' }), 'bad: 21.5')
  assert.equal(await run({ $convert: spec }, { target: 'bool', missingValue: false }), false)
  assert.equal(await run({ $convert: { input: null, to: null, onNull: 43 } }), 43)
  assert.equal(await run({ $convert: { input: 'a', to: null, onError: 'err' } }), null)
  const fallback = (value) => ({
    $convert: {
      input: 1,
      to: 'long',
      onError: { $divide: [value, 0] },
      onNull: { $divide: [value, 0] },
    },
  })
  await assert.rejects(run(fallback(1)), { code: 2 })
  assert.equal(await run(fallback('$n'), { n: 1 }).then(String), '1')
  assert.equal(
    await run({ $convert: { input: '99', to: { type: '$target' } } }, { target: 18 }).then(String),
    '99',
  )
  assert.equal(await run({ $type: { $toDouble: '2' } }), 'double')
  assert.equal(await run({ $type: { $toInt: '-0' } }), 'int')
  assert.equal(await run({ $convert: { input: 'x', to: 'int', onError: '$$REMOVE' } }), undefined)
  await assert.rejects(run({ $convert: { input: { $toInt: 'oops' }, to: 'long', onError: 0 } }), {
    code: 241,
  })
})
test('integer conversions reject overflow and syntax errors and retain 64-bit precision', async (t) => {
  const run = evaluate(t)
  for (const v of [
    '',
    ' ',
    ' 1',
    '1 ',
    '1.0',
    '0x10',
    '2e3',
    '1_0',
    '2147483648',
    '-2147483649',
    Infinity,
    NaN,
    2147483647.99,
    -2147483648.99,
  ])
    await assert.rejects(run({ $toInt: v }), { code: 241 })
  for (const v of [
    '9223372036854775808',
    '-9223372036854775809',
    new Double(2 ** 63),
    new Timestamp({ t: 42, i: 5 }),
  ])
    await assert.rejects(run({ $toLong: v }), { code: 241 })
  assert.equal(await run({ $toInt: '-00000123' }), -123)
  assert.equal(await run({ $toInt: Decimal128.fromString('2147483647.99') }), 2147483647)
  assert.equal(await run({ $toInt: -7.9 }), -7)
  assert.equal(
    await run({ $toLong: Decimal128.fromString('-9223372036854775808.999') }).then(String),
    String(Long.MIN_VALUE),
  )
  assert.equal(await run({ $toLong: '9223372036854775807' }).then(String), String(Long.MAX_VALUE))
  assert.equal(await run({ $toDecimal: Long.MAX_VALUE }).then(String), String(Long.MAX_VALUE))
})
test('numeric conversions preserve decimal scale, exponent notation and special values', async (t) => {
  const run = evaluate(t)
  for (const [value, text] of [
    [1, '1'],
    [new Double(1), '1.00000000000000'],
    ['1.90', '1.90'],
    [1234567890123445, '1.23456789012344E+15'],
    [1234567890123455, '1.23456789012346E+15'],
    [Number.MIN_VALUE, '4.94065645841247E-324'],
    ['1.23456789012345678901234567890123456', '1.234567890123456789012345678901234'],
  ])
    assert.equal(String(await run({ $toDecimal: value })), text)
  for (const [value, text] of [
    [-0, '-0'],
    [1e-5, '1e-05'],
    [1e16, '1e+16'],
    [1e15, '1000000000000000'],
    [NaN, 'NaN'],
    [-Infinity, '-Infinity'],
  ])
    assert.equal(await run({ $toString: value }), text)
  assert.ok(Object.is(Number(await run({ $toDouble: '-0' })), -0))
  assert.ok(Number.isNaN(Number(await run({ $toDouble: 'NaN' }))))
  assert.equal(await run({ $toDouble: '-inf' }), -Infinity)
  for (const value of ['0x10', '1e-500', '1e500', '2e-310', 'infinite', '1\n', '1\u0000']) {
    await assert.rejects(run({ $toDouble: value }), { code: 241 })
  }
  assert.equal(await run({ $toBool: '' }), true)
  assert.equal(await run({ $toBool: 'false' }), true)
  assert.equal(await run({ $toBool: Decimal128.fromString('-0.00') }), false)
  assert.equal(await run({ $toBool: { $literal: [] } }), true)
})
test('binary formats preserve bytes, subtype, unicode and UUID spelling', async (t) => {
  const run = evaluate(t)
  const cast = (input, to, format) => run({ $convert: { input, to, format } })
  const value = new Binary(Uint8Array.of(254, 255), 128)
  assert.equal(await run({ $toString: value }), '/v8=')
  for (const [format, text] of [
    ['hex', 'FEFF'],
    ['base64', '/v8='],
    ['base64url', '_v8'],
  ]) {
    assert.equal(await cast(value, 'string', format), text)
    assert.deepEqual(await cast(text, { type: 5, subtype: 128 }, format), value)
  }
  const text = '\ufeff東京\u0000🕊️'
  const bytes = await cast(text, 'binData', 'utf8')
  assert.equal(await cast(bytes, 'string', 'utf8'), text)
  const uuid = '00112233-4455-6677-8899-aabbccddeeff'
  const id = await run({ $toUUID: uuid.toUpperCase() })
  assert.ok(id instanceof UUID)
  assert.equal(await run({ $toString: id }), uuid)
  assert.equal(await cast(id, 5, 'base64').then((x) => x.sub_type), 0)
  assert.equal(
    await run({ $toObjectId: '0123456789ABCDEF01234567' }).then(String),
    '0123456789abcdef01234567',
  )
  const oid = ObjectId.createFromTime(777)
  assert.deepEqual(await run({ $toObjectId: oid }), oid)
  for (const [input, to, format] of [
    [value, 2, 'utf8'],
    [value, 2, 'uuid'],
    ['ABC', 5, 'hex'],
    ['YQ', 5, 'base64'],
    ['ab+/', 5, 'base64url'],
    ['a', 5, 'base64url'],
    ['YQ==', 5, 'auto'],
    [uuid, 5, 'uuid'],
    [uuid.replaceAll('-', ''), { type: 5, subtype: 4 }, 'uuid'],
  ])
    await assert.rejects(cast(input, to, format), { code: 241 })
})
test('conversion syntax and invalid options keep their own errors even with onError', async (t) => {
  const run = evaluate(t)
  for (const [options, code] of [
    [{ to: 'bad' }, 2],
    [{ to: true }, 9],
    [{ to: 1.1 }, 9],
    [{ byteOrder: 'big' }, 9],
    [{ format: 'bad' }, 4341125],
    [{ format: 1 }, 4341114],
    [{ to: 5 }, 4341115],
    [{ to: { type: 5, subtype: 10 }, format: 'hex' }, 4341107],
    [{ to: { type: 5, subtype: 1.2 }, format: 'hex' }, 4341106],
    [{ to: { type: 5, subtype: '4' }, format: 'hex' }, 4341108],
  ])
    await assert.rejects(
      run({ $convert: { input: 'ab', to: 'int', onError: 'fallback', ...options } }),
      { code },
    )
  await assert.rejects(run({ $convert: { input: 1 } }), { code: 9 })
  await assert.rejects(run({ $toString: [1, 2] }), { code: 50723 })
  await assert.rejects(run({ $toUUID: [] }), { code: 50723 })
})
test('the official driver can normalize mixed data in an update pipeline and query the result', async (t) => {
  const server = await startServer()
  const client = new MongoClient(server.uri, { promoteLongs: false })
  t.after(async () => {
    await client.close()
    await server.close()
  })
  const c = client.db().collection('mixed')
  await c.insertMany([{ _id: 1, raw: '9007199254740993' }, { _id: 2, raw: 'broken' }, { _id: 3 }])
  await c.updateMany({}, [
    {
      $set: {
        amount: { $convert: { input: '$raw', to: 'long', onNull: null, onError: 'rejected' } },
      },
    },
  ])
  const rows = await c.find().sort({ _id: 1 }).toArray()
  assert.equal(rows[0].amount.toBigInt(), 9007199254740993n)
  assert.equal(rows[1].amount, 'rejected')
  assert.equal(rows[2].amount, null)
  assert.equal(
    (await c.findOne({ $expr: { $eq: [{ $toString: '$amount' }, '9007199254740993'] } }))._id,
    1,
  )
  await assert.rejects(c.updateOne({ _id: 2 }, [{ $set: { amount: { $toLong: '$raw' } } }]), {
    code: 241,
  })
  assert.equal((await c.findOne({ _id: 2 })).amount, 'rejected')
})
