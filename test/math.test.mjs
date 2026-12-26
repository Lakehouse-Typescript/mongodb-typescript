import { test } from 'node:test'
import assert from 'node:assert/strict'
import { MongoClient } from 'mongodb'
import { MongoDB, Long, Double, Decimal128 } from '../dist/index.js'
import { startServer } from '../dist/server.js'

const D = Decimal128.fromString
function database(t) {
  const db = MongoDB.memory()
  t.after(() => db.close())
  return db
}
function projection(t) {
  const db = database(t)
  return (fields, doc = {}) =>
    db.aggregate([{ $documents: [doc] }, { $project: { _id: 0, ...fields } }]).next()
}

test('round and trunc preserve input precision, ties, and the sign of zero', async (t) => {
  const project = projection(t)
  const row = await project({
    binary: { $round: [2.675, 2] },
    decimal: { $round: [D('2.675'), 2] },
    binaryTrunc: { $trunc: [0.15, 2] },
    decimalTrunc: { $trunc: [D('0.15'), 2] },
    ties: { $map: { input: [250, 350, -250, -350], as: 'n', in: { $round: ['$$n', -2] } } },
    zeros: { $round: [D('-0.004'), 2] },
    negative: { $trunc: -0.99 },
    trailing: { $round: [D('12.5'), 4] },
    ceil: { $ceil: D('-0.25') },
    floor: { $floor: D('-0.25') },
  })
  assert.equal(row.binary, 2.67)
  assert.equal(String(row.decimal), '2.68')
  assert.equal(row.binaryTrunc, 0.14)
  assert.equal(String(row.decimalTrunc), '0.15')
  assert.deepEqual(row.ties, [200, 400, -200, -400])
  assert.equal(String(row.zeros), '-0.00')
  assert(Object.is(Number(row.negative), -0))
  assert.equal(String(row.trailing), '12.5000')
  assert.equal(String(row.ceil), '-0')
  assert.equal(String(row.floor), '-1')
})

test('numeric result types retain integer width and exact signed powers', async (t) => {
  const project = projection(t)
  const row = await project({
    first: { $pow: [2, 30] },
    next: { $pow: [2, 31] },
    exact: { $pow: [3, 39] },
    min: { $pow: [-2, 63] },
    beyond: { $pow: [2, 63] },
    reverse: { $pow: [-1, Long.MAX_VALUE] },
    wide: { $abs: -2147483648 },
    rounded: { $round: [Long.fromString('9007199254740999'), -1] },
    wideRound: { $round: [2147483647, -1] },
    integral: { $abs: new Double(-4) },
    root: { $sqrt: 16 },
    double: { $pow: [new Double(2), 3] },
    truncated: { $trunc: [Long.MAX_VALUE, -19] },
    fraction: { $pow: [2, -2] },
  })
  assert.equal(row.first, 2 ** 30)
  for (const [key, value] of Object.entries({
    next: 2147483648n,
    exact: 3n ** 39n,
    min: -(2n ** 63n),
    reverse: -1n,
    wide: 2147483648n,
    rounded: 9007199254741000n,
    wideRound: 2147483650n,
    truncated: 0n,
  })) {
    assert(row[key] instanceof Long, key)
    assert.equal(row[key].toBigInt(), value)
  }
  assert.equal(row.beyond, 2 ** 63)
  for (const [key, value] of Object.entries({ root: 4, integral: 4, double: 8 })) {
    assert(row[key] instanceof Double, key)
    assert.equal(Number(row[key]), value)
  }
  assert.equal(row.fraction, 0.25)
})

test('decimal roots, logarithms, and powers span the Decimal128 exponent range', async (t) => {
  const project = projection(t)
  const row = await project({
    exact: { $sqrt: D('4.00') },
    irrational: { $sqrt: D('2') },
    tiny: { $sqrt: D('1E-6176') },
    log2: { $log: [D('8'), 2] },
    log10: { $log10: D('1E+6111') },
    log: { $ln: D('2') },
    exponential: { $exp: D('1') },
    huge: { $pow: [D('10'), 4000] },
    zero: { $pow: [D('10'), 0] },
    negative: { $pow: [D('-2'), 3] },
    fraction: { $pow: [D('-2'), 0.5] },
    nearOne: { $pow: [D('1.000000001'), D('1E+12')] },
    small: { $pow: [D('1E+6111'), -1] },
  })
  for (const v of Object.values(row)) assert(v instanceof Decimal128)
  assert.deepEqual(Object.fromEntries(Object.entries(row).map(([k, v]) => [k, String(v)])), {
    exact: '2.0',
    irrational: '1.414213562373095048801688724209698',
    tiny: '1E-3088',
    log2: '3',
    log10: '6111',
    log: '0.6931471805599453094172321214581766',
    exponential: '2.718281828459045235360287471352662',
    huge: '1.000000000000000000000000000000000E+4000',
    zero: '0E-6176',
    negative: '-8.000000000000000000000000000000000',
    fraction: 'NaN',
    nearOne: '1.970070128981736900903633896994115E+434',
    small: '9.999999999999999999999999999999993E-6112',
  })
})

test('missing values, domain checks and precision errors follow expression evaluation order', async (t) => {
  const db = database(t)
  const c = db.collection('numbers')
  await c.insertOne({ _id: 1, n: null, p: 0 })
  const row = await c
    .aggregate([
      {
        $project: {
          _id: 0,
          a: { $pow: [false, '$n'] },
          b: { $ln: '$missing' },
          c: { $round: ['$n', { $divide: [1, '$p'] }] },
          d: { $trunc: [1, '$missing'] },
          e: { $log: [null, 1] },
        },
      },
    ])
    .next()
  assert.deepEqual(row, { a: null, b: null, c: null, d: null, e: null })
  for (const [expr, code] of [
    [{ $round: [] }, 28667],
    [{ $sqrt: [1, 2] }, 16020],
    [{ $trunc: 'x' }, 51081],
    [{ $round: [1, 'x'] }, 16004],
    [{ $round: [1, 1.5] }, 51082],
    [{ $trunc: [1, 101] }, 51083],
    [{ $round: [1, -21] }, 51083],
    [{ $round: [Long.MAX_VALUE, -1] }, 51080],
    [{ $abs: Long.MIN_VALUE }, 28680],
    [{ $sqrt: -1 }, 28714],
    [{ $log: [0, 1] }, 28758],
    [{ $log: [3, 1] }, 28759],
    [{ $pow: [0, -1] }, 28764],
    [{ $ln: 0 }, 28766],
    [{ $log10: -1 }, 28761],
    [{ $pow: [2, false] }, 28763],
  ])
    await assert.rejects(
      async () => c.aggregate([{ $match: { _id: 0 } }, { $project: { v: expr } }]).toArray(),
      { code },
    )
  assert.deepEqual(
    await c.aggregate([{ $match: { _id: 0 } }, { $project: { v: { $sqrt: '$n' } } }]).toArray(),
    [],
  )
})

test('pipeline writes preserve per-document precision and remain searchable through indexes', async (t) => {
  const c = database(t).collection('invoices')
  await c.insertMany([
    { _id: 1, value: D('2.675'), places: 2 },
    { _id: 2, value: D('14.5'), places: 0 },
  ])
  await c.createIndex({ amount: 1 })
  const result = await c.updateMany({}, [{ $set: { amount: { $round: ['$value', '$places'] } } }])
  assert.equal(result.modifiedCount, 2)
  const row = await c
    .find({ amount: D('2.68') })
    .hint({ amount: 1 })
    .next()
  assert.equal(row._id, 1)
  assert.equal(String(row.amount), '2.68')
  assert.equal(String((await c.findOne({ _id: 2 })).amount), '14')
  assert.equal(await c.countDocuments({ $expr: { $eq: [{ $trunc: '$value' }, '$amount'] } }), 1)
  await assert.rejects(c.updateOne({ _id: 1 }, [{ $set: { amount: { $ln: -1 } } }]), {
    code: 28766,
  })
  assert.equal(String((await c.findOne({ _id: 1 })).amount), '2.68')
})

test('official driver reads the same BSON numeric types after a pipeline update', async (t) => {
  const server = await startServer()
  const client = new MongoClient(server.uri, { promoteValues: false })
  t.after(async () => {
    await client.close()
    await server.close()
  })
  const c = client.db().collection('numbers')
  await c.insertOne({ _id: 1, x: 2.675, n: 2 })
  await c.updateOne({ _id: 1 }, [
    {
      $set: {
        decimal: { $round: [{ $toDecimal: '2.675' }, 2] },
        binary: { $round: ['$x', 2] },
        root: { $sqrt: 4 },
        wide: { $pow: ['$n', 62] },
        small: { $pow: ['$n', 8] },
      },
    },
  ])
  const row = await c.findOne({ _id: 1 })
  assert.equal(row.decimal._bsontype, 'Decimal128')
  assert.equal(String(row.decimal), '2.68')
  assert.equal(row.binary._bsontype, 'Double')
  assert.equal(Number(row.binary), 2.67)
  assert.equal(row.root._bsontype, 'Double')
  assert.equal(row.wide._bsontype, 'Long')
  assert.equal(row.wide.toBigInt(), 2n ** 62n)
  assert.equal(row.small._bsontype, 'Int32')
})
