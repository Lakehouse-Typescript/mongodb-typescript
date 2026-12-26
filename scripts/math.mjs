import assert from 'node:assert/strict'
import { MongoClient } from 'mongodb'
import {
  Long,
  Double,
  Decimal128,
  ObjectId,
  Binary,
  Timestamp,
  EJSON,
  serialize as encode,
  deserialize as decode,
} from 'bson'
import { MongoDB, deserialize, serialize } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'

const { client, close } = await reference()
const embedded = MongoDB.memory()
const server = await startServer()
const driver = new MongoClient(server.uri, { serverSelectionTimeoutMS: 15000 })
const dbs = [client.db('math'), embedded, driver.db()]
const local = (v) =>
  deserialize(encode({ v }), { promoteLongs: false, preserveDoubles: 'integral' }).v
const D = (v) => Decimal128.fromString(String(v)),
  L = (v) => Long.fromString(String(v)),
  F = (v) => new Double(v)
const unary = ['$abs', '$ceil', '$floor', '$sqrt', '$exp', '$ln', '$log10']
const precision = ['$round', '$trunc']
const binary = ['$pow', '$log']
const math = [...unary, ...precision, ...binary]
const exact = new Set(['$abs', '$ceil', '$floor', '$round', '$trunc', '$sqrt'])
let matched = 0,
  errors = 0,
  failed = 0,
  near = 0
const differences = new Map()
const examples = []
const bson = (v) => Buffer.from(encode({ v }))
const bits = (v) => {
  const b = Buffer.alloc(8)
  b.writeDoubleLE(Number(v))
  return b.readBigUInt64LE()
}
const mag = (n) => (n < 0n ? -n : n)
function decimalParts(v) {
  const [s, e = '0'] = String(v).split('E')
  return {
    coefficient: BigInt(s.replace('.', '')),
    exp: Number(e) - (s.split('.')[1]?.length ?? 0),
  }
}
function distance(a, b) {
  if (a?._bsontype === 'Double' && b?._bsontype === 'Double') {
    if (Number.isNaN(+a) && Number.isNaN(+b)) return 0n
    if (!Number.isFinite(+a) || !Number.isFinite(+b) || !+a || !+b) return
    return mag(bits(a) - bits(b))
  }
  if (a?._bsontype !== 'Decimal128' || b?._bsontype !== 'Decimal128') return
  if (String(a) === 'NaN' && String(b) === 'NaN') return 0n
  if (/NaN|Infinity/.test(String(a) + String(b))) return
  const x = decimalParts(a),
    y = decimalParts(b)
  if (!x.coefficient || !y.coefficient) return
  // Each full decimal decade adds nine times 10^33 representable values.
  // Ranking them also measures distances across decade boundaries.
  const rank = ({ coefficient, exp }) => {
    const n = mag(coefficient)
    const shift = Math.min(34 - String(n).length, exp + 6176)
    const value = n * 10n ** BigInt(shift) + BigInt(exp - shift + 6176) * 9n * 10n ** 33n
    return coefficient < 0n ? -value : value
  }
  return mag(rank(x) - rank(y))
}
assert.equal(distance(D('1'), D('0.9999999999999999999999999999999993')), 7n)
assert.equal(distance(D('-1E-6176'), D('-2E-6176')), 1n)
function mismatch(label, ...results) {
  if (++failed <= 25)
    console.error(
      label,
      ...results.map((r) => EJSON.stringify(r, { relaxed: false })?.slice(0, 185)),
    )
}
function compare(op, label, values) {
  const [ref, a, b] = values
  if (!bson(a).equals(bson(b))) return mismatch(label, ...values)
  if (bson(ref).equals(bson(a))) {
    matched++
    return
  }
  const diff = distance(ref, a)
  if (exact.has(op) || diff !== 1n) return mismatch(label, ...values)
  // Keep library rounding differences visible and separate from byte matches.
  const key = op + ' ' + a._bsontype
  const stat = differences.get(key) ?? { count: 0, maxULP: 0 }
  if (!stat.count || diff > stat.maxULP)
    examples.push([label, String(ref), String(a), String(diff)])
  stat.count++
  stat.maxULP = Math.max(stat.maxULP, Number(diff))
  differences.set(key, stat)
  near++
}
async function evaluate(name, expr, empty = false) {
  return Promise.all(
    dbs.map(async (db, i) => {
      const stages = [
        ...(empty ? [{ $match: { _id: -1 } }] : []),
        { $project: { _id: 0, ...expr } },
      ]
      try {
        const rows = await db
          .collection(name)
          .aggregate(i === 1 ? local(stages) : stages, { promoteValues: false })
          .toArray()
        return i === 1 ? rows.map((v) => decode(serialize(v), { promoteValues: false })) : rows
      } catch (e) {
        if (!Number.isInteger(Number(e.code))) throw e
        return { code: Number(e.code) }
      }
    }),
  )
}
async function check(op, arg, empty = false) {
  const results = await evaluate('one', { v: { [op]: arg } }, empty)
  const label = op + ' ' + EJSON.stringify(arg, { relaxed: false }) + (empty ? ' empty' : '')
  if (results.some((r) => r.code)) {
    if (!results.every((r) => r.code === results[0].code)) return mismatch(label, ...results)
    errors++
    matched++
    return
  }
  if (empty) {
    assert(results.every((r) => !r.length))
    matched++
    return
  }
  compare(
    op,
    label,
    results.map((rows) => rows[0].v),
  )
}
async function batch(name, rows, expressions) {
  for (const [i, db] of dbs.entries())
    await db.collection(name).insertMany(i === 1 ? local(rows) : rows)
  const entries = expressions.map(([op, arg], i) => ['k' + i, { [op]: arg }])
  const results = await evaluate(name, Object.fromEntries(entries))
  for (const r of results) assert.equal(r.length, rows.length, name + ' ' + JSON.stringify(r.code))
  for (const [i, row] of rows.entries())
    for (const [j, [op, arg]] of expressions.entries()) {
      compare(
        op,
        name + ' ' + EJSON.stringify([row, op, arg], { relaxed: false }),
        results.map((r) => r[i]['k' + j]),
      )
    }
}
try {
  for (const db of dbs) await db.collection('one').insertOne({ _id: 0, n: 1 })
  const values = [
    0,
    -0,
    1,
    -1,
    2,
    3,
    4,
    5,
    10,
    15,
    25,
    35,
    50,
    150,
    250,
    350,
    -250,
    -350,
    2147483647,
    -2147483648,
    Long.ONE,
    Long.ZERO,
    L(-1),
    L('9007199254740999'),
    L('-9007199254740999'),
    F(1),
    F(-1),
    F(2),
    F(3),
    F(12),
    F(0),
    0.05,
    0.15,
    0.25,
    0.35,
    -0.023,
    1.005,
    2.675,
    1.999,
    -2.5,
    1e-100,
    1e100,
    Number.MIN_VALUE,
    Number.MAX_VALUE,
    NaN,
    Infinity,
    -Infinity,
    ...[
      '0',
      '-0',
      '0.000',
      '-0.00000',
      '1',
      '1.0',
      '100.00',
      '0.1',
      '-0.0001',
      '-1.500',
      '1.005',
      '2.675',
      '123.4500',
      '-25',
      '2.25',
      '1E+33',
      '1E+35',
      '1E+100',
      '1E-6176',
      '-1E-6176',
      '-1E+6111',
      '1E+6111',
      '1.234567890123456789012345678901234',
      '9.999999999999999999999999999999999E+6144',
      'NaN',
      'Infinity',
      '-Infinity',
    ].map(D),
  ]
  let seed = 82012
  const random = () => (seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0) / 4294967296
  for (let i = 0; i < 180; i++) {
    const m = (random() - 0.5) * 2
    values.push(
      m * 10 ** (Math.floor(random() * 350) - 160),
      m * 1000,
      D(String(Math.trunc(m * 1e15)) + 'E' + (Math.floor(random() * 400) - 200)),
      L(Math.trunc(m * 1e15)),
    )
  }
  const places = [
    -20, -19, -11, -5, -2, -1, 0, 1, 2, 3, 4, 7, 10, 14, 15, 16, 17, 18, 19, 26, 33, 34, 35, 60, 99,
    100,
  ]
  await batch(
    'rounding',
    values.map((x, _id) => ({ _id, x })),
    [
      ...['$abs', '$floor', '$ceil'].map((op) => [op, '$x']),
      ...precision.flatMap((op) => places.map((p) => [op, ['$x', p]])),
    ],
  )
  const positive = [
    1,
    2,
    4,
    8,
    16,
    25,
    36,
    64,
    100,
    1024,
    1.0000000000000002,
    0.9999999999999999,
    Number.MIN_VALUE,
    Number.MAX_VALUE,
    Long.MAX_VALUE,
    NaN,
    Infinity,
    ...[
      '1',
      '2',
      '3',
      '4',
      '5',
      '8',
      '10',
      '16',
      '100.00',
      '100.001',
      '1E+4',
      '2.25',
      '0.4',
      '0.25',
      '0.125',
      '0.01',
      '1E-6176',
      '1E+6111',
      '9.999999999999999999999999999999999E+6144',
      '1.000000000000000000000000000000001',
      '0.9999999999999999999999999999999999',
      'NaN',
      'Infinity',
    ].map(D),
  ]
  for (let i = 0; i < 150; i++)
    positive.push(
      D(Math.floor(random() * 1e15) + 1 + 'E' + (Math.floor(random() * 50) - 36)),
      random() * 50,
    )
  await batch(
    'positive',
    positive.map((x, _id) => ({ _id, x })),
    [
      ...['$sqrt', '$exp', '$ln', '$log10'].map((op) => [op, '$x']),
      ...[2, 3, 10, 0.5].map((b) => ['$log', ['$x', b]]),
      ...[0, 1, 2, 3, -1, -2, 0.5].map((b) => ['$pow', ['$x', b]]),
    ],
  )
  const mixed = []
  for (let i = 0; i < 180; i++) {
    const x = D((random() * 100 + 0.01).toPrecision(16))
    const y = D(((random() - 0.5) * 50).toPrecision(16))
    mixed.push({ _id: i, x, y })
  }
  await batch('mixed', mixed, [
    ['$pow', ['$x', '$y']],
    ['$pow', [2, '$y']],
    ['$pow', [10, '$y']],
    ['$log', ['$x', 2]],
    ['$log', ['$x', '$x']],
    ['$log10', '$x'],
    ['$ln', '$x'],
    ['$exp', '$y'],
  ])
  const pairs = Array.from({ length: 250 }, (_, i) => ({
    _id: i,
    x: random() * 25 + 0.001,
    y: (random() - 0.5) * 32,
    places: (i % 33) - 16,
  }))
  await batch('pairs', pairs, [
    ['$pow', ['$x', '$y']],
    ['$log', ['$x', 2]],
    ['$log10', '$x'],
    ['$ln', '$x'],
    ['$exp', '$y'],
    ['$round', ['$x', '$places']],
    ['$trunc', ['$x', '$places']],
    ['$pow', [D('2'), '$y']],
    ['$pow', ['$x', D('1.5')]],
    ['$log', ['$x', D('10')]],
  ])
  const edge = [
    ...[
      '-1E-34',
      '-5E-35',
      '1E-34',
      '1E-35',
      '-11000',
      '11000',
      '-12000',
      '12000',
      '-14221',
      '-14222',
      '14149',
      '14150',
    ].map(D),
  ]
  await batch(
    'limits',
    edge.map((y, _id) => ({ _id, y })),
    [
      ['$exp', '$y'],
      ['$pow', [D('2'), '$y']],
      ['$pow', [D('10'), '$y']],
      ['$pow', [D('3'), '$y']],
    ],
  )
  for (const x of [
    D('0.9999999999999999999999999999999999'),
    D('1.000000000000000000000000000000001'),
    D('1.000000001'),
    D('0.999999999'),
  ])
    for (const y of [D('1E+33'), D('-1E+32'), D('1E+10'), D('1E+12'), Long.MAX_VALUE, 0.5])
      await check('$pow', [x, y])
  const invalid = [
    null,
    '$missing',
    false,
    true,
    'x',
    {},
    [[]],
    new ObjectId('6456a155a4015a55c1a70001'),
    new Binary(Uint8Array.of(1)),
    new Timestamp({ t: 5, i: 2 }),
    new Date(0),
  ]
  for (const op of math)
    for (const arg of [[], [1], [1, 2], [1, 2, 3]])
      for (const empty of [false, true]) await check(op, arg, empty)
  for (const op of [...precision, ...unary]) {
    for (const v of [
      ...invalid,
      Long.MIN_VALUE,
      Long.MAX_VALUE,
      -1,
      -2,
      -0,
      -Infinity,
      0,
      D('-0.000'),
      D('-1E-500'),
      D('-Infinity'),
      D('-2.25'),
      D('0'),
      D('4E-5'),
      D('4E+5'),
    ])
      await check(op, v)
  }
  for (const op of precision) {
    for (const p of [
      ...invalid,
      -21,
      -20,
      100,
      101,
      1.5,
      F(1),
      L(2),
      L(2147483647),
      L(2147483648),
      Long.MAX_VALUE,
      Long.MIN_VALUE,
      D('1.00'),
      D('1.01'),
      D('NaN'),
      D('Infinity'),
      D('1E-6000'),
      D('1E+100'),
      NaN,
      Infinity,
      -Infinity,
      2 ** 63,
      -(2 ** 63),
    ])
      await check(op, [12.5, p])
    for (const p of places)
      for (const v of [Long.MAX_VALUE, Long.MIN_VALUE]) await check(op, [v, p])
    for (const args of [
      [null, 101],
      ['x', null],
      ['x', 101],
      ['x', 2.5],
      [null, 'x'],
      [NaN, 101],
      [null, { $divide: ['$n', 0] }],
    ])
      await check(op, args)
  }
  for (const op of binary) {
    for (const v of invalid)
      for (const args of [
        [v, 2],
        [2, v],
        [v, null],
        [null, v],
      ])
        await check(op, args)
    for (const x of [
      0,
      1,
      -1,
      -2,
      2,
      Long.MIN_VALUE,
      Long.MAX_VALUE,
      NaN,
      Infinity,
      -Infinity,
      D('-0'),
      D('0.1'),
      D('1'),
      D('2'),
      D('-2'),
      D('NaN'),
      D('Infinity'),
      D('-Infinity'),
    ])
      for (const y of [
        0,
        1,
        -1,
        2,
        3,
        0.5,
        NaN,
        Infinity,
        -Infinity,
        Long.MIN_VALUE,
        Long.MAX_VALUE,
        D('-0'),
        D('NaN'),
        D('Infinity'),
      ])
        await check(op, [x, y])
  }
  for (const x of [0, 1, -1, 2, -2, 3, -3, 10, Long.ONE, L(2), L(-2), F(2)])
    for (const n of [-3, 0, 1, 2, 3, 15, 30, 31, 32, 39, 40, 61, 62, 63, 64, 1024])
      await check('$pow', [x, n])
  console.log({ matched, near, failed, errors }, Object.fromEntries(differences))
  if (process.env.MATH_DETAILS) console.log(examples)
  if (failed || (near && process.env.MATH_STRICT === '1')) process.exitCode = 1
} finally {
  await driver.close()
  await server.close()
  await embedded.close()
  await close()
}
