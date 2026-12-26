import assert from 'node:assert/strict'
import { MongoClient } from 'mongodb'
import {
  Decimal128,
  Double,
  Long,
  Timestamp,
  EJSON,
  serialize as encode,
  deserialize as decode,
} from 'bson'
import { MongoDB, serialize, deserialize } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'

const { client, close } = await reference()
const embedded = MongoDB.memory()
const server = await startServer()
const driver = new MongoClient(server.uri, { promoteLongs: false, serverSelectionTimeoutMS: 15000 })
const dbs = [client.db('densify'), embedded, driver.db()]
const local = (v) =>
  deserialize(encode({ v }), { promoteLongs: false, preserveDoubles: 'integral' }).v
let source = 'empty',
  passed = 0,
  failed = 0,
  errors = 0,
  rowsChecked = 0
async function fixture(name, items) {
  source = name
  const rows = items.map((row, _id) => ({ _id, ...row }))
  await Promise.all(
    dbs.map((db) => db.collection(name).insertMany(db === embedded ? local(rows) : rows)),
  )
}
const basic = { field: 'x', range: { bounds: 'full', step: 1 } }
async function check(spec, after, options = {}, ordered = false) {
  const pipeline = [
    { $densify: spec },
    ...(after ?? [{ $set: { kind: { $type: '$' + (spec?.field || 'x') } } }]),
  ]
  const outcomes = await Promise.all(
    dbs.map(async (db) => {
      try {
        let rows = await db
          .collection(source)
          .aggregate(db === embedded ? local(pipeline) : pipeline, options)
          .toArray()
        if (db === embedded) rows = decode(serialize({ rows }), { promoteLongs: false }).rows
        // Retain duplicates and BSON types. Only pipelines with explicit ordering
        // or a single, fully determined sequence require the same output order.
        const result = rows.map((row) => EJSON.stringify(row, { relaxed: false }))
        return ordered ? result : result.sort()
      } catch (error) {
        if (!Number.isInteger(error.code)) throw error
        return { error: error.code }
      }
    }),
  )
  try {
    assert.deepEqual(outcomes[1], outcomes[0])
    assert.deepEqual(outcomes[2], outcomes[0])
    passed++
    if (outcomes[0].error) errors++
    else rowsChecked += outcomes[0].length
  } catch (e) {
    failed++
    if (failed <= 15)
      console.error(
        source,
        EJSON.stringify(pipeline, { relaxed: false }).slice(0, 400),
        e.message.slice(0, 460),
      )
  }
}
const range = (r, extra = {}) => check({ ...basic, ...extra, range: { ...basic.range, ...r } })
const d = (bounds, step = 1, partitionByFields = [], field = 'x', unit) => ({
  field,
  partitionByFields,
  range: { bounds, step, ...(unit ? { unit } : {}) },
})
const decimal = (s) => Decimal128.fromString(String(s))
const dbl = (n) => new Double(n)
const long = (n) => Long.fromNumber(n)
try {
  for (const spec of [
    null,
    1,
    [],
    {},
    { field: 'x' },
    { range: basic.range },
    { ...basic, field: 1 },
    { ...basic, foo: 1 },
    { field: 'x', range: null },
    { field: 'x', range: {} },
    { field: 'x', range: { bounds: 'full' } },
    { field: 'x', range: { step: 1 } },
  ])
    await check(spec, [])
  for (const field of [null, '', '$x', 'x..y', 'x.', 'x.$z', 'x.y', 'a\0b', '$ref'])
    await check({ ...basic, field }, [])
  for (const partitionByFields of [
    null,
    1,
    'x',
    [1],
    [''],
    ['$x'],
    ['x'],
    ['x.a'],
    ['xy'],
    ['ax'],
    ['g', 'g'],
    ['g', 'g.a'],
    ['g.a', 'g'],
    [null],
  ])
    await check({ ...basic, partitionByFields })
  for (const step of [null, {}, 'x', 0, -1, 0.1, NaN, Infinity]) await range({ step })
  for (const bounds of [
    null,
    {},
    2,
    'foo',
    'partition',
    [],
    [2],
    [3, 2],
    [0, 1, 2],
    [1, dbl(2)],
    [1, long(2)],
    [0, 'x'],
    ['a', 'b'],
    [new Date(0), new Date(2)],
    [1, new Date(1)],
    [new Date(0), 'a'],
    [null, 2],
    [null, null],
  ])
    await range({ bounds })
  for (const unit of [null, [], 1, 'days', 'DAY', 'm', 'second', 'quarter', 'year', 'week'])
    await range({ unit })
  for (const r of [
    { other: 0 },
    { bounds: [1, 2], unit: 'day' },
    { step: 1.5, unit: 'day' },
    { step: 1.5, unit: 'typo' },
    { bounds: 'full', step: '$a' },
    { bounds: [1, 1] },
    { bounds: [2, 5] },
  ])
    await range(r)
  for (const keys of [[], ['g']])
    for (const bounds of ['full', 'partition', [1, 1], [-5, 6]]) await check(d(bounds, 2, keys))
  for (const n of [500000, 500001]) await check(d([0, n]), [{ $count: 'total' }])
  for (const after of [
    [{ $limit: 3 }],
    [{ $skip: 9 }, { $limit: 2 }],
    [{ $match: { x: { $gt: 20 } } }, { $project: { v: { $multiply: ['$x', 2] } } }, { $limit: 4 }],
    [{ $set: { n: '$x' } }, { $limit: 3 }, { $match: { x: { $gt: 50 } } }, { $count: 'n' }],
  ])
    await check(d([0, 1000000000]), after, {}, true)
  let seed = 94131
  const random = () => (seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0) >>> 8
  const nums = [
    [null, null],
    [2],
    [0, 1, 2, 3, 4],
    [0, 1, 5, 9],
    [1, 2],
    [1, 3],
    [1, 2, 2, 5],
    [1, 1, 3, 3],
    [1, 4, 7, 8],
    [1, 2, 5, 10],
    [-2, 2, 4, 7],
    [null, 3, 2, 1],
    ...Array.from({ length: 18 }, () => Array.from({ length: 12 }, () => (random() % 32) - 8)),
  ]
  for (const [i, values] of nums.entries()) {
    await fixture(
      'series' + i,
      values.map((x, j) => ({ x, g: j % 2, bucket: { s: j % 3 }, z: j * 2 })),
    )
    for (const parts of [[], ['g'], ['bucket.s', 'g']])
      for (const step of [1, 2, 5])
        for (const bounds of [
          'full',
          ...(parts.length ? ['partition'] : []),
          [1, 5],
          [-5, 12],
          [4, 4],
        ])
          await check(d(bounds, step, parts))
  }
  for (const [i, cast] of [long, dbl, decimal].entries()) {
    await fixture(
      'numeric' + i,
      [1, 3, 6, 11, 13].map((v, j) => ({ x: cast(v), g: j % 2 })),
    )
    for (const step of [1, cast(2), dbl(0.5), decimal('0.20')])
      for (const parts of [[], ['g']]) {
        await check(d('full', step, parts))
        await check(d([cast(0), cast(10)], step, parts))
      }
  }
  for (const [i, [x, y]] of [
    [decimal('4.5'), dbl(0.5)],
    [dbl(1), decimal('0.20')],
    [dbl(1.234567890123456), decimal('1')],
    [decimal('2.0'), dbl(0.3)],
    [decimal('5'), dbl(2)],
    [decimal('3.0'), dbl(0.3333333333333333)],
  ].entries()) {
    await fixture('arith' + i, [{ x, y }])
    await check(basic, [
      {
        $project: Object.fromEntries(
          ['$add', '$subtract', '$multiply', '$divide', '$mod'].map((op) => [
            op.slice(1),
            { [op]: ['$x', '$y'] },
          ]),
        ),
      },
    ])
  }
  await fixture('mixed', [
    { x: long(2) },
    { x: dbl(3) },
    { x: decimal('5.00') },
    { x: 9 },
    { x: long(11) },
  ])
  for (const step of [1, 0.5, decimal('0.25'), long(2)]) await check(d('full', step))
  await fixture('longs', [
    { x: Long.fromString('9007199254740993') },
    { x: Long.fromString('9007199254741001') },
  ])
  await check(d('full', long(2)))
  await fixture('promote', [{ x: 2147483646 }, { x: long(2147483651) }])
  await check(d('full'))
  for (const [i, x] of [
    'a',
    {},
    [1, 2],
    true,
    new Date(0),
    new Timestamp({ t: 1, i: 1 }),
  ].entries()) {
    await fixture('bad' + i, [{ x }])
    await check(basic)
    await check(d('full', 1, [], 'x', 'day'))
  }
  await fixture('nested', [
    { a: { t: 1, g: 'room' }, g: { s: 1 } },
    { a: { t: 3, g: 'Room' }, g: { s: 2 } },
    { a: { t: 5, g: 'room' } },
    { a: [{ t: 2 }] },
    { g: null },
    { a: { t: 7, g: null } },
  ])
  for (const parts of [[], ['g'], ['g.s'], ['a.g'], ['g.s', 'a.g'], ['a.g', 'g.s']])
    for (const bounds of ['full', [0, 9], ...(parts.length ? ['partition'] : [])])
      for (const options of [{}, { collation: { locale: 'en', strength: 1 } }])
        await check(d(bounds, 1, parts, 'a.t'), undefined, options)
  await fixture('arrays', [
    { x: 1, g: [1, 2] },
    { x: 5, g: [1, 2] },
    { x: null, g: [1] },
    { x: 2, g: ['A'] },
    { x: 6, g: ['a'] },
  ])
  for (const parts of [['g'], ['g.s'], ['g', 'g']])
    for (const bounds of ['full', 'partition', [0, 8]]) await check(d(bounds, 1, parts))
  const base = Date.UTC(2024, 0, 31, 12, 34, 56, 789)
  for (const [unit, ms] of Object.entries({
    millisecond: 1,
    second: 1000,
    minute: 60000,
    hour: 3600000,
    day: 86400000,
    week: 604800000,
    month: 2592000000,
    quarter: 7776000000,
    year: 31536000000,
  })) {
    await fixture(
      unit,
      [0, 1, 4, 8, 9, 12].map((n, i) => ({ x: new Date(base + n * ms), g: i % 2 })),
    )
    for (const step of [1, 2, decimal('2.0'), long(3)])
      for (const keys of [[], ['g']])
        for (const bounds of [
          'full',
          ...(keys.length ? ['partition'] : []),
          [new Date(base - ms), new Date(base + 10 * ms)],
        ])
          await check(d(bounds, step, keys, 'x', unit))
  }
  await fixture('temps', [
    { x: 1, g: 'A', y: 10 },
    { x: 4, g: 'A', y: 16 },
    { x: 2, g: 'B', y: 5 },
    { x: 6, g: 'B', y: 9 },
  ])
  for (const method of ['linear', 'locf'])
    for (const bounds of ['partition', [0, 8]])
      await check(
        d(bounds, 1, ['g']),
        [
          { $fill: { partitionByFields: ['g'], sortBy: { x: 1 }, output: { y: { method } } } },
          { $sort: { g: 1, x: 1 } },
          { $set: { kind: { $type: '$y' } } },
        ],
        {},
        true,
      )
  const wide = 9007199254740992n
  const asLong = (n) => Long.fromString(String(n))
  for (const [i, [lo, hi, step, first, last]] of [
    [asLong(wide), asLong(wide + 4n), 1, 10, 20],
    [asLong(wide + 1n), asLong(wide + 5n), 2, 3, 9],
    [decimal('1.00'), decimal('2.00'), decimal('0.25'), 1, 2],
    [decimal('1.00'), decimal('2.00'), decimal('0.25'), decimal('1.0'), decimal('2.0')],
    [decimal('10000000000000000.0'), decimal('10000000000000000.4'), decimal('0.1'), 1, 4],
    [1, 4, 1, decimal('2'), decimal('6')],
    [1, 4, 1, 1, 2],
    [0, 3, 1, 0, 10],
    [1, 5, 1, asLong(wide), asLong(wide + 4n)],
    [1, 7, 1, dbl(0.2), dbl(0.4)],
  ].entries()) {
    await fixture('linear' + i, [
      { x: lo, y: first },
      { x: hi, y: last },
    ])
    for (const sort of [1, -1]) {
      const sortBy = { x: sort }
      for (const fill of [
        { $fill: { sortBy, output: { y: { method: 'linear' } } } },
        { $setWindowFields: { sortBy, output: { y: { $linearFill: '$y' } } } },
      ]) {
        await check(
          d('full', step),
          [
            fill,
            { $sort: sortBy },
            {
              $project: {
                _id: 0,
                x: { $toString: '$x' },
                y: { $toString: '$y' },
                type: { $type: '$y' },
              },
            },
          ],
          {},
          true,
        )
      }
    }
  }
  await fixture('millisWide', [
    { x: asLong(wide + 1n), y: 2 },
    { x: asLong(wide + 5n), y: 10 },
  ])
  await check(d([0, 0]), [
    { $set: { x: { $toDate: '$x' } } },
    { $densify: d('full', 1, [], 'x', 'millisecond') },
    { $fill: { sortBy: { x: 1 }, output: { y: { method: 'linear' } } } },
    { $project: { x: { $toLong: '$x' }, y: 1, kind: { $type: '$y' } } },
  ])
  console.log({ passed, failed, errors, rowsChecked })
  if (failed) process.exitCode = 1
} finally {
  await driver.close()
  await server.close()
  await embedded.close()
  await close()
}
