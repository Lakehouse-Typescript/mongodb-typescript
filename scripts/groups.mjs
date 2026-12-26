import assert from 'node:assert/strict'
import { MongoClient } from 'mongodb'
import { Decimal128, Double, Long, EJSON, serialize as encode, deserialize as decode } from 'bson'
import { MongoDB, serialize, deserialize } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'

const { client, close } = await reference()
const embedded = MongoDB.memory()
const server = await startServer()
const driver = new MongoClient(server.uri, { promoteLongs: false, serverSelectionTimeoutMS: 10000 })
const dbs = [client.db('groups'), embedded, driver.db()]
const local = (v) =>
  deserialize(encode({ v }), { promoteLongs: false, preserveDoubles: 'integral' }).v
let collection,
  passed = 0,
  failed = 0,
  errors = 0,
  rowsChecked = 0
async function fixture(name, values) {
  collection = name
  const rows = values.map((x, i) => ({
    _id: i,
    ...(x === undefined ? {} : { x }),
    g: i % 3,
    n: (i % 3) + 1,
    tag: i % 2 ? 'A' : 'a',
    score: (i * 7) % 11,
    at: new Date(i * 1000),
    pair: [i, 4 - i],
  }))
  if (!rows.length) return
  await Promise.all(
    dbs.map((db) => db.collection(name).insertMany(db === embedded ? local(rows) : rows)),
  )
}
function canonical(row) {
  // Sets have no specified order. Only the standard deviations use a floating
  // tolerance because an equivalent variance update can differ in the last bit.
  const v = EJSON.serialize(row, { relaxed: false })
  if (v.set) v.set.sort((a, b) => JSON.stringify(a).localeCompare(JSON.stringify(b)))
  return v
}
async function matches(stage, code = 0, options = {}) {
  const pipeline = Array.isArray(stage) ? stage : [stage]
  if (stage.$group) pipeline.push({ $sort: { _id: 1 } })
  if (stage.$bucketAuto)
    pipeline.push({ $set: { boundTypes: [{ $type: '$_id.min' }, { $type: '$_id.max' }] } })
  const fields = stage.$group ?? stage.$bucket?.output ?? stage.$bucketAuto?.output
  if (fields)
    pipeline.push({
      $set: {
        resultTypes: Object.keys(fields)
          .filter((k) => k !== '_id')
          .map((k) => ({ $type: '$' + k })),
      },
    })
  const results = await Promise.all(
    dbs.map(async (db) => {
      try {
        let rows = await db
          .collection(collection)
          .aggregate(db === embedded ? local(pipeline) : pipeline, options)
          .toArray()
        if (db === embedded) rows = decode(serialize({ rows }), { promoteLongs: false }).rows
        return rows.map(canonical)
      } catch (e) {
        if (!Number.isInteger(e.code)) throw e
        return { error: e.code }
      }
    }),
  )
  const expected = results[0]
  try {
    assert.equal(expected.error ?? 0, code, 'unexpected reference result')
    for (const [i, api] of [
      [1, 'embedded'],
      [2, 'driver'],
    ]) {
      const actual = results[i]
      if (!code && Array.isArray(actual) && actual.length === expected.length) {
        for (let j = 0; j < actual.length; j++) {
          for (const k of ['sd', 'sample']) {
            const a = Number(actual[j][k]?.$numberDouble),
              b = Number(expected[j][k]?.$numberDouble)
            if (
              Number.isFinite(a) &&
              Number.isFinite(b) &&
              Math.abs(a - b) <= Math.max(1, Math.abs(b)) * 1e-13
            )
              actual[j][k] = expected[j][k]
          }
          assert.deepEqual(actual[j], expected[j], api + ' row ' + j)
        }
      } else assert.deepEqual(actual, expected, api)
    }
    if (code) errors++
    else rowsChecked += expected.length
    passed++
  } catch (e) {
    failed++
    if (failed <= 30)
      console.error(
        collection,
        JSON.stringify(stage).slice(0, 260),
        e.message,
        JSON.stringify(e.actual)?.slice(0, 280),
        'vs',
        JSON.stringify(e.expected)?.slice(0, 280),
      )
  }
}
const fixed = { groupBy: '$x', boundaries: [0, 3, 6, 10] }
const auto = { groupBy: '$x', buckets: 3 }
const granularities = [
  'R5',
  'R10',
  'R20',
  'R40',
  'R80',
  '1-2-5',
  'E6',
  'E12',
  'E24',
  'E48',
  'E96',
  'E192',
  'POWERSOF2',
]
const order = {
  first: { $first: '$x' },
  last: { $last: '$x' },
  ids: { $push: '$_id' },
  values: { $push: '$x' },
  head: { $firstN: { input: '$x', n: 2 } },
  tail: { $lastN: { input: '$x', n: 3 } },
  merged: { $mergeObjects: { tag: '$tag', id: '$_id' } },
}
const stats = {
  total: { $sum: '$x' },
  mean: { $avg: '$x' },
  lo: { $min: '$x' },
  hi: { $max: '$x' },
  count: { $count: {} },
  sd: { $stdDevPop: '$x' },
  sample: { $stdDevSamp: '$x' },
  set: { $addToSet: '$x' },
}
const quantiles = {
  p: { $percentile: { input: '$x', p: [0, 0.1, 0.5, 0.9, 1], method: 'approximate' } },
  m: { $median: { input: '$x', method: 'approximate' } },
}
const ranked = (n, sortBy = { score: -1, _id: 1 }) => ({
  high: { $maxN: { input: '$x', n } },
  low: { $minN: { input: '$x', n } },
  best: { $top: { sortBy, output: '$_id' } },
  worst: { $bottom: { sortBy, output: '$_id' } },
  winners: { $topN: { sortBy, output: { x: '$x', id: '$_id' }, n } },
  others: { $bottomN: { sortBy, output: '$_id', n } },
})
try {
  const samples = {
    basic: [4, 2, 1, 5, 8, 2, 9],
    zeros: [0, 0, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10],
    ties: [5, 5, 5, 5, 5, 1, 1, 1, 1, 1, 1, 1, 2, 3, 4, 5],
    equal: [5, 5, 5, 5, 5],
    decimals: ['0.00', '1.20', '2.0', '4', '6.35', '19', '44', '400'].map((x) =>
      Decimal128.fromString(x),
    ),
    doubles: [0.01, 0.1, 0.2, 0.3, 1.25, 1.6, 3.15, 6.3, 47, 1000, 1e6].map((x) => new Double(x)),
    longs: [
      Long.ONE,
      Long.fromString('4294967296'),
      Long.fromString('9007199254740993'),
      Long.MAX_VALUE,
    ],
    mixed: [null, undefined, 'abc', 1, 3.14, false, true, '', [], [1, 2], { nested: 1 }],
    negative: [-3, -1, 0, 4, -7, 2],
    text: ['z', 'a', 'A', 'b', 'C', 'd', 'd'],
    singleton: [1],
    decimalMix: [Decimal128.fromString('1.0'), 0.1, 0.2],
    cancellation: [1e16, 1, 1, -1e16],
    empty: [],
  }
  for (const [name, values] of Object.entries(samples)) {
    await fixture(name, values)
    for (const output of [stats, order, ranked(2), quantiles]) {
      for (const id of [null, '$g', { n: '$n', tag: '$tag' }])
        await matches({ $group: { _id: id, ...output } })
      await matches({ $bucket: { ...fixed, default: 'other', output } })
      await matches({ $bucketAuto: { ...auto, output } })
    }
    for (const buckets of [1, 2, 3, 4, 6, 11, 30]) {
      await matches({ $bucketAuto: { ...auto, buckets } })
      if (
        [
          'basic',
          'zeros',
          'ties',
          'equal',
          'decimals',
          'doubles',
          'longs',
          'singleton',
          'empty',
        ].includes(name)
      )
        for (const granularity of granularities)
          await matches({
            $bucketAuto: { ...auto, buckets, granularity, output: { members: { $push: '$_id' } } },
          })
    }
    await matches({ $group: { _id: { n: '$n' }, ...ranked('$n') } })
    await matches({ $group: { _id: '$g', ...ranked(4, { pair: -1, _id: 1 }) } })
    await matches({ $bucketAuto: { groupBy: '$at', buckets: 3, output: order } })
    await matches({
      $bucket: {
        groupBy: '$at',
        boundaries: [new Date(0), new Date(4000), new Date(9000)],
        default: 'later',
        output: order,
      },
    })
    await matches({ $bucketAuto: { groupBy: '$tag', buckets: 3, output: order } }, 0, {
      collation: { locale: 'en', strength: 1 },
    })
  }
  await fixture('options', samples.basic)
  for (const n of [1, 3, Long.MAX_VALUE, { $add: [1, 1] }, '$$take']) {
    await matches(
      {
        $group: {
          _id: '$tag',
          ...ranked(n),
          first: { $firstN: { input: '$x', n } },
          last: { $lastN: { input: '$missing', n } },
        },
      },
      0,
      { let: { take: 2 }, collation: { locale: 'en', strength: 1 } },
    )
  }
  for (const groupBy of [{ $add: ['$x', 1] }, { $literal: 3 }, '$g', '$n']) {
    for (const output of [{}, stats, order, ranked(2)])
      await matches({ $bucket: { ...fixed, groupBy, default: null, output } })
  }
  for (const boundaries of [
    [0, 3, 6, 10],
    [Long.ZERO, new Double(3), Decimal128.fromString('10')],
    [0, { $add: [3, 3] }, 10],
    [0, '$$split', 10],
  ])
    await matches({ $bucket: { ...fixed, boundaries } }, 0, { let: { split: 5 } })
  for (const op of ['$firstN', '$lastN', '$minN', '$maxN']) {
    for (const input of [[], [null, 1, 3, 2, 's'], '$pair', { $literal: [[1], [2], null] }])
      for (const n of [1, 3, '$n']) await matches([{ $project: { v: { [op]: { input, n } } } }])
    for (const [n, code] of [
      [0, 5787908],
      [1.5, 5787903],
      ['2', 5787902],
    ])
      await matches([{ $project: { v: { [op]: { input: [1], n } } } }], code)
    for (const input of [null, 1, '$missing'])
      await matches([{ $project: { v: { [op]: { input, n: 1 } } } }], 5788200)
  }
  for (const v of [[1, 3], [[1, 2, 3]], '$pair', '$x', [null, 'x'], [1, NaN], [1, Infinity]])
    await matches([
      {
        $project: {
          sd: { $stdDevPop: v },
          sample: { $stdDevSamp: v },
          avg: { $avg: v },
          sum: { $sum: v },
        },
      },
    ])
  for (const [spec, code] of [
    [null, 40201],
    [[], 40201],
    [{}, 40198],
    [{ ...fixed, other: 1 }, 40197],
    [{ ...fixed, groupBy: 1 }, 40202],
    [{ ...fixed, groupBy: '$' }, 16872],
    [{ ...fixed, boundaries: 1 }, 40200],
    [{ ...fixed, boundaries: [1] }, 40192],
    [{ ...fixed, boundaries: [2, 2] }, 40194],
    [{ ...fixed, boundaries: [2, 1] }, 40194],
    [{ ...fixed, boundaries: [1, 'b'] }, 40193],
    [{ ...fixed, boundaries: [1, '$x'] }, 40191],
    [{ ...fixed, default: 1 }, 40199],
    [{ ...fixed, default: '$x' }, 40195],
    [{ ...fixed, output: [] }, 40196],
    [{ ...fixed, output: { _id: { $sum: 1 } } }, 15948],
    [{ ...fixed, boundaries: [0, 3] }, 7158303],
  ])
    await matches({ $bucket: spec }, code)
  for (const [spec, code] of [
    [1, 40240],
    [{}, 40246],
    [{ ...auto, bad: 0 }, 40245],
    [{ ...auto, groupBy: 'x' }, 40239],
    [{ ...auto, buckets: '1' }, 40241],
    [{ ...auto, buckets: 1.2 }, 40242],
    [{ ...auto, buckets: -1 }, 40243],
    [{ ...auto, output: 1 }, 40244],
    [{ ...auto, granularity: 4 }, 40261],
    [{ ...auto, granularity: 'r5' }, 40257],
    [{ ...auto, output: { n: { $minN: { input: '$x', n: '$x' } } } }, 4544714],
  ])
    await matches({ $bucketAuto: spec }, code)
  for (const [spec, code] of [
    [null, 15947],
    [[], 15947],
    [{}, 15955],
    [{ _id: { x: 1 } }, 17390],
    [{ _id: null, 'x.y': { $sum: 1 } }, 40235],
    [{ _id: null, $x: { $sum: 1 } }, 40236],
  ])
    await matches({ $group: spec }, code)
  for (const [v, code] of [
    [1, 40234],
    [{}, 40234],
    [{ $sum: 1, $avg: 1 }, 40238],
    [{ $avg: [1, 2] }, 40237],
    [{ $what: 1 }, 15952],
    [{ $count: 1 }, 14],
    [{ $firstN: 1 }, 5787801],
    [{ $maxN: 1 }, 5787900],
    [{ $firstN: {} }, 5787906],
    [{ $minN: { n: 1 } }, 5787907],
    [{ $minN: { n: 1, bad: 1 } }, 5787901],
    [{ $top: 1 }, 5788001],
    [{ $top: {} }, 5788004],
    [{ $topN: {} }, 5788003],
    [{ $bottom: { output: 1 } }, 5788005],
    [{ $bottom: { bad: 1 } }, 5788002],
    [{ $top: { sortBy: { x: 2 }, output: 1 } }, 15975],
  ]) {
    for (const stage of [
      { $group: { _id: null, v } },
      { $bucket: { ...fixed, output: { v } } },
      { $bucketAuto: { ...auto, output: { v } } },
    ])
      await matches(stage, code)
  }
  for (const n of [0, -1, 1.5, '2', null, '$missing']) {
    const v = { $firstN: { input: '$x', n } }
    const code = n === '$missing' ? 7548607 : 7548606
    await matches({ $group: { _id: null, v } }, code)
    await matches({ $bucket: { ...fixed, output: { v } } }, code)
  }
  for (const [v, code] of [
    [-1, 40260],
    [NaN, 40259],
    [null, 40258],
    ['bad', 40258],
  ]) {
    await matches({ $bucketAuto: { ...auto, groupBy: { $literal: v }, granularity: 'R5' } }, code)
  }
  // Keep seeded values and insertion positions independent of sorted order.
  let seed = 859774
  function random() {
    seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0
    return seed
  }
  const generated = Array.from({ length: 347 }, () =>
    random() % 5 === 0 ? 0 : (random() % 10000) / 100,
  )
  await fixture('generated', generated)
  for (const buckets of [1, 2, 5, 11, 24, 101]) {
    for (const granularity of granularities)
      await matches({
        $bucketAuto: {
          ...auto,
          buckets,
          granularity,
          output: {
            count: { $count: {} },
            first: { $first: '$_id' },
            last: { $last: '$_id' },
            min: { $min: '$x' },
            max: { $max: '$x' },
            total: { $sum: '$x' },
          },
        },
      })
    for (const output of [order, ranked(7), quantiles, stats])
      await matches({ $bucketAuto: { ...auto, buckets, output } })
  }
  for (const n of [1, 2, 8, 32, 350])
    for (const sortBy of [
      { score: 1, _id: -1 },
      { x: -1, _id: 1 },
      { pair: 1, _id: -1 },
    ]) {
      await matches({ $group: { _id: '$g', ...ranked(n, sortBy) } })
    }
  for (const [i, values] of [
    [0, [1, 4, 3, 2]],
    [1, [3, 1, 2]],
    [2, [2, 4, 1, 3]],
    [3, [6, 2, 1, 5, 3, 4]],
  ]) {
    await fixture('positions' + i, values)
    await matches({ $bucketAuto: { ...auto, buckets: 1, output: order } })
  }
  const values = [
    1,
    1,
    2,
    3,
    4,
    -2,
    -9,
    null,
    undefined,
    'a',
    'a',
    'b',
    'ab',
    'baa',
    true,
    false,
    { x: 1 },
    { x: 2 },
    new Date(1000),
  ]
  for (const [i, [key, options]] of [
    [{ x: 1 }, {}],
    [{ x: -1 }, {}],
    [{ x: 1, _id: -1 }, {}],
    [{ x: -1, _id: 1 }, {}],
    [{ x: 1 }, { sparse: true }],
    [{ x: 1 }, { partialFilterExpression: { x: { $gte: 0 } } }],
    [{ x: 1 }, {}],
  ].entries()) {
    const rows = Array.from({ length: 150 }, (_, j) => values[j % values.length])
    if (i === 6) rows.push([1, 2, 3], [])
    await fixture('scalarGroups' + i, rows)
    await Promise.all(dbs.map((db) => db.collection(collection).createIndex(key, options)))
    const filters = [
      {},
      ...[
        { $exists: true },
        { $exists: false },
        null,
        { $eq: null },
        { $ne: null },
        { $in: [] },
        { $lt: 3, $gt: 3 },
        { $ne: 4 },
        { $nin: [1, 2] },
        { $type: 'number' },
        { $regex: '^a' },
        { $gt: 1, $lt: 4 },
        { $in: [1, 2, 4] },
        { $in: [null, -2, 4, 'a'] },
        ...[-2, 0, 1, 4, 'b', 'ab', false, true, new Date(500)].flatMap((v) => [
          v,
          { $eq: v },
          { $gte: v },
          { $lt: v },
          { $ne: v },
        ]),
      ].map((x) => ({ x })),
    ]
    for (const filter of filters)
      await matches([{ $match: filter }, { $group: { _id: '$x' } }, { $sort: { _id: 1 } }])
    if (i === 6) {
      await matches([{ $group: { _id: '$x' } }, { $sort: { _id: -1 } }])
      // Missing and null tie in a sort. Give both the same output shape.
      await matches([{ $project: { _id: { $ifNull: ['$x', null] } } }, { $sort: { _id: 1 } }])
      await matches([
        { $project: { _id: '$x' } },
        { $sort: { _id: 1 } },
        { $project: { _id: { $ifNull: ['$_id', null] } } },
      ])
    }
  }
  console.log({ passed, failed, errors, rowsChecked })
  if (failed) process.exitCode = 1
} finally {
  await driver.close()
  await server.close()
  await embedded.close()
  await close()
}
