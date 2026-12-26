import assert from 'node:assert/strict'
import { MongoClient } from 'mongodb'
import { deserialize as decode, serialize as encode, Decimal128, Long } from 'bson'
import { MongoDB, serialize, deserialize } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'

const docs = [null, 6, 2, undefined, 8, 4, 4, null, 9, 1, 15, undefined, 13, -1, 7, 4].map(
  (v, i) => ({
    _id: i,
    team: i < 9 ? 'A' : 'B',
    name: ['a', 'b', 'A', 'C'][i % 4],
    key: Math.floor(i / 2),
    t: new Date(Date.UTC(2023, 10 + i, 1) - 86400000),
    score: (i % 5) - 2,
    ...(v === undefined ? {} : { v }),
    amount: Decimal128.fromString(i + 1 + '.25'),
    wide: Long.fromString('900719925474099' + (i % 10)),
  }),
)
const contexts = []
function add(spec, options = {}, invalid = false, source = 'rows') {
  contexts.push({ spec, options, invalid, source })
}
function single(y, sortBy = { _id: 1 }, options = {}, invalid = false) {
  add({ partitionBy: '$team', ...(sortBy ? { sortBy } : {}), output: { y } }, options, invalid)
}
const frames = [
  undefined,
  { documents: ['unbounded', 'current'] },
  { documents: [-2, 1] },
  { documents: [1, 3] },
  { documents: [-4, -1] },
  { documents: ['current', 'unbounded'] },
  { documents: [0, 0] },
  { range: [-1, 1] },
  { range: [0, 0] },
  { range: ['unbounded', 'current'] },
  { range: ['current', 0] },
  { range: [-1, 0], unit: 'month' },
  { range: [-1, 1], unit: 'quarter' },
]
const functions = {
  $sum: '$v',
  $avg: '$v',
  $count: {},
  $min: '$v',
  $max: '$v',
  $first: '$v',
  $last: '$v',
  $push: '$v',
  $addToSet: '$v',
  $stdDevPop: '$v',
  $stdDevSamp: '$v',
  $covariancePop: ['$v', '$score'],
  $covarianceSamp: ['$v', '$score'],
  $firstN: { input: '$v', n: 2 },
  $lastN: { input: '$v', n: 2 },
  $maxN: { input: '$v', n: 3 },
  $minN: { input: '$v', n: 3 },
  $top: { sortBy: { score: -1, _id: 1 }, output: '$v' },
  $bottom: { sortBy: { score: -1, _id: 1 }, output: '$_id' },
  $topN: { sortBy: { score: -1, _id: 1 }, output: '$_id', n: 2 },
  $bottomN: { sortBy: { score: -1, _id: 1 }, output: '$v', n: 2 },
  $median: { input: '$v', method: 'approximate' },
  $percentile: { input: '$v', p: [0, 0.25, 0.5, 0.8, 1], method: 'approximate' },
}
for (const window of frames) {
  const sort = window?.unit ? { t: 1 } : window?.range ? { key: 1 } : { _id: 1 }
  for (const [op, arg] of Object.entries(functions))
    single({ [op]: arg, ...(window ? { window } : {}) }, sort)
  for (const op of ['$integral', '$derivative']) {
    if (!window && op === '$derivative') continue
    single(
      {
        [op]: { input: '$score', ...(window?.unit ? { unit: 'day' } : {}) },
        ...(window ? { window } : {}),
      },
      sort,
    )
  }
}
for (const op of ['$rank', '$denseRank', '$documentNumber'])
  for (const sort of [{ key: 1 }, { score: -1 }, { v: 1 }, { name: 1 }])
    single({ [op]: {} }, sort, sort.name ? { collation: { locale: 'en', strength: 2 } } : {})
for (const by of [-5, -1, 0, 1, 5])
  for (const fallback of [null, 99, { $add: [1, 2] }])
    single({ $shift: { output: '$v', by, default: fallback } }, { score: -1, _id: 1 })
for (const arg of [{ N: 1 }, { N: 3 }, { alpha: 0.6 }])
  single({ $expMovingAvg: { input: '$v', ...arg } })
for (const key of ['_id', 't'])
  for (const dir of [-1, 1])
    for (const op of ['$linearFill', '$locf']) single({ [op]: '$v' }, { [key]: dir })
for (const input of ['$amount', '$wide', '$score'])
  for (const op of ['$sum', '$avg', '$min', '$max'])
    single({ [op]: input, window: { documents: [-2, 0] } })
for (const a of [{ N: 2 }, { N: 3 }, { alpha: 0.5 }, { alpha: 0.3 }])
  single({ $expMovingAvg: { input: '$amount', ...a } })
for (const op of ['$integral', '$derivative'])
  single({ [op]: { input: '$amount' }, window: { documents: [-2, 0] } })
for (const unit of [
  'millisecond',
  'second',
  'minute',
  'hour',
  'day',
  'week',
  'month',
  'quarter',
  'year',
])
  single({ $push: '$_id', window: { range: [-2, 1], unit } }, { t: 1 })
for (const w of [
  [0, 0],
  [-1.5, 1.5],
  ['unbounded', 2],
  [0, 'unbounded'],
])
  single({ $push: '$_id', window: { range: w } }, { key: 1 })
for (const op of ['$sum', '$count', '$first', '$last', '$locf'])
  single({ [op]: op === '$count' ? {} : '$v' }, null)
add({ partitionBy: { $toLower: '$name' }, sortBy: { _id: 1 }, output: { y: { $push: '$score' } } })
add(
  { partitionBy: '$name', sortBy: { _id: 1 }, output: { y: { $push: '$score' } } },
  { collation: { locale: 'en', strength: 1 } },
)
add({
  sortBy: { _id: 1 },
  output: { v: { $sum: 1 }, y: { $sum: '$v', window: { documents: [-1, 0] } } },
})
add(
  {
    sortBy: { _id: 1 },
    output: {
      y: {
        $sum: { $multiply: ['$v', '$$rate'] },
        window: { documents: [{ $subtract: [0, 2] }, 0] },
      },
    },
  },
  { let: { rate: 4 } },
)
const invalid = [
  null,
  {},
  { output: 1 },
  { output: { y: 3 } },
  { output: { y: {} } },
  { output: { y: { $unknown: 1 } } },
  { extra: true, output: {} },
  { sortBy: 1, output: {} },
  { sortBy: { x: 2 }, output: {} },
  { partitionBy: { $literal: [1] }, output: { y: { $sum: 1 } } },
  { output: { a: { $sum: 1 }, 'a.b': { $sum: 2 } } },
  { output: { $y: { $sum: 1 } } },
]
for (const spec of invalid) add(spec, {}, true)
for (const spec of [
  { $rank: {} },
  { $shift: { by: 1, output: '$v' } },
  { $linearFill: '$v' },
  { $expMovingAvg: { input: '$v', N: 2 } },
  { $sum: 1, window: { documents: [-1, 1] } },
  { $sum: 1, window: { range: [-1, 0] } },
])
  single(spec, null, {}, true)
for (const spec of [
  { $rank: { n: 1 } },
  { $denseRank: 1 },
  { $count: 1 },
  { $rank: {}, window: {} },
  { $sum: 1, $min: 1 },
  { $shift: { by: 1.3, output: '$v' } },
  { $shift: { by: 1, output: '$v', default: '$v' } },
  { $shift: { by: 1 } },
  { $expMovingAvg: { input: '$v', N: 0 } },
  { $expMovingAvg: { input: '$v', alpha: 1 } },
  { $maxN: { input: '$v', n: 0 } },
  { $top: {} },
  { $firstN: {} },
  { $lastN: { n: 1 } },
  { $minN: { input: '$v', n: 1.5 } },
  { $median: {} },
  { $percentile: { input: '$v', method: 'approximate', p: [] } },
  { $integral: { input: '$v', unit: 'hour' } },
  { $derivative: { input: '$v' } },
  { $integral: { input: '$v', unit: 'month' } },
  { $locf: '$v', window: {} },
])
  single(spec, { _id: 1 }, {}, true)
for (const window of [
  1,
  { documents: [0] },
  { invalid: 1 },
  { unit: 'week' },
  { documents: [-1, 0], range: [-1, 0] },
  { documents: [1, 'current'] },
  { documents: [-0.2, 1] },
  { documents: ['$v', 0] },
  { range: [-1, 0], unit: 'day' },
  { range: [-0.1, 0], unit: 'day' },
  { range: [-1, 0], unit: 'xyz' },
])
  single({ $sum: 1, window }, { _id: 1 }, {}, true)
for (const sort of [{ name: 1 }, { _id: -1 }, { _id: 1, key: 1 }])
  single({ $sum: 1, window: { range: [0, 1] } }, sort, {}, true)
single({ $linearFill: '$v' }, { key: 1 }, {}, true)
single({ $linearFill: '$name' }, { _id: 1 }, {}, true)
single({ $derivative: { input: '$score' }, window: { documents: [-1, 0] } }, { t: 1 }, {}, true)
single({ $integral: { input: '$score' } }, { t: 1 }, {}, true)
add({ output: { y: { $rank: {} } } }, {}, true, 'empty')

function fill(spec, invalid = false) {
  contexts.push({ spec, invalid, options: {}, source: 'rows', stage: '$fill' })
}
const output = { v: { method: 'locf' } }
for (const partition of [
  {},
  { partitionBy: '$team' },
  { partitionByFields: ['team', 'name'] },
  { partitionByFields: ['key'] },
  { partitionBy: { $toLower: '$name' } },
]) {
  for (const sortBy of [{ t: 1 }, { _id: -1 }])
    for (const method of ['linear', 'locf']) {
      fill({ ...partition, sortBy, output: { v: { method }, y: { value: '$v' } } })
    }
}
for (const value of [false, null, '$score', { $multiply: ['$score', 3] }, '$missing']) {
  fill({ output: { v: { value }, y: { value: '$v' } } })
}
fill({ output })
fill({ output, partitionByFields: [], sortBy: { _id: 1 } })
fill({ output: { v: {} }, sortBy: { _id: 1 } })
for (const spec of [
  null,
  {},
  { output: {} },
  { output: 3 },
  { output: { v: { method: 'linear' } } },
  { output: { v: { method: 'linear' } }, sortBy: { key: 1 } },
  { output, partitionBy: '$x', partitionByFields: ['x'] },
  { output, partitionByFields: ['$x'] },
  { output, partitionByFields: [1] },
  { output, partitionByFields: 'x' },
  { output, sortBy: 1 },
  { output, foo: 1 },
  { output: { v: 1 } },
  { output: { v: { x: 1 } } },
  { output: { v: { method: 'linear', value: 0 } } },
  { output: { v: { method: 'foo' } } },
  { output: { v: { method: 4 } } },
])
  fill(spec, true)
const large = Array.from({ length: 7500 }, (_, i) => ({ _id: i, k: (i * 37) % 99991, s: i % 67 }))
const probabilities = [0, 0.01, 0.2, 0.5, 0.6, 0.99, 1]
for (const op of ['$median', '$percentile']) {
  const measure = (input) => ({
    [op]: { input, method: 'approximate', ...(op === '$percentile' ? { p: probabilities } : {}) },
  })
  for (const input of [
    '$v',
    ['$v', '$score', 7],
    { $literal: [1, 2, null, 4, 'x'] },
    { $literal: [[1, 2], [3]] },
    ['$v'],
    [{ $literal: [1, 2, 3] }],
    [],
  ]) {
    for (const stage of ['$group', '$project'])
      contexts.push({
        spec: { _id: stage === '$group' ? '$team' : 1, y: measure(input) },
        stage,
        source: 'rows',
      })
  }
  for (const input of ['$k', '$s']) {
    contexts.push({ spec: { _id: null, y: measure(input) }, stage: '$group', source: 'large' })
    for (const window of [
      undefined,
      { documents: ['unbounded', 'current'] },
      { documents: [-5999, 'current'] },
    ]) {
      contexts.push({
        spec: {
          sortBy: { _id: 1 },
          output: { y: { ...measure(input), ...(window ? { window } : {}) } },
        },
        source: 'large',
      })
    }
  }
}
const { client, close } = await reference()
const db = MongoDB.memory()
const server = await startServer()
const driver = new MongoClient(server.uri, { promoteLongs: false, serverSelectionTimeoutMS: 5000 })
const dbs = [client.db('windows'), db, driver.db()]
let passed = 0,
  failed = 0,
  errors = 0
function verify(a, b, path = '') {
  if (
    typeof a === 'number' &&
    typeof b === 'number' &&
    Math.abs(a - b) <= 1e-12 * Math.max(1, Math.abs(a))
  )
    return
  if (Array.isArray(a) && Array.isArray(b)) {
    assert.equal(a.length, b.length, path)
    for (let i = 0; i < a.length; i++) verify(a[i], b[i], path + '.' + i)
  } else if (a && b && a._bsontype === 'Long' && b._bsontype === 'Long') {
    // The driver and ESM BSON expose separate constructors for the same wire type.
    assert.deepEqual([a.high, a.low, a.unsigned], [b.high, b.low, b.unsigned], path)
  } else if (a && b && a._bsontype === 'Decimal128' && b._bsontype === 'Decimal128')
    assert.equal(String(a), String(b), path)
  else assert.deepEqual(a, b, path)
}
try {
  for (const d of dbs)
    await d
      .collection('rows')
      .insertMany(d === db ? deserialize(encode({ docs }), { promoteLongs: false }).docs : docs)
  for (const d of dbs) await d.collection('large').insertMany(large)
  for (const {
    spec,
    options = {},
    invalid = false,
    source,
    stage = '$setWindowFields',
  } of contexts) {
    const pipeline = [
      { [stage]: spec },
      ...(source === 'large' && stage === '$setWindowFields'
        ? [{ $match: { _id: { $in: [0, 1, 1999, 2000, 3001, 4999, 5999, 6000, 6900, 7499] } } }]
        : []),
      { $sort: { _id: 1 } },
      {
        $project: {
          _id: 1,
          y: 1,
          kind: { $type: '$y' },
          ...(stage === '$fill' ? { v: 1, vKind: { $type: '$v' } } : {}),
        },
      },
    ]
    const results = await Promise.all(
      dbs.map(async (d) => {
        try {
          let rows = await d.collection(source).aggregate(pipeline, options).toArray()
          if (d === db) rows = decode(serialize({ rows }), { promoteLongs: false }).rows
          if (stage === '$fill')
            return rows.map(({ _id, y, kind, v, vKind }) => [_id, y, kind, v, vKind])
          return rows.map(({ _id, y, kind }) => [
            _id,
            kind,
            spec?.output?.y?.$addToSet ? y.sort() : y,
          ])
        } catch (e) {
          return { error: e.code ?? String(e) }
        }
      }),
    )
    try {
      assert.equal(
        !!results[0].error,
        invalid,
        'Unexpected reference outcome ' + JSON.stringify(results[0]).slice(0, 80),
      )
      if (invalid) errors++
      else assert(results[0].length > 0, 'Reference returned no rows')
      verify(results[1], results[0], 'embedded')
      verify(results[2], results[0], 'driver')
      passed++
    } catch (e) {
      failed++
      console.error(JSON.stringify(spec), e.message.slice(0, 310))
    }
  }
  console.log({ passed, failed, errors })
  if (failed) process.exitCode = 1
} finally {
  await driver.close()
  await server.close()
  await db.close()
  await close()
}
