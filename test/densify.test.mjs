import { test } from 'node:test'
import assert from 'node:assert/strict'
import { MongoClient } from 'mongodb'
import { MongoDB, Long, Double, Decimal128, BSONDate } from '../dist/index.js'
import { startServer } from '../dist/server.js'

function database(t) {
  const db = MongoDB.memory()
  t.after(() => db.close())
  return db
}
const stage = (bounds, step = 1, partitionByFields = [], field = 'x', unit) => ({
  $densify: { field, partitionByFields, range: { bounds, step, ...(unit ? { unit } : {}) } },
})
function sample(t, docs) {
  const db = database(t)
  return (...pipeline) => db.aggregate([{ $documents: docs }, ...pipeline]).toArray()
}

test('explicit ranges retain off-grid measurements, duplicates and original documents', async (t) => {
  const docs = [
    { x: 7 },
    { x: 4, n: 'a' },
    { x: 4, n: 'b' },
    { x: -1 },
    { x: 0 },
    { x: 6 },
    { x: null },
    { other: 1 },
  ]
  const run = sample(t, docs)
  const results = await run(stage([0, 7], 2))
  assert.deepEqual(
    results.map((r) => r.x),
    [null, undefined, -1, 0, 2, 4, 4, 6, 7],
  )
  assert.deepEqual(
    results.filter((r) => r.n).map((r) => r.n),
    ['a', 'b'],
  )
  assert.deepEqual(docs[0], { x: 7 })
  assert.deepEqual(await run(stage([3, 3])), await run({ $sort: { x: 1 } }))
  assert.deepEqual(await sample(t, [])(stage([1, 8], 3)), [{ x: 1 }, { x: 4 }, { x: 7 }])
  assert.deepEqual(await sample(t, [])(stage([1, 8], 3, ['g'])), [])
  assert.deepEqual(await sample(t, [])(stage('full')), [])
})
test('full and partition bounds use global and local endpoints', async (t) => {
  const run = sample(t, [
    { x: 1, g: 'a' },
    { x: 4, g: 'a' },
    { x: 3, g: 'b' },
    { x: 5, g: 'b' },
    { x: null, g: 'c' },
  ])
  const check = async (bounds) =>
    (await run(stage(bounds, 1, ['g']), { $sort: { g: 1, x: 1 } })).map((r) => [r.g, r.x])
  assert.deepEqual(await check('full'), [
    ...['a', 'b'].flatMap((g) => [1, 2, 3, 4, 5].map((x) => [g, x])),
    ['c', null],
  ])
  assert.deepEqual(await check('partition'), [
    ['a', 1],
    ['a', 2],
    ['a', 3],
    ['a', 4],
    ['b', 3],
    ['b', 4],
    ['b', 5],
    ['c', null],
  ])
  const step = await sample(t, [
    { x: 1, g: 0 },
    { x: 3, g: 1 },
  ])(stage('full', 2, ['g']), { $sort: { g: 1, x: 1 } })
  assert.deepEqual(
    step.map((r) => [r.g, r.x]),
    [
      [0, 1],
      [0, 3],
      [1, 1],
      [1, 3],
      [1, 3],
    ],
  )
})
test('nested partitions propagate only selected fields and use the query collation', async (t) => {
  const db = database(t)
  const docs = [
    { s: { code: 'A', n: 1, raw: true }, zone: 3 },
    { s: { code: 'a', n: 3, raw: false }, zone: 3 },
  ]
  const res = await db
    .aggregate([{ $documents: docs }, stage('partition', 1, ['s.code', 'zone'], 's.n')], {
      collation: { locale: 'en', strength: 2 },
    })
    .toArray()
  assert.deepEqual(res, [docs[0], { s: { code: 'a', n: 2 }, zone: 3 }, docs[1]])
  res[1].s.code = 'z'
  assert.equal(docs[1].s.code, 'a')
  const run = sample(t, [{ x: 1 }, { x: 3, g: null }])
  assert.deepEqual(await run(stage('partition', 1, ['g'])), [{ x: 1 }, { x: 3, g: null }])
  assert.deepEqual(await run(stage('partition', 1, ['g.code'])), [
    { x: 1 },
    { x: 2, g: {} },
    { x: 3, g: null },
  ])
})
test('BSON type promotion and step precision survive generation', async (t) => {
  const low = 9007199254740993n
  const longs = await sample(t, [{ x: new Long(low) }, { x: new Long(low + 4n) }])(stage('full', 2))
  assert.deepEqual(
    longs.map((r) => r.x.toBigInt()),
    [low, low + 2n, low + 4n],
  )
  const decimal = (s) => Decimal128.fromString(s)
  const series = await sample(t, [])(stage([decimal('1.00'), decimal('2.00')], decimal('0.25')))
  assert.deepEqual(
    series.map((r) => r.x.toString()),
    ['1.00', '1.25', '1.50', '1.75'],
  )
  const result = await sample(t, [{ x: 2147483647 }, { x: new Long(2147483649n) }])(stage('full'))
  assert.ok(result[1].x instanceof Long)
  const doubles = await sample(t, [])(stage([new Double(0), new Double(1)], new Double(0.5)), {
    $set: { kind: { $type: '$x' } },
  })
  assert.deepEqual(
    doubles.map((r) => [Number(r.x), r.kind]),
    [
      [0, 'double'],
      [0.5, 'double'],
    ],
  )
})
test('UTC date steps handle leap days, month ends and full-width BSON dates', async (t) => {
  const months = await sample(
    t,
    [],
  )(stage([new Date('2024-01-31'), new Date('2024-05-01')], 1, [], 'x', 'month'))
  assert.deepEqual(
    months.map((r) => r.x.toISOString().slice(0, 10)),
    ['2024-01-31', '2024-02-29', '2024-03-29', '2024-04-29'],
  )
  const start = 9007199254740993n
  const dates = await sample(t, [{ x: new BSONDate(start) }, { x: new BSONDate(start + 4n) }])(
    stage('full', 2, [], 'x', 'millisecond'),
  )
  assert.deepEqual(
    dates.map((r) => r.x.toBigInt()),
    [start, start + 2n, start + 4n],
  )
})
test('streaming previews and counts stop at their requested limits', async (t) => {
  const run = sample(t, [])
  const series = stage([0, 1000000000])
  assert.deepEqual(
    await run(
      series,
      { $match: { x: { $gte: 8 } } },
      { $skip: 2 },
      { $project: { scaled: { $multiply: ['$x', 2] } } },
      { $limit: 3 },
    ),
    [{ scaled: 20 }, { scaled: 22 }, { scaled: 24 }],
  )
  assert.deepEqual(await run(series, { $limit: 5 }, { $skip: 2 }, { $count: 'n' }), [{ n: 3 }])
  assert.deepEqual(
    await run(series, { $limit: 5 }, { $match: { x: { $gt: 7 } } }, { $count: 'n' }),
    [],
  )
  assert.deepEqual(await run(series, { $limit: 12 }, { $limit: 8 }, { $count: 'n' }), [{ n: 8 }])
})
test('invalid bounds, steps, types and options report MongoDB error codes', async (t) => {
  const run = sample(t, [])
  for (const [spec, code] of [
    [stage('partition'), 5733408],
    [stage([1, 0]), 5733402],
    [stage([1, 3], 0), 5733401],
    [stage([], 1), 5733403],
    [stage('all'), 5946802],
    [stage([1, 3], 0.5), 5876900],
    [stage([1, 3], 1, [], 'x', 'second'), 5733409],
    [stage([new Date(0), new Date(1)]), 5733410],
    [stage('full', 1.2, [], 'x', 'hour'), 6586400],
    [stage('full', 1, ['x']), 8993000],
    [stage('full', 1, [], '$x'), 16410],
    [stage('full', 1, [], 'x', 'days'), 9],
    [{ $densify: { field: 'x' } }, 40414],
  ])
    await assert.rejects(run(spec), { code })
  await assert.rejects(sample(t, [{ x: 'abc' }])(stage('full')), { code: 5733201 })
  await assert.rejects(sample(t, [{ x: new Date(0) }])(stage('full')), { code: 6053600 })
  await assert.rejects(sample(t, [{ x: 1 }])(stage('full', 1, [], 'x', 'second')), {
    code: 6053600,
  })
})
test('driver views, cursor batches, linear fill and window calculations share generated readings', async (t) => {
  const server = await startServer()
  const driver = new MongoClient(server.uri)
  t.after(async () => {
    await driver.close()
    await server.close()
  })
  const db = driver.db()
  const readings = db.collection('readings')
  await readings.insertMany([
    { sensor: 'room', at: new Date(0), temperature: 10 },
    { sensor: 'room', at: new Date(1800000), temperature: 16 },
  ])
  const pipeline = [
    stage('partition', 10, ['sensor'], 'at', 'minute'),
    {
      $fill: {
        partitionByFields: ['sensor'],
        sortBy: { at: 1 },
        output: { temperature: { method: 'linear' } },
      },
    },
    {
      $setWindowFields: {
        partitionBy: '$sensor',
        sortBy: { at: 1 },
        output: { previous: { $shift: { output: '$temperature', by: -1 } } },
      },
    },
    { $sort: { at: 1 } },
  ]
  const view = await db.createCollection('interpolated', { viewOn: 'readings', pipeline })
  const result = await view.find().batchSize(1).toArray()
  assert.deepEqual(
    result.map((r) => [+r.at, r.temperature, r.previous]),
    [
      [0, 10, null],
      [600000, 12, 10],
      [1200000, 14, 12],
      [1800000, 16, 14],
    ],
  )
  assert.equal(await readings.countDocuments(), 2)
  await readings.aggregate([...pipeline, { $out: 'snapshot' }]).toArray()
  assert.equal(await server.db.collection('snapshot').countDocuments(), 4)
})

test('decimal steps and binary doubles use the same promotion as $add', async (t) => {
  const run = sample(t, [{ x: 1.234567890123456 }, { x: 2 }])
  const step = Decimal128.fromString('0.20')
  const result = await run(stage('full', step), { $set: { next: { $add: ['$x', step] } } })
  assert.equal(result[0].next.toString(), '1.43456789012346')
  assert.equal(result[1].x.toString(), result[0].next.toString())
  assert.equal(result[2].x.toString(), '1.63456789012346')
  const mixed = await sample(t, [{ x: Decimal128.fromString('1') }, { x: 2 }])(stage('full', 0.5))
  assert.equal(mixed[1].x.toString(), '1.500000000000000')
})

test('linear fill preserves exact distances beyond the safe integer range and Decimal128 scales', async (t) => {
  const series = async (x, y, step, unit) => {
    const rows = await sample(t, [
      { x: x[0], y: y[0] },
      { x: x[1], y: y[1] },
    ])(stage('full', step, [], 'x', unit), {
      $fill: { sortBy: { x: 1 }, output: { y: { method: 'linear' } } },
    })
    return rows.map((row) => row.y)
  }
  const start = 9007199254740993n
  const values = await series([new Long(start), new Long(start + 4n)], [10, 20], 1)
  assert.deepEqual(values.map(Number), [10, 12.5, 15, 17.5, 20])
  const dates = await series(
    [new BSONDate(start), new BSONDate(start + 4n)],
    [2, 10],
    1,
    'millisecond',
  )
  assert.deepEqual(dates.map(Number), [2, 4, 6, 8, 10])
  const decimal = (s) => Decimal128.fromString(s)
  const exact = await series(
    [decimal('10000000000000000.0'), decimal('10000000000000000.4')],
    [1, 4],
    decimal('0.1'),
  )
  assert.deepEqual(exact.map(String), ['1', '1.75', '2.50', '3.25', '4'])
  assert.deepEqual((await series([0, 3], [0, 10], 1)).map(Number), [0, 10 / 3, 20 / 3, 10])
})
