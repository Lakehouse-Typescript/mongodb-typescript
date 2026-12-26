import { test } from 'node:test'
import assert from 'node:assert/strict'
import { MongoClient } from 'mongodb'
import { MongoDB, Decimal128, Long } from '../dist/index.js'
import { startServer } from '../dist/server.js'

function database(t) {
  const db = MongoDB.memory()
  t.after(() => db.close())
  return db
}
const running = { documents: ['unbounded', 'current'] }
function execute(c, output, options = { sortBy: { _id: 1 } }) {
  return c.aggregate([{ $setWindowFields: { ...options, output } }]).toArray()
}
test('window ranks use collation, partition ordering and nullish sort peers', async (t) => {
  const c = database(t).collection('scores')
  await c.insertMany([
    { _id: 1, g: 'A', v: 3 },
    { _id: 2, g: 'b', v: 8 },
    { _id: 3, g: 'a', v: 3 },
    { _id: 4, g: 'a', v: null },
    { _id: 5, g: 'a' },
    { _id: 6, g: 'a', v: 5 },
  ])
  const result = await c
    .aggregate(
      [
        {
          $setWindowFields: {
            partitionBy: '$g',
            sortBy: { v: 1 },
            output: {
              'x.rank': { $rank: {} },
              dense: { $denseRank: {} },
              position: { $documentNumber: {} },
              v: { $sum: 1, window: running },
              copy: { $first: '$v', window: { documents: [0, 0] } },
            },
          },
        },
      ],
      { collation: { locale: 'en', strength: 1 } },
    )
    .toArray()
  assert.deepEqual(
    result.map((d) => [d.x.rank, d.dense, d.position, d.v, d.copy]),
    [
      [1, 1, 1, 1, null],
      [1, 1, 2, 2, null],
      [3, 2, 3, 3, 3],
      [3, 2, 4, 4, 3],
      [5, 3, 5, 5, 5],
      [1, 1, 1, 1, 8],
    ],
  )
  assert.equal((await c.findOne({ _id: 1 })).v, 3)
})
test('range zero includes peers, current follows row position, shifts distinguish null and missing', async (t) => {
  const c = database(t).collection('events')
  await c.insertMany([
    { _id: 1, k: 2, v: 3 },
    { _id: 2, k: 2, v: null },
    { _id: 3, k: 2 },
    { _id: 4, k: 5, v: 9 },
  ])
  const result = await execute(
    c,
    {
      peers: { $push: '$_id', window: { range: [0, 0] } },
      through: { $push: '$_id', window: { range: [0, 'current'] } },
      next: { $shift: { output: '$v', by: 1, default: 42 } },
      prev: { $shift: { output: '$_id', by: -1 } },
      following: { $count: {}, window: { documents: [1, 2] } },
    },
    { sortBy: { k: 1 } },
  )
  assert.deepEqual(
    result.map((x) => x.peers),
    [[1, 2, 3], [1, 2, 3], [1, 2, 3], [4]],
  )
  assert.deepEqual(
    result.map((x) => x.through),
    [[1], [1, 2], [1, 2, 3], [4]],
  )
  assert.deepEqual(
    result.map((x) => x.next),
    [null, 42, 9, 42],
  )
  assert.deepEqual(
    result.map((x) => x.prev),
    [null, 1, 2, 3],
  )
  assert.deepEqual(
    result.map((x) => x.following),
    [2, 2, 1, 0],
  )
})
test('time ranges ending before the current row yield an empty window', async (t) => {
  const c = database(t).collection('events')
  await c.insertMany([-999, -500, -1, 0, 1].map((_id) => ({ _id, t: new Date(_id) })))
  const window = { range: ['current', 0], unit: 'second' }
  const result = await execute(
    c,
    {
      count: { $count: {}, window },
      first: { $first: '$_id', window },
      last: { $last: '$_id', window },
      values: { $push: '$_id', window },
    },
    { sortBy: { t: 1 } },
  )
  assert.deepEqual(
    result.map(({ count, first, last, values }) => [count, first, last, values]),
    [
      [0, null, null, []],
      [0, null, null, []],
      [0, null, null, []],
      [1, 0, 0, [0]],
      [1, 1, 1, [1]],
    ],
  )
})
test('time ranges clamp leap months and use elapsed time for slopes and area', async (t) => {
  const c = database(t).collection('readings')
  await c.insertMany(
    ['2024-02-28', '2024-02-29', '2024-03-31'].map((day, i) => ({
      _id: i,
      ts: new Date(day),
      v: [1, 3, 65][i],
    })),
  )
  const result = await execute(
    c,
    {
      previous: { $push: '$_id', window: { range: [-1, 0], unit: 'month' } },
      slope: { $derivative: { input: '$v', unit: 'day' }, window: { documents: [-1, 0] } },
      area: { $integral: { input: '$v', unit: 'day' }, window: running },
    },
    { sortBy: { ts: 1 } },
  )
  assert.deepEqual(
    result.map((x) => x.previous),
    [[0], [0, 1], [1, 2]],
  )
  assert.deepEqual(
    result.map((x) => (x.slope === null ? null : Number(x.slope))),
    [null, 2, 2],
  )
  assert.deepEqual(
    result.map((x) => Number(x.area)),
    [0, 2, 1056],
  )
})
test('linear interpolation, carried observations and moving averages handle gaps independently', async (t) => {
  const c = database(t).collection('samples')
  await c.insertMany(
    [null, 0, null, undefined, 6, null].map((v, i) => ({
      _id: i,
      ...(v === undefined ? {} : { v }),
    })),
  )
  const result = await execute(c, {
    line: { $linearFill: '$v' },
    prior: { $locf: '$v' },
    exp: { $expMovingAvg: { input: '$v', N: 3 } },
  })
  const extract = (k) => result.map((d) => (d[k] === null ? null : Number(d[k])))
  assert.deepEqual(extract('line'), [null, 0, 2, 4, 6, null])
  assert.deepEqual(extract('prior'), [null, 0, 0, 0, 6, 6])
  assert.deepEqual(extract('exp'), [null, 0, 0, 0, 3, 3])
})
test('rolling numeric state retains BSON types and drops expired values', async (t) => {
  const c = database(t).collection('prices')
  await c.insertMany([
    { _id: 1, v: Decimal128.fromString('1.25') },
    { _id: 2, v: 2 },
    { _id: 3, v: 4 },
    { _id: 4, v: Long.fromString('9007199254740993') },
  ])
  const window = { documents: [-1, 0] }
  const result = await execute(c, {
    sum: { $sum: '$v', window },
    avg: { $avg: '$v', window },
    sd: { $stdDevPop: '$v', window },
    cov: { $covarianceSamp: ['$v', '$_id'], window },
  })
  assert.equal(String(result[1].sum), '3.25')
  assert.equal(String(result[1].avg), '1.625')
  assert.equal(result[2].sum, 6)
  assert.equal(Number(result[2].sd), 1)
  assert.equal(Number(result[2].cov), 1)
  assert.equal(String(result[3].sum), '9007199254740997')
})
test('moving ordered selections agree with independent sorting across repeated keys and empty windows', async (t) => {
  const c = database(t).collection('values')
  const values = Array.from({ length: 83 }, (_, i) =>
    i % 9 === 0 ? null : (i * i + 7 * i + 3) % 17,
  )
  await c.insertMany(values.map((v, _id) => ({ _id, v })))
  for (const [lo, hi] of [
    [-5, -2],
    [-2, 2],
    [1, 8],
    [-100, 100],
  ]) {
    const window = { documents: [lo, hi] }
    const fields = {
      min: { $minN: { n: 3, input: '$v' }, window },
      max: { $maxN: { n: 2, input: '$v' }, window },
      median: { $median: { input: '$v', method: 'approximate' }, window },
      bottom: { $bottomN: { output: '$_id', n: 3, sortBy: { v: -1, _id: 1 } }, window },
      sum: { $sum: '$v', window },
      set: { $addToSet: '$v', window },
    }
    const docs = await execute(c, fields)
    for (const { _id: i, min, max, median, bottom, sum, set } of docs) {
      const indices = values.map((_, i) => i).filter((j) => j >= i + lo && j <= i + hi)
      const items = indices.map((j) => values[j])
      const nums = items.filter((x) => x !== null).sort((a, b) => a - b)
      assert.deepEqual(min, nums.slice(0, 3))
      assert.deepEqual(max, nums.slice(-2).reverse())
      assert.equal(
        median === null ? null : Number(median),
        nums[Math.ceil(nums.length / 2) - 1] ?? null,
      )
      assert.deepEqual(
        bottom,
        indices.sort((a, b) => (values[b] ?? -1) - (values[a] ?? -1) || a - b).slice(-3),
      )
      assert.equal(
        sum,
        nums.reduce((s, n) => s + n, 0),
      )
      assert.deepEqual(new Set(set), new Set(items))
    }
  }
})
test('window stage validates bounds on empty inputs and reports invalid sort values', async (t) => {
  const c = database(t).collection('metrics')
  for (const [spec, code] of [
    [{ output: { n: { $rank: {} } } }, 5371602],
    [{ sortBy: { x: 1 }, output: { n: { $sum: 1, window: { documents: [1, 0] } } } }, 5339900],
    [{ sortBy: { x: -1 }, output: { n: { $count: {}, window: { range: [0, 1] } } } }, 8947401],
    [{ output: { a: { $sum: 1 }, 'a.b': { $sum: 1 } } }, 6307900],
    [{ sortBy: { x: 1 }, output: { n: { $shift: { output: '$a', by: 1, default: '$b' } } } }, 9],
  ])
    await assert.rejects(c.aggregate([{ $setWindowFields: spec }]).toArray(), { code })
  await c.insertMany([
    { _id: 1, k: 3 },
    { _id: 2, k: 3 },
  ])
  await assert.rejects(execute(c, { x: { $linearFill: '$_id' } }, { sortBy: { k: 1 } }), {
    code: 6050106,
  })
  await assert.rejects(execute(c, { x: { $sum: 1, window: { range: [0, 1], unit: 'hour' } } }), {
    code: 5429513,
  })
})
test('driver windows run inside a transaction, batch results and support stored views', async (t) => {
  const server = await startServer({ transactions: true })
  const client = new MongoClient(server.uri, { serverSelectionTimeoutMS: 3000 })
  t.after(async () => {
    await client.close()
    await server.close()
  })
  const c = client.db().collection('events')
  const stage = {
    $setWindowFields: { sortBy: { _id: 1 }, output: { total: { $sum: '$n', window: running } } },
  }
  await client.withSession(async (session) => {
    await session.withTransaction(async () => {
      await c.insertMany(
        [
          { _id: 1, n: 2 },
          { _id: 2, n: 5 },
          { _id: 3, n: 7 },
        ],
        { session },
      )
      assert.deepEqual(
        (await c.aggregate([stage], { session, batchSize: 1 }).toArray()).map((d) => d.total),
        [2, 7, 14],
      )
    })
  })
  const view = await client.db().createCollection('totals', { viewOn: 'events', pipeline: [stage] })
  assert.deepEqual(
    (await view.find().sort({ _id: 1 }).toArray()).map((d) => d.total),
    [2, 7, 14],
  )
})

test('fill separates compound partitions and evaluates defaults after interpolation', async (t) => {
  const db = database(t)
  const c = db.collection('temperatures')
  await c.insertMany([
    { _id: 1, meta: { site: 'a' }, t: 0, v: 3 },
    { _id: 2, meta: { site: 'b' }, t: 0, v: 9 },
    { _id: 3, meta: { site: 'a' }, t: 1 },
    { _id: 4, meta: { site: 'b' }, t: 1, v: null },
    { _id: 5, meta: { site: 'a' }, t: 3, v: 15 },
  ])
  const rows = await c
    .aggregate([
      {
        $fill: {
          partitionByFields: ['meta.site'],
          sortBy: { t: 1 },
          output: {
            v: { method: 'linear' },
            copy: { value: '$v' },
            value: { value: 123 },
            other: { value: '$value' },
          },
        },
      },
      { $sort: { _id: 1 } },
    ])
    .toArray()
  assert.deepEqual(
    rows.map((d) => [
      d._id,
      d.v === null ? null : Number(d.v),
      d.copy === null ? null : Number(d.copy),
    ]),
    [
      [1, 3, 3],
      [2, 9, 9],
      [3, 7, 7],
      [4, null, null],
      [5, 15, 15],
    ],
  )
  assert(rows.every((row) => row.value === 123 && !Object.hasOwn(row, 'other')))
  assert.equal(Object.hasOwn(await c.findOne({ _id: 3 }), 'v'), false)
  const carried = await c
    .aggregate([
      { $fill: { partitionBy: '$meta.site', sortBy: { t: 1 }, output: { v: { method: 'locf' } } } },
      { $sort: { _id: 1 } },
    ])
    .toArray()
  assert.deepEqual(
    carried.map((d) => d.v),
    [3, 9, 3, 9, 15],
  )
  await assert.rejects(
    c
      .aggregate([
        {
          $fill: {
            partitionBy: '$meta.site',
            partitionByFields: ['t'],
            output: { v: { method: 'locf' } },
          },
        },
      ])
      .toArray(),
    { code: 6050204 },
  )
})

test('percentiles use the document, group or window as the input population', async (t) => {
  const db = database(t)
  const docs = [
    { _id: 1, v: 7, a: [4, 1, null, 2, 3] },
    { _id: 2, v: 1, a: [] },
    { _id: 3, v: 3, a: ['x', 5] },
  ]
  const p = (input) => ({ $percentile: { input, p: [0, 0.5, 1], method: 'approximate' } })
  const values = await db.aggregate([{ $documents: docs }, { $project: { p: p('$a') } }]).toArray()
  const numbers = (arr) => arr.map((v) => (v === null ? null : Number(v)))
  assert.deepEqual(
    values.map((d) => numbers(d.p)),
    [
      [1, 2, 4],
      [null, null, null],
      [5, 5, 5],
    ],
  )
  const grouped = await db
    .aggregate([
      { $documents: docs },
      { $group: { _id: null, p: p('$v'), m: { $median: { input: '$v', method: 'approximate' } } } },
    ])
    .next()
  assert.deepEqual(numbers(grouped.p), [1, 3, 7])
  assert.equal(Number(grouped.m), 3)
  const windows = await db
    .aggregate([
      { $documents: docs },
      { $setWindowFields: { sortBy: { _id: 1 }, output: { p: { ...p('$v'), window: running } } } },
    ])
    .toArray()
  assert.deepEqual(
    windows.map((d) => numbers(d.p)),
    [
      [7, 7, 7],
      [1, 1, 7],
      [1, 3, 7],
    ],
  )
})

test('array windows keep independently mutable results at the cursor boundary', async (t) => {
  const db = database(t)
  const rows = [{ _id: 1, v: { a: 1 } }, { _id: 2 }, { _id: 3, v: { a: 3 } }]
  const stage = {
    $setWindowFields: {
      sortBy: { _id: 1 },
      output: {
        all: { $push: '$v' },
        first: { $firstN: { input: '$v', n: 2 } },
        last: { $lastN: { input: '$v', n: 2 } },
      },
    },
  }
  const result = await db.aggregate([{ $documents: rows }, stage]).toArray()
  result[0].all[0].a = 42
  result[0].first.pop()
  result[0].last.splice(0)
  assert.deepEqual(result[1].all, [{ a: 1 }, { a: 3 }])
  assert.deepEqual(result[1].first, [{ a: 1 }, null])
  assert.deepEqual(result[1].last, [null, { a: 3 }])
  assert.deepEqual(rows[0].v, { a: 1 })
})
