import { test } from 'node:test'
import assert from 'node:assert/strict'
import { MongoClient } from 'mongodb'
import { MongoDB, Long, Double, Decimal128 } from '../dist/index.js'
import { startServer } from '../dist/server.js'

function database(t) {
  const db = MongoDB.memory()
  t.after(() => db.close())
  return db
}
function sample(t, values) {
  const db = database(t)
  const docs = values.map((x, _id) => (x === undefined ? { _id } : { _id, x }))
  return (stage, options) => db.aggregate([{ $documents: docs }, stage], options).toArray()
}
test('fixed buckets include their lower limit, use a sorted default and preserve input order', async (t) => {
  const run = sample(t, [10, 0, 9, 4, 3, 6, 11, undefined, null, -1])
  const params = {
    groupBy: '$x',
    boundaries: [0, { $add: [1, 2] }, '$$split', 10],
    default: 'other',
  }
  const output = { ids: { $push: '$_id' }, first: { $first: '$x' }, n: { $count: {} } }
  const options = { let: { split: 6 } }
  assert.deepEqual(await run({ $bucket: { ...params, output } }, options), [
    { _id: 0, ids: [1], first: 0, n: 1 },
    { _id: 3, ids: [3, 4], first: 4, n: 2 },
    { _id: 6, ids: [2, 5], first: 9, n: 2 },
    { _id: 'other', ids: [0, 6, 7, 8, 9], first: 10, n: 5 },
  ])
  assert.deepEqual(await run({ $bucket: { ...params, default: -1, output: {} } }, options), [
    { _id: -1 },
    { _id: 0 },
    { _id: 3 },
    { _id: 6 },
  ])
  await assert.rejects(run({ $bucket: { groupBy: '$x', boundaries: [0, 10] } }), { code: 7158303 })
})
test('automatic buckets extend through ties and retain original order for positional outputs', async (t) => {
  const run = sample(t, [7, 1, 6, 4, 5, 3, 2, 8])
  const output = {
    ids: { $push: '$_id' },
    first: { $first: '$x' },
    last: { $last: '$x' },
    head: { $firstN: { n: 2, input: '$x' } },
    tail: { $lastN: { n: 2, input: '$x' } },
  }
  assert.deepEqual(await run({ $bucketAuto: { groupBy: '$x', buckets: 3, output } }), [
    { _id: { min: 1, max: 4 }, ids: [1, 5, 6], first: 1, last: 2, head: [1, 3], tail: [3, 2] },
    { _id: { min: 4, max: 7 }, ids: [2, 3, 4], first: 6, last: 5, head: [6, 4], tail: [4, 5] },
    { _id: { min: 7, max: 8 }, ids: [0, 7], first: 7, last: 8, head: [7, 8], tail: [7, 8] },
  ])
  const ties = sample(t, [1, 1, 1, 1, 1, 2, 2])
  assert.deepEqual(await ties({ $bucketAuto: { groupBy: '$x', buckets: 5, output: {} } }), [
    { _id: { min: 1, max: 2 }, count: 5 },
    { _id: { min: 2, max: 2 }, count: 2 },
  ])
  const merc = sample(t, [1, 4, 3, 2])
  assert.deepEqual(
    (
      await merc({
        $bucketAuto: { groupBy: '$x', buckets: 1, output: { out: { $mergeObjects: { v: '$x' } } } },
      })
    )[0].out,
    { v: 4 },
  )
})
test('rounded buckets handle zero, strict boundaries, decimal scale and integer powers of two', async (t) => {
  const values = sample(t, [0, 0, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10])
  const run = (granularity) => values({ $bucketAuto: { groupBy: '$x', buckets: 8, granularity } })
  const intervals = (rows) => rows.map((r) => [Number(r._id.min), Number(r._id.max), r.count])
  assert.deepEqual(intervals(await run('POWERSOF2')), [
    [0, 0.5, 3],
    [0.5, 4, 3],
    [4, 8, 4],
    [8, 16, 3],
  ])
  assert.deepEqual(intervals(await run('R5')), [
    [0, 0.63, 3],
    [0.63, 2.5, 2],
    [2.5, 6.300000000000001, 4],
    [6.300000000000001, 10, 3],
    [10, 16, 1],
  ])
  for (const granularity of [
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
  ]) {
    const rows = await run(granularity)
    assert.equal(
      rows.reduce((n, r) => r.count + n, 0),
      13,
    )
    for (let i = 1; i < rows.length; i++) assert.deepEqual(rows[i]._id.min, rows[i - 1]._id.max)
  }
  const decimal = sample(t, [Decimal128.fromString('400')])
  const [row] = await decimal({ $bucketAuto: { groupBy: '$x', buckets: 1, granularity: 'R5' } })
  assert.equal(String(row._id.max), '630.0000000000000')
  const large = sample(t, [Long.fromString('4294967296')])
  assert.equal(
    (
      await large({ $bucketAuto: { groupBy: '$x', buckets: 1, granularity: 'POWERSOF2' } })
    )[0]._id.max.toBigInt(),
    8589934592n,
  )
})
test('ranked group outputs evaluate n against their group key and sort on compound keys', async (t) => {
  const db = database(t)
  const docs = [5, 2, 5, 11, 4, 1, 8, 3].map((x, _id) => ({ _id, x, n: (_id % 2) + 1 }))
  const sortBy = { x: -1, _id: 1 }
  const rows = await db
    .aggregate([
      { $documents: docs },
      {
        $group: {
          _id: { n: '$n' },
          top: { $top: { sortBy, output: '$_id' } },
          bottom: { $bottom: { sortBy, output: '$_id' } },
          best: { $topN: { sortBy, output: '$_id', n: '$n' } },
          worst: { $bottomN: { sortBy, output: '$_id', n: '$n' } },
          lo: { $minN: { input: '$x', n: '$n' } },
          hi: { $maxN: { input: '$x', n: '$n' } },
          tail: { $lastN: { input: '$x', n: '$n' } },
        },
      },
      { $sort: { '_id.n': 1 } },
    ])
    .toArray()
  assert.deepEqual(rows, [
    { _id: { n: 1 }, top: 6, bottom: 4, best: [6], worst: [4], lo: [4], hi: [8], tail: [8] },
    {
      _id: { n: 2 },
      top: 3,
      bottom: 5,
      best: [3, 7],
      worst: [1, 5],
      lo: [1, 2],
      hi: [11, 3],
      tail: [1, 3],
    },
  ])
})
test('group and array selections retain null positions and skip null extrema', async (t) => {
  const run = sample(t, [null, undefined, 3, 2, 1, 3])
  const [row] = await run({
    $group: {
      _id: { key: '$missing' },
      first: { $firstN: { input: '$x', n: 3 } },
      tail: { $lastN: { input: '$x', n: 3 } },
      lo: { $minN: { input: '$x', n: Long.MAX_VALUE } },
      max: { $maxN: { input: '$x', n: 2 } },
      values: { $push: '$x' },
    },
  })
  assert.deepEqual(row, {
    _id: { key: null },
    first: [null, null, 3],
    tail: [2, 1, 3],
    lo: [1, 2, 3, 3],
    max: [3, 3],
    values: [null, 3, 2, 1, 3],
  })
  const list = sample(t, [[4, null, 1, 4, 2]])
  const [doc] = await list({
    $project: {
      _id: 0,
      first: { $firstN: { input: '$x', n: 2 } },
      last: { $lastN: { input: '$x', n: 2 } },
      min: { $minN: { input: '$x', n: 2 } },
      max: { $maxN: { input: '$x', n: 2 } },
    },
  })
  assert.deepEqual(doc, { first: [4, null], last: [4, 2], min: [1, 2], max: [4, 4] })
})
test('numeric group states handle cancellation, decimal promotion and sample variance', async (t) => {
  const stats = {
    $group: {
      _id: null,
      total: { $sum: '$x' },
      avg: { $avg: '$x' },
      sd: { $stdDevPop: '$x' },
      sample: { $stdDevSamp: '$x' },
    },
  }
  const [values] = await sample(t, [2, 4, 'x', null])(stats)
  assert.ok(values.sd instanceof Double)
  assert.equal(Number(values.sd), 1)
  assert.equal(values.sample, Math.SQRT2)
  assert.equal((await sample(t, [1])(stats))[0].sample, null)
  assert.equal(Number((await sample(t, [1e16, 1, 1, -1e16])(stats))[0].total), 2)
  assert.equal(
    (await sample(t, [Long.MAX_VALUE, Long.ONE, Long.MIN_VALUE])(stats))[0].total.toBigInt(),
    0n,
  )
  assert.equal(
    String((await sample(t, [Decimal128.fromString('1.0'), 0.1, 0.2])(stats))[0].total),
    '1.300000000000000016653345369377348',
  )
  const [p] = await sample(
    t,
    [-3, -1, -4],
  )({
    $group: {
      _id: null,
      v: { $percentile: { input: '$x', p: [0, 0.5, 0.99, 1], method: 'approximate' } },
    },
  })
  assert.deepEqual(p.v.map(Number), [-4, -3, -1, 2 ** -1022])
})
test('collation governs grouping, uniqueness and bucket comparisons', async (t) => {
  const run = sample(t, ['a', 'A', 'b', 'c'])
  const options = { collation: { locale: 'en', strength: 1 } }
  const rows = await run(
    { $bucket: { groupBy: '$x', boundaries: ['a', 'b', 'c'], default: 'zzz' } },
    options,
  )
  assert.deepEqual(rows, [
    { _id: 'a', count: 2 },
    { _id: 'b', count: 1 },
    { _id: 'zzz', count: 1 },
  ])
  assert.equal(
    (await run({ $group: { _id: null, v: { $addToSet: '$x' } } }, options))[0].v.length,
    3,
  )
  await assert.rejects(run({ $bucket: { groupBy: '$x', boundaries: ['a', 'A', 'b'] } }, options), {
    code: 40194,
  })
})
test('malformed outputs fail before the first input row and invalid granularity values have distinct errors', async (t) => {
  const c = database(t).collection('empty')
  for (const [stage, code] of [
    [{ $group: {} }, 15955],
    [{ $group: { _id: null, bad: { $unknown: 1 } } }, 15952],
    [{ $group: { _id: { x: 1 } } }, 17390],
    [{ $group: { _id: null, bad: { $count: 1 } } }, 14],
    [{ $group: { _id: null, bad: { $topN: { n: 0, sortBy: { x: 1 }, output: '$x' } } } }, 7548606],
    [{ $bucket: { groupBy: '$x', boundaries: [1, 2], default: 1 } }, 40199],
    [{ $bucket: { groupBy: '$x', boundaries: [1, '$x'] } }, 40191],
    [{ $bucketAuto: { groupBy: '$x', buckets: 1.2 } }, 40242],
    [{ $bucketAuto: { groupBy: '$x', buckets: 1, granularity: 'unknown' } }, 40257],
  ])
    await assert.rejects(c.aggregate([stage]).toArray(), { code })
  for (const [value, code] of [
    [null, 40258],
    [NaN, 40259],
    [-1, 40260],
  ])
    await assert.rejects(
      sample(t, [value])({ $bucketAuto: { groupBy: '$x', buckets: 2, granularity: 'R5' } }),
      { code },
    )
})
test('driver views, facets and batched reads share the embedded bucket stages', async (t) => {
  const server = await startServer()
  const client = new MongoClient(server.uri)
  t.after(async () => {
    await client.close()
    await server.close()
  })
  const db = client.db()
  const docs = [0, 1, 5, 9, 2, 5].map((x, _id) => ({ _id, x }))
  await db.collection('events').insertMany(docs)
  const stage = {
    $bucket: {
      groupBy: '$x',
      boundaries: [0, 3, 8, 10],
      output: {
        n: { $count: {} },
        leader: { $top: { sortBy: { x: -1, _id: 1 }, output: '$_id' } },
      },
    },
  }
  const view = await db.createCollection('bands', { viewOn: 'events', pipeline: [stage] })
  const rows = await view.find().batchSize(1).toArray()
  assert.deepEqual(rows, [
    { _id: 0, n: 3, leader: 4 },
    { _id: 3, n: 2, leader: 2 },
    { _id: 8, n: 1, leader: 3 },
  ])
  const [facet] = await db
    .collection('events')
    .aggregate([
      { $facet: { fixed: [stage], auto: [{ $bucketAuto: { groupBy: '$x', buckets: 3 } }] } },
    ])
    .toArray()
  assert.deepEqual(facet.fixed, rows)
  assert.equal(
    facet.auto.reduce((n, r) => n + r.count, 0),
    docs.length,
  )
  await db
    .collection('events')
    .aggregate([stage, { $out: 'snapshot' }])
    .toArray()
  assert.deepEqual(await server.db.collection('snapshot').find().sort({ _id: 1 }).toArray(), rows)
})

test('a single computed _id sorts whole arrays while ordinary field sorts pick array elements', async (t) => {
  const db = database(t),
    items = db.collection('ids')
  const input = [[], [3, -2], [1, 2], 4, 0, 'b', false]
  await items.insertMany(input.map((x, _id) => ({ _id, x })))
  const ordered = [0, 4, 'b', [], [1, 2], [3, -2], false]
  for (const direction of [1, -1]) {
    for (const first of [{ $group: { _id: '$x' } }, { $project: { _id: '$x' } }]) {
      const rows = await items.aggregate([first, { $sort: { _id: direction } }]).toArray()
      assert.deepEqual(
        rows.map((row) => row._id),
        direction === 1 ? ordered : ordered.toReversed(),
      )
    }
  }
  const ordinary = await items.aggregate([{ $sort: { x: 1 } }]).toArray()
  assert.deepEqual(
    ordinary.map((row) => row.x),
    [[], [3, -2], 0, [1, 2], 4, 'b', false],
  )
})
