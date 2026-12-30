import assert from 'node:assert/strict'
import { test } from 'node:test'
import { MongoDB } from '../dist/index.js'
import { select, store, table, addIndex } from '../dist/indexes/indexes.js'
import { sortPage, sortValues } from '../dist/query/planning/sorter.js'

const fixture = (n) => Array.from({ length: n }, (_, i) => ({ _id: i, k: 0, p: i % 3 }))
const ids = (rows) => rows.map((row) => row._id)
const full = [12, 23, 22, 21, 20, 19, 18, 17, 16, 15, 14, 13, 0, 11, 10, 9, 8, 7, 6, 5, 4, 3, 2, 1]
const first = [3, 4, 1, 0, 2]
async function setup(t, n = 24) {
  const db = MongoDB.memory()
  t.after(() => db.close())
  const x = db.collection('ties')
  await x.insertMany(fixture(n))
  return x
}

test('a full top-k heap determines ties even when the last input just fills it', async (t) => {
  const x = await setup(t, 4)
  for (const [limit, expected] of [
    [4, [1, 3, 0, 2]],
    [-4, [1, 3, 0, 2]],
    [5, [0, 1, 2, 3]],
    [0, [0, 1, 2, 3]],
  ]) {
    const q = x.find().sort({ k: 1 }).limit(limit)
    assert.equal((await q.explain('executionStats')).nReturned, 4)
    assert.deepEqual(ids(await q.toArray()), expected)
  }
})

test('limits and offsets share ordering across finds, projections, facets and writes', async (t) => {
  const x = await setup(t)
  const sort = { $sort: { k: 1 } },
    limit = { $limit: 5 }
  assert.deepEqual(ids(await x.find().sort({ k: 1 }).toArray()), full)
  assert.deepEqual(ids(await x.find().sort({ k: 1 }).skip(2).limit(3).toArray()), [1, 0, 2])
  const cases = [
    [[sort, limit], first],
    [
      [sort, { $project: { p: 1 } }, { $skip: 2 }, limit],
      [1, 0, 5, 2, 6],
    ],
    [
      [sort, { $limit: 6 }, { $skip: 2 }, limit],
      [1, 0, 2, 5],
    ],
    [
      [sort, { $skip: 2 }, { $skip: 2 }, limit],
      [5, 3, 0, 2, 6],
    ],
    [
      [sort, { $match: { p: 1 } }, limit],
      [10, 13, 4, 1, 7],
    ],
    [[{ $sort: { _id: -1 } }, sort, limit], first],
    [[sort, { $unwind: '$p' }, limit], full.slice(0, 5)],
  ]
  for (const [steps, expected] of cases) {
    const original = structuredClone(steps)
    assert.deepEqual(ids(await x.aggregate(steps).toArray()), expected)
    assert.deepEqual(ids((await x.aggregate([{ $facet: { rows: steps } }]).next()).rows), expected)
    assert.deepEqual(steps, original)
  }
  assert.equal((await x.findOneAndUpdate({}, { $set: { ok: 1 } }, { sort: { k: 1 } }))._id, 0)
  assert.equal((await x.findOneAndDelete({}, { sort: { k: 1 } }))._id, 0)
})

test('a window ranks a single ordered stream, with and without a supporting index', async (t) => {
  const x = await setup(t)
  const rank = { $setWindowFields: { sortBy: { k: 1 }, output: { num: { $documentNumber: {} } } } }
  const sorted = await x.aggregate([{ $sort: { _id: -1 } }, rank]).toArray()
  assert.deepEqual(ids(sorted), full)
  assert.deepEqual(
    sorted.map((d) => d.num),
    Array.from({ length: 24 }, (_, i) => i + 1),
  )
  for (const partitionBy of ['$p', { $mod: ['$_id', 3] }]) {
    const rows = await x
      .aggregate([{ $setWindowFields: { ...rank.$setWindowFields, partitionBy } }])
      .toArray()
    assert.deepEqual(ids(rows).slice(0, 8), [0, 3, 21, 6, 18, 9, 15, 12])
    assert.equal(rows[8].num, 1)
  }
  await x.createIndex({ k: 1 })
  assert.deepEqual(ids(await x.aggregate([rank]).toArray()), ids(fixture(24)))
  assert.deepEqual(ids(await x.find().sort({ k: 1 }).limit(5).toArray()), [0, 1, 2, 3, 4])
  assert.deepEqual(ids(await x.find().sort({ k: -1 }).limit(5).toArray()), [23, 22, 21, 20, 19])
})

test('a sorted write selects the same indexed winner as a single read', async (t) => {
  const x = await setup(t)
  const sort = { k: -1 }
  assert.equal((await x.findOneAndUpdate({}, { $inc: { v: 1 } }, { sort }))._id, 0)
  await x.createIndex({ k: 1 })
  assert.equal((await x.findOneAndUpdate({}, { $inc: { v: 1 } }, { sort }))._id, 23)
  assert.equal((await x.findOneAndDelete({ p: 1 }, { sort }))._id, 22)
  assert.equal((await x.findOneAndDelete({ p: 1 }, { sort: { $natural: -1 } }))._id, 19)
})

test('array expressions and updates compare whole fields and share tie ordering', async (t) => {
  const x = await setup(t, 1)
  for (const [values, sortBy, expected] of [
    [fixture(24), { k: 1 }, full],
    [
      [
        { _id: 1, a: [4, 0] },
        { _id: 2, a: [2, 1] },
        { _id: 3, a: [3, 3] },
      ],
      { a: 1 },
      [2, 3, 1],
    ],
  ]) {
    await x.updateOne({}, { $set: { values } })
    const result = await x
      .aggregate([{ $project: { a: { $sortArray: { input: '$values', sortBy } } } }])
      .next()
    assert.deepEqual(ids(result.a), expected)
    assert.deepEqual((await x.findOne()).values, values)
    await x.updateOne({}, { $push: { values: { $each: [], $sort: sortBy } } })
    assert.deepEqual(ids((await x.findOne()).values), expected)
  }
  for (const order of [null, 0, 'x', {}, { k: 'asc' }, { 'k.': 1 }])
    await assert.rejects(x.updateOne({}, { $push: { values: { $each: [], $sort: order } } }), {
      code: 2,
    })
})

test('a blocking scan retains the requested page and reports all matching inputs', () => {
  const t = table()
  for (const row of fixture(4096)) store(t, row)
  addIndex(t, { p: 1 })
  for (const hint of [{ $natural: 1 }, { p: 1 }]) {
    const options = { hint, sort: { k: 1 }, skip: 2, limit: 3 }
    const { rows, ordered, plan } = select(t, { p: 1 }, options, {}, options)
    assert.equal(ordered, true)
    assert.deepEqual(
      ids(rows),
      first.map((i) => i * 3 + 1),
    )
    assert.deepEqual(plan.blockingSort, { pattern: { k: 1 }, limit: 5, input: 1365 })
    assert.equal(plan.totalDocsExamined, hint.p ? 1365 : 4096)
  }
})

test('bounded sorts discard losing candidates as they arrive and full sorts preserve every row', () => {
  const n = 8192
  let comparisons = 0
  function* stream() {
    for (let i = n; i >= 1; i--) {
      if (i === n - 17) assert.ok(comparisons > 0)
      yield i
    }
  }
  const result = sortPage(
    [stream(), [2, 3]],
    (a, b) => {
      comparisons++
      return a - b
    },
    17,
  )
  assert.deepEqual(result, [1, 2, 2, 3, 3, ...Array.from({ length: 12 }, (_, i) => i + 4)])
  assert.ok(comparisons < 12 * n)
  for (const key of [
    (i) => i,
    (i) => -i,
    (i) => i % 11,
    (i) => Math.abs(i - n / 2),
    (i) => (i % 2 ? i : 0),
  ]) {
    const a = Array.from({ length: n }, (_, i) => ({ key: key(i), i }))
    const sorted = sortValues(a, (x, y) => x.key - y.key)
    assert.equal(new Set(sorted.map((r) => r.i)).size, n)
    assert.ok(sorted.every((r, i) => !i || r.key >= sorted[i - 1].key))
  }
})
