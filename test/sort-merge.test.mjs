import assert from 'node:assert/strict'
import { test } from 'node:test'
import { MongoClient } from 'mongodb'
import { MongoDB } from '../dist/index.js'
import { addIndex, select, store, table } from '../dist/indexes/indexes.js'
import { startServer } from '../dist/server.js'

const docs = Array.from({ length: 96 }, (_, i) => ({
  _id: i,
  a: i % 4,
  b: i % 5,
  s: Math.floor(i / 4) % 6,
  z: i % 3,
  tag: ['m' + (i % 3), 'm' + (i % 2)],
}))
const filter = { a: { $in: [3, 1, 0] } }
const sort = { s: 1, _id: 1 },
  back = { s: -1, _id: -1 }
const aIndex = { a: 1, s: 1, _id: 1 },
  bIndex = { b: 1, s: -1, _id: -1 }
const ids = async (cursor) => (await cursor.toArray()).map((row) => row._id)
async function fixture(t, keys = [aIndex, bIndex]) {
  const db = MongoDB.memory()
  t.after(() => db.close())
  const c = db.collection('items')
  await c.insertMany(docs)
  for (const key of keys) await c.createIndex(key)
  return c
}

test('a merge reads one head per range and stops before replenishing the last result', async (t) => {
  const c = await fixture(t)
  const page = c.find(filter).sort(sort).skip(4).limit(5)
  const plan = await page.explain('executionStats')
  assert.equal(plan.stage, 'SORT_MERGE')
  assert.equal(plan.inMemorySort, false)
  assert.equal(plan.skipBeforeFetch, true)
  assert.deepEqual(
    plan.inputStages.map((s) => s.nReturned),
    [4, 4, 3],
  )
  assert.equal(plan.totalKeysExamined, 11)
  assert.equal(plan.totalDocsExamined, 5)
  assert.deepEqual(await ids(page), [25, 27, 48, 49, 51])
  const reverse = c.find(filter).sort(back).limit(6)
  assert.deepEqual(await ids(reverse), [95, 93, 92, 71, 69, 68])
  assert.equal((await reverse.explain('executionStats')).totalKeysExamined, 8)
  const extra = c
    .find({ ...filter, z: 2 })
    .sort(sort)
    .skip(4)
    .limit(5)
  assert.deepEqual(await ids(extra), [8, 11, 32, 35, 56])
  assert.equal((await extra.explain()).totalDocsExamined, 31)
})

test('covered merges avoid every record lookup, including skipped and duplicate matches', () => {
  const data = table()
  addIndex(data, aIndex, { name: 'a' })
  addIndex(data, bIndex, { name: 'b' })
  for (const doc of docs) store(data, doc)
  data.docs.get = () => assert.fail('covered merge touched the record store')
  const options = { sort, projection: { s: 1 }, skip: 4, limit: 5 }
  const query = { $or: [filter, { b: { $in: [1, 4] } }] }
  const { plan, rows } = select(data, query, options, {}, options)
  assert.equal(plan.covered, true)
  assert.equal(plan.projectionStage, 'PROJECTION_DEFAULT')
  assert.equal(plan.dupsDropped, 4)
  assert.equal(plan.totalKeysExamined, 17)
  assert.deepEqual(
    rows.map((d) => d._id),
    [25, 26, 27, 48, 49],
  )
})

test('the merge filters each branch before suppressing duplicate record ids', async (t) => {
  const c = await fixture(t)
  for (const query of [
    {
      $or: [
        { a: 1, z: 1 },
        { b: 2, z: 0 },
      ],
    },
    { $or: [{ a: 1, z: 0 }, { b: 2 }] },
    { $or: [{ a: 1 }, { b: 2, z: 1 }] },
    {
      $or: [
        { a: 1, s: { $lte: 3 } },
        { a: 1, s: { $gte: 1 } },
      ],
    },
    { $and: [{ $or: [{ a: 1 }, { b: 2 }] }, { z: 1 }] },
    { $or: [{ a: 1 }, { a: 1 }, { b: 2 }] },
    { $or: [{ a: { $in: [0, 1] } }, { a: { $in: [1, 3] } }] },
  ]) {
    const opts = { sort, skip: 4, limit: 5 }
    const page = c.find(query, opts)
    assert.equal((await page.explain()).stage, 'SORT_MERGE')
    const expected = await c.find(query, { ...opts, hint: { $natural: 1 } }).toArray()
    assert.deepEqual(await page.toArray(), expected)
    assert.deepEqual(
      await c
        .aggregate([{ $match: query }, { $sort: sort }, { $skip: 4 }, { $limit: 5 }])
        .toArray(),
      expected,
    )
  }
})

test('multikey prefixes deduplicate on admission and shared array sort paths retain a blocking sort', async (t) => {
  const c = await fixture(t, [{ tag: 1, s: 1, _id: 1 }])
  const query = { tag: { $in: ['m0', 'm1'] } }
  const page = c.find(query).sort(sort).limit(8)
  const plan = await page.explain('executionStats')
  assert.equal(plan.dupsDropped, 2)
  assert.equal(plan.totalKeysExamined, 11)
  assert.equal(plan.totalDocsExamined, 8)
  assert.deepEqual(await ids(page), [0, 1, 2, 3, 24, 25, 26, 27])
  assert.equal((await c.find(query).sort({ tag: 1 }).explain('executionStats')).inMemorySort, true)
  const nested = await fixture(t, [])
  await nested.updateMany(
    {},
    {
      $set: {
        lines: [
          { sku: 1, n: 9 },
          { sku: 2, n: 3 },
        ],
      },
    },
  )
  await nested.createIndex({ 'lines.sku': 1, 'lines.n': 1 })
  const unsafe = nested.find({ 'lines.sku': { $in: [1, 2] } }).sort({ 'lines.n': 1 })
  assert.equal((await unsafe.explain('executionStats')).inMemorySort, true)
})

test('the 200 scan cap counts distinct points and supports sorting on keys before fetch', async (t) => {
  const c = await fixture(t, [aIndex])
  for (const n of [200, 201, 1025]) {
    const points = Array.from({ length: n }, (_, i) => i)
    const read = c
      .find({ a: { $in: points.concat(points) } })
      .sort(back)
      .skip(4)
      .limit(5)
    const plan = await read.explain('executionStats')
    assert.deepEqual(await ids(read), [71, 70, 69, 68, 47])
    assert.equal(plan.totalDocsExamined, 5)
    assert.equal(plan.stage, n === 200 ? 'SORT_MERGE' : 'IXSCAN')
    assert.equal(!!plan.maxScansToExplodeReached, n > 200)
    if (n > 200) {
      assert.equal(plan.sortBeforeFetch, true)
      assert.equal(plan.totalKeysExamined, 96)
    } else assert.equal(plan.inputStages.length, 200)
  }
})

test('the driver exposes the ordered subtree and execution counters for finds and pipelines', async (t) => {
  const server = await startServer()
  const client = new MongoClient(server.uri)
  t.after(async () => {
    await client.close()
    await server.close()
  })
  const c = client.db().collection('items')
  await c.insertMany(docs)
  await c.createIndex(aIndex)
  await c.createIndex(bIndex)
  const query = { $or: [{ a: 1 }, { b: 2 }] }
  for (const cursor of [
    c.find(query).sort(sort).skip(4).limit(5),
    c.aggregate([{ $match: query }, { $sort: sort }, { $skip: 4 }, { $limit: 5 }]),
  ]) {
    const { queryPlanner, executionStats } = await cursor.explain('executionStats')
    let root = queryPlanner.winningPlan
    while (root.inputStage) root = root.inputStage
    assert.equal(root.stage, 'SORT_MERGE')
    assert.equal(Object.hasOwn(root, 'nReturned'), false)
    let executed = executionStats.executionStages
    while (executed.inputStage) executed = executed.inputStage
    assert.equal(executed.nReturned, 9)
    assert.deepEqual(
      executed.inputStages.map((s) => s.keysExamined),
      [6, 4],
    )
    assert.deepEqual(root.sortPattern, sort)
    assert.deepEqual(
      root.inputStages.map((s) => s.direction),
      ['forward', 'backward'],
    )
    assert.equal(executionStats.totalKeysExamined, 10)
    assert.equal(executionStats.totalDocsExamined, 5)
    assert.deepEqual(await ids(cursor), [49, 72, 73, 5, 7])
  }
})

test('a sorted disjunction shares one expansion cap and fetches just the page after the sort', async (t) => {
  const c = await fixture(t)
  const points = (n) => ({ $in: Array.from({ length: n }, (_, i) => i) })
  for (const n of [100, 101]) {
    const read = c
      .find({ $or: [{ a: points(100) }, { b: points(n) }] })
      .sort(sort)
      .skip(4)
      .limit(5)
    const plan = await read.explain('executionStats')
    assert.equal(plan.stage, n === 100 ? 'SORT_MERGE' : 'OR')
    assert.equal(plan.inMemorySort, n === 101)
    assert.equal(!!plan.maxScansToExplodeReached, n === 101)
    assert.equal(plan.totalDocsExamined, 5)
    assert.equal(plan.totalKeysExamined, n === 100 ? 30 : 192)
    assert.equal(plan.dupsDropped, n === 100 ? 13 : 96)
    assert.deepEqual(await ids(read), [24, 25, 26, 27, 48])
  }
})
