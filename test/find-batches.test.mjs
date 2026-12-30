import assert from 'node:assert/strict'
import { test } from 'node:test'
import { MongoClient, Long } from 'mongodb'
import { MongoDB } from '../dist/index.js'
import { addIndex, copyTable, select, store, table } from '../dist/indexes/indexes.js'
import { startServer } from '../dist/server.js'

const fixture = () => Array.from({ length: 4 }, (_, i) => ({ _id: i + 1, n: (i + 1) * 10 }))
const ids = (rows) => rows.map((row) => row._id)
const divide = { $divide: [1, { $subtract: ['$n', 30] }] }

test('a find examines only the requested records and seeks past consumed keys after writes', () => {
  const data = table()
  addIndex(data, { n: 1 })
  for (let i = 0; i < 1024; i++) store(data, { _id: i, n: Math.floor(i / 4) })
  for (const direction of [1, -1]) {
    const options = { hint: 'n_1', sort: { n: direction } }
    const { scan, plan, rows } = select(data, {}, options, {}, options, true)
    assert.deepEqual(rows, [])
    assert.equal(plan.totalKeysExamined, 0)
    assert.equal(plan.totalDocsExamined, 0)
    for (let i = 0; i < 513; i++) assert.equal(scan.next()._id, direction === 1 ? i : 1023 - i)
    scan.suspend()
    const changed = copyTable(data)
    store(changed, { _id: 2000, n: 0 })
    scan.refresh(changed)
    assert.equal(scan.next()._id, direction === 1 ? 513 : 510)
    assert.equal(plan.totalDocsExamined, 514)
    assert.equal(plan.totalKeysExamined, 514)
  }
  const options = { hint: 'n_1', projection: { _id: 0, n: 1 }, skip: 12 }
  const { scan, plan } = select(data, {}, options, {}, options, true)
  assert.deepEqual(scan.next(), { n: 3 })
  assert.equal(plan.totalDocsExamined, 0)
  assert.equal(plan.totalKeysExamined, 13)
  const natural = select(data, {}, {}, {}, {}, true)
  assert.equal(natural.scan.next()._id, 0)
  assert.equal(natural.plan.totalDocsExamined, 1)
})

test('embedded cursors keep their snapshot across peeks, writes and index replacement', async (t) => {
  const db = MongoDB.memory()
  t.after(() => db.close())
  const c = db.collection('items')
  await c.insertMany(fixture())
  await c.createIndex({ n: 1 })
  const cur = c.find().hint('n_1').skip(1).limit(2).showRecordId()
  assert(await cur.hasNext())
  assert(await cur.hasNext())
  await c.deleteOne({ _id: 2 })
  await c.updateOne({ _id: 3 }, { $set: { n: 1 } })
  await c.dropIndex('n_1')
  await c.createIndex({ n: 1 })
  const first = await cur.tryNext()
  assert.equal(first._id, 2)
  assert.equal(Number(first.$recordId), 2)
  first.n = 0
  assert.equal((await cur.next()).n, 30)
  assert.equal(await cur.next(), null)
  assert.equal(await cur.hasNext(), false)
  cur.rewind()
  assert.deepEqual(ids(await cur.toArray()), [1, 4])
  await cur.close()
  assert.equal(await cur.next(), null)
})

test('matches and projections run only when a cursor reaches the document', async (t) => {
  const db = MongoDB.memory()
  t.after(() => db.close())
  const c = db.collection('items')
  await c.insertMany(fixture())
  for (const cursor of [
    c.find({ $expr: divide }),
    c.find().project({ v: divide }),
    c.find().sort({ n: 1 }).project({ v: divide }),
  ]) {
    assert.equal((await cursor.next())._id, 1)
    assert(await cursor.hasNext())
    assert.equal((await cursor.next())._id, 2)
    await assert.rejects(cursor.hasNext(), { code: 2 })
    assert.equal(await cursor.next(), null)
    cursor.rewind()
    for await (const row of cursor) {
      assert.equal(row._id, 1)
      break
    }
    assert(cursor.closed)
  }
  assert.deepEqual(ids(await c.find({ $expr: divide }).limit(2).toArray()), [1, 2])
})

async function wire(t) {
  const server = await startServer({ transactions: true })
  const client = new MongoClient(server.uri)
  const session = client.startSession()
  t.after(async () => {
    await session.endSession()
    await client.close()
    await server.close()
  })
  const db = client.db(),
    c = db.collection('items')
  await c.insertMany(fixture())
  await c.createIndex({ n: 1 })
  const raw = async (cmd, s = session) =>
    (await db.command(cmd, { session: s, promoteLongs: false })).cursor
  const open = (opts = {}) => raw({ find: 'items', batchSize: 2, ...opts })
  const more = (cursor, opts = {}, s = session) =>
    raw({ getMore: cursor.id, collection: 'items', ...opts }, s)
  return { client, session, c, open, more }
}

test('live scans resume by record or key, while snapshot reads and blocking sorts keep old values', async (t) => {
  const { c, open, more } = await wire(t)
  const natural = await open(),
    backwards = await open({ sort: { $natural: -1 } }),
    ordered = await open({ sort: { n: 1 } }),
    reverse = await open({ sort: { n: -1 } })
  const pinned = await open({ readConcern: { level: 'snapshot' } })
  const blocking = await open({ sort: { n: 1 }, hint: { $natural: 1 } })
  const zero = await open({ batchSize: 0, sort: { n: 1 }, hint: { $natural: 1 } })
  await c.updateOne({ _id: 1 }, { $set: { n: 51 } })
  await c.updateOne({ _id: 3 }, { $set: { n: 33 } })
  await c.deleteOne({ _id: 4 })
  await c.insertMany([
    { _id: 5, n: 5 },
    { _id: 6, n: 25 },
    { _id: 7, n: 55 },
  ])
  assert.deepEqual(ids((await more(natural)).nextBatch), [3, 5, 6, 7])
  assert.deepEqual((await more(backwards)).nextBatch, [
    { _id: 2, n: 20 },
    { _id: 1, n: 51 },
  ])
  assert.deepEqual(ids((await more(ordered)).nextBatch), [6, 3, 1, 7])
  assert.deepEqual(ids((await more(reverse)).nextBatch), [6, 2, 5])
  for (const cur of [pinned, blocking])
    assert.deepEqual((await more(cur)).nextBatch, fixture().slice(2))
  assert.deepEqual(ids((await more(zero)).nextBatch), [5, 2, 6, 3, 1, 7])
})

test('getMore preserves equal-key ordering and multikey deduplication when buckets change', async (t) => {
  const { c, open, more } = await wire(t)
  await c.updateMany({}, { $set: { n: 7 } })
  const forward = await open({ hint: 'n_1', filter: { n: 7 } }),
    reverse = await open({ hint: 'n_1', sort: { n: -1 } })
  await c.deleteMany({ _id: { $in: [2, 3] } })
  await c.insertOne({ _id: 5, n: 7 })
  assert.deepEqual(ids((await more(forward)).nextBatch), [4, 5])
  assert.deepEqual(ids((await more(reverse)).nextBatch), [1])
  await c.updateOne({ _id: 1 }, { $set: { n: [1, 3, 8] } })
  const multi = await open({ hint: 'n_1', batchSize: 1 })
  assert.deepEqual(ids(multi.firstBatch), [1])
  await c.insertOne({ _id: 6, n: [2, 4, 9] })
  assert.deepEqual(ids((await more(multi)).nextBatch), [6, 4, 5])
})

test('full batches, direct id lookups, limits, zero sizes and singleBatch close at the right boundary', async (t) => {
  const { open, more } = await wire(t)
  const full = await open({ batchSize: 4 })
  assert(Long.isLong(full.id) && !full.id.isZero())
  const end = await more(full)
  assert(end.id.isZero())
  assert.deepEqual(end.nextBatch, [])
  await assert.rejects(more(full), { code: 43 })
  for (const opts of [
    { limit: 2 },
    { singleBatch: true },
    { batchSize: 0, singleBatch: true },
    { filter: { _id: 2 }, batchSize: 1 },
    { find: 'missing', batchSize: 0 },
    { filter: { n: { $in: [] } }, batchSize: 0 },
  ])
    assert((await open(opts)).id.isZero())
  const zero = await open({ batchSize: 0, limit: 2, skip: 1 })
  assert.deepEqual(zero.firstBatch, [])
  const page = await more(zero, { batchSize: 2 })
  assert.deepEqual(ids(page.nextBatch), [2, 3])
  assert(page.id.isZero())
})

test('getMore rejects invalid commands without consuming rows and retires a failed execution', async (t) => {
  const { client, open, more } = await wire(t)
  const cursor = await open({ batchSize: 1 })
  for (const [opts, code] of [
    [{ batchSize: '1' }, 14],
    [{ batchSize: -1 }, 2],
    [{ collection: 'other' }, 13],
    [{ maxTimeMS: 1 }, 2],
    [{ extra: 1 }, 40415],
    [{ getMore: 1 }, 14],
  ])
    await assert.rejects(more(cursor, opts), { code })
  await client.withSession((s) => assert.rejects(more(cursor, {}, s), { code: 50738 }))
  assert.deepEqual(ids((await more(cursor, { batchSize: 0 })).nextBatch), [2, 3, 4])
  for (const opts of [{ projection: { v: divide } }, { filter: { $expr: divide } }]) {
    const bad = await open(opts)
    assert.deepEqual(ids(bad.firstBatch), [1, 2])
    await assert.rejects(more(bad), { code: 2 })
    await assert.rejects(more(bad), { code: 43 })
  }
  await assert.rejects(open({ batchSize: 0, projection: { v: { $divide: [1, 0] } } }), { code: 2 })
})

test('a transaction cursor reads the transaction snapshot across external writes', async (t) => {
  const { session, c, open, more } = await wire(t)
  session.startTransaction({ readConcern: { level: 'snapshot' } })
  const page = await open({ hint: 'n_1' })
  await c.deleteOne({ _id: 3 })
  await c.insertOne({ _id: 5, n: 50 })
  assert.deepEqual(ids((await more(page)).nextBatch), [3, 4])
  await session.commitTransaction()
  assert.deepEqual(ids(await c.find().toArray()), [1, 2, 4, 5])
})

test('transaction batches follow their own writes while excluding concurrent inserts', async (t) => {
  const { session, c, open, more } = await wire(t)
  session.startTransaction({ readConcern: { level: 'snapshot' } })
  const page = await open({ hint: 'n_1' })
  await c.updateOne({ _id: 1 }, { $set: { n: 51 } }, { session })
  await c.deleteOne({ _id: 3 }, { session })
  await c.insertOne({ _id: 5, n: 50 }, { session })
  await c.insertOne({ _id: 6, n: 60 })
  assert.deepEqual(ids((await more(page)).nextBatch), [4, 5, 1])
  await session.abortTransaction()
  assert.deepEqual(ids(await c.find().toArray()), [1, 2, 3, 4, 6])
})

const points = { a: { $in: [1, 2] } }
const either = { $or: [{ a: 1 }, { b: 1 }] }
const byScore = { s: 1 }
const branches = () =>
  Array.from({ length: 6 }, (_, i) => ({
    _id: i + 1,
    a: 1 + (i % 2),
    b: i % 2,
    s: (i + 1) * 10,
    z: 0,
  }))
async function createBranches(c) {
  await c.deleteMany({})
  await c.insertMany(branches())
  await c.createIndex({ a: 1, s: 1 })
  await c.createIndex({ b: 1, s: 1 })
}

test('a sorted merge reads one key per branch and fetches only the requested rows', () => {
  const data = table()
  addIndex(data, { a: 1, s: 1 })
  addIndex(data, { b: 1, s: 1 })
  for (const doc of branches()) store(data, doc)
  const options = { sort: byScore }
  const { plan, scan, rows } = select(data, either, options, {}, options, true)
  assert.equal(plan.stage, 'SORT_MERGE')
  assert.deepEqual(rows, [])
  assert.equal(plan.totalKeysExamined, 0)
  assert.equal(scan.next()._id, 1)
  assert.equal(plan.totalDocsExamined, 1)
  assert.deepEqual(
    plan.inputStages.map((p) => p.totalKeysExamined),
    [1, 1],
  )
  assert.equal(scan.next()._id, 2)
  assert.equal(plan.totalKeysExamined, 3)
  assert.equal(plan.totalDocsExamined, 2)
  const unordered = select(data, either, {}, {}, {}, true)
  assert.equal(unordered.scan.next()._id, 1)
  assert.deepEqual(
    unordered.plan.inputStages.map((p) => p.totalKeysExamined),
    [1, 0],
  )
  const page = { sort: byScore, skip: 2, projection: { _id: 0, s: 1 } }
  const covered = select(data, points, page, {}, page, true)
  assert.deepEqual(covered.scan.next(), { s: 30 })
  assert.equal(covered.plan.totalDocsExamined, 0)
  assert.equal(covered.plan.totalKeysExamined, 4)
})

test('embedded multi-index cursors preserve unopened branches until rewind', async (t) => {
  const db = MongoDB.memory()
  t.after(() => db.close())
  const c = db.collection('items')
  await createBranches(c)
  const ordered = c.find(either).sort(byScore)
  const natural = c.find(either)
  for (const cursor of [ordered, natural]) {
    assert(await cursor.hasNext())
    assert.equal((await cursor.next())._id, 1)
  }
  await c.deleteOne({ _id: 2 })
  await c.insertOne({ _id: 7, a: 2, b: 1, s: 15 })
  assert.deepEqual(ids(await ordered.toArray()), [2, 3, 4, 5, 6])
  assert.deepEqual(ids(await natural.toArray()), [3, 5, 2, 4, 6])
  ordered.rewind()
  assert.deepEqual(ids(await ordered.toArray()), [1, 7, 3, 4, 5, 6])
})

test('a queued key is rechecked on fetch while covered keys and prefetched rows keep their values', async (t) => {
  const { c, open, more } = await wire(t)
  await createBranches(c)
  const page = (filter) => open({ filter, sort: byScore, batchSize: 1 })
  const ranges = await page(points)
  const union = await page(either)
  const fetched = await page({
    $or: [
      { a: 1, z: 0 },
      { b: 1, z: 0 },
    ],
  })
  const covered = await open({
    filter: points,
    sort: byScore,
    batchSize: 1,
    projection: { s: 1, _id: 0 },
  })
  await c.updateOne({ _id: 2 }, { $set: { s: 45, z: 1 } })
  assert.deepEqual(ids((await more(ranges)).nextBatch), [3, 4, 2, 5, 6])
  assert.deepEqual(ids((await more(union)).nextBatch), [3, 4, 5, 6])
  assert.deepEqual((await more(fetched)).nextBatch, branches().slice(1))
  assert.deepEqual(
    (await more(covered)).nextBatch.map((r) => r.s),
    [20, 30, 40, 45, 50, 60],
  )
})

test('a sorted branch resumes after its own reserved key and a later OR branch opens on demand', async (t) => {
  const { c, open, more } = await wire(t)
  await createBranches(c)
  const sorted = await open({ filter: either, sort: byScore, batchSize: 1 })
  const sequential = await open({ filter: either, batchSize: 1 })
  await c.insertMany([
    { _id: 7, a: 1, b: 0, s: 15 },
    { _id: 8, a: 2, b: 1, s: 17 },
    { _id: 9, a: 2, b: 1, s: 53 },
  ])
  assert.deepEqual(ids((await more(sorted)).nextBatch), [7, 2, 3, 4, 5, 9, 6])
  assert.deepEqual(ids((await more(sequential)).nextBatch), [7, 3, 5, 8, 2, 4, 9, 6])
})

test('OR predicates run before deduplication and pagination can skip before a fetch', async (t) => {
  const { c } = await wire(t)
  await createBranches(c)
  await c.updateOne({ _id: 1 }, { $set: { b: 1, z: 1 } })
  const query = { $or: [{ a: 1, z: 0 }, { b: 1 }] }
  assert.deepEqual(ids(await c.find(query).batchSize(1).toArray()), [3, 5, 1, 2, 4, 6])
  const plan = (await c.find(either).skip(2).limit(2).explain('executionStats')).executionStats
  assert.equal(plan.totalDocsExamined, 2)
  assert.equal(plan.totalKeysExamined, 5)
  const stages = plan.executionStages.inputStage.inputStage.inputStage
  assert.equal(stages.stage, 'SKIP')
  assert.equal(stages.inputStage.dupsDropped, 1)
  assert.equal(stages.inputStage.nReturned, 4)
})

test('dropping an unopened branch index kills the cursor even after a same-name rebuild', async (t) => {
  const { c, open, more } = await wire(t)
  await createBranches(c)
  const page = await open({ filter: either, batchSize: 1 })
  await c.dropIndex('b_1_s_1')
  await c.createIndex({ b: 1, s: 1 })
  await assert.rejects(more(page), { code: 175, codeName: 'QueryPlanKilled' })
  await assert.rejects(more(page), { code: 43 })
})

test('equal sort keys use index catalog order for both spellings of an OR', async (t) => {
  const db = MongoDB.memory()
  t.after(() => db.close())
  const c = db.collection('items')
  await c.insertMany([
    { _id: 1, a: 1, s: 1 },
    { _id: 2, b: 1, s: 1 },
  ])
  await c.createIndex({ b: 1, s: 1 })
  await c.createIndex({ a: 1, s: 1 })
  for (const filter of [either, { $or: [{ b: 1 }, { a: 1 }] }]) {
    assert.deepEqual(ids(await c.find(filter).toArray()), [2, 1])
    assert.deepEqual(ids(await c.find(filter).sort(byScore).toArray()), [2, 1])
  }
})
