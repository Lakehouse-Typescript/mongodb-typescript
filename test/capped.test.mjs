import { test } from 'node:test'
import assert from 'node:assert/strict'
import { mkdtemp, rm } from 'node:fs/promises'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
import { setTimeout as sleep } from 'node:timers/promises'
import 'fake-indexeddb/auto'
import { MongoClient } from 'mongodb'
import { MongoDB, Long, Decimal128, calculateObjectSize } from '../dist/index.js'
import { startServer } from '../dist/server.js'

const cap = { capped: true, size: 1024, max: 3 }
const row = (i) => ({ _id: i, x: i })
const ids = async (c) => (await c.find().toArray()).map((d) => d._id)
const tail = { tailable: true }
function memory(t) {
  const db = MongoDB.memory({ ttlMonitorIntervalMS: 0 })
  t.after(() => db.close())
  return db
}

test('capped options distinguish size, count, types and modification limits', async (t) => {
  const db = memory(t)
  for (const [options, code] of [
    [{ size: 10 }, 72],
    [{ capped: true }, 72],
    [{ ...cap, size: 0 }, 2],
    [{ ...cap, max: 2 ** 31 }, 2],
    [{ ...cap, size: 2 ** 51 }, 2],
    [{ ...cap, size: '20' }, 14],
    [{ ...cap, timeseries: { timeField: 'at' } }, 72],
  ])
    await assert.rejects(db.createCollection('log', options), { code })
  const c = await db.createCollection('log', { ...cap, max: 0, size: Long.fromNumber(2 ** 40) })
  assert.equal(await c.isCapped(), true)
  assert.equal(Number((await c.options()).size), 2 ** 40)
  assert.equal((await c.options()).max, 2147483647)
  await db.modifyCollection('log', { cappedSize: Decimal128.fromString('21.7'), cappedMax: 2.8 })
  assert.deepEqual(await c.options(), { capped: true, size: 22, max: 2 })
  await assert.rejects(db.modifyCollection('log', { max: 4 }), { code: 40415 })
  await db.createCollection('plain')
  await assert.rejects(db.modifyCollection('plain', { cappedMax: 1 }), { code: 72 })
})

test('rollover uses serialized bytes after updates, preserves the newest row and maintains indexes', async (t) => {
  const db = memory(t),
    c = await db.createCollection('log', { capped: true, size: 42 })
  await c.createIndex({ x: 1 }, { unique: true })
  await c.insertMany([0, 1, 2].map(row))
  assert.deepEqual(await ids(c), [1, 2])
  await assert.rejects(c.insertOne({ _id: 3, x: 1 }), { code: 11000 })
  assert.deepEqual(await ids(c), [1, 2])
  await c.updateOne({ _id: 2 }, { $set: { s: '🍵'.repeat(40) } })
  const size = (await c.find().toArray()).reduce((n, d) => n + calculateObjectSize(d), 0)
  assert.equal((await c.stats()).size, size)
  assert.equal(await c.countDocuments(), 2)
  await c.insertOne(row(3))
  assert.deepEqual(await ids(c), [3])
  await c.insertOne({ _id: 2, x: 1, s: 'a'.repeat(80) })
  assert.deepEqual(await ids(c), [2])
  await c.deleteOne({ x: 1 })
  assert.equal((await c.stats()).size, 0)
  assert.equal((await c.validate()).valid, true)
})

test('partial batches, validation, $merge and pre-images share the rollover path', async (t) => {
  const db = memory(t),
    c = await db.createCollection('log', {
      ...cap,
      max: 2,
      validator: { x: { $gte: 0 } },
      changeStreamPreAndPostImages: { enabled: true },
    })
  const watch = c.watch([], { fullDocumentBeforeChange: 'whenAvailable' })
  t.after(() => watch.close())
  await watch.tryNext()
  await assert.rejects(c.insertMany([0, 1, -1, 1, 2].map(row), { ordered: false }), (e) => {
    assert.deepEqual(
      e.writeErrors.map((x) => x.code),
      [121, 11000],
    )
    assert.equal(e.result.insertedCount, 3)
    return true
  })
  const events = []
  for (let i = 0; i < 4; i++) events.push(await watch.tryNext())
  assert.deepEqual(
    events.map((e) => e.operationType),
    ['insert', 'insert', 'insert', 'delete'],
  )
  assert.deepEqual(events[3].fullDocumentBeforeChange, row(0))
  await db.aggregate([{ $documents: [row(3)] }, { $merge: 'log' }]).toArray()
  await assert.rejects(db.aggregate([{ $documents: [row(5)] }, { $out: 'log' }]).toArray(), {
    code: 17152,
  })
  assert.deepEqual(await ids(c), [2, 3])
})

for (const storage of ['file', 'indexedDB'])
  test(storage + ' snapshots preserve pending downsizing and record order', async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'cap-'))
    t.after(() => rm(dir, { force: true, recursive: true }))
    const options = storage === 'file' ? { path: join(dir, 'db') } : { indexedDB: dir }
    let db = await MongoDB.open(options)
    t.after(() => db.close())
    const c = await db.createCollection('log', cap)
    await c.insertMany([0, 1, 2, 3].map(row))
    await db.modifyCollection('log', { cappedSize: 42, cappedMax: 1 })
    await db.close()
    db = await MongoDB.open(options)
    const reopened = db.collection('log')
    assert.deepEqual(await ids(reopened), [1, 2, 3])
    assert.equal((await reopened.stats()).size, 63)
    await reopened.insertOne(row(4))
    assert.deepEqual(await ids(reopened), [4])
    assert.equal((await reopened.stats()).size, 21)
  })

test('cloning and converting rebuild capped storage with the original validator', async (t) => {
  const db = memory(t),
    c = await db.createCollection('log', { validator: { x: { $gt: -1 } } })
  await c.createIndex({ x: 1 })
  await c.insertMany([0, 1, 2].map(row))
  const copy = await db.cloneCollectionAsCapped('log', 'copy', 42)
  assert.deepEqual(await ids(copy), [1, 2])
  assert.deepEqual(await ids(c), [0, 1, 2])
  await assert.rejects(db.cloneCollectionAsCapped('log', 'copy', 42), { code: 48 })
  await db.convertToCapped('log', 21)
  assert.deepEqual(await ids(c), [2])
  assert.deepEqual(
    (await c.indexes()).map((i) => i.name),
    ['_id_'],
  )
  await assert.rejects(c.insertOne(row(-2)), { code: 121 })
})

test('transaction snapshots allow capped reads and reject writes and live scans', async (t) => {
  const db = memory(t),
    c = await db.createCollection('log', cap)
  await c.insertOne(row(1))
  await db.transaction(async (tx) => {
    const log = tx.collection('log')
    assert.deepEqual(await log.findOne(), row(1))
    await assert.rejects(log.insertOne(row(2)), { code: 263 })
    await assert.rejects(log.updateMany({ x: -1 }, { $set: { x: 3 } }), { code: 263 })
    await assert.rejects(log.deleteMany({}), { code: 20 })
    await assert.rejects(log.find({}, tail).tryNext(), { code: 72 })
  })
  assert.deepEqual(await ids(c), [1])
})

test(
  'a tail waits for matching records, supports lookahead, rewind and cancellation',
  { timeout: 4000 },
  async (t) => {
    const db = memory(t),
      c = await db.createCollection('log', { ...cap, max: 10 })
    await c.insertOne(row(0))
    const cursor = c
      .find({ x: { $gt: 0 } }, tail)
      .batchSize(1)
      .skip(1)
      .project({ x: 1, _id: 0 })
    assert.equal(await cursor.tryNext(), null)
    const waiting = cursor.hasNext()
    await c.insertOne(row(-1))
    await c.insertMany([row(1), row(2)])
    assert.equal(await waiting, true)
    assert.deepEqual(await cursor.next(), { x: 2 })
    await c.updateOne({ _id: 2 }, { $inc: { x: 1 } })
    assert.equal(await cursor.tryNext(), null)
    const pending = cursor.next()
    await sleep(5)
    await cursor.close()
    assert.equal(await pending, null)
    cursor.rewind()
    for await (const d of cursor) {
      assert.deepEqual(d, { x: 3 })
      break
    }
    assert.equal(cursor.closed, true)
  },
)

test('tail positions survive filtered appends and detect reuse, rollover, rename and drop', async (t) => {
  const db = memory(t),
    c = await db.createCollection('log', cap)
  const empty = c.find({}, tail)
  assert.equal(await empty.next(), null)
  assert.equal(empty.closed, true)
  await c.insertMany([0, 1, 2].map(row))
  const partial = c.find({}, tail).batchSize(1),
    filtered = c.find({ x: 4 }, tail)
  assert.deepEqual(await partial.next(), row(0))
  assert.equal(await filtered.tryNext(), null)
  await c.insertOne(row(3))
  await assert.rejects(partial.tryNext(), { code: 136 })
  assert.equal(partial.closed, true)
  await c.insertOne(row(4))
  assert.deepEqual(await filtered.tryNext(), row(4))
  await c.deleteOne({ _id: 4 })
  await c.insertOne(row(4))
  await assert.rejects(filtered.tryNext(), { code: 136 })
  const live = c.find({ x: 111 }, tail)
  await live.tryNext()
  const renamed = await c.rename('recent')
  await assert.rejects(live.next(), { code: 175 })
  const another = renamed.find({ x: 111 }, tail)
  await another.tryNext()
  await renamed.drop()
  await db.createCollection('recent', cap)
  await assert.rejects(another.tryNext(), { code: 175 })
})

test(
  'awaitData timeout, database closure and failed durability cleanly release waiters',
  { timeout: 5000 },
  async (t) => {
    let reject = false
    const db = await MongoDB.open({
      storage: {
        async load() {},
        async save() {
          if (reject) throw Error('storage unavailable')
        },
      },
    })
    t.after(() => db.close())
    const c = await db.createCollection('log', cap)
    await c.insertOne(row(0))
    const cursor = c.find({ x: 1 }, { ...tail, awaitData: true, maxAwaitTimeMS: 15 })
    assert.equal(await cursor.tryNext(), null)
    reject = true
    await assert.rejects(c.insertOne(row(1)), /storage unavailable/)
    assert.equal(await cursor.tryNext(), null)
    reject = false
    const pending = cursor.next()
    await c.insertOne(row(1))
    assert.deepEqual(await pending, row(1))
    const stop = assert.rejects(cursor.next(), { code: 91 })
    await sleep(5)
    await db.close()
    await stop
  },
)

async function wire(t) {
  const server = await startServer({ transactions: true, ttlMonitorIntervalMS: 0 })
  const client = new MongoClient(server.uri, { retryWrites: false, monitorCommands: true })
  t.after(async () => {
    await client.close()
    await server.close()
  })
  const db = client.db('ref'),
    c = await db.createCollection('log', cap)
  await c.insertMany([0, 1, 2].map(row))
  return { client, db, c }
}

test(
  'the official driver tails across small batches, empty polls and appends',
  { timeout: 5000 },
  async (t) => {
    const { db, c } = await wire(t)
    assert.equal(await c.isCapped(), true)
    const cursor = c.find({}, { ...tail, awaitData: true, maxAwaitTimeMS: 20, batchSize: 2 })
    for (let i = 0; i < 3; i++) assert.deepEqual(await cursor.next(), row(i))
    assert.equal(await cursor.tryNext(), null)
    const next = cursor.next()
    await c.insertOne(row(3))
    assert.deepEqual(await next, row(3))
    await cursor.close()
    const raw = async (options) => (await db.command({ find: 'log', ...tail, ...options })).cursor
    const cur = await raw({ batchSize: 1 })
    await c.insertOne(row(4))
    const more = { getMore: cur.id, collection: 'log' }
    await assert.rejects(db.command(more), { code: 136 })
    await assert.rejects(db.command(more), { code: 43 })
    const another = await raw({ batchSize: 0 })
    await assert.rejects(db.command({ getMore: another.id, collection: 'wrong' }), { code: 43 })
    await assert.rejects(db.command({ getMore: another.id, collection: 'log', maxTimeMS: 1 }), {
      code: 2,
    })
    assert.deepEqual(
      (await db.command({ getMore: another.id, collection: 'log' })).cursor.nextBatch,
      [2, 3, 4].map(row),
    )
    assert.equal(
      (await db.command({ killCursors: 'log', cursors: [another.id] })).cursorsKilled.length,
      1,
    )
  },
)
test(
  'a pending getMore releases on kill and rejects overlapping reads',
  { timeout: 5000 },
  async (t) => {
    const { db, client } = await wire(t)
    const { cursor } = await db.command({ find: 'log', ...tail, awaitData: true })
    const more = { getMore: cursor.id, collection: 'log', maxTimeMS: 60000 }
    const started = new Promise((resolve) => client.once('commandStarted', resolve))
    const pending = assert.rejects(db.command(more), { code: 237 })
    await started
    await sleep(10)
    await assert.rejects(db.command(more), { code: 143 })
    const killed = await db.command({ killCursors: 'log', cursors: [cursor.id] })
    assert.equal(killed.cursorsKilled.length, 1)
    await pending
    await assert.rejects(db.command(more), { code: 43 })
  },
)

test(
  'a limited embedded tail finishes after the last buffered document and explains its natural scan',
  { timeout: 2000 },
  async (t) => {
    const db = memory(t),
      c = await db.createCollection('log', cap)
    await c.insertMany([0, 1, 2].map(row))
    await c.createIndex({ x: 1 })
    const cursor = c.find({ x: { $gte: 1 } }, { ...tail, limit: 2, batchSize: 1 })
    const plan = await cursor.explain('executionStats')
    assert.equal(plan.stage, 'COLLSCAN')
    assert.equal(plan.totalDocsExamined, 3)
    assert.equal(plan.nReturned, 2)
    assert.deepEqual(await cursor.toArray(), [row(1), row(2)])
    assert.equal(cursor.closed, true)
    await assert.rejects(c.find({}, tail).sort({ x: 1 }).explain(), { code: 2 })
    assert.equal((await db.collection('absent').find({}, tail).explain()).stage, 'EOF')
  },
)

test('transactional capped creation commits or rolls back as a single catalog change', async (t) => {
  const { db, client } = await wire(t)
  const session = client.startSession()
  try {
    session.startTransaction()
    await db.createCollection('other', { ...cap, session })
    await session.abortTransaction()
    assert.equal(await db.listCollections({ name: 'other' }).next(), null)
    session.startTransaction()
    await db.createCollection('other', { ...cap, session })
    await session.commitTransaction()
    assert.deepEqual(await db.collection('other').options(), cap)
    session.startTransaction()
    await assert.rejects(
      db
        .collection('other')
        .find({}, { ...tail, session })
        .tryNext(),
      { code: 72 },
    )
    await session.abortTransaction()
  } finally {
    await session.endSession()
  }
})
