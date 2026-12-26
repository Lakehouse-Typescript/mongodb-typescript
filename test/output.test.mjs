import test from 'node:test'
import assert from 'node:assert/strict'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { MongoClient } from 'mongodb'
import { EmbeddedClient, MongoDB, ObjectId } from '../dist/index.js'
import { startServer } from '../dist/server.js'

const write = (db, rows, stage, options) =>
  db.aggregate([{ $documents: rows }, stage], options).toArray()
const merge = (opts = {}) => ({ $merge: { into: 'totals', ...opts } })
const rows = [
  { _id: 1, k: 'a', n: 1 },
  { _id: 2, k: 'b', n: 2 },
  { _id: 3, k: 'c', n: 3 },
]
async function drain(stream) {
  const events = []
  while (!stream.closed) {
    const event = await stream.tryNext()
    if (!event) break
    events.push(event)
  }
  return events
}

test('$merge commits other unordered writes, persists them and reports the first error', async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'mdb-merge-'))
  const path = join(dir, 'db')
  t.after(() => rm(dir, { recursive: true, force: true }))
  const db = await MongoDB.open(path)
  const totals = db.collection('totals')
  await totals.insertOne({ _id: 2, k: 'before' })
  const stream = totals.watch()
  const token = stream.resumeToken
  await assert.rejects(write(db, rows, merge({ whenMatched: 'fail' })), { code: 11000 })
  assert.deepEqual(
    (await drain(stream)).map((e) => e.documentKey._id),
    [1, 3],
  )
  await db.close()
  const reopened = await MongoDB.open(path)
  try {
    const c = reopened.collection('totals')
    assert.deepEqual(await c.find().sort({ _id: 1 }).toArray(), [
      rows[0],
      { _id: 2, k: 'before' },
      rows[2],
    ])
    const replay = c.watch([], { resumeAfter: token })
    assert.deepEqual(
      (await drain(replay)).map((e) => e.documentKey._id),
      [1, 3],
    )
    await assert.rejects(
      write(reopened, [{ _id: 4 }, rows[1]], merge({ whenNotMatched: 'fail' })),
      { code: 13113 },
    )
    assert.deepEqual(await c.findOne({ _id: 2 }), rows[1])
    assert.equal(await c.findOne({ _id: 4 }), null)
  } finally {
    await reopened.close()
  }
})

test('$merge prepares every key and let expression before dispatching a batch', async () => {
  const db = MongoDB.memory()
  const c = db.collection('totals')
  await c.createIndex({ 'product.sku': -1, k: 1 }, { unique: true, hidden: true })
  const good = { _id: 1, k: 'a', product: { sku: 4 } }
  const stage = merge({ on: ['k', 'product.sku'] })
  for (const [product, code] of [
    [{}, 51132],
    [{ sku: null }, 51132],
    [{ sku: [] }, 51185],
    [[{ sku: 3 }], 51132],
  ]) {
    await assert.rejects(write(db, [good, { _id: 2, k: 'b', product }], stage), { code })
    assert.equal(await c.countDocuments(), 0)
  }
  await assert.rejects(
    write(
      db,
      rows,
      merge({ whenMatched: [], let: { x: { $divide: [1, { $subtract: ['$n', 2] }] } } }),
    ),
    { code: 2 },
  )
  assert.equal(await c.countDocuments(), 0)
  await write(db, [good], stage)
  await write(db, [{ k: 'a', product: { sku: 4 }, delta: 7 }], stage)
  assert.deepEqual(await c.findOne(), { ...good, delta: 7 })
  await assert.rejects(write(db, [], merge({ on: 'k' })), { code: 51183 })
  await db.close()
})

test('$merge binds incoming rows independently from the existing document and command variables', async () => {
  const db = MongoDB.memory()
  const c = db.collection('totals')
  await c.insertOne({ _id: 2, n: 30 })
  const stage = merge({
    let: { delta: { $multiply: ['$n', '$$scale'] } },
    whenMatched: [
      { $set: { n: { $add: ['$n', '$$delta'] }, incoming: '$$new.n', previous: '$$ROOT.n' } },
      { $set: { double: { $multiply: [2, '$n'] } } },
    ],
  })
  await write(db, rows, stage, { let: { scale: 4 } })
  assert.deepEqual(await c.findOne({ _id: 2 }), {
    _id: 2,
    n: 38,
    incoming: 2,
    previous: 30,
    double: 76,
  })
  assert.deepEqual(await c.findOne({ _id: 1 }), rows[0])
  await assert.rejects(
    write(db, rows, merge({ ...stage.$merge, whenNotMatched: 'discard' }), { let: { scale: 4 } }),
    { code: 17276 },
  )
  await assert.rejects(write(db, [], merge({ let: { new: '$n' }, whenMatched: [] })), {
    code: 51273,
  })
  await write(db, [{ k: 'generated' }], merge())
  assert((await c.findOne({ k: 'generated' }))._id instanceof ObjectId)
  await db.close()
})

test('$out keeps validation and indexes, exposes temporary writes and invalidates on replacement', async () => {
  const db = MongoDB.memory()
  const c = await db.createCollection('totals', { validator: { n: { $gt: 0 } } })
  await c.createIndex({ k: 1 }, { unique: true })
  await c.createIndex({ n: -1 }, { hidden: true })
  const indexes = await c.indexes()
  await c.insertOne({ _id: 0, k: 'zero', n: 1 })
  const stream = c.watch([], { showExpandedEvents: true })
  const all = db.watch([], { showExpandedEvents: true })
  await assert.rejects(write(db, [...rows, { _id: 4, k: 'a', n: 4 }], { $out: 'totals' }), {
    code: 11000,
  })
  assert.deepEqual(await c.find().toArray(), [{ _id: 0, k: 'zero', n: 1 }])
  assert.equal(await stream.tryNext(), null)
  const failure = await drain(all)
  assert.deepEqual(
    failure.map((e) => e.operationType),
    ['create', 'createIndexes', 'insert', 'insert', 'insert', 'drop'],
  )
  assert(failure.every((e) => e.ns.coll.startsWith('tmp.agg_out.')))
  assert.equal(failure[0].operationDescription.temp, true)
  await write(db, rows, { $out: 'totals' })
  const [rename, invalidate] = await drain(stream)
  assert.equal(rename.operationType, 'rename')
  assert.deepEqual(rename.to, { db: 'test', coll: 'totals' })
  assert.notEqual(String(rename.collectionUUID), String(rename.operationDescription.dropTarget))
  assert.equal(invalidate.operationType, 'invalidate')
  assert(stream.closed)
  assert.deepEqual(await c.indexes(), indexes)
  assert.deepEqual(await c.find().toArray(), rows)
  await assert.rejects(c.insertOne({ _id: 4, k: 'a', n: 4 }), { code: 11000 })
  await assert.rejects(c.insertOne({ _id: 4, k: 'd', n: 0 }), { code: 121 })
  assert.deepEqual(
    (await db.listCollections().toArray()).map((info) => info.name),
    ['totals'],
  )
  await db.close()
})

test('output planning, empty inputs, views and transaction boundaries', async () => {
  const db = MongoDB.memory()
  const c = db.collection('totals')
  const stream = db.watch([], { showExpandedEvents: true })
  await write(db, [], merge())
  await write(db, rows, merge({ whenNotMatched: 'discard' }))
  await assert.rejects(write(db, rows, merge({ whenNotMatched: 'fail' })), { code: 13113 })
  await assert.rejects(db.aggregate([{ $documents: [] }, merge({ on: 'k' })]).explain(), {
    code: 51183,
  })
  for (const stage of [merge(), { $out: 'totals' }]) {
    await db.aggregate([{ $documents: rows }, stage]).explain()
    await assert.rejects(
      db.transaction((tx) => write(tx, rows, stage)),
      { code: 263 },
    )
    await assert.rejects(db.aggregate([{ $documents: rows }, stage, { $limit: 1 }]).toArray(), {
      code: 40601,
    })
  }
  assert.equal(await stream.tryNext(), null)
  assert.deepEqual(await db.listCollections().toArray(), [])
  await write(db, [], { $out: 'totals' })
  assert.equal((await db.listCollections().toArray()).length, 1)
  await c.drop()
  await db.createCollection('totals', { viewOn: 'other', pipeline: [] })
  await write(db, [], merge())
  await assert.rejects(write(db, rows, merge()), { code: 166 })
  await assert.rejects(write(db, [], { $out: 'totals' }), { code: 166 })
  await db.close()
})

test('opposing cross-database writes take independent snapshots and publish to the target database', async () => {
  const client = new EmbeddedClient()
  const a = client.db('a'),
    b = client.db('b')
  await a.collection('in').insertMany(rows)
  await b.collection('in').insertOne({ _id: 4 })
  const events = client.watch()
  await Promise.all([
    a
      .collection('in')
      .aggregate([merge({ into: { db: 'b', coll: 'totals' } })])
      .toArray(),
    b
      .collection('in')
      .aggregate([{ $out: { db: 'a', coll: 'totals' } }])
      .toArray(),
  ])
  assert.deepEqual(await a.collection('totals').find().toArray(), [{ _id: 4 }])
  assert.deepEqual(await b.collection('totals').find().toArray(), rows)
  const changes = await drain(events)
  assert.deepEqual(
    changes.filter((e) => e.ns.coll === 'totals').map((e) => e.ns.db),
    ['b', 'b', 'b'],
  )
  assert.deepEqual(changes.find((e) => e.operationType === 'rename').to, {
    db: 'a',
    coll: 'totals',
  })
  await client.close()
})

test('driver output respects an explicitly mounted database name and transaction restrictions', async () => {
  const embedded = new EmbeddedClient()
  const db = embedded.db('physical')
  const server = await startServer({ db, database: 'mounted', transactions: true })
  const client = new MongoClient(server.uri)
  try {
    const mounted = client.db('mounted')
    const into = { db: 'mounted', coll: 'totals' }
    await write(mounted, rows, { $out: into })
    await write(mounted, [{ _id: 2, n: 10 }], merge({ into }))
    assert.equal((await db.collection('totals').findOne({ _id: 2 })).n, 10)
    await assert.rejects(write(mounted, rows, merge({ into: { db: 'other', coll: 'totals' } })), {
      code: 26,
    })
    assert.equal(await embedded.db('other').collection('totals').countDocuments(), 0)
    for (const stage of [merge(), { $out: 'totals' }]) {
      await client.withSession(async (session) => {
        session.startTransaction()
        await assert.rejects(write(mounted, rows, stage, { session }), { code: 263 })
        await session.abortTransaction()
      })
    }
  } finally {
    await client.close()
    await server.close()
    await embedded.close()
  }
})
