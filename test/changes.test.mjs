import { test } from 'node:test'
import assert from 'node:assert/strict'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import 'fake-indexeddb/auto'
import { MongoClient } from 'mongodb'
import { MongoDB, Timestamp, Long, EmbeddedClient } from '../dist/index.js'
import { startServer } from '../dist/server.js'

test('collection and database watches isolate events, types, and projections', async () => {
  const client = new EmbeddedClient()
  const db = client.db('shop')
  const c = db.collection('orders')
  const stream = c.watch()
  const all = db.watch()
  const projected = db.watch([
    { $match: { 'ns.coll': 'orders', operationType: 'insert' } },
    { $project: { name: '$fullDocument.name' } },
  ])
  const initial = stream.resumeToken
  const first = stream.next()
  await db.collection('other').insertOne({ _id: 1 })
  await c.insertOne({ _id: 3, name: 'Ada', nested: { x: 2 } })
  const event = await first
  assert.deepEqual(event.ns, { db: 'shop', coll: 'orders' })
  assert.deepEqual(event.documentKey, { _id: 3 })
  assert(event.clusterTime instanceof Timestamp)
  assert(event.wallTime instanceof Date)
  assert.deepEqual(event._id, stream.resumeToken)
  event.fullDocument.nested.x = 8
  assert.equal((await c.findOne()).nested.x, 2)
  assert.equal((await all.next()).ns.coll, 'other')
  assert.equal((await all.next()).fullDocument.nested.x, 2)
  assert.deepEqual(await projected.next(), { _id: event._id, name: 'Ada' })
  const replay = c.watch([], { resumeAfter: initial })
  assert(await replay.hasNext())
  assert.equal((await replay.next()).fullDocument.nested.x, 2)
  assert.equal(await stream.tryNext(), null)
  await c.updateOne({}, { $set: { name: 'Ada' } })
  await assert.rejects(c.insertOne({ _id: 3 }), { code: 11000 })
  assert.equal(await stream.tryNext(), null)
  assert.equal(
    (await c.updateOne({}, { $set: { 'nested.x': Long.fromNumber(2) } })).modifiedCount,
    1,
  )
  assert((await stream.next()).updateDescription.updatedFields['nested.x'] instanceof Long)
  await client.close()
  assert(stream.closed)
})

test('pre-images retain historical documents and updateLookup reads the current document', async () => {
  const db = MongoDB.memory()
  const c = await db.createCollection('items', { changeStreamPreAndPostImages: { enabled: true } })
  await c.insertOne({ _id: 1, a: { n: 3, y: 4 }, list: [1, 2] })
  const historical = c.watch([], { fullDocument: 'required', fullDocumentBeforeChange: 'required' })
  const current = c.watch([], { fullDocument: 'updateLookup' })
  await c.updateOne({}, { $inc: { 'a.n': 1 }, $unset: { 'a.y': '' }, $push: { list: 3 } })
  await c.replaceOne({}, { a: 6 })
  const update = await historical.next()
  assert.deepEqual(update.updateDescription, {
    updatedFields: { 'a.n': 4, 'list.2': 3 },
    removedFields: ['a.y'],
    truncatedArrays: [],
  })
  assert.deepEqual(update.fullDocumentBeforeChange, { _id: 1, a: { n: 3, y: 4 }, list: [1, 2] })
  assert.deepEqual(update.fullDocument, { _id: 1, a: { n: 4 }, list: [1, 2, 3] })
  assert.deepEqual((await current.next()).fullDocument, { _id: 1, a: 6 })
  assert.equal((await historical.next()).operationType, 'replace')
  await c.deleteOne({})
  assert.deepEqual((await historical.next()).fullDocumentBeforeChange, { _id: 1, a: 6 })
  const other = db.collection('other')
  const required = other.watch([], { fullDocumentBeforeChange: 'required' })
  await other.insertOne({ _id: 1 })
  await required.next()
  await other.deleteOne({})
  await assert.rejects(required.next(), { code: 47 })
  assert(required.closed)
  await db.close()
})

test('transaction events appear atomically after durable commit and survive partial bulk errors', async () => {
  let failed = true
  const db = await MongoDB.open({
    storage: {
      async load() {},
      async save() {
        if (failed) throw Error('write failed')
      },
    },
  })
  const stream = db.watch()
  const c = db.collection('items')
  await assert.rejects(c.insertOne({ _id: 1 }), /write failed/)
  assert.equal(await stream.tryNext(), null)
  failed = false
  const tx = await db.beginTransaction()
  assert.throws(() => tx.db.watch(), { code: 263 })
  await tx.db.collection('items').insertOne({ _id: 1 })
  assert.equal(await stream.tryNext(), null)
  await tx.abort()
  await db.transaction(async (tx) => {
    await tx.collection('items').insertOne({ _id: 2 })
    await tx.collection('items').updateOne({}, { $set: { n: 1 } })
    assert.equal(await stream.tryNext(), null)
  })
  const one = await stream.next(),
    two = await stream.next()
  assert.deepEqual(one.clusterTime, two.clusterTime)
  assert.notDeepEqual(one._id, two._id)
  assert.equal(one.documentKey._id, 2)
  assert.equal(two.operationType, 'update')
  const retry = db.watch([], { startAtOperationTime: one.clusterTime })
  assert.deepEqual((await retry.next())._id, one._id)
  const conflict = await db.beginTransaction()
  await conflict.db.collection('items').insertOne({ _id: 42 })
  await assert.rejects(c.insertMany([{ _id: 3 }, { _id: 2 }, { _id: 5 }], { ordered: false }))
  await assert.rejects(conflict.commit(), { code: 112 })
  assert.equal((await stream.next()).documentKey._id, 3)
  assert.equal((await stream.next()).documentKey._id, 5)
  assert.equal(await stream.tryNext(), null)
  await db.close()
})

test('filtered invalidation, startAfter, database drop and cancellation release readers', async () => {
  const db = MongoDB.memory()
  const c = db.collection('items')
  const watch = c.watch(),
    all = db.watch(),
    filtered = c.watch([{ $match: { operationType: 'delete' } }])
  await c.insertOne({ _id: 1 })
  await c.drop()
  assert.equal((await watch.next()).operationType, 'insert')
  assert.equal((await watch.next()).operationType, 'drop')
  const last = await watch.next()
  assert.equal(last.operationType, 'invalidate')
  assert.equal(last.ns, undefined)
  assert.equal(await watch.next(), null)
  assert.equal(await filtered.next(), null)
  assert.throws(() => c.watch([], { resumeAfter: last._id }), { code: 260 })
  const restarted = c.watch([], { startAfter: last._id })
  await c.insertOne({ _id: 2 })
  assert.equal((await restarted.next()).documentKey._id, 2)
  await db.dropDatabase()
  const ops = []
  for await (const event of all) ops.push(event.operationType)
  assert.deepEqual(ops, ['insert', 'drop', 'insert', 'drop', 'dropDatabase', 'invalidate'])
  const a = db.watch(),
    b = db.watch()
  const waiting = a.next(),
    pending = b.next()
  await a.close()
  assert.equal(await waiting, null)
  await db.close()
  assert.equal(await pending, null)
})

test('history limits report gaps and stream pipelines preserve tokens', async () => {
  for (const changeHistory of [{ maxEvents: 1 }, { maxBytes: 1 }]) {
    const db = MongoDB.memory({ changeHistory })
    await db.createCollection('docs')
    const stream = db.watch()
    const old = stream.resumeToken
    const c = db.collection('docs')
    await c.insertOne({ _id: 1 })
    const event = await db.watch([], { resumeAfter: old }).next()
    await c.insertOne({ _id: 2 })
    assert.throws(() => db.watch([], { resumeAfter: old }), { code: 286 })
    assert.throws(() => db.watch([], { startAtOperationTime: event.clusterTime }), { code: 286 })
    await assert.rejects(stream.next(), { code: 286 })
    assert.equal((await db.watch([], { resumeAfter: event._id }).next()).documentKey._id, 2)
    const broken = db.watch([{ $project: { _id: 0 } }])
    await c.insertOne({ _id: 3 })
    await assert.rejects(broken.next(), { code: 280 })
    assert.throws(() => db.watch([{ $sort: { a: 1 } }]), { code: 20 })
    assert.throws(() => db.watch([], { startAfter: old, resumeAfter: old }), { code: 40674 })
    await db.close()
  }
})

for (const adapter of ['file', 'indexedDB'])
  test(adapter + ' replays persisted changes after restart', async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'mdb-changes-'))
    t.after(() => rm(dir, { recursive: true, force: true }))
    const source = adapter === 'file' ? join(dir, 'snapshot') : { indexedDB: crypto.randomUUID() }
    const a = await MongoDB.open(source)
    const c = await a.createCollection('items', { changeStreamPreAndPostImages: { enabled: true } })
    const watch = c.watch()
    await c.insertOne({ _id: 1, n: 1 })
    const token = (await watch.next())._id
    await c.updateOne({}, { $inc: { n: 1 } })
    await a.close()
    const b = await MongoDB.open(source)
    const replay = b
      .collection('items')
      .watch([], { resumeAfter: token, fullDocumentBeforeChange: 'required' })
    const change = await replay.next()
    assert.deepEqual(change.fullDocumentBeforeChange, { _id: 1, n: 1 })
    assert.equal(change.updateDescription.updatedFields.n, 2)
    assert.equal(await replay.tryNext(), null)
    await b.close()
  })

test(
  'official driver watches resume across batches and observe only committed writes',
  { timeout: 10000 },
  async (t) => {
    const server = await startServer({ database: 'shop', transactions: true })
    const client = new MongoClient(server.uri)
    t.after(async () => {
      await client.close()
      await server.close()
    })
    const db = client.db(),
      c = db.collection('items')
    const stream = c.watch([], { batchSize: 1, maxAwaitTimeMS: 25 })
    const all = db.watch([{ $match: { operationType: 'update' } }], {
      fullDocument: 'updateLookup',
      maxAwaitTimeMS: 25,
    })
    assert.equal(await stream.tryNext(), null)
    assert.equal(await all.tryNext(), null)
    const pending = stream.next()
    await client.withSession(async (session) => {
      session.startTransaction()
      await c.insertOne({ _id: 1 }, { session })
      await session.abortTransaction()
      session.startTransaction()
      await c.insertOne({ _id: 2 }, { session })
      await c.updateOne({}, { $set: { a: 1 } }, { session })
      await session.commitTransaction()
    })
    const insert = await pending
    assert.deepEqual(insert.ns, { db: 'shop', coll: 'items' })
    assert.equal(insert.documentKey._id, 2)
    assert.deepEqual((await all.next()).fullDocument, { _id: 2, a: 1 })
    const resumed = c.watch([], { resumeAfter: insert._id, maxAwaitTimeMS: 25 })
    assert.deepEqual((await resumed.next())._id, (await stream.next())._id)
    await c.drop()
    assert.equal((await resumed.next()).operationType, 'drop')
    assert.equal((await resumed.next()).operationType, 'invalidate')
    await Promise.all([resumed.close(), stream.close(), all.close()])
  },
)
for (const mode of ['embedded', 'driver'])
  test(
    mode + ' client watch follows new databases and retains order across drops',
    { timeout: 6000 },
    async (t) => {
      const server = mode === 'driver' ? await startServer() : null
      const client = server ? new MongoClient(server.uri) : new EmbeddedClient()
      t.after(async () => {
        await client.close()
        await server?.close()
      })
      const options = { fullDocument: 'updateLookup', ...(server ? { maxAwaitTimeMS: 20 } : {}) }
      const stream = client.watch([], options)
      assert.equal(await stream.tryNext(), null)
      const a = client.db('shop'),
        b = client.db('billing')
      const bOnly = b.watch([], options)
      assert.equal(await bOnly.tryNext(), null)
      await a.collection('items').insertOne({ _id: 1 })
      await b.collection('items').insertOne({ _id: 1, n: 10 })
      await a.collection('items').updateOne({}, { $set: { n: 2 } })
      const first = await stream.next()
      assert.equal(first.ns.db, 'shop')
      const resume = client.watch([], { ...options, resumeAfter: first._id })
      assert.equal((await stream.next()).ns.db, 'billing')
      assert.equal((await resume.next()).ns.db, 'billing')
      assert.deepEqual((await stream.next()).fullDocument, { _id: 1, n: 2 })
      await a.dropDatabase()
      assert.equal((await stream.next()).operationType, 'drop')
      assert.equal((await stream.next()).operationType, 'dropDatabase')
      await b.collection('items').deleteOne({})
      assert.equal((await stream.next()).operationType, 'delete')
      assert.equal((await bOnly.next()).operationType, 'insert')
      assert.equal((await bOnly.next()).operationType, 'delete')
      await Promise.all([stream.close(), bOnly.close(), resume.close()])
    },
  )

test(
  'single-database server client watch keeps the wire namespace and caller ownership',
  { timeout: 5000 },
  async (t) => {
    const db = MongoDB.memory()
    const server = await startServer({ db, database: 'orders' })
    const client = new MongoClient(server.uri)
    t.after(async () => {
      await client.close()
      await server.close()
      await db.close()
    })
    const stream = client.watch([], { maxAwaitTimeMS: 20 })
    assert.equal(await stream.tryNext(), null)
    await db.collection('orders').insertOne({ _id: 5 })
    assert.deepEqual((await stream.next()).ns, { db: 'orders', coll: 'orders' })
    await stream.close()
  },
)

test('bulk argument validation precedes all writes and event publication', async () => {
  const client = new EmbeddedClient()
  const c = client.db('shop').collection('items')
  const stream = client.watch([], { showExpandedEvents: true })
  await assert.rejects(
    c.bulkWrite([
      { insertOne: { document: { _id: 1 } } },
      { updateOne: { filter: {}, update: { a: 1 } } },
    ]),
    { name: 'MongoInvalidArgumentError' },
  )
  await assert.rejects(
    client.bulkWrite([
      { namespace: 'shop.items', name: 'insertOne', document: { _id: 2 } },
      { namespace: 'shop.items', name: 'replaceOne', filter: {}, replacement: { $set: { a: 2 } } },
    ]),
    { name: 'MongoInvalidArgumentError' },
  )
  assert.equal(await stream.tryNext(), null)
  assert.equal(await c.countDocuments(), 0)
  await client.close()
})

test('expanded events identify indexes and keep collection UUIDs through renames', async () => {
  const db = MongoDB.memory()
  const stream = db.watch([], { showExpandedEvents: true })
  const c = await db.createCollection('sales')
  const created = await stream.next()
  assert.equal(created.nsType, 'collection')
  await c.insertOne({ _id: 1, a: [{ 1: 1 }] })
  await c.createIndex({ a: 1 })
  await c.updateOne({}, { $set: { 'a.0.1': 3 } })
  await c.dropIndex('a_1')
  const old = c.watch()
  const renamed = await c.rename('orders')
  assert.equal((await renamed.findOne()).a[0]['1'], 3)
  for (const op of ['insert', 'createIndexes', 'update', 'dropIndexes', 'rename']) {
    const event = await stream.next()
    assert.equal(event.operationType, op)
    assert.deepEqual(event.collectionUUID, created.collectionUUID)
    if (op === 'update')
      assert.deepEqual(event.updateDescription.disambiguatedPaths, { 'a.0.1': ['a', 0, '1'] })
  }
  assert.deepEqual((await old.next()).to, { db: 'test', coll: 'orders' })
  assert.equal((await old.next()).operationType, 'invalidate')
  assert.equal(await stream.tryNext(), null)
  await db.close()
})

test('no-op writes leave the namespace and durable revision untouched', async () => {
  let saves = 0
  const db = await MongoDB.open({
    storage: {
      async load() {},
      async save() {
        saves++
      },
    },
  })
  const stream = db.watch([], { showExpandedEvents: true })
  const c = db.collection('missing')
  await c.updateOne({}, { $set: { qty: 1 } })
  await c.deleteMany({})
  assert.deepEqual(await db.listCollections().toArray(), [])
  assert.equal(await stream.tryNext(), null)
  assert.equal(saves, 0)
  await c.insertOne({ _id: 1, qty: 1 })
  await c.updateOne({}, { $set: { qty: 1 } })
  assert.equal(saves, 1)
  await db.close()
})
