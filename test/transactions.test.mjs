import assert from 'node:assert/strict'
import { test } from 'node:test'
import { MongoClient } from 'mongodb'
import { EmbeddedClient, MongoDB, UUID, Long } from '../dist/index.js'
import { startServer } from '../dist/server.js'

function memory(t) {
  const client = new EmbeddedClient({ ttlMonitorIntervalMS: 0 })
  t.after(() => client.close())
  return client
}
async function connect(t, options = {}) {
  const server = await startServer({ transactions: true, ...options })
  const client = new MongoClient(server.uri, {
    serverSelectionTimeoutMS: 4000,
    promoteLongs: false,
  })
  t.after(async () => {
    await client.close()
    await server.close()
  })
  return client
}
const items = (client, name) => client.db(name).collection('items')
const conflict = {
  code: 112,
  details: { codeName: 'WriteConflict', errorLabels: ['TransientTransactionError'] },
}

test('one client commit publishes ordered changes, historical images and one transaction identity', async (t) => {
  const client = memory(t)
  for (const db of ['shop', 'bank'])
    await client
      .db(db)
      .createCollection('items', { changeStreamPreAndPostImages: { enabled: true } })
  const stream = client.watch([], { fullDocument: 'required' })
  const bank = items(client, 'bank').watch()
  const result = await client.transaction(async (tx) => {
    await items(tx, 'shop').insertOne({ _id: 1, n: 4 })
    await items(tx, 'bank').insertOne({ _id: 2, n: 9 })
    await items(tx, 'shop').updateOne({}, { $inc: { n: 3 } })
    assert.equal(await stream.tryNext(), null)
    assert.equal(await items(client, 'shop').findOne(), null)
    assert.equal(await items(client, 'bank').findOne(), null)
    assert.equal((await items(tx, 'shop').findOne()).n, 7)
    return 'done'
  })
  assert.equal(result, 'done')
  const rows = [await stream.tryNext(), await stream.tryNext(), await stream.tryNext()]
  assert.deepEqual(
    rows.map((e) => [e.ns.db, e.operationType, e.fullDocument.n]),
    [
      ['shop', 'insert', 4],
      ['bank', 'insert', 9],
      ['shop', 'update', 7],
    ],
  )
  assert(rows[0].lsid.id instanceof UUID)
  assert(rows[0].txnNumber instanceof Long)
  assert.equal(rows[0].lsid.uid.length(), 32)
  for (const event of rows) {
    assert.deepEqual(event.lsid, rows[0].lsid)
    assert.deepEqual(event.txnNumber, rows[0].txnNumber)
    assert.deepEqual(event.clusterTime, rows[0].clusterTime)
  }
  assert.equal(new Set(rows.map((e) => e._id._data)).size, 3)
  assert.deepEqual((await bank.tryNext())._id, rows[1]._id)
  assert.equal(await bank.tryNext(), null)
  const replay = client.watch([], { resumeAfter: rows[1]._id, showRawUpdateDescription: true })
  assert.deepEqual((await replay.tryNext()).rawUpdateDescription.diff, { u: { n: 7 } })
  assert.equal(await stream.tryNext(), null)
})

test('late first access uses the same snapshot, even for newly opened databases', async (t) => {
  const client = memory(t)
  await items(client, 'a').insertOne({ _id: 1 })
  await items(client, 'b').insertOne({ _id: 2, n: 0 })
  const tx = await client.beginTransaction()
  await items(tx, 'a').findOne()
  await items(client, 'b').updateOne({}, { $set: { n: 1 } })
  await items(client, 'new').insertOne({ _id: 1 })
  assert.equal((await items(tx, 'b').findOne()).n, 0)
  assert.equal(await items(tx, 'new').findOne(), null)
  await items(tx, 'a').insertOne({ _id: 4 })
  await tx.commit()
  assert.equal((await items(client, 'b').findOne()).n, 1)
  assert.equal(await items(client, 'new').countDocuments(), 1)
  await assert.rejects(tx.commit(), { code: 251 })
  assert.throws(() => tx.db('a'), { code: 251 })
})

test('callback exceptions, aborted handles, failed writes and client close discard all databases', async (t) => {
  const client = memory(t),
    stream = client.watch([], { showExpandedEvents: true })
  await assert.rejects(
    client.transaction(async (tx) => {
      await items(tx, 'a').insertOne({ _id: 1 })
      await items(tx, 'b').insertOne({ _id: 1 })
      throw Error('cancel')
    }),
    /cancel/,
  )
  const first = await client.beginTransaction()
  const c = items(first, 'a')
  await c.insertOne({ _id: 2 })
  await first.abort()
  await first.abort()
  await assert.rejects(c.findOne(), { code: 91 })
  const tx = await client.beginTransaction()
  await items(tx, 'a').insertOne({ _id: 1 })
  await assert.rejects(
    items(tx, 'b').insertMany([{ _id: 1 }, { _id: 1 }, { _id: 2 }], { ordered: false }),
    { code: 11000 },
  )
  await assert.rejects(tx.commit(), { code: 251 })
  assert.equal(await stream.tryNext(), null)
  assert.deepEqual(await client.db('a').listCollections().toArray(), [])
  assert.deepEqual(await client.db('b').listCollections().toArray(), [])
  const open = await client.beginTransaction()
  await items(open, 'logs').insertOne({ _id: 1 })
  await client.close()
  await assert.rejects(open.commit(), { code: 251 })
  await assert.rejects(client.beginTransaction(), { code: 91 })
})

test('a conflicting final participant rolls back earlier forks and change events', async (t) => {
  const client = memory(t)
  for (const db of ['a', 'b']) await items(client, db).insertOne({ _id: 1, n: 0 })
  const tx = await client.beginTransaction()
  for (const db of ['a', 'b']) await items(tx, db).updateOne({}, { $inc: { n: 1 } })
  await items(client, 'a').insertOne({ _id: 2, n: 1 })
  await items(client, 'b').updateOne({}, { $inc: { n: 2 } })
  const stream = client.watch()
  await assert.rejects(tx.commit(), conflict)
  assert.equal(await stream.tryNext(), null)
  assert.equal((await items(client, 'a').findOne({ _id: 1 })).n, 0)
  assert.equal((await items(client, 'b').findOne()).n, 2)
  assert.equal(await items(client, 'a').countDocuments(), 2)
})

test('disjoint writes merge by document and preserve unique indexes, record order and exact rows', async (t) => {
  const client = memory(t)
  const c = items(client, 'a')
  await c.createIndex({ key: 1 }, { unique: true })
  await c.insertMany([
    { _id: 1, key: 'A', n: 0 },
    { _id: 2, key: 'B' },
    { _id: 3, key: 'C' },
  ])
  const tx = await client.beginTransaction()
  const own = items(tx, 'a')
  await own.updateOne({ _id: 1 }, { $set: { key: 'X' } })
  await own.updateOne({ _id: 1 }, { $inc: { n: 3 } })
  await own.deleteOne({ _id: 2 })
  await own.insertOne({ _id: 2, key: 'A' })
  const { insertedId } = await own.insertOne({ key: 'B', at: new Date(456) })
  await items(tx, 'b').insertOne({ _id: 'receipt' })
  await c.updateOne({ _id: 3 }, { $set: { other: true } })
  await c.insertOne({ _id: 4, key: 'D' })
  const stream = client.watch()
  await tx.commit()
  assert.deepEqual(
    (await c.find().toArray()).map((x) => x._id),
    [1, 3, 4, 2, insertedId],
  )
  assert.deepEqual(await c.findOne({ key: 'X' }), { _id: 1, key: 'X', n: 3 })
  assert.equal((await c.findOne({ key: 'B' })).at.getTime(), 456)
  assert.equal((await c.findOne({ _id: 3 })).other, true)
  assert.equal((await c.validate()).valid, true)
  assert.deepEqual(await items(client, 'b').findOne(), { _id: 'receipt' })
  const ops = []
  for (let event = await stream.tryNext(); event; event = await stream.tryNext())
    ops.push(event.operationType)
  assert.deepEqual(ops, ['update', 'update', 'delete', 'insert', 'insert', 'insert'])
})

test('snapshot conflicts include deleted, recreated, collated and stale documents', async (t) => {
  const client = memory(t)
  const c = await client
    .db('a')
    .createCollection('items', { collation: { locale: 'en', strength: 2 } })
  await c.insertOne({ _id: 'Key', n: 1 })
  const tx = await client.beginTransaction()
  await items(tx, 'b').insertOne({ _id: 1 })
  await c.deleteOne({ _id: 'key' })
  await c.insertOne({ _id: 'Key', n: 1 })
  await assert.rejects(items(tx, 'a').updateOne({ _id: 'KEY' }, { $inc: { n: 1 } }), conflict)
  await assert.rejects(tx.commit(), { code: 251 })
  assert.equal(await items(client, 'b').countDocuments(), 0)
  const second = await client.beginTransaction()
  await items(second, 'a').deleteOne({ _id: 'Key' })
  await c.createIndex({ n: 1 })
  await assert.rejects(second.commit(), conflict)
  assert.equal(await c.countDocuments(), 1)
})

test('unique index races and TTL expiry reject the whole transaction', async (t) => {
  const client = memory(t)
  const c = items(client, 'a')
  await c.createIndex({ key: 1 }, { unique: true })
  await c.createIndex({ at: 1 }, { expireAfterSeconds: 0 })
  const tx = await client.beginTransaction()
  await items(tx, 'b').insertOne({ _id: 'pending' })
  await items(tx, 'a').insertOne({ _id: 1, key: 'K' })
  await c.insertOne({ _id: 2, key: 'K', at: new Date(0) })
  await assert.rejects(tx.commit(), conflict)
  assert.equal((await c.findOne())._id, 2)
  const expiry = await client.beginTransaction()
  await items(expiry, 'b').insertOne({ _id: 'not committed' })
  await items(expiry, 'a').updateOne({}, { $set: { key: 'changed' } })
  await client.db('a').runTTLPass(new Date(10))
  await assert.rejects(expiry.commit(), conflict)
  assert.equal(await c.countDocuments(), 0)
  assert.equal(await items(client, 'b').countDocuments(), 0)
})

test('client bulk results are private until commit and unordered errors stop at the first failed write', async (t) => {
  const client = memory(t)
  const batch = [1, 2, 3, 4].map((_id, i) => ({
    name: 'insertOne',
    namespace: (i % 2 ? 'b' : 'a') + '.items',
    document: { _id },
  }))
  const tx = await client.beginTransaction()
  const result = await tx.bulkWrite(batch, { verboseResults: true })
  assert.equal(result.insertedCount, 4)
  assert.equal(result.insertResults.get(2).insertedId, 3)
  assert.equal(await items(tx, 'a').countDocuments(), 2)
  assert.equal(await items(client, 'a').countDocuments(), 0)
  await tx.commit()
  const again = await client.beginTransaction()
  const extra = { ...batch[0], document: { _id: 5 } }
  await assert.rejects(
    again.bulkWrite([extra, ...batch], { ordered: false }),
    (e) => e.code === 11000 && e.partialResult.insertedCount === 1 && e.writeErrors.size === 1,
  )
  await assert.rejects(again.commit(), { code: 251 })
  assert.equal(await items(client, 'a').countDocuments(), 2)
})

test('only newly created empty collections can build indexes in a client transaction', async (t) => {
  const client = memory(t)
  await client.transaction(async (tx) => {
    const c = await tx.db('a').createCollection('items')
    await c.createIndex({ key: 1 }, { unique: true })
    await items(tx, 'b').createIndex({ k: 1 })
    await c.insertOne({ _id: 4, key: 3 })
    assert.throws(() => c.watch(), { code: 263 })
  })
  assert.equal((await items(client, 'a').indexes()).length, 2)
  for (const name of ['a', 'b'])
    await assert.rejects(
      client.transaction((tx) => items(tx, name).createIndex({ v: 1 })),
      { code: 263 },
    )
  for (const name of ['local', 'config'])
    await assert.rejects(
      client.transaction((tx) => tx.db(name)),
      { code: 263 },
    )
  await assert.rejects(
    client.transaction((tx) => tx.db('a').beginTransaction()),
    { code: 263 },
  )
  await assert.rejects(
    client.transaction((tx) => items(tx, 'a').drop()),
    { code: 263 },
  )
  assert.equal((await items(client, 'a').findOne()).key, 3)
})

test('simultaneous independent transfers all commit and overlapping transfers have a single winner', async (t) => {
  const client = memory(t)
  for (const name of ['a', 'b'])
    await items(client, name).insertMany(Array.from({ length: 24 }, (_, i) => ({ _id: i, n: 0 })))
  async function transfers(same) {
    const handles = await Promise.all(Array.from({ length: 24 }, () => client.beginTransaction()))
    await Promise.all(
      handles.map(async (tx, i) => {
        await items(tx, 'a').updateOne({ _id: same ? 0 : i }, { $inc: { n: -1 } })
        await items(tx, 'b').updateOne({ _id: same ? 0 : i }, { $inc: { n: 1 } })
      }),
    )
    const results = await Promise.allSettled(handles.map((tx) => tx.commit()))
    const failed = results.filter((r) => r.status === 'rejected')
    assert(failed.every((r) => r.reason.code === 112))
    return failed.length
  }
  assert.equal(await transfers(false), 0)
  assert.equal(await transfers(true), 23)
  for (const name of ['a', 'b']) {
    const docs = await items(client, name).find().toArray()
    assert.equal(docs.length, 24)
    for (const { _id, n } of docs) assert.equal(n, (name === 'a' ? -1 : 1) * (_id === 0 ? 2 : 1))
  }
})

test('official sessions isolate database cursors, resume ordered events and support verbose client bulk batches', async (t) => {
  const client = await connect(t)
  const a = items(client, 'a'),
    b = items(client, 'b')
  await a.insertMany([{ _id: 1 }, { _id: 2 }])
  await b.insertOne({ _id: 3 })
  const stream = client.watch([], { maxAwaitTimeMS: 100, batchSize: 1 })
  await stream.tryNext()
  await client.withSession(async (session) => {
    session.startTransaction()
    const cursor = a.find({}, { session, batchSize: 1 })
    assert.equal((await cursor.next())._id, 1)
    const result = await client.bulkWrite(
      Array.from({ length: 120 }, (_, i) => ({
        name: 'insertOne',
        namespace: (i % 2 ? 'a' : 'b') + '.items',
        document: { _id: 10 + i },
      })),
      { session, verboseResults: true },
    )
    assert.equal(result.insertResults.size, 120)
    assert.equal((await cursor.next())._id, 2)
    assert.equal(await b.countDocuments({}, { session }), 61)
    assert.equal(await b.countDocuments(), 1)
    assert.equal(await stream.tryNext(), null)
    await session.commitTransaction()
    const first = await stream.tryNext()
    assert.deepEqual(first.lsid.id.buffer, session.id.id.buffer)
    assert.equal(first.ns.db, 'b')
    assert.equal(await a.countDocuments(), 62)
    const replay = client.watch([], { resumeAfter: first._id, maxAwaitTimeMS: 100 })
    const second = await replay.tryNext()
    assert.equal(second.ns.db, 'a')
    assert.deepEqual(first.clusterTime, second.clusterTime)
    assert.deepEqual(first.txnNumber, second.txnNumber)
    await replay.close()
  })
  await stream.close()
})

test('the driver retries a stale snapshot with a fresh transaction identity', async (t) => {
  const client = await connect(t)
  const a = items(client, 'a'),
    b = items(client, 'b')
  await a.insertOne({ _id: 1, n: 0 })
  await b.insertOne({ _id: 1, n: 0 })
  let attempts = 0
  await client.withSession((session) =>
    session.withTransaction(
      async () => {
        attempts++
        await a.updateOne({}, { $inc: { n: 1 } }, { session })
        if (attempts === 1) await b.updateOne({}, { $inc: { n: 1 } })
        await b.updateOne({}, { $inc: { n: 1 } }, { session })
      },
      { timeoutMS: 3000 },
    ),
  )
  assert.equal(attempts, 2)
  assert.equal((await a.findOne()).n, 1)
  assert.equal((await b.findOne()).n, 2)
})

test('mounted driver databases retain their one-database boundary for ordinary and client bulk operations', async (t) => {
  const db = MongoDB.memory()
  t.after(() => db.close())
  const client = await connect(t, { db, database: 'mounted' })
  await client.withSession(async (session) => {
    session.startTransaction()
    await items(client, 'mounted').insertOne({ _id: 1 }, { session })
    await assert.rejects(items(client, 'other').insertOne({ _id: 2 }, { session }), { code: 263 })
    await session.abortTransaction()
    assert.equal(await db.collection('items').countDocuments(), 0)
    session.startTransaction()
    await client.bulkWrite(
      [{ name: 'insertOne', namespace: 'mounted.items', document: { _id: 3 } }],
      { session },
    )
    await session.commitTransaction()
    assert.equal((await db.collection('items').findOne())._id, 3)
  })
})

test('read concern stays fixed across databases for explicit creation and implicit writes', async (t) => {
  const client = memory(t)
  await assert.rejects(client.beginTransaction({ readConcern: { level: 'available' } }), {
    code: 72,
  })
  for (const level of ['majority', 'snapshot']) {
    const options = { readConcern: { level } }
    await assert.rejects(
      client.transaction(async (tx) => {
        await items(tx, 'a').findOne()
        await tx.db('b').createCollection('explicit')
      }, options),
      { code: 72 },
    )
    await assert.rejects(
      client.transaction((tx) => items(tx, 'a').createIndex({ n: 1 }), options),
      { code: 72 },
    )
    await client.transaction((tx) => items(tx, level).insertOne({ _id: 1 }), options)
    assert.equal(await items(client, level).countDocuments(), 1)
  }
})

test('failed multi-database driver batches abort before any namespace becomes visible', async (t) => {
  const client = await connect(t)
  await items(client, 'a').insertOne({ _id: 1 })
  await client.withSession(async (session) => {
    session.startTransaction()
    await items(client, 'b').insertOne({ _id: 2 }, { session })
    const batch = [
      ['c', 3],
      ['a', 1],
      ['b', 4],
    ].map(([db, _id]) => ({ name: 'insertOne', namespace: db + '.items', document: { _id } }))
    await assert.rejects(
      client.bulkWrite(batch, { session, ordered: false, verboseResults: true }),
      (e) =>
        e.writeErrors.size === 1 &&
        e.writeErrors.get(1).code === 11000 &&
        e.partialResult.insertedCount === 1,
    )
    await assert.rejects(
      session.commitTransaction(),
      (e) => e.code === 251 && e.hasErrorLabel('TransientTransactionError'),
    )
  })
  const list = await client.db().admin().listDatabases({ nameOnly: true })
  assert(!list.databases.some(({ name }) => name === 'b' || name === 'c'))
  for (const db of ['b', 'c']) assert.equal(await items(client, db).countDocuments(), 0)
})
