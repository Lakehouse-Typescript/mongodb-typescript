import assert from 'node:assert/strict'
import { randomUUID } from 'node:crypto'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { test } from 'node:test'
import {
  MongoClient,
  Decimal128,
  Double,
  Long,
  Binary as DriverBinary,
  UUID as DriverUUID,
} from 'mongodb'
import { Binary, EmbeddedClient, MongoDB, UUID } from '../dist/index.js'
import { startServer, startShardedCluster } from '../dist/server.js'

async function uuid(db, name = 'items') {
  return (await db.listCollections({ name }).next()).info.uuid
}

test('a UUID reader follows a renamed collection even when its old name is reused', async (t) => {
  const db = MongoDB.memory({ databaseName: 'shop' })
  t.after(() => db.close())
  const items = db.collection('items')
  await items.insertMany([
    { _id: 1, n: 2 },
    { _id: 2, n: 3 },
  ])
  const id = await uuid(db),
    reader = db.collectionByUUID(id)
  id.buffer.fill(0)
  assert.equal(await reader.count(), 2)
  for (const method of ['insertOne', 'deleteMany', 'aggregate', 'rename', 'drop'])
    assert(!(method in reader))
  const pending = reader
    .find({ n: { $gte: 2 } }, { hint: 'n_1', projection: { _id: 0, n: 1 } })
    .sort({ n: -1 })
    .limit(2)
  const indexes = reader.listIndexes()
  await items.rename('archive')
  await items.insertOne({ _id: 4, n: 90 })
  const moved = db.collection('archive')
  await moved.createIndex({ n: 1 })
  await moved.insertOne({ _id: 3, n: 4 })
  assert.deepEqual(await pending.toArray(), [{ n: 4 }, { n: 3 }])
  assert.deepEqual(
    (await indexes.toArray()).map((i) => i.name),
    ['_id_', 'n_1'],
  )
  assert.deepEqual(await reader.indexes(), await moved.indexes())
  assert.deepEqual(await reader.findOne({ _id: 1 }), { _id: 1, n: 2 })
  assert.equal(await reader.count({ n: { $gt: 2 } }), 2)
  assert.equal(
    await reader.countDocuments({ n: { $gte: 2 } }, { skip: 1, limit: 1, hint: 'n_1' }),
    1,
  )
  assert.equal(await reader.estimatedDocumentCount(), 3)
  assert.deepEqual(await reader.distinct('n'), [2, 3, 4])
  assert.equal((await reader.find({ n: 2 }, { hint: 'n_1' }).explain()).indexName, 'n_1')
  assert.equal((await reader.explainCount()).nCounted, 3)
  assert.equal((await reader.explainDistinct('n')).stage, (await moved.explainDistinct('n')).stage)
  const guard = { collectionUUID: await uuid(db) }
  assert.throws(() => reader.find({}, guard), { code: 72 })
  await assert.rejects(reader.countDocuments({}, guard), { code: 72 })
  await moved.drop()
  await moved.insertOne({ _id: 9 })
  for (const op of [
    () => reader.findOne(),
    () => reader.countDocuments(),
    () => reader.count(),
    () => reader.distinct('n'),
    () => reader.indexes(),
    () => reader.estimatedDocumentCount(),
  ])
    await assert.rejects(op(), { code: 26 })
})

test('UUID lookups use the session snapshot, database and staged transaction state', async (t) => {
  const client = new EmbeddedClient()
  t.after(() => client.close())
  const db = client.db('shop'),
    items = db.collection('items')
  await items.insertOne({ _id: 1 })
  const id = await uuid(db)
  await client.db('other').createCollection('items')
  await assert.rejects(client.db('other').collectionByUUID(id).findOne(), { code: 26 })
  await db.transaction(async (tx) => {
    await tx.collection('items').insertOne({ _id: 2 })
    assert.equal(await tx.collectionByUUID(id).countDocuments(), 2)
  })
  const session = db.startSession({ snapshot: true })
  t.after(() => session.endSession())
  const pinned = session.collectionByUUID(id)
  assert.equal(await pinned.countDocuments(), 2)
  await items.rename('archive')
  await items.insertOne({ _id: 3 })
  await db.collection('archive').drop()
  assert.deepEqual(await pinned.find().sort({ _id: 1 }).toArray(), [{ _id: 1 }, { _id: 2 }])
  assert.deepEqual(await pinned.distinct('_id'), [1, 2])
  await assert.rejects(db.collectionByUUID(id).findOne(), { code: 26 })
})

test('a saved UUID resolves after reopening storage and validates BSON identity', async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'uuid-read-'))
  const open = () => MongoDB.open({ path: join(dir, 'db'), databaseName: 'shop' })
  let db = await open()
  t.after(async () => {
    await db.close()
    await rm(dir, { recursive: true, force: true })
  })
  await db.collection('items').insertOne({ _id: 42 })
  const id = await uuid(db)
  await db.collection('items').rename('saved')
  await db.close()
  db = await open()
  assert.deepEqual(await db.collectionByUUID(id).findOne(), { _id: 42 })
  for (const bad of [
    null,
    id.toString(),
    new Binary(new Uint8Array(16)),
    new Binary(new Uint8Array(16), 3),
  ])
    assert.throws(() => db.collectionByUUID(bad), { code: 14 })
  assert.throws(() => db.collectionByUUID(new Binary(new Uint8Array(15), 4)), { code: 207 })
  await assert.rejects(db.collectionByUUID(new UUID()).findOne(), { code: 26 })
})

test('a time series UUID selects its physical buckets', async (t) => {
  const db = MongoDB.memory()
  t.after(() => db.close())
  await db.createCollection('times', { timeseries: { timeField: 'ts' } })
  await db.collection('times').insertOne({ ts: new Date(0), n: 1 })
  const physical = 'system.buckets.times'
  const reader = db.collectionByUUID(await uuid(db, physical))
  assert.deepEqual(await reader.findOne(), await db.collection(physical).findOne())
  assert.equal(await reader.countDocuments(), 1)
  assert.deepEqual(await reader.indexes(), await db.collection(physical).indexes())
})

async function connect(t, server, auth) {
  const client = new MongoClient(server.uri, auth ? { auth, authSource: 'admin' } : {})
  t.after(async () => {
    await client.close()
    await server.close()
  })
  return client
}

test('driver UUID reads return the resolved namespace, pin batches and honor historical reads', async (t) => {
  const client = await connect(t, await startServer({ transactions: true }))
  const db = client.db('shop')
  await db.collection('items').createIndex({ n: 1 })
  const { operationTime } = await db.command({
    insert: 'items',
    documents: [
      { _id: 1, n: 2 },
      { _id: 2, n: 3 },
    ],
  })
  const id = await uuid(db)
  const session = client.startSession({ causalConsistency: false })
  t.after(() => session.endSession())
  const run = (c) => db.command(c, { session })
  const { cursor } = await run({
    find: id,
    sort: { _id: 1 },
    batchSize: 1,
    apiVersion: '1',
    apiStrict: true,
  })
  assert.equal(cursor.ns, 'shop.items')
  assert.deepEqual(cursor.firstBatch, [{ _id: 1, n: 2 }])
  const indexes = await run({ listIndexes: id, cursor: { batchSize: 1 } })
  assert.equal(indexes.cursor.ns, 'shop.items')
  const more = await run({ getMore: indexes.cursor.id, collection: 'items' })
  assert.equal(more.cursor.nextBatch[0].name, 'n_1')
  await db.collection('items').rename('archive')
  await db.collection('items').insertOne({ _id: 3, n: 4 })
  await assert.rejects(run({ getMore: cursor.id, collection: 'items' }), { code: 347 })
  await assert.rejects(
    run({ getMore: cursor.id, collection: 'items', apiVersion: '1', apiStrict: true }),
    { code: 175 },
  )
  assert.equal((await run({ find: id })).cursor.ns, 'shop.archive')
  assert.equal((await run({ count: id, query: { n: 3 } })).n, 1)
  assert.deepEqual((await run({ distinct: id, key: 'n' })).values, [2, 3])
  await db.collection('archive').drop()
  const readConcern = { level: 'snapshot', atClusterTime: operationTime }
  const past = await run({ find: id, readConcern, sort: { _id: 1 } })
  assert.equal(past.cursor.ns, 'shop.items')
  assert.deepEqual(past.cursor.firstBatch, [
    { _id: 1, n: 2 },
    { _id: 2, n: 3 },
  ])
  assert.deepEqual((await run({ distinct: id, key: 'n', readConcern })).values, [2, 3])
  for (const cmd of [{ find: id }, { count: id }, { distinct: id, key: 'n' }, { listIndexes: id }])
    await assert.rejects(run(cmd), { code: 26 })
  await assert.rejects(run({ find: id, collectionUUID: id }), { code: 72 })
  await assert.rejects(run({ find: new DriverBinary(Buffer.alloc(16)) }), { code: 14 })
  await assert.rejects(run({ find: new DriverBinary(Buffer.alloc(15), 4) }), {
    code: 207,
    codeName: 'InvalidUUID',
  })
  await assert.rejects(run({ explain: { count: new DriverBinary(Buffer.alloc(15), 4) } }), {
    code: 73,
  })
  await assert.rejects(run({ explain: { listIndexes: null } }), { code: 14 })
})

test('BSON numeric one selects the database pipeline and leaves document values unchanged', async (t) => {
  const client = await connect(t, await startServer())
  const db = client.db('shop')
  for (const aggregate of [Long.ONE, new Double(1), Decimal128.fromString('1')]) {
    const cmd = { aggregate, pipeline: [{ $documents: [{ aggregate: Long.ONE }] }], cursor: {} }
    const { cursor } = await db.command(cmd, { promoteLongs: false })
    assert.equal(cursor.ns, 'shop.$cmd.aggregate')
    assert.deepEqual(cursor.firstBatch, [{ aggregate: Long.ONE }])
    assert.equal((await db.command({ explain: cmd })).ok, 1)
  }
  await assert.rejects(db.command({ aggregate: new Double(1.2), pipeline: [], cursor: {} }), {
    code: 2,
  })
})

test('a tailable UUID cursor keeps the namespace it opened', async (t) => {
  const client = await connect(t, await startServer())
  const db = client.db('shop')
  await db.createCollection('items', { capped: true, size: 4096 })
  const items = db.collection('items')
  await items.insertOne({ _id: 1 })
  const id = await uuid(db)
  const { cursor } = await db.command({ find: id, tailable: true, batchSize: 1 })
  assert.equal(cursor.ns, 'shop.items')
  await items.insertOne({ _id: 2 })
  const next = await db.command({ getMore: cursor.id, collection: 'items', batchSize: 1 })
  assert.deepEqual(next.cursor.nextBatch, [{ _id: 2 }])
  await items.rename('archive')
  await assert.rejects(db.command({ getMore: cursor.id, collection: 'items' }), { code: 175 })
})

test('the driver checks useUUID and the privilege on the resolved name on every read', async (t) => {
  const pwd = randomUUID()
  const server = await startServer({
    auth: {
      users: [
        { user: 'operator', pwd, roles: ['root'] },
        { user: 'reader', pwd, roles: ['desk'] },
        { user: 'byName', pwd, roles: [{ db: 'shop', role: 'read' }] },
      ],
      roles: [
        {
          role: 'desk',
          db: 'admin',
          roles: [],
          privileges: [
            { resource: { cluster: true }, actions: ['useUUID'] },
            { resource: { db: 'shop', collection: 'items' }, actions: ['find'] },
          ],
        },
      ],
    },
  })
  const auth = (username) => ({ username, password: pwd })
  const owner = await connect(t, server, auth('operator'))
  const reader = new MongoClient(server.uri, { authSource: 'admin', auth: auth('reader') })
  const byName = new MongoClient(server.uri, { authSource: 'admin', auth: auth('byName') })
  t.after(() => Promise.all([reader.close(), byName.close()]))
  const db = owner.db('shop'),
    shop = reader.db('shop')
  await db.collection('items').insertOne({ _id: 1 })
  const id = await uuid(db)
  assert.deepEqual((await shop.command({ find: id })).cursor.firstBatch, [{ _id: 1 }])
  await assert.rejects(shop.command({ listIndexes: id }), { code: 13 })
  for (const ref of [id, new DriverUUID()])
    await assert.rejects(byName.db('shop').command({ find: ref }), { code: 13 })
  await db.collection('items').rename('archive')
  await db.collection('items').insertOne({ _id: 2 })
  await assert.rejects(shop.command({ find: id }), { code: 13 })
  assert.deepEqual((await shop.command({ find: await uuid(db) })).cursor.firstBatch, [{ _id: 2 }])
})

test('the router requires names and validates binary listIndexes targets', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'uuid-router-'))
  const server = await startShardedCluster({ directory })
  const client = new MongoClient(server.uri)
  t.after(async () => {
    await client.close()
    await server.close()
    await rm(directory, { recursive: true, force: true })
  })
  const db = client.db('shop')
  const id = new DriverUUID()
  for (const cmd of [
    { find: id },
    { count: id },
    { distinct: id, key: 'x' },
    { find: id, collectionUUID: 'bad' },
  ])
    await assert.rejects(db.command(cmd), { code: 73 })
  await assert.rejects(db.command({ explain: { count: null } }), { code: 14 })
  await assert.rejects(db.command({ listIndexes: id }), { code: 2 })
  await assert.rejects(db.command({ listIndexes: new DriverBinary(Buffer.alloc(15), 4) }), {
    code: 207,
  })
})
