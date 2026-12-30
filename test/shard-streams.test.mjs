import { test } from 'node:test'
import assert from 'node:assert/strict'
import { mkdtemp, rm, readFile, writeFile } from 'node:fs/promises'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
import { MongoClient, Long } from 'mongodb'
import { startShardedCluster } from '../dist/server.js'
import { readSnapshot, snapshot } from '../dist/storage/storage.js'

const ns = 'shop.items'
const opts = { maxAwaitTimeMS: 25, batchSize: 1 }
async function setup(t, options = {}) {
  const directory = await mkdtemp(join(tmpdir(), 'shard-history-'))
  let cluster, client
  async function close() {
    await client?.close()
    await cluster?.close()
  }
  t.after(async () => {
    await close()
    await rm(directory, { recursive: true, force: true })
  })
  async function open() {
    cluster = await startShardedCluster({ directory, balancerIntervalMS: 600000, ...options })
    client = new MongoClient(cluster.uri, { retryReads: false, serverSelectionTimeoutMS: 3000 })
    const db = client.db('shop'),
      admin = client.db('admin'),
      items = db.collection('items')
    const split = async () => {
      await admin.command({ enableSharding: 'shop', primaryShard: 'shard0' })
      await admin.command({ shardCollection: ns, key: { x: 1 } })
      await admin.command({ split: ns, middle: { x: 0 } })
      await admin.command({ moveChunk: ns, find: { x: 1 }, to: 'shard1' })
    }
    return { directory, open, close, cluster, client, db, admin, items, split }
  }
  return open()
}
async function start(source, options = {}, pipeline = []) {
  const stream = source.watch(pipeline, { ...opts, ...options })
  assert.equal(await stream.tryNext(), null)
  return stream
}
async function read(stream, type) {
  const event = await stream.tryNext()
  assert.equal(event?.operationType, type)
  return event
}

test('a fresh router keeps its empty checkpoint and emits expanded sharding events once', async (t) => {
  const s = await setup(t)
  const idle = await start(s.client)
  const token = idle.resumeToken
  assert.ok(token)
  await s.close()
  const { client, items, split, admin } = await s.open()
  const all = await start(client, { resumeAfter: token })
  const expanded = await start(items, { showExpandedEvents: true })
  await split()
  await admin.command({ shardCollection: ns, key: { x: 1 } })
  const create = await read(expanded, 'create')
  assert.equal(create.nsType, 'collection')
  assert.deepEqual((await read(expanded, 'createIndexes')).operationDescription.indexes, [
    { v: 2, key: { x: 1 }, name: 'x_1' },
  ])
  const event = await read(expanded, 'shardCollection')
  assert.ok(event.collectionUUID.equals(create.collectionUUID))
  assert.deepEqual(event.operationDescription, {
    shardKey: { x: 1 },
    unique: false,
    presplitHashedZones: false,
    capped: false,
  })
  assert.equal(await expanded.tryNext(), null)
  assert.equal(await all.tryNext(), null)
  await items.insertOne({ _id: 1, x: 2 })
  assert.deepEqual((await read(all, 'insert')).documentKey, { x: 2, _id: 1 })
})

test('updateLookup reads the current owner, handles deletion and checks collection identity', async (t) => {
  const { split, items, admin, cluster } = await setup(t)
  await split()
  const stream = await start(items, { fullDocument: 'updateLookup' })
  await items.insertOne({ _id: 1, x: 1 })
  const checkpoint = (await read(stream, 'insert'))._id
  await items.updateOne({ x: 1 }, { $set: { a: 1 } })
  await admin.command({ moveChunk: ns, find: { x: 1 }, to: 'shard0' })
  await items.updateOne({ x: 1 }, { $set: { a: 2 } })
  const reads = () => cluster.shards.map((s) => s.primary.reads)
  const before = reads()
  assert.deepEqual((await read(stream, 'update')).fullDocument, { _id: 1, x: 1, a: 2 })
  assert.deepEqual(
    reads().map((n, i) => n - before[i]),
    [2, 1],
  )
  await items.deleteOne({ x: 1 })
  assert.equal((await read(stream, 'update')).fullDocument, null)
  assert.deepEqual((await read(stream, 'delete')).documentKey, { x: 1, _id: 1 })
  await items.drop()
  await items.insertOne({ _id: 1, x: 1, a: 3 })
  const replay = items.watch([], { ...opts, resumeAfter: checkpoint, fullDocument: 'updateLookup' })
  for (let i = 0; i < 2; i++) assert.equal((await read(replay, 'update')).fullDocument, null)
  await read(replay, 'delete')
  await read(replay, 'drop')
  const end = await read(replay, 'invalidate')
  const after = items.watch([], { ...opts, startAfter: end._id })
  assert.equal((await read(after, 'insert')).fullDocument.a, 3)
})

test('compound, hashed and absent shard keys use original values and preserve enabled images', async (t) => {
  const { items, admin, db } = await setup(t)
  await db.createCollection('items', { changeStreamPreAndPostImages: { enabled: true } })
  await admin.command({ shardCollection: ns, key: { 'nested.x': 'hashed', category: 1 } })
  const stream = await start(items, {
    fullDocument: 'required',
    fullDocumentBeforeChange: 'required',
  })
  const row = { _id: 1, nested: { x: 'north' }, category: 5 }
  await items.insertMany([row, { _id: 2 }])
  const key = { 'nested.x': 'north', category: 5, _id: 1 }
  const insert = await read(stream, 'insert')
  assert.deepEqual(insert.documentKey, key)
  assert.deepEqual(Object.keys(insert.documentKey), Object.keys(key))
  assert.deepEqual((await read(stream, 'insert')).documentKey, { _id: 2 })
  await items.updateOne({ _id: 1 }, { $inc: { visits: 1 } })
  await items.deleteMany({})
  const update = await read(stream, 'update')
  assert.deepEqual(update.documentKey, key)
  assert.deepEqual(update.fullDocumentBeforeChange, row)
  assert.deepEqual(update.fullDocument, { ...row, visits: 1 })
  const removed = [await read(stream, 'delete'), await read(stream, 'delete')].find(
    (e) => e.documentKey._id === 1,
  )
  assert.deepEqual(removed.documentKey, key)
  assert.deepEqual(removed.fullDocumentBeforeChange, update.fullDocument)
})

test('transaction checkpoints survive elections, cross-shard updates and a full cluster restart', async (t) => {
  const { items, client, cluster, split, close, open } = await setup(t, {
    configServers: 3,
    replicasPerShard: 3,
  })
  await split()
  const stream = await start(items)
  const offline = cluster.shards[0].primary
  await offline.stop()
  await client.withSession(async (session) => {
    session.startTransaction()
    await items.insertOne({ _id: 100, x: 1 }, { session })
    await session.abortTransaction()
    await session.withTransaction(async () => {
      for (const x of [3, -4, 5, -6]) await items.insertOne({ _id: x, x }, { session })
    })
  })
  const first = await read(stream, 'insert')
  assert.equal(first.documentKey._id, 3)
  assert.ok(first.lsid)
  await offline.restart()
  await cluster.shards[1].stepDown()
  await items.updateOne({ _id: 3, x: 3 }, { $set: { x: -3 } })
  const file = join(cluster.shards[0].primary.directory, 'decision.bson')
  const decision = await readSnapshot(await readFile(file))
  assert.deepEqual(decision.history.entries, [])
  assert.equal(decision.history.retained, 9)
  await close()
  const reopened = await open()
  const replay = reopened.items.watch([], { ...opts, resumeAfter: first._id })
  for (const x of [5, -4, -6]) {
    const e = await read(replay, 'insert')
    assert.deepEqual(e.lsid, first.lsid)
    assert.deepEqual(e.txnNumber, first.txnNumber)
    assert.equal(e.clusterTime.equals(first.clusterTime), x === 5)
    assert.equal(e.documentKey._id, x)
  }
  const old = await read(replay, 'delete'),
    next = await read(replay, 'insert')
  assert.deepEqual(old.documentKey, { _id: 3, x: 3 })
  assert.deepEqual(next.documentKey, { _id: 3, x: -3 })
  assert.deepEqual(old.lsid, next.lsid)
  assert.ok(old.lsid)
  assert.equal(await replay.tryNext(), null)
})

test('durable pages retain original owners and reject missing sequence positions on recovery', async (t) => {
  const { items, split, directory, open, close, admin } = await setup(t)
  await split()
  const stream = await start(items)
  await items.insertOne({ _id: 1, x: 1 })
  const checkpoint = (await read(stream, 'insert'))._id
  await admin.command({ moveChunk: ns, find: { x: 1 }, to: 'shard0' })
  await items.updateOne({ x: 1 }, { $set: { n: 2 } })
  await close()
  const path = join(directory, 'catalog.bson')
  const original = await readFile(path)
  const catalog = await readSnapshot(original)
  assert.deepEqual(catalog.history.entries, [])
  const images = await Promise.all(
    catalog.shards.map(async (s) =>
      readSnapshot(await readFile(join(directory, 'shards', s._id, s.generation + '.bson'))),
    ),
  )
  assert.deepEqual(
    images.map((i) => i.events.map((x) => x.entry.operationType)),
    [['create', 'createIndexes', 'shardCollection', 'update'], ['insert']],
  )
  images[1].events = []
  const damaged = await snapshot(images[1])
  const hash = Buffer.from(damaged.subarray(0, 32)).toString('hex')
  catalog.shards[1].generation = hash
  await writeFile(join(directory, 'shards', 'shard1', hash + '.bson'), damaged)
  await writeFile(path, await snapshot(catalog))
  await assert.rejects(open(), { code: 14 })
  await writeFile(path, original)
  const restarted = await open()
  const resumed = restarted.items.watch([], {
    ...opts,
    resumeAfter: checkpoint,
    fullDocument: 'updateLookup',
  })
  assert.equal((await read(resumed, 'update')).fullDocument.n, 2)
})

test('filtered batches cross multiple pages, expire stale tokens and ignore old idle-shard rows', async (t) => {
  const { db, items, split, open, close } = await setup(t, { changeHistory: { maxEvents: 80 } })
  await split()
  const stream = await start(db, {}, [{ $match: { 'documentKey.x': -90 } }])
  await items.insertOne({ _id: 1, x: 1 })
  const old = stream.resumeToken
  await items.insertMany(Array.from({ length: 72 }, (_, i) => ({ _id: -i - 1, x: -i - 1 })))
  assert.equal(await stream.tryNext(), null)
  const token = stream.resumeToken
  assert.notDeepEqual(token, old)
  await items.insertMany(Array.from({ length: 18 }, (_, i) => ({ _id: -73 - i, x: -73 - i })))
  const last = await read(stream, 'insert')
  assert.equal(last.documentKey.x, -90)
  await close()
  const r = await open()
  await assert.rejects(r.db.watch([], { resumeAfter: old }).tryNext(), { code: 286 })
  const resumed = r.db.watch([{ $match: { 'documentKey.x': -90 } }], {
    ...opts,
    resumeAfter: token,
  })
  assert.deepEqual((await read(resumed, 'insert'))._id, last._id)
})

test('a waiting getMore releases the router and reports resumable shard loss without skipping a write', async (t) => {
  const { db, items, cluster, split } = await setup(t)
  await split()
  const open = async () =>
    (
      await db.command({
        aggregate: 'items',
        pipeline: [{ $changeStream: {} }],
        cursor: { batchSize: 0 },
      })
    ).cursor
  const cursor = await open()
  const get = () => db.command({ getMore: cursor.id, collection: 'items', maxTimeMS: 3000 })
  const pending = get()
  await items.insertOne({ _id: -1, x: -1 })
  const row = (await pending).cursor.nextBatch[0]
  assert.equal(row.documentKey.x, -1)
  await cluster.shards[1].stop()
  await assert.rejects(items.insertOne({ _id: 1, x: 1 }))
  await items.insertOne({ _id: -2, x: -2 })
  await assert.rejects(get(), (e) => e.code === 6 && e.hasErrorLabel('ResumableChangeStreamError'))
  await cluster.shards[1].restart()
  const resumed = items.watch([], { ...opts, resumeAfter: row._id })
  assert.equal((await read(resumed, 'insert')).documentKey.x, -2)
  assert.equal(await resumed.tryNext(), null)
})

test('a retried write after migration publishes a single event', async (t) => {
  const { items, db, client, admin, split } = await setup(t)
  await split()
  await items.insertOne({ _id: 1, x: 1 })
  const stream = await start(items)
  await client.withSession(async (session) => {
    const update = () =>
      db.command(
        { update: 'items', updates: [{ q: { x: 1 }, u: { $inc: { v: 1 } } }], txnNumber: Long.ONE },
        { session },
      )
    await update()
    await admin.command({ moveChunk: ns, find: { x: 1 }, to: 'shard0' })
    await update()
  })
  assert.equal((await read(stream, 'update')).updateDescription.updatedFields.v, 1)
  assert.equal(await stream.tryNext(), null)
})

test('a secondary stream keeps its preference for event pages and lookups while other clients read primaries', async (t) => {
  const { items, split, cluster, db } = await setup(t, { replicasPerShard: 3 })
  await split()
  await items.insertOne({ _id: 1, x: 5 })
  const stream = await start(items, { readPreference: 'secondary', fullDocument: 'updateLookup' })
  const other = await start(db)
  await items.updateOne({ x: 5 }, { $set: { updated: 1 } })
  await read(other, 'update')
  const counts = () =>
    cluster.shards.flatMap((s) => [
      s.primary.reads,
      s.members.filter((m) => m.secondary).reduce((n, m) => n + m.reads, 0),
    ])
  const before = counts()
  const row = await read(stream, 'update')
  assert.equal(row.fullDocument.updated, 1)
  assert.deepEqual(
    counts().map((n, i) => n - before[i]),
    [0, 1, 0, 2],
  )
  await db.createCollection('view', { viewOn: 'items', pipeline: [] })
  await assert.rejects(db.collection('view').watch([], opts).tryNext(), { code: 166 })
})

test('an inline checkpoint from an older directory stays resumable through the storage upgrade', async (t) => {
  const s = await setup(t)
  await s.split()
  const stream = await start(s.items)
  await s.items.insertOne({ _id: 1, x: -1 })
  const token = (await read(stream, 'insert'))._id
  await s.items.insertOne({ _id: 2, x: 2 })
  await s.close()
  const path = join(s.directory, 'catalog.bson')
  const catalog = await readSnapshot(await readFile(path))
  const events = []
  for (const shard of catalog.shards) {
    const dir = join(s.directory, 'shards', shard._id)
    const data = await readSnapshot(await readFile(join(dir, shard.generation + '.bson')))
    events.push(...data.events)
    delete data.events
    const bytes = await snapshot(data)
    shard.generation = Buffer.from(bytes.subarray(0, 32)).toString('hex')
    await writeFile(join(dir, shard.generation + '.bson'), bytes)
  }
  delete catalog.history.retained
  catalog.history.entries = events
    .sort((a, b) => a.position - b.position)
    .map(({ entry }) => {
      delete entry.shard
      return entry
    })
  await writeFile(path, await snapshot(catalog))
  const upgraded = await s.open()
  await upgraded.items.insertOne({ _id: 3, x: -3 })
  await upgraded.close()
  const restored = await s.open()
  const replay = restored.items.watch([], { ...opts, resumeAfter: token })
  assert.equal((await read(replay, 'insert')).documentKey._id, 2)
  assert.equal((await read(replay, 'insert')).documentKey._id, 3)
  assert.equal(await replay.tryNext(), null)
})

test('expanded shard-key changes replay across restart and preserve historical document keys', async (t) => {
  const s = await setup(t)
  await s.split()
  const key = { x: 1, y: 1 }
  await s.items.createIndex(key)
  const events = await start(s.items, { showExpandedEvents: true })
  const ordinary = await start(s.items)
  await s.items.insertOne({ _id: 1, x: 1, y: 2 })
  const first = await read(events, 'insert')
  assert.deepEqual(first.documentKey, { x: 1, _id: 1 })
  await s.admin.command({ refineCollectionShardKey: ns, key })
  const refine = await read(events, 'refineCollectionShardKey')
  assert.deepEqual(refine.collectionUUID, first.collectionUUID)
  assert.deepEqual(refine.operationDescription, { shardKey: key, oldShardKey: { x: 1 } })
  await s.items.insertOne({ _id: 2, x: -1, y: 3 })
  await s.admin.command({ reshardCollection: ns, key: { y: 1 }, numInitialChunks: 1 })
  await s.items.insertOne({ _id: 3, x: 0, y: 4 })
  for (const documentKey of [
    { x: 1, _id: 1 },
    { x: -1, y: 3, _id: 2 },
    { y: 4, _id: 3 },
  ])
    assert.deepEqual((await read(ordinary, 'insert')).documentKey, documentKey)
  await s.close()
  const { items } = await s.open()
  const replay = items.watch([], { ...opts, showExpandedEvents: true, resumeAfter: refine._id })
  assert.deepEqual((await read(replay, 'insert')).documentKey, { x: -1, y: 3, _id: 2 })
  const change = await read(replay, 'reshardCollection')
  assert.deepEqual(change.collectionUUID, first.collectionUUID)
  const last = await read(replay, 'insert')
  assert.notDeepEqual(last.collectionUUID, first.collectionUUID)
  assert.deepEqual(change.operationDescription, {
    reshardUUID: last.collectionUUID,
    shardKey: { y: 1 },
    oldShardKey: key,
    unique: false,
    numInitialChunks: 1,
  })
  assert.deepEqual(last.documentKey, { y: 4, _id: 3 })
  assert.equal(await replay.tryNext(), null)
})
