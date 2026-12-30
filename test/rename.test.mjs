import assert from 'node:assert/strict'
import { test } from 'node:test'
import { MongoClient, MongoWriteConcernError, UUID as DriverUUID } from 'mongodb'
import { EmbeddedClient, FileCommitError, Long, MongoDB, UUID } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { sameRevision } from '../dist/storage/storage.js'
import 'fake-indexeddb/auto'

function adapter() {
  return {
    saves: 0,
    async load() {
      return this.bytes
    },
    async save(bytes, previous) {
      sameRevision(this.bytes, previous)
      this.saves++
      this.bytes = bytes
    },
  }
}
async function drain(stream) {
  const events = []
  for (let e; (e = await stream.tryNext());) events.push(e)
  return events
}
const info = (client, db, name) => client.db(db).listCollections({ name }).next()
const source = (client) => client.db('a').collection('items')
const target = (client) => client.db('b').collection('archive.items')
const move = (client, opts) => client.renameCollection('a.items', 'b.archive.items', opts)
async function fixture(client) {
  await source(client).insertMany([
    { _id: 1, n: 'a' },
    { _id: 2, n: 'b' },
  ])
  await source(client).createIndex({ n: 1 }, { unique: true })
  await target(client).insertOne({ _id: 3 })
}
const ids = async (c) => (await c.find().toArray()).map((row) => row._id)
const current = async (client) => [await ids(source(client)), await ids(target(client))]
const expectedBefore = [[1, 2], [3]],
  expectedAfter = [[], [1, 2]]

for (const backend of ['storage', 'indexedDB'])
  test(
    backend + ' publishes both roots and all watch scopes with one persistent rename',
    async (t) => {
      const opts =
        backend === 'storage' ? { storage: adapter() } : { indexedDB: crypto.randomUUID() }
      const client = await EmbeddedClient.open(opts)
      await fixture(client)
      const original = await info(client, 'a', 'items'),
        replaced = await info(client, 'b', 'archive.items')
      const expanded = { showExpandedEvents: true }
      const all = client.watch([], expanded),
        from = source(client).watch([], expanded),
        to = target(client).watch([], expanded)
      const checkpoint = all.resumeToken
      const saved = opts.storage?.saves
      await assert.rejects(move(client), { code: 48 })
      assert.deepEqual(await current(client), expectedBefore)
      assert.deepEqual(await drain(all), [])
      const moved = await move(client, { dropTarget: true })
      if (opts.storage) assert.equal(opts.storage.saves, saved + 1)
      assert.equal(moved.collectionName, 'archive.items')
      assert.deepEqual(await current(client), expectedAfter)
      const next = await info(client, 'b', 'archive.items')
      assert.notDeepEqual(next.info.uuid, original.info.uuid)
      assert.notDeepEqual(next.info.uuid, replaced.info.uuid)
      const events = await drain(all)
      assert.deepEqual(
        events.map((e) => e.operationType),
        ['create', 'createIndexes', 'insert', 'insert', 'rename', 'drop'],
      )
      const [create, index, first, second, rename, drop] = events
      assert.match(create.ns.coll, /^tmp[a-zA-Z0-9]{5}\.renameCollection$/)
      for (const e of events.slice(0, -1)) {
        assert.deepEqual(e.collectionUUID, next.info.uuid)
        assert.deepEqual(e.ns, create.ns)
      }
      assert.deepEqual(rename.to, { db: 'b', coll: 'archive.items' })
      assert.deepEqual(rename.operationDescription, {
        dropTarget: replaced.info.uuid,
        to: rename.to,
      })
      assert.deepEqual(drop.ns, { db: 'a', coll: 'items' })
      assert.deepEqual(drop.collectionUUID, original.info.uuid)
      assert.deepEqual(first.clusterTime, second.clusterTime)
      for (const [a, b] of [
        [create, index],
        [index, first],
        [second, rename],
        [rename, drop],
      ])
        assert(a.clusterTime.compare(b.clusterTime) < 0)
      for (const [stream, event] of [
        [from, drop],
        [to, rename],
      ]) {
        assert.deepEqual(await stream.tryNext(), event)
        const end = await stream.tryNext()
        assert.equal(end.operationType, 'invalidate')
        assert.deepEqual(end.clusterTime, event.clusterTime)
        assert(stream.closed)
      }
      assert.deepEqual((await client.listDatabases({ nameOnly: true })).databases, [{ name: 'b' }])
      await client.close()
      const again = await EmbeddedClient.open(opts)
      t.after(() => again.close())
      assert.deepEqual(await current(again), expectedAfter)
      assert.deepEqual(await info(again, 'b', 'archive.items'), next)
      assert.deepEqual(
        await drain(again.watch([], { ...expanded, resumeAfter: checkpoint })),
        events,
      )
      assert.deepEqual(
        await drain(again.watch([], { ...expanded, resumeAfter: first._id })),
        events.slice(3),
      )
      assert.deepEqual(
        await drain(again.watch([], { ...expanded, startAtOperationTime: rename.clusterTime })),
        [rename, drop],
      )
      await assert.rejects(target(again).insertOne({ _id: 5, n: 'a' }), { code: 11000 })
    },
  )

test('same-database UUID guards bind both namespaces at the time the rename commits', async (t) => {
  const client = new EmbeddedClient()
  t.after(() => client.close())
  const original = source(client)
  await original.insertOne({ _id: 1 })
  await client.db('a').collection('destination').insertOne({ _id: 2 })
  const uuid = (await info(client, 'a', 'items')).info.uuid,
    other = (await info(client, 'a', 'destination')).info.uuid
  await assert.rejects(
    original.rename('destination', { collectionUUID: other, dropTarget: true }),
    (e) =>
      e.code === 361 &&
      e.details.actualCollection === 'destination' &&
      e.details.expectedCollection === 'items',
  )
  await assert.rejects(
    original.rename('destination', { dropTarget: new UUID() }),
    (e) => e.code === 361 && e.details.actualCollection === null,
  )
  await assert.rejects(move(client, { collectionUUID: uuid }), { code: 72 })
  await assert.rejects(move(client, { dropTarget: other }), { code: 72 })
  const stream = client.watch([], { showExpandedEvents: true })
  const moved = await original.rename('destination', { dropTarget: other, collectionUUID: uuid })
  assert.deepEqual(await ids(moved), [1])
  assert.deepEqual((await info(client, 'a', 'destination')).info.uuid, uuid)
  const [e] = await drain(stream)
  assert.equal(e.operationType, 'rename')
  assert.deepEqual(e.operationDescription, {
    dropTarget: other,
    to: { db: 'a', coll: 'destination' },
  })
  await assert.rejects(
    original.rename('moved', { collectionUUID: uuid }),
    (e) => e.code === 361 && e.details.actualCollection === 'destination',
  )
})

test('rename copies validation, collation, TTL, text and multikey indexes and restarts record IDs', async (t) => {
  const client = new EmbeddedClient({ ttlMonitorIntervalMS: 0 })
  t.after(() => client.close())
  const c = await client.db('a').createCollection('items', {
    collation: { locale: 'en', strength: 2 },
    validator: { ok: true },
  })
  await c.createIndex({ n: 1 }, { unique: true })
  await c.createIndex({ expires: 1 }, { expireAfterSeconds: 0 })
  await c.createIndex({ 'tags.v': 1 })
  await c.createIndex({ body: 'text' }, { collation: { locale: 'simple' } })
  await c.insertMany([
    { _id: 1, ok: true, n: 'discard', tags: [{ v: 1 }] },
    { _id: 2, ok: true, n: 'Ada', body: 'fast fox', expires: new Date(1) },
  ])
  await c.deleteOne({ _id: 1 })
  const before = await c.indexes()
  const d = await move(client)
  assert.deepEqual(await d.indexes(), before)
  assert.deepEqual((await d.find().showRecordId().next()).$recordId, Long.ONE)
  assert.equal((await d.findOne({ n: 'ada' }))._id, 2)
  assert.equal(
    (
      await d
        .find({ $text: { $search: 'fox' } })
        .collation({ locale: 'simple' })
        .next()
    )._id,
    2,
  )
  await assert.rejects(d.insertOne({ _id: 3, n: 'ADA', ok: true }), { code: 11000 })
  await assert.rejects(d.insertOne({ _id: 3, n: 'Bob' }), { code: 121 })
  assert.equal((await client.db('a').runTTLPass(new Date(2))).deletedCount, 0)
  assert.equal((await client.db('b').runTTLPass(new Date(2))).deletedCount, 1)
})

test('a failed prepared index copy cleans up the temporary namespace and retains the old target', async (t) => {
  const storage = adapter()
  const client = await EmbeddedClient.open({ storage })
  const c = source(client)
  const rows = Array.from({ length: 502 }, (_, i) => ({ _id: i, n: i === 501 ? 500 : i }))
  await c.insertMany(rows)
  await c.createIndex({ n: 1 })
  await client.db('a').modifyCollection('items', { index: { name: 'n_1', prepareUnique: true } })
  await target(client).insertOne({ _id: 'old' })
  const s = client.watch([], { showExpandedEvents: true })
  const checkpoint = s.resumeToken
  await assert.rejects(move(client, { dropTarget: true }), { code: 11000 })
  const events = await drain(s)
  assert.equal(events.length, 503)
  assert.deepEqual(
    events.slice(0, 2).map((e) => e.operationType),
    ['create', 'createIndexes'],
  )
  assert(events.slice(2, -1).every((e) => e.operationType === 'insert'))
  assert.equal(events.at(-1).operationType, 'drop')
  assert(events.every((e) => e.ns.coll === events[0].ns.coll))
  await client.close()
  const restored = await EmbeddedClient.open({ storage })
  t.after(() => restored.close())
  assert.equal(await source(restored).countDocuments(), 502)
  assert.deepEqual(await ids(target(restored)), ['old'])
  assert.equal((await restored.db('b').listCollections().toArray()).length, 1)
  assert.deepEqual(
    await drain(restored.watch([], { resumeAfter: checkpoint, showExpandedEvents: true })),
    events,
  )
})

test('save rejection keeps data and history intact and queued writers observe the completed move', async () => {
  const storage = adapter(),
    client = await EmbeddedClient.open({ storage })
  await fixture(client)
  const stream = client.watch()
  const save = storage.save.bind(storage)
  storage.save = async () => {
    throw Error('disk full')
  }
  await assert.rejects(move(client, { dropTarget: true }), /disk full/)
  assert.deepEqual(await current(client), expectedBefore)
  assert.deepEqual(await drain(stream), [])
  const started = Promise.withResolvers(),
    finish = Promise.withResolvers()
  storage.save = async (...args) => {
    started.resolve()
    await finish.promise
    return save(...args)
  }
  const writing = move(client, { dropTarget: true })
  await started.promise
  try {
    assert.deepEqual(await current(client), expectedBefore)
    assert.deepEqual(await drain(stream), [])
  } finally {
    finish.resolve()
  }
  const write = target(client).insertOne({ _id: 4, n: 'queued' })
  await Promise.all([write, writing])
  await client.close()
  const again = await EmbeddedClient.open({ storage })
  assert.deepEqual(await current(again), [[], [1, 2, 4]])
  await again.close()
})

test('stale clients and stale source or destination transactions cannot overwrite a moved namespace', async (t) => {
  const storage = adapter(),
    client = await EmbeddedClient.open({ storage })
  t.after(() => client.close())
  await fixture(client)
  const stale = await EmbeddedClient.open({ storage })
  t.after(() => stale.close())
  const first = await client.beginTransaction(),
    second = await client.beginTransaction()
  await source(first).updateOne({ _id: 1 }, { $set: { n: 'old' } })
  await target(second).deleteOne({ _id: 3 })
  await move(client, { dropTarget: true })
  for (const tx of [first, second]) await assert.rejects(tx.commit(), { code: 112 })
  await assert.rejects(
    move(stale, { dropTarget: true }),
    (e) => e.code === 112 && e.details.errInfo.reopenRequired,
  )
  assert.deepEqual(await current(client), expectedAfter)
  assert.deepEqual(await current(stale), expectedBefore)
})

test('driver validates command options before publishing and reports post-rename durability errors', async (t) => {
  const storage = adapter(),
    owner = await EmbeddedClient.open({ storage })
  await fixture(owner)
  const server = await startServer({ client: owner, transactions: true })
  const client = new MongoClient(server.uri)
  t.after(async () => {
    await client.close()
    await server.close()
    await owner.close()
  })
  const admin = client.db('admin'),
    cmd = { renameCollection: 'a.items', to: 'b.archive.items', dropTarget: true }
  for (const [fields, code] of [
    [{ to: 'a.items' }, 20],
    [{ to: 'bad' }, 73],
    [{ to: 'system.system.views' }, 20],
    [{ dropTarget: null }, 14],
    [{ collectionUUID: new DriverUUID() }, 72],
    [{ writeConcern: { w: 51 } }, 9],
    [{ writeConcern: { j: true, fsync: true } }, 9],
    [{ writeConcern: null }, 14],
    [{ maxTimeMS: -1 }, 2],
    [{ unknown: 1 }, 40415],
  ]) {
    await assert.rejects(admin.command({ ...cmd, ...fields }), { code })
  }
  await assert.rejects(client.db().command(cmd), { code: 13 })
  assert.deepEqual(await current(owner), expectedBefore)
  const save = storage.save.bind(storage)
  storage.save = async (...args) => {
    await save(...args)
    throw new FileCommitError(Error('sync'), async () => {})
  }
  await assert.rejects(
    admin.command(cmd),
    (e) => e instanceof MongoWriteConcernError && e.code === 64 && e.errInfo.published,
  )
  assert.deepEqual(await current(owner), expectedAfter)
  const again = await EmbeddedClient.open({ storage })
  assert.deepEqual(await current(again), expectedAfter)
  await again.close()
})

test('replica-set rename applies before an unsatisfiable acknowledgment count is reported', async (t) => {
  const owner = new EmbeddedClient()
  await fixture(owner)
  const server = await startServer({ client: owner, transactions: true })
  const client = new MongoClient(server.uri)
  t.after(async () => {
    await client.close()
    await server.close()
    await owner.close()
  })
  await assert.rejects(
    client.db('admin').command({
      renameCollection: 'a.items',
      to: 'b.archive.items',
      dropTarget: true,
      writeConcern: { w: 2 },
    }),
    (e) => e instanceof MongoWriteConcernError && e.code === 100,
  )
  assert.deepEqual(await current(owner), expectedAfter)
})

test('a single mounted handle keeps renames within the exposed database and supports UUID guards', async (t) => {
  const db = MongoDB.memory()
  const server = await startServer({ db, database: 'mount' })
  const client = new MongoClient(server.uri)
  t.after(async () => {
    await client.close()
    await server.close()
    await db.close()
  })
  await db.collection('x').insertOne({ _id: 1 })
  const before = await client.db().listCollections({ name: 'x' }).next()
  const cmd = { renameCollection: 'mount.x', to: 'other.y' }
  await assert.rejects(client.db('admin').command(cmd), { code: 26 })
  await client.db('admin').command({ ...cmd, to: 'mount.y', collectionUUID: before.info.uuid })
  assert.deepEqual(await db.collection('y').findOne(), { _id: 1 })
})

test('driver scans guard the original snapshot even when another API moves the collection', async (t) => {
  const owner = new EmbeddedClient()
  await fixture(owner)
  const server = await startServer({ client: owner })
  const client = new MongoClient(server.uri)
  t.after(async () => {
    await client.close()
    await server.close()
    await owner.close()
  })
  const embedded = source(owner).find()
  assert.equal((await embedded.next())._id, 1)
  const originals = client.db('a').collection('items')
  const cursor = originals.find().batchSize(1)
  assert.equal((await cursor.next())._id, 1)
  const invalidated = originals.aggregate([{ $match: { n: { $gte: 'a' } } }], { batchSize: 1 })
  assert.equal((await invalidated.next())._id, 1)
  const pinned = originals.aggregate([{ $group: { _id: '$n' } }], { batchSize: 1 })
  const first = await pinned.next()
  await move(owner, { dropTarget: true })
  await source(owner).insertOne({ _id: 9, n: 'new' })
  for (const scan of [cursor, invalidated])
    await assert.rejects(scan.next(), { code: 175, codeName: 'QueryPlanKilled' })
  assert.deepEqual([first._id, (await pinned.next())._id].sort(), ['a', 'b'])
  assert.deepEqual(await embedded.toArray(), [{ _id: 2, n: 'b' }])
})

test('a getMore validates the index incarnation and consumes a killed cursor once', async (t) => {
  const server = await startServer()
  const client = new MongoClient(server.uri)
  t.after(async () => {
    await client.close()
    await server.close()
  })
  const db = client.db(),
    items = db.collection('items')
  await items.insertMany([
    { _id: 1, n: 1 },
    { _id: 2, n: 2 },
    { _id: 3, n: 3 },
  ])
  await items.createIndex({ n: 1 })
  const session = client.startSession()
  try {
    const { cursor } = await db.command({ find: 'items', hint: 'n_1', batchSize: 1 }, { session })
    const more = () =>
      db.command({ getMore: cursor.id, collection: 'items', batchSize: 1 }, { session })
    await items.insertOne({ _id: 4, n: 4 })
    await items.createIndex({ other: 1 })
    assert.equal((await more()).cursor.nextBatch[0]._id, 2)
    await items.dropIndex('n_1')
    await items.createIndex({ n: 1 })
    await assert.rejects(more(), { code: 175, codeName: 'QueryPlanKilled' })
    await assert.rejects(more(), { code: 43, codeName: 'CursorNotFound' })
  } finally {
    await session.endSession()
  }
})

test('terminal unions open each branch on demand with the original command variables', async (t) => {
  const server = await startServer()
  const client = new MongoClient(server.uri)
  t.after(async () => {
    await client.close()
    await server.close()
  })
  const db = client.db(),
    items = db.collection('items')
  await items.insertOne({ _id: 1 })
  const branch = (coll) => ({
    $unionWith: { coll, pipeline: [{ $project: { label: '$$label', at: '$$NOW' } }] },
  })
  const cursor = items.aggregate(
    [{ $project: { at: '$$NOW' } }, branch('left'), branch('empty'), branch('right')],
    { let: { label: 'archive' }, batchSize: 1 },
  )
  const first = await cursor.next()
  await db.collection('left').insertOne({ _id: 2 })
  assert.deepEqual(await cursor.next(), { _id: 2, label: 'archive', at: first.at })
  await db.collection('right').insertOne({ _id: 3 })
  assert.deepEqual(await cursor.toArray(), [{ _id: 3, label: 'archive', at: first.at }])
})
