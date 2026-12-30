import { test } from 'node:test'
import assert from 'node:assert/strict'
import { MongoClient } from 'mongodb'
import { EmbeddedClient, MongoDB, Long, UUID, Binary } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { decode, encode } from '../dist/storage/storage.js'
import { store } from '../dist/indexes/indexes.js'

function memory() {
  return {
    async load() {
      return this.data
    },
    async save(data, previous) {
      assert.equal(previous, this.data)
      this.data = data
    },
  }
}
async function connect(t, options = {}) {
  const server = await startServer(options)
  const client = new MongoClient(server.uri)
  t.after(async () => {
    await client.close()
    await server.close()
  })
  return client
}
const names = async (client, filter = {}) =>
  (await client.listDatabases({ filter, nameOnly: true })).databases.map((row) => row.name)

test('database listings use committed namespaces and 64-bit totals after filtering and scaling', async (t) => {
  const client = new EmbeddedClient()
  t.after(() => client.close())
  const z = client.db('z'),
    a = client.db('a')
  await client.db('missing').collection('pending').findOne()
  assert.deepEqual(await client.listDatabases(), {
    ok: 1,
    databases: [],
    totalSize: Long.ZERO,
    totalSizeMb: Long.ZERO,
  })
  await z.collection('items').insertOne({ _id: 1, data: new Binary(new Uint8Array(1048576)) })
  await z.collection('items').createIndex({ x: 1 })
  await a.createCollection('empty')
  await client.db('ä').createCollection('small', { viewOn: 'absent' })
  await client.db('Z').collection('n').insertOne({ _id: 'foo' })
  const result = await client.listDatabases()
  const ordered = ['Z', 'a', 'z', 'ä']
  assert.deepEqual(await names(client), ordered)
  assert.deepEqual(
    result.databases.map((row) => row.name),
    ordered,
  )
  let total = 0
  for (const row of result.databases) {
    const stats = await client.db(row.name).stats()
    assert.equal(row.empty, false)
    assert(row.sizeOnDisk instanceof Long)
    assert.equal(Number(row.sizeOnDisk), stats.totalSize)
    total += stats.totalSize
  }
  assert.equal(Number(result.totalSize), total)
  assert.deepEqual(result.totalSizeMb, Long.ONE)
  const subset = await client.listDatabases({ filter: { name: /^[az]$/, sizeOnDisk: { $gt: 0 } } })
  assert.deepEqual(subset.databases, [result.databases[2]])
  assert.deepEqual(subset.totalSize, subset.databases[0].sizeOnDisk)
  assert.deepEqual(await names(client, { sizeOnDisk: { $exists: true } }), [])
  assert.deepEqual(await names(client, { $expr: { $eq: [{ $toLower: '$name' }, 'z'] } }), [
    'Z',
    'z',
  ])
  await z.dropDatabase()
  await a.dropCollection('empty')
  assert.deepEqual(await names(client), ['Z', 'ä'])
  await client.close()
  await assert.rejects(client.listDatabases(), { code: 91 })
})

test('catalog reads cannot observe half a transaction or a rejected revision', async () => {
  const entered = Promise.withResolvers(),
    release = Promise.withResolvers()
  let reject = false
  const storage = memory(),
    save = storage.save.bind(storage)
  storage.save = async (...args) => {
    entered.resolve()
    await release.promise
    if (reject) throw Error('disk full')
    await save(...args)
  }
  const client = await EmbeddedClient.open({ storage })
  const publish = client.transaction(async (tx) => {
    for (const name of ['z', 'a']) await tx.db(name).collection('n').insertOne({ _id: 1 })
  })
  await entered.promise
  try {
    assert.deepEqual(await names(client), [])
  } finally {
    release.resolve()
  }
  await publish
  assert.deepEqual(await names(client), ['a', 'z'])
  reject = true
  const before = await client.listDatabases()
  await assert.rejects(client.db('x').createCollection('v', { viewOn: 'abc' }), /disk full/)
  await assert.rejects(client.db('a').dropDatabase(), /disk full/)
  assert.deepEqual(await client.listDatabases(), before)
  await client.close()
  const again = await EmbeddedClient.open({ storage })
  assert.deepEqual(await again.listDatabases(), before)
  await again.close()
})

test('collection UUIDs match change events across renames and remain independent of returned objects', async (t) => {
  const client = new EmbeddedClient()
  t.after(() => client.close())
  const db = client.db('books')
  const stream = db.watch([], { showExpandedEvents: true })
  const c = await db.createCollection('people', {
    collation: { locale: 'en', strength: 1 },
    validator: { active: true },
  })
  const first = await stream.tryNext()
  const info = await db.listCollections({ 'info.uuid': first.collectionUUID }).next()
  assert(info.info.uuid instanceof UUID)
  assert.equal(info.name, 'people')
  assert.deepEqual(info.idIndex.collation, info.options.collation)
  assert.equal(info.options.collation.version, '57.1')
  assert.equal(info.info.readOnly, false)
  info.info.uuid.buffer.fill(0)
  info.options.validator.active = false
  await c.rename('employees')
  const next = await db.listCollections({ 'idIndex.name': '_id_' }).next()
  assert.equal(next.name, 'employees')
  assert.deepEqual(next.info.uuid, first.collectionUUID)
  assert.deepEqual(next.options.validator, { active: true })
  await db.dropCollection('employees')
  await db.createCollection('employees')
  assert.notDeepEqual((await db.listCollections().next()).info.uuid, first.collectionUUID)
})

test('view and bucket catalogs follow collMod, reload, last-view removal and explicit catalog drops', async (t) => {
  const storage = memory()
  const first = await EmbeddedClient.open({ storage })
  const db = first.db('db')
  await db.createCollection('v', { viewOn: 'source' })
  const views = db.collection('system.views')
  assert.deepEqual(await views.findOne(), { _id: 'db.v', viewOn: 'source', pipeline: [] })
  await db.createCollection('t', { timeseries: { timeField: 'when', metaField: 'tag' } })
  const rows = await db.listCollections().sort({ name: 1 }).toArray()
  assert.deepEqual(
    rows.map((r) => r.name),
    ['system.buckets.t', 'system.views', 't', 'v'],
  )
  const [bucket, catalog, series, view] = rows
  assert.deepEqual(view.info, { readOnly: true })
  assert.deepEqual(series.info, { readOnly: false })
  assert.equal(bucket.idIndex, undefined)
  assert.equal(bucket.options.clusteredIndex, true)
  assert.deepEqual(
    bucket.options.validator.$jsonSchema.properties.control.properties.min.required,
    ['when'],
  )
  assert(bucket.info.uuid instanceof UUID)
  assert(catalog.info.uuid instanceof UUID)
  assert.equal(await views.countDocuments(), 2)
  const stats = await db.stats()
  assert.deepEqual(
    [stats.collections, stats.views, stats.objects, stats.indexes].map(Number),
    [2, 2, 2, 2],
  )
  assert.deepEqual(
    await db.listCollections({ 'info.readOnly': true }, { nameOnly: true }).toArray(),
    [],
  )
  assert.deepEqual(await db.listCollections({ type: 'view' }, { nameOnly: true }).toArray(), [
    { name: 'v', type: 'view' },
  ])
  await assert.rejects(db.dropCollection('system.views'), { code: 125 })
  await assert.rejects(views.deleteMany({}), { code: 20 })
  await db.modifyCollection('v', { viewOn: 'other', pipeline: [{ $limit: 2 }] })
  await db.modifyCollection('t', { timeseries: { granularity: 'minutes' } })
  const saved = await views.find().sort({ _id: 1 }).toArray()
  assert.deepEqual(saved[1], { _id: 'db.v', viewOn: 'other', pipeline: [{ $limit: 2 }] })
  assert.equal(saved[0].pipeline[0].$_internalUnpackBucket.bucketMaxSpanSeconds, 86400)
  const metadata = await db.listCollections().sort({ name: 1 }).toArray()
  await first.close()
  const second = await EmbeddedClient.open({ storage })
  t.after(() => second.close())
  const reopened = second.db('db')
  assert.deepEqual(await reopened.listCollections().sort({ name: 1 }).toArray(), metadata)
  assert.deepEqual(
    await reopened.collection('system.views').find().sort({ _id: 1 }).toArray(),
    saved,
  )
  await reopened.dropCollection('t')
  await reopened.dropCollection('v')
  assert.deepEqual(await reopened.listCollections().toArray(), [catalog])
  assert.equal(await reopened.collection('system.views').countDocuments(), 0)
  await reopened.createCollection('new', { viewOn: 'c' })
  await reopened.dropCollection('system.views')
  assert.deepEqual(await names(second), [])
})

test('older snapshots restore view definitions and rebinding preserves catalog UUIDs', async () => {
  const storage = memory()
  const first = await MongoDB.open({ storage, databaseName: 'old' })
  await first.createCollection('v', { viewOn: 'pre' })
  await first.close()
  const { state, history } = await decode(storage.data)
  state.delete('system.views')
  storage.data = await encode(state, history)
  const second = await MongoDB.open({ storage, databaseName: 'local' })
  const original = await second.listCollections({ name: 'system.views' }).next()
  assert.equal((await second.collection('system.views').findOne())._id, 'local.v')
  await second.collection('items').insertOne({ _id: 1 })
  await second.close()
  const third = await MongoDB.open({ storage, databaseName: 'reopened' })
  assert.deepEqual(await third.listCollections({ name: 'system.views' }).next(), original)
  assert.equal((await third.collection('system.views').findOne())._id, 'reopened.v')
  await third.close()
})

test('mounted database has its public name, filters and BSON count types', async (t) => {
  const db = MongoDB.memory()
  t.after(() => db.close())
  const client = await connect(t, { database: 'shop', db })
  assert.deepEqual(await names(client.db().admin()), [])
  await db.collection('items').insertOne({ _id: 1 })
  assert.deepEqual(await names(client.db().admin()), ['shop'])
  const raw = await client.db('admin').command({ listDatabases: 1 }, { promoteValues: false })
  for (const v of [raw.totalSize, raw.totalSizeMb, raw.databases[0].sizeOnDisk])
    assert.equal(v._bsontype, 'Long')
  assert.equal(raw.ok._bsontype, 'Double')
  assert.equal(Number(raw.totalSize), (await db.stats()).totalSize)
  const info = await client.db().listCollections({ 'idIndex.key._id': 1 }).next()
  assert.deepEqual(
    info.info.uuid.buffer,
    Buffer.from((await db.listCollections().next()).info.uuid.buffer),
  )
  await client.db().dropDatabase()
  assert.deepEqual(await names(client.db().admin()), [])
})

test('listCollections cursor pins filtered metadata across batches and enforces its namespace', async (t) => {
  const client = await connect(t, { database: 'books' })
  const db = client.db()
  for (const name of ['a', 'b', 'c', 'd']) await db.createCollection(name)
  const { cursor } = await db.command(
    { listCollections: 1, cursor: { batchSize: 0 }, filter: { name: /^[abc]$/ }, nameOnly: true },
    { promoteLongs: false },
  )
  assert.deepEqual(cursor.firstBatch, [])
  assert.equal(cursor.ns, 'books.$cmd.listCollections')
  assert(!cursor.id.isZero())
  await db.collection('c').drop()
  await db.createCollection('aa')
  await assert.rejects(db.command({ getMore: cursor.id, collection: 'wrong' }), { code: 43 })
  const cmd = { getMore: cursor.id, collection: '$cmd.listCollections', batchSize: 2 }
  const first = (await db.command(cmd, { promoteLongs: false })).cursor
  assert.equal(first.nextBatch.length, 2)
  assert(!first.id.isZero())
  const last = (await db.command(cmd, { promoteLongs: false })).cursor
  assert(last.id.isZero())
  assert.deepEqual(
    first.nextBatch.concat(last.nextBatch),
    ['a', 'b', 'c'].map((name) => ({ name, type: 'collection' })),
  )
  await assert.rejects(db.command(cmd), { code: 43 })
})

test('catalog command errors are validated on empty databases', async (t) => {
  const client = await connect(t)
  const admin = client.db('admin')
  for (const [args, code] of [
    [{ filter: [] }, 14],
    [{ filter: { name: { $in: 1 } } }, 2],
    [{ writeConcern: {} }, 72],
    [{ unknownOption: 1 }, 40415],
    [{ filter: { name: { $near: [0, 0] } } }, 5626500],
  ]) {
    await assert.rejects(admin.command({ listDatabases: 1, ...args }), { code })
    await assert.rejects(client.db().command({ listCollections: 1, ...args }), { code })
  }
  await assert.rejects(client.db().command({ listDatabases: 1 }), { code: 13 })
  await assert.rejects(admin.command({ listdatabases: 1 }), { code: 59 })
  await assert.rejects(client.db().command({ listCollections: 1, nameOnly: 1 }), { code: 14 })
  await assert.rejects(client.db().command({ listCollections: 1, cursor: { batchSize: -1 } }), {
    code: 2,
  })
  assert.deepEqual(await names(admin.admin()), [])
})

test('an older system.views table keeps unrelated rows as definitions are restored and rebound', async () => {
  const storage = memory()
  const original = await MongoDB.open({ storage, databaseName: 'old' })
  await original.createCollection('visible', { viewOn: 'source' })
  await original.close()
  const { state, history } = await decode(storage.data)
  const catalog = state.get('system.views')
  const marker = { _id: 'earlier.visible', text: 'legacy' }
  store(catalog, marker)
  storage.data = await encode(state, history)
  const restored = await MongoDB.open({ storage, databaseName: 'new' })
  const definitions = restored.collection('system.views')
  assert.deepEqual(await definitions.find().sort({ _id: 1 }).toArray(), [
    marker,
    { _id: 'new.visible', viewOn: 'source', pipeline: [] },
  ])
  await restored.createCollection('second', { viewOn: 'visible' })
  await restored.close()
  const again = await MongoDB.open({ storage, databaseName: 'new' })
  assert.deepEqual(await again.collection('system.views').findOne({ _id: marker._id }), marker)
  assert.equal(await again.collection('system.views').countDocuments(), 3)
  await again.close()
})
