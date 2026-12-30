import assert from 'node:assert/strict'
import { randomUUID } from 'node:crypto'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { test } from 'node:test'
import { MongoClient } from 'mongodb'
import { MongoDB } from '../dist/index.js'
import { startServer, startShardedCluster } from '../dist/server.js'
import { validationSnapshot } from '../dist/catalog/validate.js'

const table = (db) => db[validationSnapshot]().state.get('items')
function fixture(t) {
  const db = MongoDB.memory({ databaseName: 'shop' })
  t.after(() => db.close())
  return db
}
async function seed(db) {
  const c = db.collection('items')
  await c.insertMany([
    { _id: 1, n: [1, 2], sku: 'abc' },
    { _id: 2, n: 3, sku: 'def' },
    { _id: 3, n: 4, sku: 'ghi' },
  ])
  await c.createIndex({ n: 1 })
  await c.createIndex({ sku: 1 }, { unique: true, collation: { locale: 'en', strength: 2 } })
  await c.deleteOne({ _id: 1 })
  return c
}
const multikey = async (c) => (await c.find().hint('n_1').explain('executionStats')).isMultiKey
const usage = (c) => c.aggregate([{ $indexStats: {} }, { $sort: { name: 1 } }]).toArray()

test('a rebuild replaces every index tree and usage counter while retaining data and identity', async (t) => {
  const db = fixture(t),
    c = await seed(db)
  const before = table(db)
  assert.equal(await multikey(c), true)
  await c.find().hint('n_1').toArray()
  assert((await usage(c)).some((i) => Number(i.accesses.ops) > 0))
  const stream = c.watch([], { showExpandedEvents: true })
  await stream.tryNext()
  const oldSpecs = await c.indexes()
  const result = await c.reIndex()
  const after = table(db)
  assert.deepEqual(result, {
    nIndexesWas: 3,
    nIndexes: 3,
    indexes: oldSpecs.map((spec) => ({ v: 2, ...spec })),
  })
  assert.equal(before.uuid, after.uuid)
  assert.equal(before.docs, after.docs)
  for (const [name, index] of before.indexes) {
    const fresh = after.indexes.get(name)
    assert.notEqual(fresh.identity, index.identity)
    assert.notEqual(fresh.buckets, index.buckets)
    assert.notEqual(fresh.usage, index.usage)
  }
  assert((await usage(c)).every((i) => Number(i.accesses.ops) === 0))
  assert.equal(await multikey(c), false)
  assert.deepEqual(before.indexes.get('n_1').multiKeyPaths, [['n']])
  assert.equal((await c.validate({ full: true })).valid, true)
  result.indexes[1].key.n = -1
  result.indexes[2].collation.strength = 1
  assert.deepEqual(await c.indexes(), oldSpecs)
  assert.deepEqual(await db.collectionByUUID(before.uuid).distinct('n'), [3, 4])
  assert.equal(await stream.tryNext(), null)
  await stream.close()
  await assert.rejects(c.insertOne({ _id: 4, sku: 'DEF' }), { code: 11000 })
})

test('index damage is rebuilt from records and a later invalid specification cancels the whole batch', async (t) => {
  const db = fixture(t),
    c = await seed(db)
  const old = table(db)
  old.indexes.get('n_1').buckets.delete([3])
  old.indexes.get('sku_1').spec.name = 'invalid'
  await assert.rejects(c.reIndex(), { code: 67 })
  assert.equal(table(db), old)
  assert.equal(old.indexes.get('n_1').buckets.get([3]), undefined)
  old.indexes.get('sku_1').spec.name = 'sku_1'
  const row = old.docs.get(3)
  old.docs.set(3, { ...row, sku: 'DEF' })
  await assert.rejects(c.reIndex(), { code: 11000 })
  assert.equal(table(db), old)
  old.docs.set(3, row)
  await c.reIndex()
  assert.deepEqual(await c.find({ n: 3 }).hint('n_1').toArray(), [{ _id: 2, n: 3, sku: 'def' }])
  assert.equal((await c.validate({ full: true })).valid, true)
})

test('storage failure retains the previous generation and a queued retry includes earlier writes', async (t) => {
  let saved,
    fail = false
  const storage = {
    async load() {
      return saved
    },
    async save(bytes) {
      if (fail) throw Error('save refused')
      saved = bytes.slice()
    },
  }
  let db = await MongoDB.open({ storage })
  t.after(() => db.close())
  const c = await seed(db)
  const old = table(db)
  fail = true
  await assert.rejects(c.reIndex(), /save refused/)
  assert.equal(table(db), old)
  assert.equal(await multikey(c), true)
  fail = false
  await Promise.all([
    c.insertOne({ _id: 4, n: 8, sku: 'xyz' }),
    c.reIndex(),
    c.updateOne({ _id: 4 }, { $set: { n: 9 } }),
  ])
  await db.close()
  db = await MongoDB.open({ storage })
  const restored = db.collection('items')
  assert.equal(await multikey(restored), false)
  assert.deepEqual(await restored.find({ n: 9 }).hint('n_1').toArray(), [
    { _id: 4, n: 9, sku: 'xyz' },
  ])
  assert.equal((await restored.validate({ full: true })).valid, true)
})

test('rebuilt multikey metadata survives incremental checkpoints and keeps pinned sessions intact', async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'reindex-'))
  const open = () =>
    MongoDB.open({ path: join(dir, 'store'), incremental: { checkpointInterval: 3 } })
  let db = await open()
  t.after(async () => {
    await db.close()
    await rm(dir, { recursive: true, force: true })
  })
  const c = await seed(db)
  const session = db.startSession({ snapshot: true })
  const pinned = session.collection('items')
  assert.equal(await multikey(pinned), true)
  await c.reIndex()
  assert.equal(await multikey(c), false)
  assert.equal(await multikey(pinned), true)
  await assert.rejects(pinned.reIndex(), { code: 72 })
  await session.endSession()
  await db.close()
  db = await open()
  assert.equal(await multikey(db.collection('items')), false)
  assert.equal((await db.collection('items').validate({ full: true })).valid, true)
})

test('a fresh wildcard tree discards historical paths and keeps live array keys', async (t) => {
  const db = fixture(t),
    c = db.collection('items')
  await c.createIndex({ 'attrs.$**': 1 }, { name: 'paths' })
  await c.insertMany([
    { _id: 1, attrs: { retired: [1, 2] } },
    { _id: 2, attrs: { live: [3, 4] } },
  ])
  await c.deleteOne({ _id: 1 })
  const before = await c.validate({ full: true })
  assert.equal(before.keysPerIndex.paths, 4)
  await c.reIndex()
  const after = await c.validate({ full: true })
  assert.equal(after.valid, true)
  assert.equal(after.keysPerIndex.paths, 3)
  assert.deepEqual(await c.find({ 'attrs.live': 4 }).hint('paths').toArray(), [
    { _id: 2, attrs: { live: [3, 4] } },
  ])
})

test('the rebuilt catalog clears cached plans and preserves index filters', async (t) => {
  const c = fixture(t).collection('items')
  await c.insertMany(Array.from({ length: 300 }, (_, i) => ({ _id: i, p: i % 3, q: i % 15 })))
  await c.createIndex({ p: 1 })
  await c.createIndex({ q: 1 })
  const query = { p: 1, q: 1 }
  await c.planCacheSetFilter({ query: { p: 1 }, indexes: ['p_1'] })
  for (let i = 0; i < 2; i++) await c.find(query).toArray()
  assert.equal((await c.planCacheStats().toArray()).length, 1)
  const filters = await c.planCacheListFilters()
  await c.reIndex()
  assert.deepEqual(await c.planCacheStats().toArray(), [])
  assert.deepEqual(await c.planCacheListFilters(), filters)
  assert.equal((await c.find(query).toArray()).length, 20)
})

test('clustered storage stays in place and time series expose physical index specs through buckets', async (t) => {
  const db = fixture(t)
  const c = await db.createCollection('items', {
    clusteredIndex: { key: { _id: 1 }, unique: true },
  })
  const primary = table(db).indexes.get('_id_')
  assert.deepEqual(await c.reIndex(), { nIndexesWas: 0, nIndexes: 0, indexes: [] })
  await c.insertMany([
    { _id: 3, n: 2 },
    { _id: 1, n: 3 },
  ])
  await c.createIndex({ n: -1 })
  assert.deepEqual(await c.reIndex(), {
    nIndexesWas: 1,
    nIndexes: 1,
    indexes: [{ v: 2, key: { n: -1 }, name: 'n_-1' }],
  })
  assert.equal(table(db).indexes.get('_id_').identity, primary.identity)
  assert.deepEqual(
    (await c.find().toArray()).map((d) => d._id),
    [1, 3],
  )
  const ts = await db.createCollection('sensors', {
    timeseries: { timeField: 'tm', metaField: 'station' },
  })
  await ts.insertOne({ tm: new Date(0), station: 'a', n: 1 })
  await ts.createIndex({ n: -1 })
  await assert.rejects(ts.reIndex(), { code: 166 })
  const buckets = db.collection('system.buckets.sensors')
  const result = await buckets.reIndex()
  assert.equal(result.nIndexes, 2)
  assert.deepEqual(
    result.indexes,
    (await buckets.indexes()).map((i) => ({ v: 2, ...i })),
  )
  assert.deepEqual(result.indexes[1].key, { 'control.max.n': -1, 'control.min.n': -1 })
  assert.equal((await ts.validate({ full: true })).valid, true)
  const view = await db.createCollection('v', { viewOn: 'items', pipeline: [] })
  await assert.rejects(view.reIndex(), { code: 166 })
  await assert.rejects(db.collection('missing').reIndex(), { code: 26 })
  await assert.rejects(
    db.transaction((tx) => tx.collection('items').reIndex()),
    { code: 263 },
  )
})

async function connect(t, server, auth) {
  const client = new MongoClient(server.uri, auth ? { auth, authSource: 'admin' } : {})
  t.after(async () => {
    await client.close()
    await server.close()
  })
  return client
}

test('standalone reIndex kills only cursors using a replaced tree', async (t) => {
  const client = await connect(t, await startServer())
  const db = client.db('shop')
  const session = client.startSession({ causalConsistency: false })
  const run = (cmd) => db.command(cmd, { session })
  const c = db.collection('items')
  await c.insertMany([
    { _id: 1, n: 1 },
    { _id: 2, n: 2 },
    { _id: 3, n: 3 },
  ])
  await c.createIndex({ n: 1 })
  const scans = []
  for (const hint of ['_id_', 'n_1', { $natural: 1 }])
    scans.push((await run({ find: 'items', hint, batchSize: 1 })).cursor)
  const rebuilt = await run({ reIndex: 'items' })
  assert.deepEqual(rebuilt.indexes, await c.listIndexes().toArray())
  const more = (i) => run({ getMore: scans[i].id, collection: 'items' })
  for (const i of [0, 1]) await assert.rejects(more(i), { code: 175, codeName: 'QueryPlanKilled' })
  assert.deepEqual((await more(2)).cursor.nextBatch, [
    { _id: 2, n: 2 },
    { _id: 3, n: 3 },
  ])
  await assert.rejects(run({ reIndex: 'items', apiVersion: '1', apiStrict: true }), { code: 323 })
  await assert.rejects(run({ reIndex: 'items', writeConcern: { w: 1 } }), { code: 72 })
  await assert.rejects(run({ reIndex: 'items', readConcern: { level: 'majority' } }), { code: 72 })
  await assert.rejects(run({ reIndex: 1 }), { code: 73 })
  await assert.rejects(run({ explain: { reIndex: 'items' } }), { code: 20 })
  await session.endSession()
})

test('a timed out reIndex leaves the original cursor usable during a backup lock', async (t) => {
  const client = await connect(t, await startServer())
  const db = client.db('shop'),
    admin = client.db('admin')
  await db.collection('items').insertMany([{ _id: 1 }, { _id: 2 }])
  const session = client.startSession()
  const { cursor } = await db.command({ find: 'items', hint: '_id_', batchSize: 1 }, { session })
  await admin.command({ fsync: 1, lock: true })
  try {
    await assert.rejects(db.command({ reIndex: 'items', maxTimeMS: 40 }), { code: 50 })
  } finally {
    await admin.command({ fsyncUnlock: 1 })
  }
  const next = await db.command({ getMore: cursor.id, collection: 'items' }, { session })
  assert.deepEqual(next.cursor.nextBatch, [{ _id: 2 }])
  await session.endSession()
})

test('replica sets and routers enforce their command availability', async (t) => {
  const replica = await connect(t, await startServer({ transactions: true }))
  const db = replica.db('shop')
  await assert.rejects(db.command({ reIndex: 'items' }), { code: 20 })
  const session = replica.startSession()
  session.startTransaction()
  await assert.rejects(db.command({ reIndex: 'items' }, { session }), { code: 263 })
  await session.abortTransaction().catch(() => {})
  await session.endSession()
  const directory = await mkdtemp(join(tmpdir(), 'reindex-router-'))
  try {
    const router = await startShardedCluster({ directory })
    const client = new MongoClient(router.uri)
    try {
      assert.equal((await client.db().command({ listCommands: 1 })).commands.reIndex, undefined)
      await assert.rejects(client.db('shop').command({ reIndex: 'items' }), { code: 59 })
    } finally {
      await client.close()
      await router.close()
    }
  } finally {
    await rm(directory, { recursive: true, force: true })
  }
})

test('the reIndex privilege can be granted for a single collection', async (t) => {
  const password = randomUUID()
  const server = await startServer({
    auth: {
      users: [
        { user: 'owner', pwd: password, roles: ['root'] },
        { user: 'worker', pwd: password, roles: ['maintenance'] },
      ],
      roles: [
        {
          role: 'maintenance',
          db: 'admin',
          roles: [],
          privileges: [{ resource: { db: 'shop', collection: 'items' }, actions: ['reIndex'] }],
        },
      ],
    },
  })
  const owner = await connect(t, server, { username: 'owner', password })
  await owner.db('shop').createCollection('items')
  await owner.db('shop').createCollection('other')
  const user = new MongoClient(server.uri, {
    auth: { username: 'worker', password },
    authSource: 'admin',
  })
  try {
    const shop = user.db('shop')
    assert.equal((await shop.command({ reIndex: 'items' })).nIndexes, 1)
    await assert.rejects(shop.command({ reIndex: 'other' }), { code: 13 })
    await assert.rejects(shop.command({ find: 'items' }), { code: 13 })
  } finally {
    await user.close()
  }
})

test('queued rebuilds honor cancellation, time limits and session operation tracking', async (t) => {
  const db = fixture(t),
    c = await seed(db)
  const original = table(db)
  const session = db.startSession()
  const s = session.collection('items')
  const controller = new AbortController()
  const reason = new Error('cancelled maintenance')
  await db.fsync({ lock: true })
  try {
    const options = { signal: controller.signal, comment: 'waiting' }
    const waiting = assert.rejects(s.reIndex(options), (err) => err === reason)
    const [op] = (await db.currentOp({ 'command.comment': 'waiting' })).inprog
    assert.equal(op.ns, 'shop.items')
    assert.equal(String(op.lsid.id), String(session.id.id))
    controller.abort(reason)
    await waiting
    await assert.rejects(s.reIndex(options), (err) => err === reason)
    await assert.rejects(c.reIndex({ maxTimeMS: 10 }), { code: 50 })
    const killed = assert.rejects(c.reIndex({ comment: 'kill' }), { code: 11601 })
    const [pending] = (await db.currentOp({ 'command.comment': 'kill' })).inprog
    await db.killOp(pending.opid)
    await killed
    assert.deepEqual((await db.currentOp({ 'command.reIndex': 'items' })).inprog, [])
  } finally {
    await db.fsyncUnlock()
    await session.endSession()
  }
  await c.count()
  assert.equal(table(db), original)
  await assert.rejects(c.reIndex({ signal: {} }), { code: 14 })
  for (const maxTimeMS of [-1, '1', null, NaN, 2.5])
    await assert.rejects(c.reIndex({ maxTimeMS }), { code: 2 })
  assert.equal((await c.reIndex({ maxTimeMS: 0 })).nIndexes, 3)
})

test('cooperative rebuilds can stop mid-scan and let the next writer proceed', async (t) => {
  const db = fixture(t),
    c = db.collection('items')
  await c.insertMany(Array.from({ length: 1024 }, (_, i) => ({ _id: i, n: i % 16 })))
  await c.createIndex({ n: 1 })
  const old = table(db)
  let time = 0
  t.mock.method(globalThis.performance, 'now', () => (time += 10))
  await assert.rejects(c.reIndex({ maxTimeMS: 25 }), { code: 50 })
  assert.equal(table(db), old)
  const controller = new AbortController()
  const stopped = assert.rejects(c.reIndex({ signal: controller.signal }), { name: 'AbortError' })
  await new Promise((resolve) => setTimeout(resolve, 0))
  controller.abort()
  await stopped
  const next = c.insertOne({ _id: 1024, n: 16 })
  await next
  for (const [name, index] of old.indexes)
    assert.equal(table(db).indexes.get(name).identity, index.identity)
  assert.equal((await c.findOne({ n: 16 }, { hint: 'n_1' }))._id, 1024)
})

test('an abort after the storage handoff reports the actual save result', async (t) => {
  const entered = Promise.withResolvers(),
    release = Promise.withResolvers()
  let hold = false
  const db = await MongoDB.open({
    storage: {
      async load() {},
      async save() {
        if (hold) {
          entered.resolve()
          await release.promise
        }
      },
    },
  })
  t.after(async () => {
    release.resolve()
    await db.close()
  })
  const c = await seed(db)
  const before = table(db)
  hold = true
  const control = new AbortController()
  const done = c.reIndex({ signal: control.signal })
  await entered.promise
  control.abort()
  release.resolve()
  assert.equal((await done).nIndexes, 3)
  assert.notEqual(table(db), before)
  assert.equal(await multikey(c), false)
})

test(
  'a driver can use currentOp and killOp during an active rebuild',
  { timeout: 10000 },
  async (t) => {
    const db = MongoDB.memory({ databaseName: 'shop' })
    const server = await startServer({ db, database: 'shop' })
    const client = new MongoClient(server.uri)
    t.after(async () => {
      await client.close()
      await server.close()
      await db.close()
    })
    const admin = client.db('admin'),
      shop = client.db('shop')
    await Promise.all([admin.command({ ping: 1 }), shop.command({ ping: 1 })])
    await db
      .collection('items')
      .insertMany(Array.from({ length: 4096 }, (_, i) => ({ _id: i, n: i })))
    await db.collection('items').createIndex({ n: 1 })
    const original = table(db)
    let time = 0
    t.mock.method(globalThis.performance, 'now', () => (time += 10))
    const active = assert.rejects(shop.command({ reIndex: 'items', comment: 'active' }), {
      code: 11601,
      codeName: 'Interrupted',
    })
    let row
    for (let i = 0; i < 50 && !row; i++) {
      const reply = await admin.command({ currentOp: 1, 'command.comment': 'active' })
      row = reply.inprog[0]
    }
    assert.equal(row?.ns, 'shop.items')
    await admin.command({ killOp: 1, op: row.opid })
    await active
    await shop.collection('items').findOne({ _id: 1 })
    assert.equal(table(db), original)
    await assert.rejects(shop.command({ reIndex: 'items', maxTimeMS: 20 }), { code: 50 })
    assert.equal(table(db), original)
  },
)
