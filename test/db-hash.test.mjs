import { test } from 'node:test'
import assert from 'node:assert/strict'
import { createHash } from 'node:crypto'
import { mkdtemp, rm } from 'node:fs/promises'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
import { MongoClient, BSON } from 'mongodb'
import { MongoDB, Long, Double, UUID, Binary, serialize } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { validationSnapshot } from '../dist/catalog/validate.js'

const hash = (...chunks) => {
  const h = createHash('md5')
  for (const chunk of chunks) h.update(chunk)
  return h.digest('hex')
}
function fixture(t, name = 'sales') {
  const db = MongoDB.memory({ databaseName: name })
  t.after(() => db.close())
  return db
}
test('dbHash uses raw BSON in _id index order and hex strings in UTF-8 namespace order', async (t) => {
  const db = fixture(t)
  const empty = await db.dbHash()
  assert.deepEqual(empty.collections, {})
  assert.equal(empty.md5, hash())
  assert.equal(empty.host, 'embedded')
  assert(Number.isInteger(empty.timeMillis) && empty.timeMillis >= 0)
  const c = db.collection('2')
  await c.insertMany([
    { v: Long.fromNumber(1), _id: 3 },
    { _id: 1, v: 1 },
    { _id: 2, v: new Double(1) },
  ])
  const items = hash(
    ...[
      { _id: 1, v: 1 },
      { _id: 2, v: new BSON.Double(1) },
      { _id: 3, v: BSON.Long.fromNumber(1) },
    ].map((d) => BSON.serialize(d)),
  )
  const names = ['12', 'constructor', '__proto__', '😀', '\ue000']
  for (const name of names) await db.collection(name).insertOne({ _id: name })
  const expected = Object.fromEntries(
    names.map((name) => [name, hash(BSON.serialize({ _id: name }))]),
  )
  expected['2'] = items
  const result = await db.dbHash()
  assert.deepEqual(result.collections, expected)
  assert.equal(
    result.md5,
    hash(...['12', '2', '__proto__', 'constructor', '\ue000', '😀'].map((name) => expected[name])),
  )
  const filtered = await db.dbHash({ collections: ['absent', '2', '2'] })
  assert.deepEqual(filtered.collections, { 2: items })
  assert.equal(filtered.md5, hash(items))
  assert.equal((await db.dbHash({ collections: [] })).md5, result.md5)
  assert.equal((await db.dbHash({ collections: ['unknown'] })).md5, empty.md5)
  const uuid = filtered.uuids['2']
  assert(uuid instanceof UUID)
  const original = String(uuid)
  uuid.buffer.fill(0)
  assert.equal(String((await db.dbHash()).uuids['2']), original)
  await c.createIndex({ v: 1 })
  assert.equal((await db.dbHash()).md5, result.md5)
  await c.updateOne({ _id: 2 }, { $set: { v: 42 } })
  assert.notEqual((await db.dbHash()).md5, result.md5)
})
test('BSON blocks, large fields, and following short rows match independent driver bytes', async (t) => {
  const db = fixture(t),
    rows = Array.from({ length: 144 }, (_, i) => ({ _id: i, text: 'x'.repeat(i) }))
  const buf = Buffer.alloc(1048899, 0xaa)
  const payloads = [...rows.slice(0, 64), { _id: 63.5, data: new Binary(buf) }, ...rows.slice(64)]
  await db.collection('blocks').insertMany(payloads.toReversed())
  const expected = hash(
    ...payloads.map((d) => BSON.serialize(d.data ? { _id: d._id, data: new BSON.Binary(buf) } : d)),
  )
  assert.equal((await db.dbHash()).collections.blocks, expected)
})
test('the checksum follows physical buckets, catalog definitions, capped rollover and local exclusions', async (t) => {
  const db = fixture(t)
  const log = await db.createCollection('log', { capped: true, size: 8192, max: 2 })
  await log.insertMany([{ _id: 30 }, { _id: 20 }, { _id: 10 }])
  await db.createCollection('tmp.mr.work')
  await db.createCollection('system.profile', { capped: true, size: 4096 })
  await db.createCollection('view', { viewOn: 'log', pipeline: [] })
  const ts = await db.createCollection('samples', {
    timeseries: { timeField: 'date', metaField: 'sensor' },
  })
  await ts.insertMany(
    Array.from({ length: 6 }, (_, i) => ({ _id: i, date: new Date(i * 1000), sensor: i % 2 })),
  )
  const result = await db.dbHash()
  assert.deepEqual(Object.keys(result.collections), [
    'log',
    'system.buckets.samples',
    'system.views',
  ])
  assert.deepEqual(result.capped, ['log'])
  assert.equal(
    result.collections.log,
    hash(BSON.serialize({ _id: 10 }), BSON.serialize({ _id: 20 })),
  )
  for (const name of ['system.buckets.samples', 'system.views']) {
    const docs = await db.collection(name).find().sort({ _id: 1 }).toArray()
    assert.equal(result.collections[name], hash(...docs.map((doc) => serialize(doc))))
  }
  const local = fixture(t, 'local')
  await local.collection('items').insertOne({ _id: 1 })
  assert.deepEqual((await local.dbHash()).collections, {})
})
test('sessions enforce read concern and transaction boundaries', async (t) => {
  const db = fixture(t)
  const c = db.collection('items')
  await c.insertOne({ _id: 1 })
  const session = db.startSession()
  assert.equal((await session.dbHash()).md5, '06c537c7a8d9f0484918dfa91da0ddf6')
  assert(session.operationTime)
  await session.endSession()
  await assert.rejects(session.dbHash(), { code: 206 })
  const snapshot = db.startSession({ snapshot: true })
  await assert.rejects(snapshot.dbHash(), { code: 72 })
  await snapshot.endSession()
  await assert.rejects(
    db.transaction((tx) => tx.dbHash()),
    { code: 263 },
  )
  await assert.rejects(db.dbHash({ collections: ['items', null] }), { code: 2 })
  await assert.rejects(db.dbHash({ maxTimeMS: -1 }), { code: 2 })
  await assert.rejects(db.dbHash({ readConcern: { level: 'snapshot' } }), { code: 72 })
  await assert.rejects(
    db.dbHash({ readConcern: { level: 'local', afterClusterTime: db.operationTime } }),
    { code: 72 },
  )
  assert.deepEqual((await db.currentOp({ 'command.dbHash': 1 })).inprog, [])
})
test('the same catalog root supplies every collection across a concurrent commit', async (t) => {
  const db = fixture(t)
  await db.collection('a').insertMany(Array.from({ length: 130 }, (_, i) => ({ _id: i })))
  await db.collection('z').insertOne({ _id: 2 })
  const before = await db.dbHash()
  const hit = Promise.withResolvers()
  const postings = db[validationSnapshot]().state.get('a').indexes.get('_id_').buckets
  const iterate = postings[Symbol.iterator].bind(postings)
  let ticks = 0
  t.mock.method(globalThis.performance, 'now', () => ticks)
  postings[Symbol.iterator] = function* () {
    for (const pair of iterate()) {
      ticks += 1
      hit.resolve()
      yield pair
    }
  }
  const reading = db.dbHash({ comment: 'point-in-time' })
  await hit.promise
  const filter = { 'command.comment': 'point-in-time' }
  assert.equal((await db.currentOp(filter)).inprog.length, 1)
  await db.transaction(async (tx) => {
    await tx.collection('z').updateOne({ _id: 2 }, { $set: { new: true } })
    await tx.collection('new').insertOne({ _id: 42 })
  })
  const result = await reading
  assert.deepEqual(result.collections, before.collections)
  assert.equal(result.md5, before.md5)
  assert.notEqual((await db.dbHash()).md5, before.md5)
  assert.deepEqual((await db.currentOp(filter)).inprog, [])
})
test(
  'checksum scans can be interrupted during hashing and while waiting for a save',
  { timeout: 8000 },
  async (t) => {
    const entered = Promise.withResolvers(),
      release = Promise.withResolvers()
    let hold = false
    const db = await MongoDB.open({
      databaseName: 'sales',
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
    const server = await startServer({ db, database: 'sales' }),
      client = new MongoClient(server.uri)
    t.after(async () => {
      release.resolve()
      await client.close()
      await server.close()
      await db.close()
    })
    const data = client.db('sales')
    await data.command({ ping: 1 })
    const c = db.collection('items')
    await c.insertMany(Array.from({ length: 256 }, (_, i) => ({ _id: i })))
    hold = true
    const write = c.insertOne({ _id: 257 })
    await entered.promise
    await assert.rejects(data.command({ dbhash: 1, maxTimeMS: 20 }), {
      code: 50,
      codeName: 'MaxTimeMSExpired',
    })
    const session = db.startSession()
    const cancelled = assert.rejects(session.dbHash({ comment: 'waiting' }), { code: 11601 })
    const [op] = (await db.currentOp({ 'command.comment': 'waiting' })).inprog
    assert.equal(op.ns, 'sales.$cmd')
    assert.equal(String(op.lsid.id), String(session.id.id))
    await db.killOp(op.opid)
    await cancelled
    await session.endSession()
    release.resolve()
    await write
    let time = 0
    t.mock.method(globalThis.performance, 'now', () => (time += 10))
    await assert.rejects(db.dbHash({ maxTimeMS: 25 }), { code: 50 })
    const running = assert.rejects(db.dbHash({ comment: 'active' }), { code: 11601 })
    await new Promise((resolve) => setTimeout(resolve, 0))
    const [active] = (await db.currentOp({ 'command.comment': 'active' })).inprog
    assert(active)
    await db.killOp(active.opid)
    await running
    assert.deepEqual((await db.currentOp({ 'command.dbHash': 1 })).inprog, [])
  },
)
test('mounted namespaces and recovered incremental snapshots retain UUIDs and hashes', async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'db-hash-'))
  t.after(() => rm(dir, { recursive: true, force: true }))
  const path = join(dir, 'sales')
  const db = await MongoDB.open({ databaseName: 'sales', path, incremental: true })
  const c = db.collection('items')
  await c.insertOne({ _id: 1 })
  const first = await db.dbHash()
  await c.rename('renamed')
  const moved = await db.dbHash()
  assert.equal(moved.md5, first.md5)
  assert.deepEqual(moved.uuids.renamed, first.uuids.items)
  await db.close()
  const reopened = await MongoDB.open({ path, databaseName: 'sales' })
  t.after(() => reopened.close())
  const server = await startServer({ db: reopened, database: 'archive', transactions: true })
  const client = new MongoClient(server.uri)
  t.after(async () => {
    await client.close()
    await server.close()
  })
  const data = client.db('archive')
  const session = client.startSession()
  try {
    session.startTransaction()
    await assert.rejects(data.command({ dbHash: 1 }, { session }), { code: 263 })
    await session.abortTransaction()
  } finally {
    await session.endSession()
  }
  for (const key of ['dbHash', 'dbhash']) {
    const result = await data.command({ [key]: 1 }, { promoteValues: false })
    assert.equal(result.md5, first.md5)
    assert.equal(String(result.uuids.renamed), String(first.uuids.items))
    assert.equal(result.host, new URL(server.uri).host)
    assert.equal(result.timeMillis._bsontype, 'Int32')
    assert.equal(result.ok._bsontype, 'Double')
  }
})
