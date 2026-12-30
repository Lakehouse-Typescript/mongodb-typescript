import { test } from 'node:test'
import assert from 'node:assert/strict'
import { mkdtemp, rm } from 'node:fs/promises'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
import { MongoClient } from 'mongodb'
import { MongoDB, calculateObjectSize, Decimal128, Long, MinKey, MaxKey } from '../dist/index.js'
import { TreeMap } from '../dist/storage/tree.js'
import { validationSnapshot } from '../dist/catalog/validate.js'
import { startServer } from '../dist/server.js'

function fixture(t) {
  const db = MongoDB.memory({ databaseName: 'sales' })
  t.after(() => db.close())
  return db
}
const bytes = (docs) => docs.reduce((n, doc) => n + calculateObjectSize(doc), 0)
async function checkSize(c, options, docs, extra = {}) {
  const { millis, ...measured } = await c.dataSize(options)
  assert(Number.isSafeInteger(millis) && millis >= 0)
  assert.deepEqual(measured, {
    estimate: false,
    size: bytes(docs),
    numObjects: docs.length,
    ...extra,
  })
}
test('exact sizes include BSON type widths, nulls, omitted keys and multibyte strings', async (t) => {
  const db = fixture(t),
    c = db.collection('orders')
  const docs = [
    { _id: 2, price: Long.fromNumber(42), label: '東京' },
    { _id: 4, price: Decimal128.fromString('1.25') },
    { _id: 1, price: null },
    { _id: 3, label: '✓' },
  ]
  await c.insertMany(docs)
  await c.createIndex({ price: 1 })
  await checkSize(c, {}, docs)
  await checkSize(c, { min: { price: null }, max: { price: 1 } }, docs.slice(2))
  await checkSize(c, { min: { price: 1 }, max: { price: 42 } }, [docs[1]])
  await checkSize(c, { min: { price: new MinKey() }, max: { price: new MaxKey() } }, docs)
  await checkSize(c, { maxSize: bytes(docs.slice(0, 1)) }, docs.slice(0, 2), { maxReached: true })
  await checkSize(c, { maxSize: bytes(docs) }, docs)
  await checkSize(c, { maxObjects: 3 }, docs, { maxReached: true })
  await checkSize(c, { maxObjects: 4 }, docs)
  await checkSize(c, { maxObjects: -1 }, docs.slice(0, 1), { maxReached: true })
  await checkSize(c, { min: { _id: 1 }, max: { _id: 5 }, maxObjects: 1 }, [docs[2], docs[0]], {
    maxReached: true,
  })
  await checkSize(c, { estimate: true, maxObjects: 1 }, docs, { estimate: true })
})
test('mixed directions and dotted fields respect the index order and an exclusive upper bound', async (t) => {
  const db = fixture(t),
    c = db.collection('items')
  const docs = Array.from({ length: 16 }, (_, i) => ({
    _id: i,
    region: Math.floor(i / 4),
    x: { n: i % 4 },
    v: 'a'.repeat(i),
  }))
  await c.insertMany(docs)
  const keyPattern = { region: 1, 'x.n': -1 }
  await c.createIndex(keyPattern)
  await checkSize(c, { min: { region: 1 }, max: { region: 3 } }, docs.slice(4, 12))
  const range = { keyPattern, min: { region: 1, 'x.n': 2 }, max: { region: 2, 'x.n': 1 } }
  await checkSize(
    c,
    range,
    [6, 5, 4, 11, 10].map((i) => docs[i]),
  )
  await checkSize(c, { ...range, min: range.max, max: range.min }, [])
  await checkSize(c, { ...range, max: range.min }, [])
  const forced = await c.splitVector({ ...range, force: true })
  assert.deepEqual(forced.splitKeys, [{ region: 1, 'x.n': 0 }])
  await assert.rejects(c.splitVector({ ...range, min: range.max, force: true }), { code: 96 })
  await assert.rejects(c.dataSize({ ...range, max: { region: 2, other: 1 } }), { code: 16634 })
  await assert.rejects(c.dataSize({ ...range, max: { region: 2, 'x.n': 3, z: 1 } }), { code: 349 })
})

test('range estimates and single-key split ranks avoid fetching records or walking the index', async (t) => {
  const db = fixture(t),
    c = db.collection('items')
  const docs = Array.from({ length: 257 }, (_, i) => ({
    _id: i,
    g: i < 210 ? 0 : 1,
    x: i,
    tag: 'x'.repeat(i % 7),
  }))
  await c.insertMany(docs)
  await c.createIndex({ g: 1, x: 1 })
  const tab = db[validationSnapshot]().state.get('items')
  const index = tab.indexes.get('g_1_x_1')
  const forbidden = () => assert.fail('unexpected scan')
  tab.docs = new Proxy(tab.docs, {
    get(target, key) {
      return key === 'size' ? target.size : forbidden
    },
  })
  index.buckets.range = forbidden
  const average = Math.floor(bytes(docs) / docs.length)
  const range = { min: { g: 0 }, max: { g: 1 }, estimate: true }
  const r = await c.dataSize(range)
  assert.equal(r.numObjects, 210)
  assert.equal(r.size, average * 210)
  const cut = await c.dataSize({ ...range, maxSize: average * 3 })
  assert.equal(cut.numObjects, 4)
  assert.equal(cut.size, average * 4)
  assert.equal(cut.maxReached, true)
  assert.deepEqual(await c.splitVector({ keyPattern: { g: 1 }, force: true }), {
    splitKeys: [{ g: 1 }],
  })
  assert.deepEqual(await c.splitVector({ keyPattern: { g: 1, x: 1 }, force: true }), {
    splitKeys: [{ g: 0, x: 128 }],
  })
})

test('weighted ranks survive tree rotations, replacements, deletions and snapshot forks', () => {
  const map = new TreeMap((a, b) => a - b)
  const sorted = new Map()
  const verify = (tree, entries) => {
    let n = 0
    for (const [k, weight] of [...entries].sort(([a], [b]) => a - b)) {
      for (let i = 0; i < weight; i++) assert.deepEqual(tree.weightedAt(n++), [k, i])
    }
    assert.equal(tree.weightedAt(n), undefined)
    assert.equal(tree.weightedAt(-1), undefined)
  }
  for (let i = 0; i < 161; i++) {
    const k = (i * 73) % 161,
      w = (i % 6) + 1
    map.set(k, k, w)
    sorted.set(k, w)
  }
  const fork = map.fork(),
    saved = new Map(sorted)
  for (let k = 0; k < 161; k++)
    if (k % 3 === 0) {
      map.delete(k)
      sorted.delete(k)
    } else if (k % 7 === 0) {
      map.set(k, k, 9)
      sorted.set(k, 9)
    }
  verify(map, sorted)
  verify(fork, saved)
})

test('chunk targets use the full collection average and skip repeated split prefixes', async (t) => {
  const db = fixture(t),
    c = db.collection('items')
  const docs = Array.from({ length: 20 }, (_, i) => ({
    _id: i,
    n: i,
    g: Math.floor(i / 4),
    pad: 'z'.repeat(64000),
  }))
  await c.insertMany(docs)
  await c.createIndex({ n: -1 })
  await c.createIndex({ g: 1, n: 1 })
  const options = { maxChunkSize: 1, keyPattern: { _id: 1 } }
  assert.deepEqual((await c.splitVector(options)).splitKeys, [{ _id: 8 }, { _id: 17 }])
  assert.deepEqual(
    (
      await c.splitVector({
        ...options,
        maxChunkSizeBytes: 1,
        maxChunkObjects: 2,
        maxSplitPoints: 2,
      })
    ).splitKeys,
    [{ _id: 2 }, { _id: 5 }],
  )
  assert.deepEqual((await c.splitVector({ ...options, keyPattern: { n: -1 } })).splitKeys, [
    { n: 11 },
    { n: 2 },
  ])
  assert.deepEqual(
    (await c.splitVector({ ...options, keyPattern: { g: 1 }, maxChunkObjects: 2 })).splitKeys,
    [{ g: 1 }, { g: 2 }, { g: 3 }, { g: 4 }],
  )
  assert.deepEqual(
    (await c.splitVector({ ...options, min: { _id: 2 }, max: { _id: 12 } })).splitKeys,
    [{ _id: 10 }],
  )
  assert.deepEqual((await c.splitVector({ ...options, maxChunkSize: 2 })).splitKeys, [])
  assert.deepEqual(
    (await c.splitVector({ ...options, force: true, maxChunkObjects: 1 })).splitKeys,
    [{ _id: 10 }],
  )
})

test('multikey split plans count a record once and preserve a detached BSON key', async (t) => {
  const db = fixture(t),
    c = db.collection('items')
  await c.insertMany(
    Array.from({ length: 10 }, (_, i) => ({ _id: i, a: [i, i + 10], when: new Date(i) })),
  )
  await c.createIndex({ a: 1 })
  await c.createIndex({ when: 1 })
  await assert.rejects(c.dataSize({ min: { a: 0 }, max: { a: 10 } }), { code: 96 })
  assert.deepEqual((await c.splitVector({ keyPattern: { a: 1 }, force: true })).splitKeys, [
    { a: 5 },
  ])
  const opts = { keyPattern: { when: 1 }, force: true }
  const [key] = (await c.splitVector(opts)).splitKeys
  key.when.setTime(99)
  assert.deepEqual((await c.splitVector(opts)).splitKeys, [{ when: new Date(5) }])
  assert.equal((await c.validate({ full: true })).valid, true)
})
test('missing collections, views, transactions and unsuitable indexes have distinct results', async (t) => {
  const db = fixture(t),
    c = db.collection('items')
  const empty = await c.dataSize({ estimate: true })
  assert.deepEqual(Object.keys(empty).sort(), ['millis', 'numObjects', 'size'])
  assert.equal(empty.size, 0)
  await assert.rejects(c.splitVector({ keyPattern: { x: 1 }, force: true }), { code: 26 })
  await db.createCollection('items')
  await assert.rejects(c.splitVector({ keyPattern: { x: 1 }, force: true }), { code: 27 })
  await assert.rejects(c.splitVector({ keyPattern: { _id: 1 }, force: true }), { code: 72 })
  assert.deepEqual(await c.splitVector({ keyPattern: { _id: 1 }, maxChunkSize: 1 }), {
    splitKeys: [],
  })
  await c.insertOne({ _id: 1, x: 'a' })
  await c.createIndex({ x: 1 }, { hidden: true })
  await assert.rejects(c.dataSize({ min: { x: 'a' }, max: { x: 'z' } }), { code: 96 })
  await assert.rejects(c.splitVector({ keyPattern: { x: 1 }, force: true }), { code: 27 })
  const v = await db.createCollection('view', { viewOn: 'items', pipeline: [] })
  await assert.rejects(v.dataSize(), { code: 166 })
  await assert.rejects(v.splitVector({ keyPattern: { _id: 1 }, force: true }), { code: 166 })
  for (const op of [
    (c) => c.dataSize(),
    (c) => c.splitVector({ keyPattern: { _id: 1 }, force: true }),
  ]) {
    await assert.rejects(
      db.transaction((tx) => op(tx.collection('items'))),
      { code: 263 },
    )
  }
})
test('mounted driver commands use qualified namespaces, BSON long counters and legacy errors', async (t) => {
  const db = fixture(t),
    c = db.collection('parts.log')
  await c.insertMany([{ _id: 1 }, { _id: 2 }])
  const server = await startServer({ db, database: 'mounted' })
  const client = new MongoClient(server.uri)
  t.after(async () => {
    await client.close()
    await server.close()
  })
  const admin = client.db('admin')
  const result = await admin.command(
    { datasize: 'mounted.parts.log', maxObjects: 1 },
    { promoteValues: false },
  )
  for (const k of ['size', 'millis', 'numObjects']) assert.equal(result[k]._bsontype, 'Long')
  assert.equal(result.ok._bsontype, 'Double')
  assert.equal(Number(result.size), (await c.dataSize()).size)
  assert.equal(result.maxReached, true)
  const cmd = { splitVector: 'mounted.parts.log', force: true }
  assert.deepEqual((await admin.command({ ...cmd, keyPattern: { _id: 1 } })).splitKeys, [
    { _id: 2 },
  ])
  await assert.rejects(
    admin.command(cmd),
    (e) => e.code === undefined && e.message.includes('no key pattern'),
  )
  await assert.rejects(admin.command({ dataSize: 'sales.parts.log' }), { code: 26 })
  await assert.rejects(admin.command({ dataSize: 'mounted.parts.log', unknown: 1 }), {
    code: 40415,
  })
})
test('range statistics follow committed changes and reopened incremental snapshots', async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'mdb-range-'))
  t.after(() => rm(dir, { recursive: true, force: true }))
  const path = join(dir, 'orders')
  const db = await MongoDB.open({ path, incremental: true })
  const c = db.collection('items')
  await c.createIndex({ g: 1, x: 1 })
  await c.insertMany(Array.from({ length: 12 }, (_, x) => ({ _id: x, g: x % 3, x })))
  await c.deleteMany({ x: { $lt: 4 } })
  await c.updateOne({ _id: 6 }, { $set: { g: 2, pad: 'changed' } })
  const opts = { min: { g: 1 }, max: { g: 3 } }
  const docs = await c.find({ g: { $gte: 1 } }).toArray()
  await checkSize(c, opts, docs)
  const split = { ...opts, keyPattern: { g: 1, x: 1 }, force: true }
  const result = await c.splitVector(split)
  await db.close()
  const restored = await MongoDB.open(path)
  t.after(() => restored.close())
  await checkSize(restored.collection('items'), opts, docs)
  assert.deepEqual(await restored.collection('items').splitVector(split), result)
})

test(
  'range reads can time out or be interrupted independently while a save is pending',
  { timeout: 8000 },
  async (t) => {
    const started = Promise.withResolvers(),
      release = Promise.withResolvers()
    let hold = false
    const db = await MongoDB.open({
      databaseName: 'sales',
      storage: {
        async load() {},
        async save() {
          if (hold) {
            started.resolve()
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
    const c = db.collection('items'),
      admin = client.db('admin')
    await admin.command({ ping: 1 })
    await c.insertOne({ _id: 1 })
    await assert.rejects(c.dataSize({ maxTimeMS: -1 }), { code: 2 })
    const snapshot = db.startSession({ snapshot: true })
    const snap = snapshot.collection('items')
    await assert.rejects(snap.dataSize(), { code: 72 })
    await assert.rejects(snap.splitVector({ keyPattern: { _id: 1 }, force: true }), { code: 72 })
    await snapshot.endSession()
    hold = true
    const saving = c.insertOne({ _id: 2 })
    await started.promise
    const kept = c.dataSize({ maxTimeMS: 0 })
    await assert.rejects(c.dataSize({ maxTimeMS: 12 }), { code: 50 })
    await assert.rejects(admin.command({ dataSize: 'sales.items', maxTimeMS: 25 }), {
      code: 50,
      codeName: 'MaxTimeMSExpired',
    })
    const filter = { 'command.splitVector': 'sales.items' }
    const blocked = assert.rejects(
      c.splitVector({ keyPattern: { _id: 1 }, force: true, maxTimeMS: 5000 }),
      { code: 11601 },
    )
    const [op] = (await db.currentOp(filter)).inprog
    assert.equal(op.ns, 'sales.$cmd')
    await db.killOp(op.opid)
    await blocked
    assert.deepEqual((await db.currentOp(filter)).inprog, [])
    const active = (await db.currentOp({ 'command.dataSize': 'sales.items' })).inprog
    assert.deepEqual(
      active.map((r) => r.ns),
      ['sales.items'],
    )
    release.resolve()
    await saving
    assert.equal((await kept).numObjects, 2)
  },
)
test('driver sessions reject range commands in transactions', async (t) => {
  const db = fixture(t)
  const server = await startServer({ db, database: 'sales', transactions: true }),
    client = new MongoClient(server.uri)
  t.after(async () => {
    await client.close()
    await server.close()
  })
  const session = client.startSession()
  try {
    for (const cmd of [
      { dataSize: 'sales.items' },
      { splitVector: 'sales.items', keyPattern: { _id: 1 }, force: true },
    ]) {
      session.startTransaction()
      await assert.rejects(client.db('admin').command(cmd, { session }), { code: 263 })
      await session.abortTransaction()
    }
  } finally {
    await session.endSession()
  }
})

test('limited multikey splits stop at the last requested boundary', async (t) => {
  const db = fixture(t),
    c = db.collection('items')
  await c.insertMany(
    Array.from({ length: 100 }, (_, i) => ({ _id: i, k: [i, 100 + i], pad: 'x'.repeat(12000) })),
  )
  await c.createIndex({ k: 1 })
  const buckets = db[validationSnapshot]().state.get('items').indexes.get('k_1').buckets
  const range = buckets.range.bind(buckets)
  let visited = 0
  buckets.range = function* (...args) {
    for (const row of range(...args)) {
      visited++
      yield row
    }
  }
  const points = await c.splitVector({
    keyPattern: { k: 1 },
    maxChunkSize: 1,
    maxChunkObjects: 2,
    maxSplitPoints: 2,
  })
  assert.deepEqual(points.splitKeys, [{ k: 2 }, { k: 5 }])
  assert.equal(visited, 6)
  assert.deepEqual((await c.splitVector({ keyPattern: { k: 1 }, force: true })).splitKeys, [
    { k: 50 },
  ])
})
