import { test } from 'node:test'
import assert from 'node:assert/strict'
import { setTimeout as sleep } from 'node:timers/promises'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import 'fake-indexeddb/auto'
import { MongoClient } from 'mongodb'
import { MongoDB, EmbeddedClient, Decimal128, Long, Timestamp } from '../dist/index.js'
import { startServer } from '../dist/server.js'

const manual = { ttlMonitorIntervalMS: 0 }
const at = new Date(100100)
const before = new Date(100)
const after = new Date(101)
const ids = async (c) => (await c.find().sort({ _id: 1 }).toArray()).map((d) => d._id)
async function until(read) {
  const stop = Date.now() + 5000
  while (!(await read())) {
    if (Date.now() > stop) assert.fail('TTL monitor timed out')
    await sleep(10)
  }
}

for (const direction of [1, -1])
  test('only eligible date keys expire in direction ' + direction, async (t) => {
    const db = MongoDB.memory(manual)
    t.after(() => db.close())
    const c = await db.createCollection('events', {
      changeStreamPreAndPostImages: { enabled: true },
    })
    await c.createIndex(
      { 'items.at': direction },
      {
        name: 'deadline',
        expireAfterSeconds: 100,
        hidden: true,
        partialFilterExpression: { enabled: true },
      },
    )
    const inputs = [
      before,
      after,
      [after, before, before],
      [new Date(1), new Date(2)],
      [[before]],
      [],
      {},
      null,
      1,
      '1970-01-01',
      Timestamp.fromNumber(1),
      [null, before],
      before,
    ]
    await c.insertMany(inputs.map((v, _id) => ({ _id, items: { at: v }, enabled: _id !== 12 })))
    await c.insertMany([
      { _id: 13, items: [{ at: after }, { at: before }], enabled: true },
      { _id: 14, enabled: true },
    ])
    const stream = c.watch([], { fullDocumentBeforeChange: 'required' })
    assert.deepEqual(await db.runTTLPass(at), { deletedCount: 5 })
    const removed = []
    for (let i = 0; i < 5; i++) {
      const event = await stream.tryNext()
      assert.equal(event.operationType, 'delete')
      assert.equal(event.documentKey._id, event.fullDocumentBeforeChange._id)
      removed.push(event.documentKey._id)
    }
    assert.deepEqual(
      removed.sort((a, b) => a - b),
      [0, 2, 3, 11, 13],
    )
    assert.equal(await stream.tryNext(), null)
    assert.deepEqual(await ids(c), [1, 4, 5, 6, 7, 8, 9, 10, 12, 14])
    assert.equal((await db.runTTLPass(at)).deletedCount, 0)
    await c.updateOne({ _id: 12 }, { $set: { enabled: true } })
    assert.equal((await db.runTTLPass(new Date(+at + 1))).deletedCount, 2)
    assert.equal((await c.validate()).valid, true)
    assert.equal(db.ttlStats.deletedDocuments, 7)
    await stream.close()
  })

test('collMod converts a normal index, records normalized changes, and rejects invalid TTL specs atomically', async (t) => {
  const db = MongoDB.memory(manual)
  t.after(() => db.close())
  const c = db.collection('records')
  await c.createIndex({ at: 1 })
  await c.insertOne({ _id: 1, at: before })
  const stream = c.watch([], { showExpandedEvents: true })
  assert.deepEqual(
    await db.modifyCollection('records', {
      index: { keyPattern: { at: 1 }, expireAfterSeconds: 101 },
    }),
    { ok: 1, expireAfterSeconds_new: 101 },
  )
  let e = await stream.tryNext()
  assert.equal(e.operationType, 'modify')
  assert.deepEqual(e.operationDescription.index, {
    name: 'at_1',
    expireAfterSeconds: Long.fromNumber(101),
  })
  assert.deepEqual(e.stateBeforeChange.indexOptions, {})
  assert.equal((await db.runTTLPass(at)).deletedCount, 0)
  assert.deepEqual(
    await db.modifyCollection('records', {
      index: { name: 'at_1', expireAfterSeconds: 0, hidden: true },
    }),
    {
      ok: 1,
      hidden_old: false,
      hidden_new: true,
      expireAfterSeconds_old: 101,
      expireAfterSeconds_new: 0,
    },
  )
  e = await stream.tryNext()
  assert.equal(e.operationDescription.index.hidden, true)
  assert.deepEqual(e.stateBeforeChange.indexOptions, {
    hidden: false,
    expireAfterSeconds: Long.fromNumber(101),
  })
  await assert.rejects(
    db.modifyCollection('records', {
      index: { name: 'at_1', hidden: false, expireAfterSeconds: -1 },
    }),
    { code: 72 },
  )
  assert.deepEqual((await c.indexes())[1], {
    key: { at: 1 },
    name: 'at_1',
    hidden: true,
    expireAfterSeconds: 0,
  })
  assert.equal((await db.runTTLPass(before)).deletedCount, 1)
  await stream.close()
  for (const invalid of [-1, NaN, Infinity, 2147483648, '12', true, null]) {
    await assert.rejects(c.createIndex({ bad: 1 }, { expireAfterSeconds: invalid }), { code: 67 })
  }
  await assert.rejects(c.createIndex({ _id: 1 }, { expireAfterSeconds: 0 }), { code: 197 })
  await assert.rejects(
    c.createIndexes([
      { key: { good: 1 }, expireAfterSeconds: 1 },
      { key: { x: 1, y: 1 }, expireAfterSeconds: 1 },
    ]),
    { code: 67 },
  )
  assert.equal((await c.indexes()).length, 2)
  await assert.rejects(c.createIndex({ at: 1 }, { expireAfterSeconds: 50, hidden: true }), {
    code: 85,
  })
  await c.createIndex({ at: 1 }, { expireAfterSeconds: 0, hidden: true })
  await c.createIndex(
    { deadline: 1 },
    { expireAfterSeconds: Decimal128.fromString('2.50000000000000000001') },
  )
  assert.equal((await c.indexes()).at(-1).expireAfterSeconds, 3)
  await c.createIndex({ both: 1, keys: 1 })
  for (const [name, value, code] of [
    ['_id_', 1, 72],
    ['both_1_keys_1', 1, 72],
    ['missing', 1, 27],
    ['deadline_1', '12', 14],
  ]) {
    await assert.rejects(
      db.modifyCollection('records', { index: { name, expireAfterSeconds: value } }),
      { code },
    )
  }
})

test('a document matching several TTL indexes is deleted once and its unique keys are released', async (t) => {
  const db = MongoDB.memory(manual)
  t.after(() => db.close())
  const c = db.collection('sessions')
  await c.createIndexes([
    { key: { user: 1 }, unique: true },
    { key: { at: 1 }, expireAfterSeconds: 0 },
    { key: { 'meta.at': -1 }, expireAfterSeconds: 1, sparse: true },
  ])
  await c.insertMany([
    { _id: 1, user: 'A', at: [before, after], meta: { at: before } },
    { _id: 2, user: 'B', at: new Date(+at + 1), meta: { at: before } },
    { _id: 3, user: 'C' },
  ])
  assert.deepEqual(await db.runTTLPass(at), { deletedCount: 2 })
  assert.deepEqual(await ids(c), [3])
  await c.insertOne({ _id: 4, user: 'A', at: before })
  await c.dropIndex('at_1')
  assert.equal((await db.runTTLPass(at)).deletedCount, 0)
  assert.equal((await c.validate()).valid, true)
  await assert.rejects(db.runTTLPass(new Date(NaN)), { code: 2 })
})

test('cleanup sees committed data, leaves transaction snapshots intact and causes a write conflict', async (t) => {
  const db = MongoDB.memory(manual)
  t.after(() => db.close())
  const c = db.collection('sessions')
  await c.insertOne({ _id: 1, at: before })
  const first = await db.beginTransaction()
  await first.db.collection('sessions').createIndex({ at: 1 }, { expireAfterSeconds: 0 })
  await assert.rejects(first.db.runTTLPass(at), { code: 263 })
  assert.equal((await db.runTTLPass(at)).deletedCount, 0)
  await first.commit()
  const second = await db.beginTransaction()
  await second.db.collection('sessions').updateOne({ _id: 1 }, { $set: { at: new Date(+at + 1) } })
  assert.equal((await db.runTTLPass(at)).deletedCount, 1)
  assert.equal(await second.db.collection('sessions').countDocuments(), 1)
  await assert.rejects(second.commit(), { code: 112 })
  assert.equal(await c.countDocuments(), 0)
})

test('failed expiration commits publish no events or deletions and retry on the next pass', async (t) => {
  let fail = false,
    saves = 0
  const db = await MongoDB.open({
    ...manual,
    storage: {
      async load() {},
      async save() {
        saves++
        if (fail) throw Error('Disk unavailable')
      },
    },
  })
  t.after(() => db.close())
  const c = db.collection('cache')
  await c.createIndex({ at: 1 }, { expireAfterSeconds: 0 })
  await c.insertOne({ _id: 1, at: before })
  const stream = c.watch()
  fail = true
  await assert.rejects(db.runTTLPass(at), /Disk unavailable/)
  assert.equal(await c.countDocuments(), 1)
  assert.equal(await stream.tryNext(), null)
  assert.deepEqual(db.ttlStats, {
    passes: 0,
    subPasses: 0,
    deletedDocuments: 0,
    failures: 1,
    lastError: 'Disk unavailable',
  })
  fail = false
  await Promise.all([db.runTTLPass(at), db.runTTLPass(at)])
  assert.equal(saves, 4)
  assert.equal(db.ttlStats.deletedDocuments, 1)
  assert.equal((await stream.tryNext()).operationType, 'delete')
  assert.equal(await stream.tryNext(), null)
  await stream.close()
})

for (const adapter of ['file', 'indexedDB'])
  test(
    adapter + ' reopens with active TTL indexes and saves resumable expiration deletes',
    async (t) => {
      const dir = await mkdtemp(join(tmpdir(), 'mongodb-ts-ttl-'))
      t.after(() => rm(dir, { recursive: true, force: true }))
      const source =
        adapter === 'file' ? { path: join(dir, 'db') } : { indexedDB: crypto.randomUUID() }
      const a = await MongoDB.open({ ...source, ...manual })
      const c = a.collection('cache')
      await c.insertOne({ _id: 1, at: before })
      await c.createIndex({ at: 1 }, { expireAfterSeconds: 0 })
      const token = c.watch().resumeToken
      await a.close()
      const b = await MongoDB.open({ ...source, ttlMonitorIntervalMS: 10 })
      await until(() => b.ttlStats.deletedDocuments === 1)
      await b.close()
      const saved = b.ttlStats.passes
      await sleep(25)
      assert.equal(b.ttlStats.passes, saved)
      const reader = await MongoDB.open({ ...source, ...manual })
      t.after(() => reader.close())
      const cache = reader.collection('cache')
      assert.equal((await cache.indexes())[1].expireAfterSeconds, 0)
      assert.equal(await cache.countDocuments(), 0)
      assert.equal(
        (await cache.watch([], { resumeAfter: token }).tryNext()).operationType,
        'delete',
      )
    },
  )

test('background cleanup retries storage faults, tracks renames and stops after dropping indexes', async (t) => {
  let failures = 0,
    fail = false
  const db = await MongoDB.open({
    ttlMonitorIntervalMS: 10,
    storage: {
      async load() {},
      async save() {
        if (fail && failures++ === 0) throw Error('Transient error')
      },
    },
  })
  t.after(() => db.close())
  await db.transaction(async (tx) => {
    const c = tx.collection('first')
    await c.createIndex({ expires: 1 }, { expireAfterSeconds: 0 })
    await c.insertOne({ expires: before })
    await c.rename('second')
  })
  fail = true
  await until(() => db.ttlStats.deletedDocuments === 1)
  assert.equal(db.ttlStats.failures, 1)
  const c = db.collection('second')
  await c.dropIndexes()
  const count = db.ttlStats.passes
  await sleep(40)
  assert.equal(db.ttlStats.passes, count)
  await assert.rejects(db.runTTLPass('now'), { code: 2 })
  assert.throws(() => MongoDB.memory({ ttlMonitorIntervalMS: -1 }), { code: 2 })
  assert.throws(
    () => {
      db.ttlMonitorIntervalMS = NaN
    },
    { code: 2 },
  )
})

test('client-wide streams and the local driver observe TTL deletes and monitor controls', async (t) => {
  const group = new EmbeddedClient(manual)
  t.after(() => group.close())
  const events = group.watch()
  const db = group.db('shop')
  await db.collection('items').createIndex({ at: 1 }, { expireAfterSeconds: 0 })
  await db.collection('items').insertOne({ _id: 1, at: before })
  await db.runTTLPass()
  assert.equal((await events.tryNext()).operationType, 'insert')
  assert.equal((await events.tryNext()).ns.db, 'shop')
  await events.close()
  const server = await startServer({ database: 'test', ...manual })
  const client = new MongoClient(server.uri)
  t.after(async () => {
    await client.close()
    await server.close()
  })
  const admin = client.db('admin')
  const c = client.db('shop').collection('items')
  await c.createIndex({ at: 1 })
  await client
    .db('shop')
    .command({ collMod: 'items', index: { name: 'at_1', expireAfterSeconds: 0 } })
  await c.insertOne({ _id: 1, at: before })
  const stream = c.watch([], { maxAwaitTimeMS: 80 })
  assert.equal(await stream.tryNext(), null)
  assert.equal(
    (await admin.command({ getParameter: 1, ttlMonitorEnabled: 1 })).ttlMonitorEnabled,
    false,
  )
  await assert.rejects(admin.command({ setParameter: 1, ttlMonitorSleepSecs: 0 }), { code: 2 })
  await assert.rejects(client.db('shop').command({ setParameter: 1, ttlMonitorEnabled: true }), {
    code: 13,
  })
  await admin.command({ setParameter: 1, ttlMonitorSleepSecs: 1 })
  const enabled = await admin.command({ setParameter: 1, ttlMonitorEnabled: true })
  assert.equal(enabled.was, false)
  await until(async () => (await c.countDocuments()) === 0)
  assert.equal((await stream.tryNext()).operationType, 'delete')
  await stream.close()
  const { metrics } = await admin.command({ serverStatus: 1 })
  assert.equal(metrics.ttl.deletedDocuments, 1)
  assert(metrics.ttl.passes >= 1)
  await admin.command({ setParameter: 1, ttlMonitorEnabled: false })
  const later = client.db('other').collection('ttl')
  await later.createIndex({ at: 1 }, { expireAfterSeconds: 0 })
  assert.equal((await later.indexes())[1].expireAfterSeconds, 0)
})

test('a multi-batch pass observes updates committed between batches and drains the backlog', async (t) => {
  const db = MongoDB.memory({ ...manual, changeHistory: { maxEvents: 10 } })
  t.after(() => db.close())
  const c = db.collection('backlog')
  await c.createIndex({ at: -1 }, { expireAfterSeconds: 0 })
  await c.insertMany(Array.from({ length: 4200 }, (_, i) => ({ _id: i, at: new Date(i) })))
  const pass = db.runTTLPass(new Date(5000))
  const write = c.updateOne({ _id: 4199 }, { $set: { at: new Date(5001) } })
  assert.equal((await write).modifiedCount, 1)
  assert.deepEqual(await pass, { deletedCount: 4199 })
  assert.equal(db.ttlStats.subPasses, 2)
  assert.equal(db.ttlStats.passes, 1)
  assert.deepEqual(await ids(c), [4199])
  assert.equal((await c.validate()).valid, true)
})

test('a monitor queued behind a slow commit rechecks index and monitor state', async (t) => {
  for (const disable of [false, true]) {
    let slow = false
    const db = await MongoDB.open({
      ...manual,
      storage: {
        async load() {},
        async save() {
          if (slow) await sleep(40)
        },
      },
    })
    t.after(() => db.close())
    const c = db.collection('cache')
    await c.createIndex({ at: 1 }, { expireAfterSeconds: 0 })
    await c.insertOne({ at: before })
    db.ttlMonitorIntervalMS = 5
    slow = true
    const change = disable ? c.insertOne({ at: after }) : c.dropIndexes()
    await sleep(15)
    if (disable) db.ttlMonitorIntervalMS = 0
    await change
    await sleep(30)
    assert.equal(db.ttlStats.passes, 0)
    assert.equal(await c.countDocuments(), disable ? 2 : 1)
  }
})
