import { test } from 'node:test'
import assert from 'node:assert/strict'
import { mkdtemp, rm, writeFile, readFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import 'fake-indexeddb/auto'
import { MongoClient } from 'mongodb'
import { MongoDB, EmbeddedClient, FileCommitError, Long, Decimal128 } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { decodeClient, sameRevision } from '../dist/storage/storage.js'

async function file(t) {
  const dir = await mkdtemp(join(tmpdir(), 'mdbts-client-'))
  t.after(() => rm(dir, { recursive: true, force: true }))
  return join(dir, 'nested', 'client.db')
}
function memory() {
  return {
    saves: 0,
    closes: 0,
    async load() {
      return this.bytes
    },
    async save(data, previous) {
      sameRevision(this.bytes, previous)
      this.saves++
      this.bytes = data
    },
    async close() {
      this.closes++
    },
  }
}
const entries = (client, name) => client.db(name).collection('entries')
async function pair(tx, id) {
  await entries(tx, 'a').insertOne({ _id: id, n: 1 })
  await entries(tx, 'b').insertOne({ _id: id, n: -1 })
}
async function checkPair(client, id, present = true) {
  for (const [name, n] of [
    ['a', 1],
    ['b', -1],
  ])
    assert.deepEqual(
      await entries(client, name).findOne({ _id: id }),
      present ? { _id: id, n } : null,
    )
}

for (const adapter of ['file', 'indexedDB', 'custom']) {
  test(
    adapter +
      ' restores both sides of a transaction, session metadata and client-wide resume tokens',
    async (t) => {
      const options =
        adapter === 'file'
          ? { path: await file(t) }
          : adapter === 'indexedDB'
            ? { indexedDB: crypto.randomUUID() }
            : { storage: memory() }
      const first = await EmbeddedClient.open(options)
      const stale = await EmbeddedClient.open(options)
      await first
        .db('a')
        .createCollection('entries', { changeStreamPreAndPostImages: { enabled: true } })
      await entries(first, 'a').createIndex({ n: 1 }, { unique: true })
      const stream = first.watch([], {
        fullDocument: 'required',
        fullDocumentBeforeChange: 'whenAvailable',
      })
      const resumeAfter = stream.resumeToken
      await first.transaction(async (tx) => {
        await pair(tx, 1)
        await entries(tx, 'a').updateOne({}, { $inc: { n: Long.ONE } })
        await tx.bulkWrite([
          {
            name: 'insertOne',
            namespace: 'audit.log',
            document: { _id: 11, amount: Decimal128.fromString('7.50') },
          },
        ])
      })
      const events = []
      for (let e = await stream.tryNext(); e; e = await stream.tryNext()) events.push(e)
      assert.deepEqual(
        events.map((e) => e.ns.db),
        ['a', 'b', 'a', 'audit'],
      )
      assert(events.every((e) => e.clusterTime.equals(events[0].clusterTime)))
      await assert.rejects(
        stale.transaction((tx) => pair(tx, 5)),
        { code: 112 },
      )
      await checkPair(stale, 5, false)
      await stale.close()
      await first.close()
      const second = await EmbeddedClient.open(options)
      const replay = second.watch([], {
        resumeAfter,
        fullDocument: 'required',
        fullDocumentBeforeChange: 'whenAvailable',
      })
      for (const e of events) assert.deepEqual(await replay.tryNext(), e)
      assert.equal(await replay.tryNext(), null)
      const raw = entries(second, 'a').watch([], {
        resumeAfter: events[0]._id,
        showRawUpdateDescription: true,
      })
      const update = await raw.tryNext()
      assert.deepEqual(update.rawUpdateDescription.diff, { u: { n: Long.fromNumber(2) } })
      assert.deepEqual(update._id, events[2]._id)
      assert.equal((await second.db('audit').collection('log').findOne()).amount.toString(), '7.50')
      await assert.rejects(entries(second, 'a').insertOne({ _id: 2, n: 2 }), { code: 11000 })
      await entries(second, 'b').deleteOne({})
      const deleted = await replay.tryNext()
      assert(deleted.clusterTime.compare(events[0].clusterTime) > 0)
      await second.db('audit').dropDatabase()
      await second.close()
      const third = await EmbeddedClient.open(options)
      assert.equal(await entries(third, 'b').countDocuments(), 0)
      assert.equal((await entries(third, 'a').validate()).valid, true)
      assert.deepEqual(await third.db('audit').listCollections().toArray(), [])
      const tail = third.watch([], {
        resumeAfter: events.at(-1)._id,
        fullDocumentBeforeChange: 'whenAvailable',
      })
      assert.deepEqual(await tail.tryNext(), deleted)
      assert.equal((await tail.tryNext()).operationType, 'drop')
      assert.equal((await tail.tryNext()).operationType, 'dropDatabase')
      await third.close()
    },
  )
}

test('one save includes all changes while aborts, read-only commits and no-ops leave the revision alone', async () => {
  const storage = memory()
  const client = await EmbeddedClient.open({ storage })
  await client.transaction((tx) => pair(tx, 1))
  assert.equal(storage.saves, 1)
  const first = storage.bytes
  const { states, history } = await decodeClient(first)
  assert.deepEqual([...states.keys()], ['a', 'b'])
  assert.deepEqual(
    history.entries.map((e) => e.db),
    ['a', 'a', 'b', 'b'],
  )
  await client.transaction((tx) => checkPair(tx, 1))
  await client.transaction((tx) => entries(tx, 'a').updateOne({}, { $set: { n: 1 } }))
  const tx = await client.beginTransaction()
  await pair(tx, 2)
  await tx.abort()
  await assert.rejects(
    client.transaction(async (tx) => {
      await pair(tx, 3)
      throw Error('cancel')
    }),
    /cancel/,
  )
  assert.equal(storage.saves, 1)
  assert.equal(storage.bytes, first)
  await client.db('b').transaction(async (db) => {
    await db.collection('entries').insertOne({ _id: 3 })
    await db.collection('entries').deleteOne({ _id: 1 })
  })
  assert.equal(storage.saves, 2)
  await Promise.all([client.close(), client.close()])
  assert.equal(storage.closes, 1)
  const reopened = await EmbeddedClient.open({ storage })
  assert.deepEqual(await entries(reopened, 'a').findOne(), { _id: 1, n: 1 })
  assert.deepEqual(await entries(reopened, 'b').findOne(), { _id: 3 })
  await reopened.close()
})

test('slow publication hides both roots and events, then serializes writes, TTL and cross-database output', async () => {
  const storage = memory(),
    entered = Promise.withResolvers(),
    release = Promise.withResolvers()
  const client = await EmbeddedClient.open({ storage, ttlMonitorIntervalMS: 0 })
  await client.transaction((tx) => pair(tx, 1))
  const stream = client.watch()
  const save = storage.save.bind(storage)
  let active = 0
  storage.save = async (data, previous) => {
    assert.equal(++active, 1)
    entered.resolve()
    await release.promise
    await save(data, previous)
    active--
  }
  const write = client.transaction((tx) => pair(tx, 2))
  await entered.promise
  try {
    await checkPair(client, 2, false)
    assert.equal(await stream.tryNext(), null)
  } finally {
    release.resolve()
  }
  await write
  await checkPair(client, 2)
  const cache = client.db('cache').collection('expired')
  await cache.createIndex({ at: 1 }, { expireAfterSeconds: 0 })
  await cache.insertOne({ _id: 1, at: new Date(0) })
  await Promise.all([
    client.db('cache').runTTLPass(new Date(1)),
    entries(client, 'a')
      .aggregate([{ $out: { db: 'reports', coll: 'copy' } }])
      .toArray(),
    ...Array.from({ length: 20 }, (_, i) =>
      entries(client, i % 2 ? 'a' : 'b').insertOne({ _id: 100 + i }),
    ),
    ...Array.from({ length: 8 }, (_, i) => client.transaction((tx) => pair(tx, 20 + i))),
  ])
  assert.equal(active, 0)
  const before = await client.db('reports').collection('copy').find().toArray()
  assert(before.length >= 2)
  await client.close()
  const reloaded = await EmbeddedClient.open({ storage, ttlMonitorIntervalMS: 0 })
  assert.equal(await reloaded.db('cache').collection('expired').countDocuments(), 0)
  assert.deepEqual(await reloaded.db('reports').collection('copy').find().toArray(), before)
  for (const name of ['a', 'b']) assert.equal(await entries(reloaded, name).countDocuments(), 20)
  for (let i = 0; i < 8; i++) await checkPair(reloaded, 20 + i)
  await reloaded.close()
})

test('save rejection leaves the previous revision and stream intact and the next queued commit succeeds', async () => {
  const storage = memory()
  const client = await EmbeddedClient.open({ storage })
  await client.transaction((tx) => pair(tx, 1))
  const before = storage.bytes
  const stream = client.watch()
  const save = storage.save.bind(storage)
  let fails = true
  storage.save = async (data, previous) => {
    if (fails) {
      fails = false
      throw Error('disk full')
    }
    assert.equal(previous, before)
    return save(data, previous)
  }
  const invalid = await client.beginTransaction()
  const next = await client.beginTransaction()
  await pair(invalid, 2)
  await pair(next, 3)
  await Promise.all([assert.rejects(invalid.commit(), /disk full/), next.commit()])
  await checkPair(client, 2, false)
  await checkPair(client, 3)
  for (const db of ['a', 'b']) {
    const event = await stream.tryNext()
    assert.equal(event.ns.db, db)
    assert.equal(event.documentKey._id, 3)
  }
  assert.equal(await stream.tryNext(), null)
  await client.close()
  const reloaded = await EmbeddedClient.open({ storage })
  await checkPair(reloaded, 2, false)
  await checkPair(reloaded, 3)
  await reloaded.close()
})

test('close drains accepted writes before closing the adapter and rejects later operations', async () => {
  const storage = memory(),
    entered = Promise.withResolvers(),
    release = Promise.withResolvers()
  const save = storage.save.bind(storage)
  storage.save = async (...args) => {
    entered.resolve()
    await release.promise
    assert.equal(storage.closes, 0)
    await save(...args)
  }
  const client = await EmbeddedClient.open({ storage })
  const tx = await client.beginTransaction()
  await pair(tx, 1)
  const active = await client.beginTransaction()
  await pair(active, 3)
  const write = tx.commit()
  await entered.promise
  const pending = entries(client, 'a').insertOne({ _id: 2 })
  const end = client.close()
  assert.throws(() => client.db('a'), { code: 91 })
  release.resolve()
  await Promise.all([write, pending, end])
  assert.equal(storage.closes, 1)
  await assert.rejects(active.commit(), { code: 251 })
  const reloaded = await EmbeddedClient.open({ storage })
  await checkPair(reloaded, 1)
  await checkPair(reloaded, 3, false)
  assert.equal(await entries(reloaded, 'a').countDocuments(), 2)
  await reloaded.close()
})

test('client snapshots preserve validators, views, capped record IDs, time-series buckets and index metadata', async (t) => {
  const path = await file(t)
  const client = await EmbeddedClient.open(path)
  const db = client.db('a')
  const c = await db.createCollection('recent', {
    capped: true,
    size: 4096,
    max: 2,
    validator: { ok: true },
  })
  await c.insertMany([1, 2, 3].map((_id) => ({ _id, ok: true })))
  const rows = await c.find().showRecordId().toArray()
  await db.createCollection('last', { viewOn: 'recent', pipeline: [{ $match: { _id: 3 } }] })
  const ts = await client
    .db('weather')
    .createCollection('ticks', { timeseries: { timeField: 'at', metaField: 'site' } })
  await ts.insertMany([0, 1, 2].map((i) => ({ _id: i, site: 'lab', at: new Date(i) })))
  const buckets = client.db('weather').collection('system.buckets.ticks')
  const bucket = await buckets.findOne()
  const v = entries(client, '__proto__')
  await v.createIndex({ 'tags.k': 1 })
  await v.insertOne({ _id: 1, tags: [{ k: 1 }, { k: 2 }] })
  await v.deleteOne({})
  const plan = await v.find({ 'tags.k': 2 }).hint('tags.k_1').explain('executionStats')
  await client.close()
  const again = await EmbeddedClient.open({ path })
  const recent = again.db('a').collection('recent')
  assert.deepEqual(await recent.find().showRecordId().toArray(), rows)
  await assert.rejects(recent.insertOne({ _id: 4 }), { code: 121 })
  assert.deepEqual(await again.db('a').collection('last').findOne(), { _id: 3, ok: true })
  assert.deepEqual(
    (await again.db('weather').collection('system.buckets.ticks').findOne())._id,
    bucket._id,
  )
  assert.equal(await again.db('weather').collection('ticks').countDocuments(), 3)
  const restored = await entries(again, '__proto__')
    .find({ 'tags.k': 2 })
    .hint('tags.k_1')
    .explain('executionStats')
  assert.deepEqual(plan.multiKeyPaths, { 'tags.k': ['tags'] })
  assert.deepEqual(restored.multiKeyPaths, plan.multiKeyPaths)
  await again.close()
})

test('single and multi-database formats remain distinct and checksum failures release the adapter', async (t) => {
  const path = await file(t)
  const one = await MongoDB.open(path)
  await one.collection('items').insertOne({ _id: 1 })
  await one.close()
  const bytes = await readFile(path)
  await assert.rejects(EmbeddedClient.open(path), { code: 14 })
  assert.deepEqual(await readFile(path), bytes)
  const client = await EmbeddedClient.open(path + '.client')
  await client.transaction((tx) => pair(tx, 1))
  await client.close()
  await assert.rejects(MongoDB.open(path + '.client'), { code: 14 })
  const corrupt = await readFile(path + '.client')
  corrupt[corrupt.length - 1] ^= 1
  await writeFile(path + '.client', corrupt)
  await assert.rejects(EmbeddedClient.open(path + '.client'), /checksum/)
  const storage = memory()
  storage.bytes = corrupt
  await assert.rejects(EmbeddedClient.open({ storage }), /checksum/)
  assert.equal(storage.closes, 1)
  storage.load = async () => {
    throw Error('load failed')
  }
  await assert.rejects(EmbeddedClient.open({ storage }), /load failed/)
  assert.equal(storage.closes, 2)
  await assert.rejects(EmbeddedClient.open({ storage, path }), { code: 2 })
  await assert.rejects(EmbeddedClient.open(''), { code: 2 })
  assert.throws(() => new EmbeddedClient({ path }), /EmbeddedClient.open/)
  await assert.rejects(startServer({ clientPath: path, path }), { code: 2 })
})

async function driver(options, fn) {
  const server = await startServer({ transactions: true, database: 'a', ...options })
  const client = new MongoClient(server.uri, { serverSelectionTimeoutMS: 3000 })
  try {
    return await fn(client, server)
  } finally {
    await client.close()
    await server.close()
  }
}

test('driver restart restores transactions, new namespaces and a cluster watch from its checkpoint', async (t) => {
  const clientPath = await file(t)
  const checkpoint = await driver({ clientPath }, async (client) => {
    const stream = client.watch([], { maxAwaitTimeMS: 80 })
    assert.equal(await stream.tryNext(), null)
    await client.withSession((session) =>
      session.withTransaction(async () => {
        await entries(client, 'a').insertOne({ _id: 1, n: 1 }, { session })
        await client.bulkWrite(
          [{ name: 'insertOne', namespace: 'b.entries', document: { _id: 1, n: -1 } }],
          { session },
        )
      }),
    )
    const first = await stream.tryNext()
    assert.equal(first.ns.db, 'a')
    await stream.close()
    return first._id
  })
  await driver({ clientPath }, async (client) => {
    await checkPair(client, 1)
    const stream = client.watch([], { resumeAfter: checkpoint, maxAwaitTimeMS: 80 })
    const event = await stream.tryNext()
    assert.equal(event.ns.db, 'b')
    assert.equal(event.fullDocument.n, -1)
    assert.equal(await stream.tryNext(), null)
    await stream.close()
    await entries(client, 'c').insertOne({ _id: 2 })
  })
  const embedded = await EmbeddedClient.open(clientPath)
  await checkPair(embedded, 1)
  assert.equal((await entries(embedded, 'c').findOne())._id, 2)
  await embedded.close()
})

test('a mounted client survives shutdown and a directory-sync retry never publishes the group twice', async () => {
  const storage = memory()
  let syncs = 0
  const save = storage.save.bind(storage)
  storage.save = async (...args) => {
    await save(...args)
    if (storage.saves === 1)
      throw new FileCommitError(Error('directory'), async () => {
        syncs++
      })
  }
  const owner = await EmbeddedClient.open({ storage })
  await assert.rejects(startServer({ client: owner, db: owner.db() }), { code: 2 })
  await assert.rejects(startServer({ client: owner, ttlMonitorIntervalMS: 20 }), { code: 2 })
  const stream = owner.watch()
  await driver({ client: owner }, async (client) => {
    await client.withSession(async (session) => {
      session.startTransaction()
      for (const [db, n] of [
        ['a', 1],
        ['b', -1],
      ])
        await entries(client, db).insertOne({ _id: 1, n }, { session })
      await assert.rejects(session.commitTransaction(), (e) => e.code === 64 && e.errInfo.published)
      await checkPair(owner, 1)
      await session.commitTransaction()
      await session.commitTransaction()
    })
  })
  assert.equal(syncs, 1)
  assert.equal(storage.saves, 1)
  assert.equal(storage.closes, 0)
  assert.equal((await stream.tryNext()).ns.db, 'a')
  assert.equal((await stream.tryNext()).ns.db, 'b')
  assert.equal(await stream.tryNext(), null)
  await owner.transaction((tx) => pair(tx, 2))
  await owner.close()
  const again = await EmbeddedClient.open({ storage })
  await checkPair(again, 1)
  await checkPair(again, 2)
  await again.close()
})

test('listDatabases shows committed collections consistently across restarts', async (t) => {
  const clientPath = await file(t)
  const list = async (client) =>
    (await client.db().admin().listDatabases({ nameOnly: true })).databases
      .map((d) => d.name)
      .sort()
  await driver({ clientPath }, async (client) => {
    assert.equal(await entries(client, 'untouched').findOne(), null)
    assert.deepEqual(await list(client), [])
    await client.withSession(async (session) => {
      session.startTransaction()
      for (const name of ['a', 'b']) await entries(client, name).insertOne({ _id: 1 }, { session })
      assert.deepEqual(await list(client), [])
      await session.commitTransaction()
    })
    assert.deepEqual(await list(client), ['a', 'b'])
    await entries(client, 'a').drop()
    await client.db('empty').createCollection('kept')
    assert.deepEqual(await list(client), ['b', 'empty'])
  })
  await driver({ clientPath }, async (client) =>
    assert.deepEqual(await list(client), ['b', 'empty']),
  )
})

test('a stale file revision asks the driver to reopen instead of replaying a transaction', async (t) => {
  const clientPath = await file(t)
  await driver({ clientPath }, async (client) => {
    const other = await EmbeddedClient.open(clientPath)
    await other.transaction((tx) => pair(tx, 1))
    await other.close()
    let runs = 0
    await assert.rejects(
      client.withSession((session) =>
        session.withTransaction(async () => {
          assert.equal(++runs, 1)
          for (const [db, n] of [
            ['a', 1],
            ['b', -1],
          ])
            await entries(client, db).insertOne({ _id: 2, n }, { session })
        }),
      ),
      (e) =>
        e.code === 112 && e.errInfo.reopenRequired && !e.hasErrorLabel('TransientTransactionError'),
    )
    assert.equal(runs, 1)
    await checkPair(client, 2, false)
  })
  await driver({ clientPath }, async (client) => {
    await checkPair(client, 1)
    await checkPair(client, 2, false)
  })
})

test('invalid storage settings and malformed adapter reads fail before the first write', async () => {
  for (const open of [MongoDB.open, EmbeddedClient.open]) {
    for (const source of [
      null,
      42,
      [],
      { indexedDB: null },
      { indexedDB: '' },
      { storage: null },
      { storage: {} },
      { storage: { ...memory(), close: true } },
    ])
      await assert.rejects(open(source), { code: 2 })
    const storage = memory()
    storage.bytes = false
    await assert.rejects(open({ storage }), { code: 14 })
    assert.equal(storage.closes, 1)
    assert.equal(storage.saves, 0)
  }
})

test('reopening starts every TTL monitor and preserves their shared history without opening database handles', async (t) => {
  const path = await file(t)
  const seed = await EmbeddedClient.open({ path, ttlMonitorIntervalMS: 0 })
  for (const name of ['a', 'b']) {
    await entries(seed, name).createIndex({ at: 1 }, { expireAfterSeconds: 0 })
    await entries(seed, name).insertOne({ _id: 1, at: new Date(0) })
  }
  const resumeAfter = seed.watch().resumeToken
  await seed.close()
  const active = await EmbeddedClient.open({ path, ttlMonitorIntervalMS: 10 })
  const feed = active.watch([], { resumeAfter })
  const events = []
  try {
    for (let i = 0; i < 2; i++) events.push(await feed.tryNext(5000))
    assert.deepEqual(events.map((e) => [e.ns.db, e.operationType, e.documentKey._id]).sort(), [
      ['a', 'delete', 1],
      ['b', 'delete', 1],
    ])
  } finally {
    await active.close()
  }
  const reader = await EmbeddedClient.open({ path, ttlMonitorIntervalMS: 0 })
  t.after(() => reader.close())
  const replay = reader.watch([], { resumeAfter })
  for (const event of events) assert.deepEqual(await replay.tryNext(), event)
  assert.equal(await replay.tryNext(), null)
  for (const name of ['a', 'b']) assert.equal(await entries(reader, name).countDocuments(), 0)
})
