import assert from 'node:assert/strict'
import { test } from 'node:test'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { MongoClient, BSON } from 'mongodb'
import { MongoDB, EmbeddedClient, Timestamp } from '../dist/index.js'
import { startServer } from '../dist/server.js'

const at = (atClusterTime) => ({ readConcern: { level: 'snapshot', atClusterTime } })
const future = () => new Timestamp({ t: Math.floor(Date.now() / 1000) + 600, i: 1 })

test('snapshot sessions pin the first successful read and retain indexed data, views and joins', async (t) => {
  const db = MongoDB.memory()
  t.after(() => db.close())
  const c = db.collection('source'),
    foreign = db.collection('lookup')
  const s = db.startSession({ snapshot: true }),
    source = s.collection('source')
  const lazy = source.find({ n: { $gt: 0 } }, { hint: { n: 1 } })
  assert.equal(s.snapshotTime, undefined)
  assert.equal(await source.findOne(), null)
  assert.equal(s.snapshotTime, undefined)
  await c.insertMany([
    { _id: 1, n: 1 },
    { _id: 2, n: 2 },
  ])
  await c.createIndex({ n: 1 })
  await foreign.insertOne({ _id: 1, name: 'first' })
  await db.createCollection('view', { viewOn: 'source', pipeline: [{ $match: { n: 1 } }] })
  await assert.rejects(source.find({}, { hint: 'missing' }).next(), { code: 2 })
  assert.equal(s.snapshotTime, undefined)
  const time = db.operationTime
  assert.equal((await lazy.next()).n, 1)
  assert.deepEqual(s.snapshotTime, time)
  s.snapshotTime.high = 0
  assert.deepEqual(s.snapshotTime, time)
  await c.updateMany({}, { $inc: { n: 10 } })
  await foreign.deleteMany({})
  await c.dropIndex('n_1')
  await db.dropCollection('view')
  assert.equal((await lazy.next()).n, 2)
  assert.equal((await s.collection('view').findOne()).n, 1)
  assert.deepEqual(await source.distinct('n'), [1, 2])
  assert.equal(await source.countDocuments({ n: 1 }), 1)
  assert.equal(
    (
      await source
        .aggregate([
          { $match: { n: 1 } },
          { $lookup: { from: 'lookup', localField: '_id', foreignField: '_id', as: 'detail' } },
        ])
        .next()
    ).detail[0].name,
    'first',
  )
  await c.rename('renamed')
  await c.insertOne({ _id: 3, n: 3 })
  assert.equal(await source.countDocuments(), 2)
  assert.equal(await s.collection('renamed').countDocuments(), 0)
  assert.deepEqual(await c.distinct('n'), [3])
  assert.deepEqual(await c.distinct('n', {}, at(time)), [1, 2])
  assert.equal(s.operationTime, undefined)
  await s.endSession()
  await assert.rejects(source.findOne(), { code: 206 })
})

test('snapshot sessions validate options and reject unsupported commands before mutation', async (t) => {
  const db = MongoDB.memory()
  t.after(() => db.close())
  assert.throws(() => db.startSession({ causalConsistency: true, snapshot: true }), { code: 72 })
  for (const value of [null, [], { snapshot: 1 }, { causalConsistency: 'yes' }])
    assert.throws(() => db.startSession(value), { code: 14 })
  const s = db.startSession({ snapshot: true }),
    c = s.collection('source')
  for (const run of [
    () => c.insertOne({ _id: 1 }),
    () => c.drop(),
    () => c.rename('copy'),
    () => c.count(),
    () => c.estimatedDocumentCount(),
    () => c.aggregate([{ $out: 'copy' }]).next(),
    () => s.withTransaction(() => {}),
  ])
    await assert.rejects(run, { code: 72 })
  assert.throws(() => c.watch(), { code: 72 })
  assert.equal(await db.collection('source').countDocuments(), 0)
  assert.equal(s.snapshotTime, undefined)
  await s.endSession()
})

test('causal clocks are detached, monotonic and shared with change events', async (t) => {
  const db = MongoDB.memory(),
    s = db.startSession(),
    c = s.collection('source')
  t.after(() => db.close())
  assert.equal(s.operationTime, undefined)
  const original = db.operationTime
  db.operationTime.high = 0
  assert.deepEqual(db.operationTime, original)
  await c.insertOne({ _id: 1 })
  const inserted = s.operationTime
  assert(inserted.compare(original) > 0)
  const stream = db.collection('source').watch([], { startAtOperationTime: inserted })
  assert.deepEqual((await stream.next()).clusterTime, inserted)
  await stream.close()
  s.advanceOperationTime(original)
  s.operationTime.low = 0
  assert.deepEqual(s.operationTime, inserted)
  await s.withTransaction(async (tx) => {
    await tx.collection('source').insertOne({ _id: 2 })
    assert.deepEqual(tx.operationTime, inserted)
  })
  assert(s.operationTime.compare(inserted) > 0)
  assert.deepEqual(s.operationTime, db.operationTime)
  const other = db.startSession({ causalConsistency: false })
  await other.collection('source').findOne()
  assert.equal(other.operationTime, undefined)
  assert.throws(() => s.advanceOperationTime(3), { code: 14 })
  const later = future()
  s.advanceOperationTime(later)
  later.high = 0
  await assert.rejects(c.findOne(), { code: 72 })
  await assert.rejects(
    s.withTransaction(() => {}),
    { code: 72 },
  )
  await s.endSession()
  await other.endSession()
})

test('one timestamp selects an atomic cross-database revision including new namespaces', async (t) => {
  const owner = new EmbeddedClient()
  t.after(() => owner.close())
  const a = owner.db('alpha'),
    b = owner.db('beta')
  const x = a.collection('x'),
    y = b.collection('y')
  await x.insertOne({ _id: 1 })
  const before = a.operationTime
  await owner.transaction(async (tx) => {
    await tx.db('alpha').collection('x').insertOne({ _id: 2 })
    await tx.db('beta').collection('y').insertOne({ _id: 3 })
  })
  const committed = b.operationTime
  assert(committed.compare(before) > 0)
  assert.deepEqual(a.operationTime, committed)
  await owner.renameCollection('alpha.x', 'beta.x')
  assert.equal(await x.countDocuments({}, at(before)), 1)
  assert.equal(await y.countDocuments({}, at(before)), 0)
  assert.equal(await y.countDocuments({}, at(committed)), 1)
  assert.equal(await x.countDocuments({}, at(committed)), 2)
  assert.equal(await b.collection('x').countDocuments({}, at(committed)), 0)
  assert.equal(await x.countDocuments(), 0)
  assert.equal(await b.collection('x').countDocuments(), 2)
})

test('a historic aggregation reads its source snapshot and publishes into the live database', async (t) => {
  const db = MongoDB.memory()
  t.after(() => db.close())
  const c = db.collection('source')
  await c.insertOne({ _id: 1 })
  const old = db.operationTime
  await c.insertOne({ _id: 2 })
  await c.aggregate([{ $out: 'copy' }], at(old)).toArray()
  assert.equal(await c.countDocuments(), 2)
  assert.equal(await db.collection('copy').countDocuments(), 1)
  assert.equal(await db.collection('copy').countDocuments({}, at(old)), 0)
})

test('bounded history expires old reads without switching them to the latest state', async (t) => {
  for (const options of [{ maxVersions: -1 }, { maxBytes: Infinity }, { maxVersions: 0.1 }]) {
    assert.throws(() => MongoDB.memory({ snapshotHistory: options }), { code: 2 })
  }
  for (const snapshotHistory of [{ maxVersions: 2 }, { maxBytes: 1 }, { maxVersions: 0 }]) {
    const db = MongoDB.memory({ snapshotHistory }),
      s = db.startSession({ snapshot: true }),
      c = db.collection('x')
    t.after(() => db.close())
    await c.insertOne({ _id: 1 })
    const saved = db.operationTime
    assert.equal(await s.collection('x').countDocuments(), 1)
    await c.insertOne({ _id: 2 })
    await c.insertOne({ _id: 3 })
    if (snapshotHistory.maxVersions === 2) assert.equal(await c.countDocuments({}, at(saved)), 1)
    await c.insertOne({ _id: 4 })
    await assert.rejects(c.findOne({}, at(saved)), { code: 239 })
    await assert.rejects(s.collection('x').countDocuments(), { code: 239 })
    assert.equal(await c.countDocuments({}, at(db.operationTime)), 4)
    await assert.rejects(c.findOne({}, at(future())), { code: 72 })
    await s.endSession()
  }
})

test('rejected saves leave both the read clock and the retention window intact', async (t) => {
  let fail = false
  const db = await MongoDB.open({
    snapshotHistory: { maxVersions: 1 },
    storage: {
      load() {},
      save() {
        if (fail) throw Error('rejected')
      },
    },
  })
  t.after(() => db.close())
  const c = db.collection('x'),
    before = db.operationTime
  await c.insertOne({ _id: 1 })
  const saved = db.operationTime
  fail = true
  await assert.rejects(c.insertOne({ _id: 2 }), /rejected/)
  assert.deepEqual(db.operationTime, saved)
  assert.equal(await c.countDocuments({}, at(before)), 0)
  assert.equal(await c.countDocuments(), 1)
})

for (const shared of [false, true])
  for (const incremental of [false, true])
    test(
      'reopen retains committed logical time with shared=' +
        shared +
        ' and incremental=' +
        incremental,
      async (t) => {
        const dir = await mkdtemp(join(tmpdir(), 'read-time-'))
        t.after(() => rm(dir, { recursive: true, force: true }))
        const open = async () => {
          const owner = await (shared ? EmbeddedClient : MongoDB).open({
            path: join(dir, 'data'),
            incremental,
          })
          return { owner, db: shared ? owner.db('test') : owner }
        }
        const first = await open()
        const c = first.db.collection('source')
        await c.insertOne({ _id: 1 })
        const old = first.db.operationTime
        await first.db.setQuerySettings(
          { find: 'other', filter: { x: 1 }, $db: 'test' },
          { reject: true },
        )
        const last = first.db.operationTime
        assert(last.compare(old) > 0)
        await first.owner.close()
        const { owner, db } = await open()
        try {
          assert.deepEqual(db.operationTime, last)
          const x = db.collection('source')
          assert.equal(await x.countDocuments({}, at(last)), 1)
          await assert.rejects(x.findOne({}, at(old)), { code: 239 })
          await x.insertOne({ _id: 2 })
          assert(db.operationTime.compare(last) > 0)
          assert.equal(await x.countDocuments({}, at(last)), 1)
        } finally {
          await owner.close()
        }
      },
    )

async function wire(t, options = {}) {
  const server = await startServer({ transactions: true, ...options })
  const client = new MongoClient(server.uri, { monitorCommands: true })
  t.after(async () => {
    await client.close()
    await server.close()
  })
  return client
}
test('driver snapshot sessions share time across databases, batches, distinct and aggregation', async (t) => {
  const client = await wire(t)
  const a = client.db('alpha').collection('x'),
    b = client.db('beta').collection('y')
  await a.insertMany([{ _id: 1 }, { _id: 2 }, { _id: 3 }])
  await b.insertOne({ _id: 4 })
  const batches = []
  client.on('commandSucceeded', (e) => {
    if (['find', 'getMore'].includes(e.commandName)) batches.push(e.reply.cursor)
  })
  await client.withSession({ snapshot: true }, async (session) => {
    const cursor = a.find({}, { session, batchSize: 1 })
    assert.equal((await cursor.next())._id, 1)
    const time = session.snapshotTime
    assert(time instanceof BSON.Timestamp)
    await a.deleteOne({ _id: 2 })
    await b.insertOne({ _id: 5 })
    assert.deepEqual(await cursor.toArray(), [{ _id: 2 }, { _id: 3 }])
    assert(batches.length >= 3)
    assert(batches.every((batch) => batch.atClusterTime.equals(time)))
    assert.deepEqual(await b.distinct('_id', {}, { session }), [4])
    assert.deepEqual(await a.aggregate([{ $count: 'count' }], { session }).toArray(), [
      { count: 3 },
    ])
    assert.equal(await a.countDocuments({}, { session }), 3)
    assert(session.snapshotTime.equals(time))
    assert.equal(session.operationTime, undefined)
  })
  assert.equal(await a.countDocuments(), 2)
  assert.equal(await b.countDocuments(), 2)
})
test('causal driver sessions send the last write time on reads and advance on commit', async (t) => {
  const client = await wire(t),
    c = client.db('alpha').collection('x')
  const commands = []
  client.on('commandStarted', (e) => commands.push(e.command))
  await client.withSession(async (session) => {
    await c.insertOne({ _id: 1 }, { session })
    const saved = session.operationTime
    assert(saved instanceof BSON.Timestamp)
    await c.findOne({}, { session })
    assert(commands.find((q) => q.find).readConcern.afterClusterTime.equals(saved))
    await session.withTransaction(
      async () => {
        await c.insertOne({ _id: 2 }, { session })
      },
      { readConcern: { level: 'snapshot' } },
    )
    assert(session.operationTime.compare(saved) > 0)
    assert.equal(await c.countDocuments({}, { session }), 2)
    const res = await client.db('alpha').command({ find: 'x', ...at(saved) })
    assert.deepEqual(res.cursor.firstBatch, [{ _id: 1 }])
    assert(res.cursor.atClusterTime.equals(saved))
    assert(res.operationTime.compare(saved) > 0)
  })
})
test('wire history limits and standalone errors retain their MongoDB error identities', async (t) => {
  const local = await wire(t, { transactions: false })
  const standalone = local.db()
  const ping = await standalone.command({ ping: 1 })
  assert.equal(ping.operationTime, undefined)
  assert.equal(ping.$clusterTime, undefined)
  await assert.rejects(standalone.command({ find: 'x', readConcern: { level: 'snapshot' } }), {
    code: 123,
    codeName: 'NotAReplicaSet',
  })
  const client = await wire(t, { snapshotHistory: { maxVersions: 1 } })
  const db = client.db(),
    x = db.collection('x')
  await x.insertOne({ _id: 1 })
  const first = await db.command({ find: 'x', readConcern: { level: 'snapshot' } })
  await x.insertOne({ _id: 2 })
  await x.insertOne({ _id: 3 })
  await assert.rejects(db.command({ find: 'x', ...at(first.cursor.atClusterTime) }), (e) => {
    assert.equal(e.code, 239)
    assert.equal(e.codeName, 'SnapshotTooOld')
    assert(e.operationTime.equals(e.$clusterTime.clusterTime))
    return true
  })
  const missing = await db.command({ find: 'missing', readConcern: { level: 'snapshot' } })
  assert.equal(missing.cursor.atClusterTime, undefined)
  const empty = await db.command({
    find: 'x',
    filter: { _id: 0 },
    readConcern: { level: 'snapshot' },
  })
  assert(empty.cursor.atClusterTime.equals(empty.operationTime))
})

test('snapshot tails stay at their first revision and yield while waiting', async (t) => {
  const db = MongoDB.memory()
  t.after(() => db.close())
  const c = await db.createCollection('log', { capped: true, size: 4096 })
  await c.insertOne({ _id: 1 })
  const s = db.startSession({ snapshot: true })
  const tail = s.collection('log').find({}, { tailable: true, awaitData: true, maxAwaitTimeMS: 10 })
  assert.deepEqual(await tail.next(), { _id: 1 })
  await c.insertOne({ _id: 2 })
  assert.equal(await tail.tryNext(), null)
  const pending = tail.next()
  await new Promise((resolve) => setTimeout(resolve, 5))
  await tail.close()
  assert.equal(await pending, null)
  await s.endSession()
})
