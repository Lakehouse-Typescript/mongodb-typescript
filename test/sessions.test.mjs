import test from 'node:test'
import assert from 'node:assert/strict'
import { once } from 'node:events'
import { setTimeout as delay } from 'node:timers/promises'
import { MongoClient, UUID as DriverUUID, Binary as DriverBinary } from 'mongodb'
import { EmbeddedClient, MongoDB, UUID, Binary, fromHex } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { Commands } from '../dist/commands/commands.js'

const local = { $listLocalSessions: {} }
const stored = { $listSessions: {} }
const list = (db) => db.aggregate([local]).toArray()
const saved = (client) => client.db('config').collection('system.sessions')
const uid = 'e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855'
const bytes = (id) => Buffer.from(id.buffer).toString('hex')
const ids = (rows) => rows.map((row) => bytes(row._id.id)).sort()

test('embedded sessions share a cache across databases, isolate owners and copy returned BSON', async (t) => {
  const client = new EmbeddedClient(),
    db = client.db('shop'),
    other = client.db('books')
  t.after(() => client.close())
  const first = db.startSession(),
    second = other.startSession()
  assert.equal(first.timeoutMinutes, 30)
  const original = bytes(first.id.id)
  first.id.id.buffer.fill(0)
  const rows = await list(other)
  assert.equal(rows.length, 3)
  assert(ids(rows).includes(original))
  assert(ids(rows).includes(bytes(second.id.id)))
  for (const row of rows) {
    assert(row._id.id instanceof UUID)
    assert.deepEqual(row._id.uid, new Binary(fromHex(uid)))
    assert(row.lastUse instanceof Date)
    row.lastUse.setTime(0)
    row._id.uid.buffer.fill(0)
  }
  assert((await list(db)).every((row) => +row.lastUse > 0 && row._id.uid.buffer[0] === 227))
  const user = { user: 'a', db: 'b' }
  const custom = {
    id: second.id.id,
    uid: new Binary(Buffer.from('dQjYtQGOpkC4UmmGGhASA/DCaQBVUmjpMAJdrIRLDzU=', 'base64')),
  }
  db.refreshSessions([custom, custom])
  const named = await db.aggregate([{ $listLocalSessions: { users: [user] } }]).toArray()
  assert.deepEqual(
    named.map((r) => r._id),
    [custom],
  )
  assert.equal((await list(db)).length, 3)
  assert.equal(
    (await db.aggregate([{ $listLocalSessions: { allUsers: true } }, { $count: 'n' }]).next()).n,
    4,
  )
  await db.refreshLogicalSessionCache()
  assert.equal((await saved(client).aggregate([stored]).toArray()).length, 3)
  assert.deepEqual(
    (
      await saved(client)
        .aggregate([{ $listSessions: { users: [user] } }])
        .next()
    )._id,
    custom,
  )
  assert.equal((await list(other)).length, 1)
  assert.equal(
    (await saved(client).indexes()).find((i) => i.name === 'lsidTTLIndex').expireAfterSeconds,
    1800,
  )
})

test('refresh queues endings, preserves later touches and retries a failed generation', async (t) => {
  let writes = 0
  const waiting = Promise.withResolvers(),
    release = Promise.withResolvers()
  const client = await EmbeddedClient.open({
    storage: {
      async load() {},
      async save() {
        writes++
        if (writes === 1) {
          waiting.resolve()
          await release.promise
          throw Error('test failure')
        }
      },
    },
  })
  t.after(async () => {
    release.resolve()
    await client.close()
  })
  const db = client.db(),
    first = db.startSession(),
    ended = db.startSession()
  db.endSessions([ended.id])
  const a = db.refreshLogicalSessionCache()
  await waiting.promise
  const b = db.refreshLogicalSessionCache()
  const last = db.startSession()
  release.resolve()
  await Promise.all([a, b].map((p) => assert.rejects(p, /test failure/)))
  assert.equal(writes, 1)
  assert.equal((await list(db)).length, 4)
  await db.refreshLogicalSessionCache()
  assert.equal(await saved(client).countDocuments(), 3)
  assert(await saved(client).findOne({ '_id.id': last.id.id }))
  assert(await saved(client).findOne({ '_id.id': first.id.id }))
  assert.equal(await saved(client).findOne({ '_id.id': ended.id.id }), null)
  db.endSessions([first.id])
  db.refreshSessions([first.id])
  assert(ids(await list(db)).includes(bytes(first.id.id)))
  await db.refreshLogicalSessionCache()
  assert.equal(await saved(client).findOne({ '_id.id': first.id.id }), null)
})

test('stored session records and TTL survive reopening an embedded client', async (t) => {
  let bytes
  const storage = {
    async load() {
      return bytes
    },
    async save(payload) {
      bytes = payload.slice()
    },
  }
  const a = await EmbeddedClient.open({ storage })
  const session = a.db().startSession()
  await a.db().refreshLogicalSessionCache()
  await a.close()
  const b = await EmbeddedClient.open({ storage })
  t.after(() => b.close())
  const row = await saved(b).aggregate([stored]).next()
  assert.deepEqual(row._id.id, session.id.id)
  assert.equal((await b.db('config').runTTLPass(new Date(+row.lastUse + 1799999))).deletedCount, 0)
  assert.equal((await b.db('config').runTTLPass(new Date(+row.lastUse + 1800000))).deletedCount, 1)
  assert.equal(await saved(b).countDocuments(), 0)
})

test('session stage validation includes namespace, position, filters and transaction scope', async (t) => {
  const db = MongoDB.memory()
  t.after(() => db.close())
  for (const [arg, code] of [
    [null, 14],
    [1, 14],
    [[], 14],
    [{ bad: true }, 40415],
    [{ users: [{}] }, 40414],
    [{ users: ['u'] }, 14],
    [{ users: [{ user: 'u', db: 'd' }], allUsers: true }, 12],
    [{ allUsers: 0 }, 14],
  ]) {
    await assert.rejects(db.aggregate([{ $listLocalSessions: arg }]).toArray(), { code })
  }
  await assert.rejects(db.collection('items').aggregate([local]).toArray(), { code: 73 })
  await assert.rejects(db.aggregate([stored]).toArray(), { code: 73 })
  await assert.rejects(db.aggregate([{ $documents: [{}] }, local]).toArray(), { code: 40602 })
  await assert.rejects(db.aggregate([local, local]).toArray(), { code: 40602 })
  await assert.rejects(
    db.transaction((tx) => list(tx)),
    { code: 263 },
  )
  const spec = await db.aggregate([local, { $project: { lastUse: 1 } }]).explain('executionStats')
  assert.equal(spec.stage, 'LIST_LOCAL_SESSIONS')
  assert.equal(spec.totalDocsExamined, 0)
  assert.deepEqual(
    spec.pipelineStats.map((s) => s.nReturned),
    [1, 1],
  )
})

async function wire(t, options = {}) {
  const server = await startServer({ transactions: true, ...options })
  const client = new MongoClient(server.uri, { promoteLongs: false, monitorCommands: true })
  const db = client.db(),
    admin = client.db('admin'),
    a = client.startSession(),
    b = client.startSession()
  t.after(async () => {
    await Promise.allSettled([a.endSession(), b.endSession()])
    await client.close()
    await server.close()
  })
  await db.collection('items').insertMany([{ _id: 1 }, { _id: 2 }, { _id: 3 }], { session: a })
  const command = (body, session = a) => db.command(body, { session })
  const kill = (cmd = { killSessions: [a.id] }) => admin.command(cmd, { session: b })
  const more = (cursor, session = a, opts = {}) =>
    command(
      { getMore: cursor.id, collection: cursor.ns.split('.').slice(1).join('.'), ...opts },
      session,
    )
  return { server, client, db, admin, a, b, command, kill, more }
}

test('driver session ids, explain output, explicit refresh and cache status', async (t) => {
  const { server, client, db, admin, a, b, command } = await wire(t)
  const start = await admin.command({ startSession: 1 }, { session: b })
  assert.equal(start.timeoutMinutes, 30)
  const fresh = { id: new DriverUUID() }
  await command({ refreshSessions: [fresh, fresh] })
  const rows = await db.aggregate([local], { session: a, batchSize: 1 }).toArray()
  assert.deepEqual(ids(rows), [a.id, b.id, start.id, fresh].map((s) => bytes(s.id)).sort())
  assert.equal((await list(server.db)).length, 5)
  const plan = await db
    .aggregate([local, { $project: { lastUse: 1 } }, { $limit: 2 }], { session: a })
    .explain('executionStats')
  assert.deepEqual(plan.stages[0].$listLocalSessions, {
    allUsers: false,
    users: [{ user: '', db: '' }],
  })
  assert.deepEqual(
    plan.stages.map((step) => Number(step.nReturned)),
    [2, 2, 2],
  )
  const planner = await db
    .aggregate([{ $listLocalSessions: { allUsers: true } }])
    .explain('queryPlanner')
  assert.deepEqual(planner.stages, [{ $listLocalSessions: { allUsers: true } }])
  await command({ endSessions: [fresh] })
  assert(ids(await db.aggregate([local]).toArray()).includes(bytes(fresh.id)))
  await server.db.refreshLogicalSessionCache()
  const stats = (await admin.command({ serverStatus: 1 })).logicalSessionRecordCache
  assert.equal(stats.lastSessionsCollectionJobEntriesEnded, 1)
  const docs = await saved(client).aggregate([stored]).toArray()
  assert(!ids(docs).includes(bytes(fresh.id)))
  assert(ids(docs).includes(bytes(start.id.id)))
  assert.equal((await saved(client).listIndexes().toArray())[1].expireAfterSeconds, 1800)
})

test('getMore validates the owner of materialized, catalog, scan and aggregation batches', async (t) => {
  const { a, b, command, more, kill } = await wire(t)
  await command({ create: 'more' })
  await command({ createIndexes: 'items', indexes: [{ key: { n: 1 }, name: 'n_1' }] })
  const cursors = []
  for (const req of [
    { find: 'items', batchSize: 1 },
    { aggregate: 'items', pipeline: [{ $group: { _id: '$_id' } }], cursor: { batchSize: 1 } },
    { listIndexes: 'items', cursor: { batchSize: 1 } },
    { listCollections: 1, cursor: { batchSize: 1 } },
    { aggregate: 1, pipeline: [local], cursor: { batchSize: 0 } },
  ]) {
    const { cursor } = await command(req)
    assert(!cursor.id.isZero())
    await assert.rejects(more(cursor, b), { code: 50738 })
    cursors.push(cursor)
  }
  const survivor = (await command({ find: 'items', batchSize: 1 }, b)).cursor
  await assert.rejects(kill({ killSessions: [a.id, {}] }), { code: 40414 })
  assert.equal((await more(cursors[0], a, { batchSize: 1 })).cursor.nextBatch[0]._id, 2)
  await kill()
  for (const cursor of cursors) await assert.rejects(more(cursor), { code: 43 })
  assert.equal((await more(survivor, b)).cursor.nextBatch.length, 2)
})

test('kill selectors match principal and session, with an empty selector targeting all sessions', async (t) => {
  const { a, command, more, kill } = await wire(t)
  const anon = new DriverBinary(Buffer.from(uid, 'hex')),
    other = new DriverBinary(Buffer.alloc(32))
  const open = async () => (await command({ find: 'items', batchSize: 1 })).cursor
  for (const [selector, killed] of [
    [{ killSessions: [{ ...a.id, uid: other }] }, false],
    [{ killSessions: [] }, true],
    [{ killAllSessions: [{ user: 'u', db: 'd' }] }, false],
    [{ killAllSessions: [{ user: '', db: '' }] }, true],
    [{ killAllSessions: [] }, true],
    [{ killAllSessionsByPattern: [{ uid: other }] }, false],
    [{ killAllSessionsByPattern: [{ lsid: { ...a.id, uid: anon } }] }, true],
    [{ killAllSessionsByPattern: [{ uid: anon }] }, true],
    [{ killAllSessionsByPattern: [{}] }, true],
    [{ killAllSessionsByPattern: [] }, true],
  ]) {
    const cursor = await open()
    await kill(selector)
    if (killed) await assert.rejects(more(cursor), { code: 43 })
    else assert.equal((await more(cursor)).cursor.nextBatch.length, 2)
  }
})

test(
  'killing a live session interrupts an awaiting tailable cursor and change stream',
  { timeout: 8000 },
  async (t) => {
    const { client, b, command, kill, more } = await wire(t)
    await command({ create: 'log', capped: true, size: 4096 })
    await command({ insert: 'log', documents: [{ n: 1 }] })
    for (const request of [
      { find: 'log', tailable: true, awaitData: true },
      { aggregate: 'log', pipeline: [{ $changeStream: {} }], cursor: { batchSize: 0 } },
    ]) {
      const { cursor } = await command(request)
      const started = once(client, 'commandStarted')
      const pending = assert.rejects(more(cursor, undefined, { maxTimeMS: 60000 }), { code: 11601 })
      await started
      await delay(15)
      await assert.rejects(more(cursor, b, { maxTimeMS: 5 }), { code: 143 })
      await kill()
      await pending
      await assert.rejects(more(cursor), { code: 43 })
    }
  },
)

test('session cleanup aborts staged writes and retires ended or expired no-timeout cursors', async (t) => {
  const owner = new EmbeddedClient({ ttlMonitorIntervalMS: 0 })
  t.after(() => owner.close())
  const { db, server, a, command, kill, more } = await wire(t, { client: owner })
  a.startTransaction()
  await db.collection('items').insertOne({ _id: 7 }, { session: a })
  await kill()
  await assert.rejects(a.commitTransaction(), { code: 251 })
  assert.equal(await db.collection('items').findOne({ _id: 7 }), null)
  const open = async () =>
    (await command({ find: 'items', noCursorTimeout: true, batchSize: 1 })).cursor
  const ended = await open()
  await kill({ endSessions: [a.id] })
  assert.equal((await more(ended, a, { batchSize: 1 })).cursor.nextBatch[0]._id, 2)
  await server.db.refreshLogicalSessionCache()
  await assert.rejects(more(ended), { code: 43 })
  const expired = await open()
  await server.db.refreshLogicalSessionCache()
  await owner.db('config').runTTLPass(new Date(Date.now() + 1900000))
  await server.db.refreshLogicalSessionCache()
  await assert.rejects(more(expired), { code: 43 })
})

test('raw commands distinguish missing, invalid and mismatched session ids', async (t) => {
  const db = MongoDB.memory(),
    commands = new Commands(new Map([['test', db]]), undefined, false)
  t.after(async () => {
    await commands.close()
    await db.close()
  })
  await db.collection('items').insertMany([{ n: 1 }, { n: 2 }])
  const run = (cmd, lsid) => commands.execute({ ...cmd, $db: 'test', lsid })
  for (const [lsid, code] of [
    [{}, 40414],
    [1, 14],
    [{ id: 'x' }, 14],
    [{ id: new UUID(), uid: new Binary() }, 12],
    [{ id: new UUID(), bad: 1 }, 40415],
  ])
    await assert.rejects(run({ ping: 1 }, lsid), { code })
  const owner = { id: new UUID() }
  for (const [first, next, code] of [
    [undefined, owner, 50736],
    [owner, undefined, 50737],
    [owner, { id: new UUID() }, 50738],
  ]) {
    const { cursor } = await run({ find: 'items', batchSize: 1 }, first)
    const get = { getMore: cursor.id, collection: 'items' }
    await assert.rejects(run(get, next), { code })
    assert.equal((await run(get, first)).cursor.nextBatch[0].n, 2)
  }
})

test(
  'automatic refresh publishes sessions for a single mounted database',
  { timeout: 5000 },
  async (t) => {
    const db = MongoDB.memory()
    t.after(() => db.close())
    const { client, admin, a } = await wire(t, { db, logicalSessionRefreshMillis: 25 })
    const parameters = await admin.command({
      getParameter: 1,
      logicalSessionRefreshMillis: 1,
      maxSessions: 1,
      localLogicalSessionTimeoutMinutes: 1,
    })
    assert.equal(parameters.logicalSessionRefreshMillis, 25)
    assert.equal(parameters.maxSessions, 1000000)
    assert.equal(parameters.localLogicalSessionTimeoutMinutes, 30)
    for (let i = 0; i < 100; i++) {
      if (
        await saved(client)
          .aggregate([stored, { $match: { '_id.id': a.id.id } }])
          .next()
      )
        return
      await delay(10)
    }
    assert.fail('Session refresh did not publish')
  },
)

test('embedded session collections touch their owner on execution and close outstanding reads', async (t) => {
  const db = MongoDB.memory()
  t.after(() => db.close())
  const session = db.startSession(),
    c = session.collection('activity')
  await c.insertMany([{ _id: 1 }, { _id: 2 }])
  const query = c.find()
  await db.refreshLogicalSessionCache()
  assert.equal((await query.next())._id, 1)
  assert.deepEqual(ids(await session.aggregate([local]).toArray()), [bytes(session.id.id)])
  const pipeline = c.aggregate([{ $sort: { _id: -1 } }])
  const stream = c.watch()
  assert.equal((await pipeline.next())._id, 2)
  await db.killSessions([session.id])
  assert(query.closed)
  assert(pipeline.closed)
  assert(stream.closed)
  assert.equal(await c.countDocuments(), 2)
  await session.endSession()
  await session.endSession()
  assert(session.hasEnded)
  await assert.rejects(c.findOne(), { code: 206 })
  await assert.rejects(c.insertOne({ _id: 3 }), { code: 206 })
  assert.equal(await db.collection('activity').countDocuments(), 2)
})

test('embedded transactions publish the session identity, advance the number and roll back when killed', async (t) => {
  const db = MongoDB.memory()
  t.after(() => db.close())
  const session = db.startSession(),
    c = session.collection('orders')
  const stream = db.collection('orders').watch()
  for (const n of [1, 2]) {
    const result = await session.withTransaction(async (tx) => {
      await tx.collection('orders').insertOne({ _id: n })
      await assert.rejects(c.findOne(), { code: 251 })
      return n
    })
    assert.equal(result, n)
    const event = await stream.tryNext()
    assert.deepEqual(event.lsid.id, session.id.id)
    assert.equal(Number(event.txnNumber), n)
  }
  await assert.rejects(
    session.withTransaction(async (tx) => {
      await tx.collection('orders').insertOne({ _id: 3 })
      await db.killSessions([session.id])
    }),
    { code: 251 },
  )
  assert.equal(await stream.tryNext(), null)
  assert.equal(await c.countDocuments(), 2)
  await session.endSession()
  await stream.close()
})
