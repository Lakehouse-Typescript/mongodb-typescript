import assert from 'node:assert/strict'
import { test } from 'node:test'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { MongoClient, BSON, Long as DriverLong } from 'mongodb'
import { MongoDB, EmbeddedClient, Long, UUID, FileCommitError } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { listen } from '../dist/network/listener.js'
import { Commands } from '../dist/commands/commands.js'

async function wire(t, options = {}, fixtures) {
  const server = await listen({ transactions: true, ...options }, fixtures)
  const client = new MongoClient(server.uri, {
    monitorCommands: true,
    serverSelectionTimeoutMS: 4000,
    heartbeatFrequencyMS: 500,
  })
  t.after(async () => {
    await client.close()
    await server.close()
  })
  await client.connect()
  return { server, client }
}
const insert = (...ids) => ({ insert: 'items', documents: ids.map((_id) => ({ _id, n: 0 })) })
const inc = (id) => ({ q: { _id: id }, u: { $inc: { n: 1 } } })
const update = (...ids) => ({ update: 'items', updates: ids.map(inc) })
const fam = (id, extra = {}) => ({
  findAndModify: 'items',
  query: { _id: id },
  update: { $inc: { n: 1 } },
  new: true,
  ...extra,
})
const command = (db, session) => (cmd, n) =>
  db.command({ ...cmd, txnNumber: DriverLong.fromNumber(n) }, { session })

test(
  'official driver retries each write after a lost reply and publishes each mutation once',
  { timeout: 20000 },
  async (t) => {
    let disconnect
    const { client, server } = await wire(
      t,
      {},
      {
        beforeCommand(op) {
          if (op === disconnect) {
            disconnect = undefined
            return { disconnectAfterWrite: true }
          }
        },
        afterCheckout() {},
      },
    )
    const c = client.db().collection('items')
    const events = server.db.collection('items').watch()
    t.after(() => events.close())
    const sent = [],
      done = []
    client.on('commandStarted', (e) => sent.push(e))
    client.on('commandSucceeded', (e) => done.push(e))
    async function lose(name, run, ids = [0]) {
      sent.length = done.length = 0
      disconnect = name
      const result = await run()
      const attempts = sent.filter((e) => e.commandName === name).map((e) => e.command)
      assert.equal(disconnect, undefined)
      assert.equal(attempts.length, 2)
      assert(attempts[0].txnNumber instanceof DriverLong)
      assert(attempts[0].txnNumber.equals(attempts[1].txnNumber))
      assert.deepEqual(attempts[0].lsid, attempts[1].lsid)
      const reply = done.find((e) => e.commandName === name).reply
      assert.deepEqual(reply.retriedStmtIds ?? [reply.retriedStmtId], ids)
      return result
    }
    assert.equal(
      (
        await lose(
          'insert',
          () =>
            c.insertMany([
              { _id: 1, n: 0 },
              { _id: 2, n: 0 },
            ]),
          [0, 1],
        )
      ).insertedCount,
      2,
    )
    assert.equal(
      (await lose('update', () => c.updateOne({ _id: 1 }, { $inc: { n: 1 } }))).modifiedCount,
      1,
    )
    assert.deepEqual(
      await lose('findAndModify', () =>
        c.findOneAndUpdate({ _id: 1 }, { $inc: { n: 1 } }, { returnDocument: 'after' }),
      ),
      { _id: 1, n: 2 },
    )
    assert.equal((await lose('delete', () => c.deleteOne({ _id: 2 }))).deletedCount, 1)
    const bulk = await lose(
      'bulkWrite',
      () =>
        client.bulkWrite(
          [
            {
              namespace: 'test.items',
              name: 'updateOne',
              filter: { _id: 1 },
              update: { $inc: { n: 1 } },
            },
            { namespace: 'other.items', name: 'insertOne', document: { _id: 3, n: 1 } },
          ],
          { verboseResults: true },
        ),
      [0, 1],
    )
    assert.equal(bulk.insertedCount, 1)
    assert.equal(bulk.modifiedCount, 1)
    assert.deepEqual(await c.find().toArray(), [{ _id: 1, n: 3 }])
    assert.equal(await client.db('other').collection('items').countDocuments(), 1)
    const kinds = []
    for (let event = await events.tryNext(); event; event = await events.tryNext())
      kinds.push(event.operationType)
    assert.deepEqual(kinds, ['insert', 'insert', 'update', 'update', 'delete', 'update'])
  },
)

test('standalone and opt-out modes preserve ordinary driver writes', async (t) => {
  for (const options of [{ transactions: false }, { retryWrites: false }, { transactions: true }]) {
    const { client } = await wire(t, options)
    const hello = await client.db().command({ hello: 1 })
    const sent = []
    client.on('commandStarted', (e) => sent.push(e.command))
    await client.db().collection('items').insertOne({ _id: 1 })
    const enabled = options.transactions === true
    assert.equal(!!hello.setName, enabled)
    assert.equal(sent[0].txnNumber != null, enabled)
    if (options.transactions === false)
      await assert.rejects(client.db().command({ ...insert(2), txnNumber: DriverLong.ONE }), {
        code: 20,
      })
  }
  await assert.rejects(startServer({ retryWrites: true }), { code: 72 })
})

test('retrying a timestamped update returns the original clock values and counter', async (t) => {
  const { client, server } = await wire(t)
  const db = client.db()
  const tick = { $type: 'timestamp' }
  const request = fam(1, {
    upsert: true,
    update: { $currentDate: { a: tick, b: tick, when: false }, $inc: { n: 1 } },
  })
  await client.withSession({ causalConsistency: false }, async (session) => {
    const send = command(db, session)
    const first = await send(request, 1)
    const committed = server.db.operationTime
    assert.ok(first.value.a.compare(first.value.b) < 0)
    assert.ok(first.value.b.toBigInt() < committed.toBigInt())
    assert.ok(first.value.when instanceof Date)
    const replay = await send(request, 1)
    assert.deepEqual(replay.value, first.value)
    assert.deepEqual(server.db.operationTime, committed)
    const next = await send(request, 2)
    assert.ok(next.value.a.toBigInt() > committed.toBigInt())
    assert.equal(next.value.n, 2)
  })
})

test('mixed statements replay by ID and only applied writes are remembered', async (t) => {
  const { client, server } = await wire(t)
  const db = client.db()
  await client.withSession({ causalConsistency: false }, async (session) => {
    const send = command(db, session)
    const batch = { ...insert(1, 1, 2), stmtIds: [10, 20, 30], ordered: false }
    const first = await send(batch, 1)
    assert.equal(first.n, 2)
    assert.equal(first.writeErrors[0].index, 1)
    const time = server.db.operationTime
    const second = await send(batch, 1)
    assert.deepEqual(second.retriedStmtIds, [10, 30])
    assert.equal(second.writeErrors[0].code, 11000)
    assert.deepEqual(server.db.operationTime, time)
    assert.deepEqual(
      (await send({ ...insert(2, 3, 1), stmtIds: [30, 20, 10] }, 1)).retriedStmtIds,
      [30, 10],
    )
    const changes = { ...update(1, 10, 2), stmtId: 57 }
    changes.updates[2].multi = true
    const result = await send(changes, 2)
    assert.equal(result.nModified, 1)
    assert.equal(result.writeErrors[0].code, 72)
    await db.collection('items').insertOne({ _id: 10, n: 0 })
    const again = await send(changes, 2)
    assert.deepEqual(again.retriedStmtIds, [57])
    assert.equal(again.nModified, 2)
    assert.equal((await db.collection('items').findOne({ _id: 1 })).n, 1)
    const upsert = {
      update: 'items',
      updates: [{ q: { newItem: true }, u: { $set: { n: 2 } }, upsert: true }],
    }
    const id = (await send(upsert, 3)).upserted[0]._id
    assert(id instanceof BSON.ObjectId)
    assert.deepEqual((await send(upsert, 3)).upserted, [{ index: 0, _id: id }])
    await assert.rejects(send(batch, 1), { code: 225, codeName: 'TransactionTooOld' })
    await assert.rejects(send({ ...insert(4), stmtIds: [] }, 4), { code: 16 })
    await assert.rejects(send({ ...insert(4), stmtId: 3, stmtIds: [4] }, 4), { code: 72 })
    await assert.rejects(send({ find: 'items' }, 4), { code: 50768 })
    await assert.rejects(send(insert(7), -1), { code: 72 })
  })
})
test('findAndModify returns the original image after subsequent writes and projection failures', async (t) => {
  const { client } = await wire(t)
  const db = client.db(),
    c = db.collection('items')
  await c.insertOne({ _id: 1, n: 4 })
  await client.withSession({ causalConsistency: false }, async (session) => {
    const send = command(db, session)
    const before = fam(1, { new: false, stmtId: 33, fields: { n: 1, _id: 0 } })
    assert.deepEqual((await send(before, 1)).value, { n: 4 })
    await c.updateOne({ _id: 1 }, { $set: { n: 8 } })
    const replay = await send(before, 1)
    assert.equal(replay.retriedStmtId, 33)
    assert.deepEqual(replay.value, { _id: 1, n: 4 })
    const error = fam(1, { fields: { x: { $divide: [1, { $subtract: ['$n', '$n'] }] } } })
    await assert.rejects(send(error, 2), { code: 2 })
    assert.deepEqual((await send(error, 2)).value, { _id: 1, n: 9 })
    const remove = { findAndModify: 'items', query: { _id: 1 }, remove: true }
    assert.deepEqual((await send(remove, 3)).value, { _id: 1, n: 9 })
    await c.insertOne({ _id: 1, n: 50 })
    assert.deepEqual((await send(remove, 3)).value, { _id: 1, n: 9 })
    assert.equal((await c.findOne()).n, 50)
  })
})

function dispatcher(db) {
  const channel = new Commands(new Map([['test', db]]), undefined, true)
  return {
    send: (lsid, n, body) =>
      channel.execute({ ...body, $db: 'test', lsid, txnNumber: Long.fromNumber(n) }),
    close: () => channel.close(),
  }
}
for (const shared of [false, true])
  for (const incremental of [false, true])
    test(
      'retry history survives restarts, trimming and checkpoints with shared=' +
        shared +
        ' incremental=' +
        incremental,
      async (t) => {
        const dir = await mkdtemp(join(tmpdir(), 'retry-write-'))
        t.after(() => rm(dir, { recursive: true, force: true }))
        const open = async () => {
          const owner = await (shared ? EmbeddedClient : MongoDB).open({
            path: join(dir, 'data'),
            incremental: incremental ? { checkpointInterval: 3 } : false,
            changeHistory: { maxEvents: 1 },
            snapshotHistory: { maxVersions: 0 },
          })
          const db = shared ? owner.db('test') : owner
          const channel = dispatcher(db)
          return {
            db,
            send: channel.send,
            async close() {
              await channel.close()
              await owner.close()
            },
          }
        }
        const a = { id: new UUID() },
          b = { id: new UUID() },
          c = { id: new UUID() }
        const first = await open()
        const doc = fam(1, { new: false, stmtId: 17 })
        try {
          await first.send(a, 1, insert(1, 2))
          await first.send(b, 1, doc)
          await first.send(a, 2, { ...update(1, 2), stmtIds: [4, 6] })
          await first.send(c, 100, insert(3))
          await first.send(a, 2, { ...update(3), stmtId: 7 })
          await first.db.collection('items').updateMany({}, { $inc: { n: 10 } })
        } finally {
          await first.close()
        }
        for (let round = 0; round < 2; round++) {
          const next = await open()
          try {
            const time = next.db.operationTime
            const saved = await next.send(b, 1, doc)
            assert.deepEqual(saved.value, { _id: 1, n: 0 })
            assert.equal(saved.retriedStmtId, 17)
            saved.value.n = 101
            const replay = await next.send(a, 2, { ...update(3, 2, 1), stmtIds: [7, 6, 4] })
            assert.deepEqual(replay.retriedStmtIds, [7, 6, 4])
            assert.equal(replay.nModified, 3)
            assert.deepEqual((await next.send(c, 100, insert(3))).retriedStmtIds, [0])
            await assert.rejects(next.send(a, 1, insert(42)), { code: 225 })
            assert.deepEqual(next.db.operationTime, time)
            assert.deepEqual(await next.db.collection('items').find().sort({ _id: 1 }).toArray(), [
              { _id: 1, n: 12 },
              { _id: 2, n: 11 },
              { _id: 3, n: 11 },
            ])
          } finally {
            await next.close()
          }
        }
      },
    )
test('overlapping retry attempts wait for the first publication across command handlers', async (t) => {
  const pause = Promise.withResolvers(),
    entered = Promise.withResolvers()
  let writes = 0
  const db = await MongoDB.open({
    storage: {
      load() {},
      async save() {
        writes++
        entered.resolve()
        await pause.promise
      },
    },
  })
  const a = dispatcher(db),
    b = dispatcher(db),
    id = { id: new UUID() }
  t.after(async () => {
    pause.resolve()
    await a.close()
    await b.close()
    await db.close()
  })
  const first = a.send(id, 8, insert(1, 2))
  await entered.promise
  const waiting = Array.from({ length: 32 }, (_, i) => (i % 2 ? a : b).send(id, 8, insert(1, 2)))
  pause.resolve()
  assert.deepEqual(await first, { n: 2 })
  for (const result of await Promise.all(waiting))
    assert.deepEqual(result, { n: 2, retriedStmtIds: [0, 1] })
  assert.equal(writes, 1)
  assert.equal(await db.collection('items').countDocuments(), 2)
})
test('a failed save leaves the statement eligible for the next attempt', async (t) => {
  let saves = 0
  const db = await MongoDB.open({
    storage: {
      load() {},
      save() {
        if (++saves === 1) throw Error('save failed')
      },
    },
  })
  const cmd = dispatcher(db),
    id = { id: new UUID() }
  t.after(async () => {
    await cmd.close()
    await db.close()
  })
  await assert.rejects(cmd.send(id, 1, insert(1)), /save failed/)
  assert.equal(await db.collection('items').countDocuments(), 0)
  assert.deepEqual(await cmd.send(id, 1, insert(1)), { n: 1 })
  assert.deepEqual(await cmd.send(id, 1, insert(1)), { n: 1, retriedStmtIds: [0] })
  assert.equal(saves, 2)
})
for (const shared of [false, true])
  test(
    'retrying a published write confirms directory sync once with shared=' + shared,
    async (t) => {
      let saves = 0,
        syncs = 0
      const owner = await (shared ? EmbeddedClient : MongoDB).open({
        storage: {
          load() {},
          save() {
            saves++
            throw new FileCommitError(Error('directory sync'), async () => {
              syncs++
            })
          },
        },
      })
      const db = shared ? owner.db('test') : owner
      const channel = dispatcher(db),
        id = { id: new UUID() }
      t.after(async () => {
        await channel.close()
        await owner.close()
      })
      const reply = await channel.send(id, 1, insert(1))
      assert.equal(reply.n, 1)
      assert.equal(reply.writeConcernError.code, 64)
      assert.equal(reply.writeConcernError.errInfo.published, true)
      const attempts = await Promise.all([
        channel.send(id, 1, insert(1)),
        channel.send(id, 1, insert(1)),
      ])
      for (const attempt of attempts) assert.deepEqual(attempt, { n: 1, retriedStmtIds: [0] })
      assert.equal(saves, 1)
      assert.equal(syncs, 1)
    },
  )
test('driver transactions and retryable writes share transaction ordering', async (t) => {
  const { client } = await wire(t)
  const c = client.db().collection('items')
  await client.withSession(async (session) => {
    await c.insertOne({ _id: 1, n: 0 }, { session })
    await session.withTransaction(async () => {
      await c.updateOne({ _id: 1 }, { $inc: { n: 1 } }, { session })
    })
    await assert.rejects(command(client.db(), session)(update(1), 1), { code: 225 })
    await c.updateOne({ _id: 1 }, { $inc: { n: 1 } }, { session })
    assert.equal((await c.findOne({ _id: 1 })).n, 2)
  })
})

test('retryable time-series inserts preserve measurements while findAndModify follows the server restrictions', async (t) => {
  const { client } = await wire(t)
  const db = client.db(),
    series = await db.createCollection('readings', { timeseries: { timeField: 't' } })
  await client.withSession({ causalConsistency: false }, async (session) => {
    const send = command(db, session)
    const docs = [
      { _id: 1, t: new Date(1000) },
      { _id: 1, t: new Date(2000) },
    ]
    const cmd = { insert: 'readings', documents: docs }
    await send(cmd, 1)
    const replay = await send(cmd, 1)
    assert.equal(replay.n, 2)
    assert.equal(replay.retriedStmtIds, undefined)
    assert.equal(await series.countDocuments(), 2)
    // Keep the hand-numbered session checked out while the driver uses its own sequence.
    await assert.rejects(series.findOneAndDelete({}), { code: 7308305 })
    await assert.rejects(series.findOneAndUpdate({}, { $set: { v: 1 } }), { code: 7314600 })
  })
})

test('a retry record expires at the session window while newer sessions retain their results', async (t) => {
  t.mock.timers.enable({ apis: ['Date'], now: Date.now() })
  const db = MongoDB.memory({ ttlMonitorIntervalMS: 0 }),
    channel = dispatcher(db)
  t.after(async () => {
    await channel.close()
    await db.close()
  })
  const first = { id: new UUID() },
    second = { id: new UUID() }
  await db.collection('items').insertOne({ _id: 1, n: 0 })
  await channel.send(first, 1, update(1))
  t.mock.timers.tick(15 * 60 * 1000)
  await channel.send(second, 1, update(1))
  t.mock.timers.tick(15 * 60 * 1000 - 1)
  assert.deepEqual((await channel.send(first, 1, update(1))).retriedStmtIds, [0])
  t.mock.timers.tick(1)
  assert.equal((await channel.send(first, 1, update(1))).retriedStmtIds, undefined)
  assert.deepEqual((await channel.send(second, 1, update(1))).retriedStmtIds, [0])
  assert.deepEqual(await db.collection('items').findOne(), { _id: 1, n: 3 })
})
