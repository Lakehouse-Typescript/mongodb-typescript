import assert from 'node:assert/strict'
import { test } from 'node:test'
import { setTimeout as delay } from 'node:timers/promises'
import { MongoClient } from 'mongodb'
import { MongoDB, EmbeddedClient, Long } from '../dist/index.js'
import { startServer } from '../dist/server.js'

async function until(fn) {
  for (let attempt = 0; attempt < 200; attempt++) {
    const result = await fn()
    if (result) return result
    await delay(5)
  }
  assert.fail('Timed out waiting for operation state')
}
async function fixture(t) {
  const owner = new EmbeddedClient()
  const db = owner.db('alpha'),
    admin = owner.db('admin')
  const c = await db.createCollection('log', { capped: true, size: 16384 })
  await c.insertMany([{ _id: 1 }, { _id: 2 }, { _id: 3 }])
  t.after(() => owner.close())
  return { owner, db, admin, c }
}
test('operation catalogs cover one client and detach command snapshots', async (t) => {
  const { db, admin, c } = await fixture(t)
  const isolated = MongoDB.memory()
  t.after(() => isolated.close())
  const stream = c.watch([{ $match: { 'fullDocument.x': 1 } }])
  const pending = assert.rejects(stream.next(), { code: 11601 })
  const filter = { ns: 'alpha.log', 'command.aggregate': 'log' }
  const [op] = (await admin.currentOp(filter)).inprog
  assert.ok(op.active && op.opid > 0)
  assert.equal(op.host, 'embedded')
  assert.ok(op.microsecs_running instanceof Long)
  assert.equal((await isolated.currentOp(filter)).inprog.length, 0)
  op.command.pipeline[1].$match['fullDocument.x'] = 55
  const second = await db.currentOperations().toArray()
  assert.equal(
    second.find((r) => r.opid === op.opid).command.pipeline[1].$match['fullDocument.x'],
    1,
  )
  await isolated.killOp(op.opid)
  assert.equal(stream.closed, false)
  assert.deepEqual(await db.killOp(Long.fromNumber(op.opid)), { info: 'attempting to kill op' })
  await pending
  assert.ok(stream.closed)
  await db.killOp(op.opid)
  assert.deepEqual((await admin.currentOp(filter)).inprog, [])
})
test(
  'killing a waiting tail leaves sibling reads and future writes usable',
  { timeout: 5000 },
  async (t) => {
    const { db, admin, c } = await fixture(t)
    const tail = c.find({ _id: { $gte: 1 } }, { tailable: true, awaitData: true })
    for (let i = 1; i <= 3; i++) assert.equal((await tail.next())._id, i)
    const stream = c.watch()
    const read = stream.next()
    const wait = assert.rejects(tail.hasNext(), { code: 11601 })
    const row = await until(
      async () => (await admin.currentOp({ op: 'query', ns: 'alpha.log' })).inprog[0],
    )
    assert.equal(row.command.tailable, true)
    await db.killOp(row.opid)
    await wait
    assert.ok(tail.closed)
    await c.insertOne({ _id: 4 })
    assert.equal((await read).documentKey._id, 4)
    assert.deepEqual((await admin.currentOp({ ns: 'alpha.log' })).inprog, [])
    await stream.close()
  },
)
test('operation stages validate namespaces, options and placement', async (t) => {
  const { db, admin, c } = await fixture(t)
  const op = { $currentOp: {} }
  await assert.rejects(db.aggregate([op]).next(), { code: 73 })
  await assert.rejects(c.aggregate([op]).next(), { code: 73 })
  await assert.rejects(admin.aggregate([{ $documents: [] }, op]).next(), { code: 40602 })
  await assert.rejects(admin.aggregate([op, op]).next(), { code: 40602 })
  for (const [input, code] of [
    [1, 14],
    [{ allUsers: null }, 14],
    [{ unknown: true }, 40415],
    [{ targetAllNodes: true }, 9],
  ]) {
    await assert.rejects(admin.aggregate([{ $currentOp: input }]).next(), { code })
  }
  for (const [input, code] of [
    ['1', 14],
    [null, 14],
    [5.25, 2],
    [2147483648, 26823],
  ])
    await assert.rejects(db.killOp(input), { code })
  await assert.rejects(
    db.transaction((tx) => tx.currentOperations().toArray()),
    { code: 263 },
  )
  await assert.rejects(
    db.transaction((tx) => tx.killOp(1)),
    { code: 263 },
  )
  const match = { $match: { ns: 'admin.$cmd.aggregate' } }
  const result = await admin
    .aggregate([op, match, { $project: { _id: 0, ns: 1, op: 1 } }])
    .toArray()
  assert.deepEqual(result, [{ op: 'command', ns: 'admin.$cmd.aggregate' }])
  assert.equal((await db.currentOperations().explain('executionStats')).stage, 'CURRENT_OP')
})
test(
  'inspection and targeted cancellation work during a pending save',
  { timeout: 8000 },
  async (t) => {
    const saving = Promise.withResolvers(),
      release = Promise.withResolvers()
    let hold = false
    const db = await MongoDB.open({
      databaseName: 'alpha',
      storage: {
        load: async () => undefined,
        save: async () => {
          if (hold) {
            saving.resolve()
            await release.promise
          }
        },
      },
    })
    const server = await startServer({ db, database: 'alpha' })
    const client = new MongoClient(server.uri, { appName: 'blocked-read' })
    t.after(async () => {
      release.resolve()
      await client.close()
      await server.close()
      await db.close()
    })
    const admin = client.db('admin'),
      data = client.db('alpha'),
      c = db.collection('log')
    await c.insertOne({ _id: 1 })
    await admin.command({ ping: 1 })
    hold = true
    const save = c.insertOne({ _id: 2 })
    await saving.promise
    const session = db.startSession()
    const requests = [
      c.find({ a: 1 }).next(),
      c.distinct('v', { b: 1 }),
      session.collection('log').count({ c: 1 }),
      c.aggregate([{ $match: { d: 1 } }]).toArray(),
    ]
    const cancelled = requests.map((r) => assert.rejects(r, { code: 11601 }))
    const driver = assert.rejects(
      data.command({ find: 'log', filter: { e: 1 }, comment: 'wire' }),
      { code: 11601, codeName: 'Interrupted' },
    )
    const controls = await until(async () => {
      const list = await db.currentOperations().toArray()
      const rows = list.filter((r) => r.ns === 'alpha.log')
      return rows.length >= 5 && rows
    })
    assert.equal(controls.length, 5)
    const counted = controls.find((r) => r.command.count)
    assert.equal(counted.lsid.id.toString(), session.id.id.toString())
    const wire = controls.find((r) => r.command.comment === 'wire')
    assert.equal(wire.appName, 'blocked-read')
    await db.killOp(wire.opid)
    await driver
    for (const row of controls.filter((r) => r !== wire))
      await admin.command({ killOp: 1, op: row.opid })
    await Promise.all(cancelled)
    const kept = c.find().toArray()
    const list = await admin
      .aggregate([{ $currentOp: {} }, { $match: { ns: 'alpha.log' } }])
      .toArray()
    assert.equal(list.length, 1)
    release.resolve()
    await save
    assert.deepEqual(await kept, [{ _id: 1 }, { _id: 2 }])
    await session.endSession()
    assert.deepEqual((await db.currentOp({ ns: 'alpha.log' })).inprog, [])
  },
)
test(
  'both sides of a shared server can interrupt waits and release cursor ownership',
  { timeout: 8000 },
  async (t) => {
    const { db, owner, c } = await fixture(t)
    const server = await startServer({ client: owner, transactions: true })
    const client = new MongoClient(server.uri, { appName: 'shared-cursor' })
    t.after(async () => {
      await client.close()
      await server.close()
    })
    const s = client.startSession()
    const data = client.db('alpha'),
      admin = client.db('admin')
    const raw = (cmd) => data.command(cmd, { promoteLongs: false, session: s })
    const stream = c.watch()
    const first = assert.rejects(stream.hasNext(), { code: 11601 })
    const [running] = (await admin.command({ currentOp: 1, ns: 'alpha.log' })).inprog
    assert.equal(running.desc, 'embedded')
    await admin.command({ killOp: 1, op: running.opid })
    await first
    const { cursor } = await raw({
      find: 'log',
      tailable: true,
      awaitData: true,
      comment: 'watch log',
    })
    const idle = async () =>
      (await db.currentOperations({ idleCursors: true }).toArray()).filter(
        (r) => r.type === 'idleCursor' && r.ns === 'alpha.log',
      )
    assert.equal((await idle()).length, 1)
    const request = { getMore: cursor.id, collection: 'log', maxTimeMS: 5000 }
    const waiting = assert.rejects(raw(request), { code: 11601 })
    const active = await until(async () => (await db.currentOp({ op: 'getmore' })).inprog[0])
    assert.equal(active.cursor.operationUsingCursorId.toNumber(), active.opid)
    assert.equal(active.command.comment, 'watch log')
    assert.equal((await idle()).length, 0)
    await db.killOp(active.opid)
    await waiting
    await assert.rejects(raw(request), { code: 43 })
    assert.equal((await idle()).length, 0)
    await s.endSession()
  },
)
test('observable reads keep their place between successive publications', async (t) => {
  const db = MongoDB.memory()
  t.after(() => db.close())
  const c = db.collection('records')
  const pending = []
  for (let i = 1; i <= 40; i++) {
    pending.push(
      c.insertOne({ _id: i }),
      c
        .find()
        .toArray()
        .then((rows) => assert.equal(rows.length, i)),
      c.count().then((n) => assert.equal(n, i)),
      c.distinct('_id').then((all) => assert.equal(all.length, i)),
      c
        .aggregate([{ $count: 'n' }])
        .next()
        .then((row) => assert.equal(row.n, i)),
    )
  }
  await Promise.all(pending)
  assert.equal((await db.currentOp({ ns: 'test.records' })).inprog.length, 0)
})
test(
  'disconnect releases an active getMore and its socket metadata',
  { timeout: 6000 },
  async (t) => {
    const { owner, db } = await fixture(t)
    const server = await startServer({ client: owner, transactions: true })
    const client = new MongoClient(server.uri, { appName: 'disconnected' })
    t.after(async () => {
      await client.close()
      await server.close()
    })
    const data = client.db('alpha')
    const { cursor } = await data.command({ find: 'log', tailable: true, awaitData: true })
    const controller = new AbortController()
    const poll = assert.rejects(
      data.command(
        { getMore: cursor.id, collection: 'log', maxTimeMS: 5000 },
        { signal: controller.signal },
      ),
    )
    const active = await until(async () => (await db.currentOp({ op: 'getmore' })).inprog[0])
    controller.abort()
    await poll
    await until(
      async () =>
        !(await db.currentOperations({ idleConnections: true, idleCursors: true }).toArray()).some(
          (r) => r.connectionId === active.connectionId || r.ns === 'alpha.log',
        ),
    )
  },
)
test('cursor expiry accounts for lifetime and exempts no-timeout cursors', async (t) => {
  const { owner } = await fixture(t)
  const server = await startServer({ client: owner })
  const client = new MongoClient(server.uri)
  t.after(async () => {
    await client.close()
    await server.close()
  })
  const data = client.db('alpha')
  const status = async () => (await client.db('admin').command({ serverStatus: 1 })).metrics.cursor
  const open = async (noCursorTimeout) =>
    (await data.command({ find: 'log', batchSize: 1, noCursorTimeout }, { promoteLongs: false }))
      .cursor.id
  const drop = async (id) => data.command({ killCursors: 'log', cursors: [id] })
  t.mock.timers.enable({ apis: ['Date'], now: Date.now() })
  const keep = await open(true)
  await open(false)
  const initial = await status()
  assert.equal(initial.open.total, 2)
  assert.equal(initial.open.noTimeout, 1)
  t.mock.timers.tick(600001)
  const expired = await status()
  assert.equal(expired.open.total, 1)
  assert.equal(expired.timedOut, 1)
  assert.equal(expired.lifespan.greaterThanOrEqual10Minutes, 1)
  await drop(keep)
  for (const [ms, bucket] of [
    [0, 'lessThan1Second'],
    [1000, 'lessThan5Seconds'],
    [5000, 'lessThan15Seconds'],
    [15000, 'lessThan30Seconds'],
    [30000, 'lessThan1Minute'],
    [60000, 'lessThan10Minutes'],
  ]) {
    const id = await open(false)
    t.mock.timers.tick(ms)
    await drop(id)
    assert.equal((await status()).lifespan[bucket], 1)
  }
  const final = await status()
  assert.equal(final.totalOpened, 8)
  assert.equal(final.open.total, 0)
  assert.equal(final.open.noTimeout, 0)
  assert.equal(final.moreThanOneBatch, 0)
  assert.equal(final.lifespan.greaterThanOrEqual10Minutes, 2)
})
