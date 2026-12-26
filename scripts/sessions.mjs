import assert from 'node:assert/strict'
import { setTimeout as delay } from 'node:timers/promises'
import { Binary, Long, MongoClient, UUID } from 'mongodb'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'

const anon = new Binary(
  Buffer.from('e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855', 'hex'),
)
const other = new Binary(Buffer.alloc(32)),
  id = new UUID(),
  tiny = new Binary(Buffer.alloc(4))
const user = { user: 'a', db: 'b' },
  own = { user: '', db: '' }
const ops = [
  'startSession',
  'endSessions',
  'refreshSessions',
  'killSessions',
  'killAllSessions',
  'killAllSessionsByPattern',
]
const local = { $listLocalSessions: {} },
  stored = { $listSessions: {} }
const valid = { id }
const invalidIds = [
  {},
  'id',
  { id: 'id' },
  { id: null },
  { id, extra: 1 },
  { id, uid: 0 },
  { id, uid: tiny },
  { id, txnNumber: Long.ONE },
  { id, txnNumber: 1, txnUUID: new UUID() },
  { id, txnUUID: 'wrong' },
  { id: new Binary(Buffer.alloc(16)) },
]
const ids = [
  ...invalidIds,
  valid,
  { id, uid: anon },
  { id, uid: other },
  { id, txnUUID: new UUID() },
  { id, txnUUID: new UUID(), txnNumber: Long.ONE },
]
const users = [
  null,
  [],
  1,
  {},
  [{}],
  [user],
  [own],
  [{ db: 'a', user: 1 }],
  [{ user: 'a', db: 'b', x: 1 }],
  ['a'],
]
const patterns = [
  { lsid: { id } },
  { lsid: { id, uid: anon } },
  { lsid: { id, uid: anon, txnUUID: new UUID() } },
  { lsid: { id, uid: anon, txnNumber: Long.ONE } },
  { uid: anon },
  { uid: other },
  { uid: tiny },
  { uid: 1 },
  { users: [user] },
  { roles: [{}] },
  { roles: [{ role: 'a', db: 'b' }] },
  { junk: 1 },
]
const pipeline = (aggregate, ...stages) => ({ aggregate, pipeline: stages, cursor: {} })
const key = (v) => Buffer.from(v.buffer).toString('hex')
const errors = [],
  results = []
let passed = 0,
  expectedErrors = 0
async function run(client) {
  const a = client.startSession(),
    b = client.startSession()
  const db = client.db('shop'),
    admin = client.db('admin'),
    config = client.db('config')
  const command = (cmd, database = admin, session = b) =>
    database.command(cmd, { session, promoteLongs: false })
  const out = []
  async function check(cmd, database = admin, session = b, inspect = () => true) {
    try {
      const reply = await command(cmd, database, session)
      out.push(inspect(reply))
    } catch (e) {
      if (!Number.isInteger(e.code)) throw e
      out.push({ code: e.code, codeName: e.codeName })
    }
  }
  try {
    await db.collection('rows').insertMany([{ _id: 1 }, { _id: 2 }, { _id: 3 }], { session: a })
    for (const op of ops) {
      const base = op === 'startSession' ? 1 : []
      for (const arg of [1, {}, null, [], ['x'], [{}], [valid, {}], [user], [valid]])
        await check({ [op]: arg })
      for (const extra of [
        { junk: 1 },
        { readConcern: { level: 'majority' } },
        { writeConcern: { w: 1 } },
        { apiStrict: true, apiVersion: '1' },
      ])
        await check({ [op]: base, ...extra })
      if (['killSessions', 'refreshSessions', 'endSessions'].includes(op))
        for (const raw of ids) await check({ [op]: [raw] })
    }
    for (const spec of users) await check({ killAllSessions: spec })
    for (const pattern of patterns) await check({ killAllSessionsByPattern: [pattern] })
    for (const [stage, src, database] of [
      ['$listLocalSessions', 1, db],
      ['$listSessions', 'system.sessions', config],
    ]) {
      for (const arg of [
        null,
        [],
        true,
        1,
        {},
        { allUsers: true },
        { allUsers: 1 },
        { bad: 1 },
        { allUsers: true, users: [user] },
        { allUsers: true, users: [] },
        ...users.map((users) => ({ users })),
      ]) {
        await check(pipeline(src, { [stage]: arg }), database, b, (r) => {
          const rows = r.cursor.firstBatch
          for (const row of rows) {
            assert.equal(row._id.id.sub_type, 4)
            assert.equal(row._id.uid.sub_type, 0)
            assert.equal(row._id.uid.buffer.length, 32)
            assert(row.lastUse instanceof Date)
          }
          return rows.some((row) => key(row._id.id) === key(a.id.id))
        })
      }
      for (const first of [{ $match: {} }, { $documents: [{}] }, { [stage]: {} }])
        await check(pipeline(src, first, { [stage]: {} }), database)
      for (const arg of [{}, null, 1]) await check(pipeline('rows', { [stage]: arg }), db)
    }
    for (const spec of [{}, { allUsers: true }, { users: [] }, { users: [user] }])
      for (const verbosity of ['executionStats', 'queryPlanner']) {
        await check(
          {
            explain: pipeline(
              1,
              { $listLocalSessions: spec },
              { $project: { lastUse: 1 } },
              { $limit: 2 },
            ),
            verbosity,
          },
          db,
          b,
          (r) =>
            r.stages.map(({ executionTimeMillisEstimate, nReturned, ...stage }) => [
              stage,
              nReturned === undefined ? null : Number(nReturned),
            ]),
        )
      }
    await check(
      {
        getParameter: 1,
        maxSessions: 1,
        localLogicalSessionTimeoutMinutes: 1,
        logicalSessionRefreshMillis: 1,
      },
      admin,
      b,
      (r) => [r.maxSessions, r.localLogicalSessionTimeoutMinutes, r.logicalSessionRefreshMillis],
    )
    await check({ listIndexes: 'system.sessions' }, config, b, (r) =>
      r.cursor.firstBatch.map((i) => [i.name, i.key, Number(i.expireAfterSeconds ?? 0)]),
    )
    for (const change of [
      { killSessions: [] },
      { killSessions: [a.id] },
      { killSessions: [b.id] },
      { killSessions: [{ ...a.id, uid: other }] },
      { killAllSessions: [user] },
      { killAllSessions: [own] },
      { killAllSessions: [] },
      { refreshSessions: [a.id] },
      { endSessions: [a.id] },
      ...[
        [],
        [{}],
        [{ uid: anon }],
        [{ uid: other }],
        [{ users: [user] }],
        [{ lsid: { ...a.id, uid: anon } }],
      ].map((v) => ({ killAllSessionsByPattern: v })),
    ]) {
      const { cursor } = await command({ find: 'rows', batchSize: 1 }, db, a)
      const more = { getMore: cursor.id, collection: 'rows' }
      await check(more, db, b)
      await check(change)
      await check(more, db, a, (r) => r.cursor.nextBatch.map((r) => r._id))
    }
    for (const open of [
      { aggregate: 'rows', pipeline: [{ $group: { _id: '$_id' } }], cursor: { batchSize: 1 } },
      { listCollections: 1, cursor: { batchSize: 0 } },
      { listIndexes: 'rows', cursor: { batchSize: 0 } },
      { aggregate: 1, pipeline: [local], cursor: { batchSize: 0 } },
    ]) {
      const { cursor } = await command(open, db, a)
      const more = { getMore: cursor.id, collection: cursor.ns.slice(5) }
      await check(more, db, b)
      await check(more, db, a, (r) => r.cursor.nextBatch.length > 0)
    }
    return out
  } finally {
    await a.endSession()
    await b.endSession()
  }
}

async function timed(client) {
  const admin = client.db('admin'),
    config = client.db('config').collection('system.sessions')
  const started = await admin.command({ startSession: 1 })
  const match = { $match: { '_id.id': started.id.id } }
  const present = async () => !!(await config.aggregate([stored, match]).next())
  const until = async (expected) => {
    const end = Date.now() + 6000
    while ((await present()) !== expected) {
      assert(Date.now() < end, 'Timed out waiting for refresh')
      await delay(20)
    }
  }
  assert.equal(started.timeoutMinutes, 30)
  await until(true)
  const row = await config.aggregate([stored, match]).next()
  assert(row.lastUse instanceof Date)
  assert.deepEqual(row._id.uid.buffer, anon.buffer)
  await admin.command({ endSessions: [started.id] })
  await until(false)
  return [started.timeoutMinutes, key(row._id.uid), await present()]
}

async function interruptions(client) {
  const db = client.db('shop'),
    admin = client.db('admin')
  const session = client.startSession(),
    other = client.startSession()
  const command = (cmd, s = session) => db.command(cmd, { session: s, promoteLongs: false })
  const kill = () => admin.command({ killSessions: [session.id] }, { session: other })
  const out = []
  const error = async (promise) => {
    try {
      await promise
      return { ok: 1 }
    } catch (e) {
      if (!Number.isInteger(e.code)) throw e
      return { code: e.code, codeName: e.codeName }
    }
  }
  try {
    await db.createCollection('log', { capped: true, size: 4096 })
    await db.collection('log').insertOne({ n: 1 })
    for (const req of [
      { find: 'log', tailable: true, awaitData: true },
      { aggregate: 'log', pipeline: [{ $changeStream: {} }], cursor: { batchSize: 0 } },
    ]) {
      const { cursor } = await command(req)
      const get = { getMore: cursor.id, collection: 'log', maxTimeMS: 4000 }
      const started = new Promise((resolve) => client.once('commandStarted', resolve))
      const current = error(command(get))
      await started
      await delay(75)
      out.push(await error(command({ ...get, maxTimeMS: 10 }, other)))
      await kill()
      out.push(await current, await error(command(get)))
    }
    const items = db.collection('items')
    await items.insertOne({ _id: 1 })
    session.startTransaction()
    await items.insertOne({ _id: 2 }, { session })
    await kill()
    out.push(await error(session.commitTransaction()), await items.countDocuments())
    session.startTransaction()
    await items.insertOne({ _id: 3 }, { session })
    await session.commitTransaction()
    out.push(await items.countDocuments())
    return out
  } finally {
    await session.endSession()
    await other.endSession()
  }
}

for (const fn of [run, timed, interruptions]) {
  const opts = fn === timed ? { logicalSessionRefreshMillis: 350 } : {}
  const ref = await reference({ ...opts, replicaSet: fn === interruptions }),
    server = await startServer({ ...opts, transactions: fn === interruptions }),
    client = new MongoClient(server.uri, { promoteLongs: false, monitorCommands: true })
  try {
    const [expected, actual] = await Promise.all([fn(ref.client), fn(client)])
    assert.equal(actual.length, expected.length)
    for (let i = 0; i < expected.length; i++) {
      if (expected[i]?.code) expectedErrors++
      try {
        assert.deepEqual(actual[i], expected[i])
        passed++
      } catch {
        errors.push({ i, expected: expected[i], actual: actual[i] })
      }
    }
    results.push(expected.length)
  } finally {
    await client.close()
    await server.close()
    await ref.close()
  }
}
console.log({ passed, expectedErrors, failed: errors.length, results })
if (errors.length) {
  console.dir(errors.slice(0, 15), { depth: 6 })
  process.exitCode = 1
}
