import { test } from 'node:test'
import assert from 'node:assert/strict'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { randomUUID } from 'node:crypto'
import { setTimeout as delay } from 'node:timers/promises'
import { MongoClient, Long } from 'mongodb'
import { EmbeddedClient } from '../dist/index.js'
import { startReplicaSet } from '../dist/server.js'

const rows = (c) => c.db('shop').collection('items')
const admin = (c, cmd) => c.db('admin').command(cmd, { promoteLongs: false })
const hello = (c) => admin(c, { hello: 1 })
const status = (c) => admin(c, { replSetGetStatus: 1 })
const down = (c) => admin(c, { replSetStepDown: 60, secondaryCatchUpPeriodSecs: 0 })
async function until(fn) {
  const end = Date.now() + 5000
  while (!(await fn())) {
    assert(Date.now() < end, 'condition timed out')
    await delay(10)
  }
}
async function cluster(t, options = {}, driverOptions = {}) {
  const set = await startReplicaSet({ database: 'shop', ...options })
  const clients = []
  function driver(uri, options = {}) {
    const client = new MongoClient(uri, {
      heartbeatFrequencyMS: 500,
      serverSelectionTimeoutMS: 4000,
      ...driverOptions,
      ...options,
    })
    clients.push(client)
    return client
  }
  t.after(async () => {
    await Promise.all(clients.map((client) => client.close()))
    await set.close()
  })
  const direct = set.members.map((n) => driver(n.uri, { retryWrites: false }))
  return { set, driver, all: driver(set.uri), direct }
}
test('a stopped primary loses its listener, the elected engine accepts driver and embedded writes and the old member rejoins', async (t) => {
  const { set, all, direct } = await cluster(t)
  const original = set.client
  const monitors = new Set()
  all.on('serverHeartbeatStarted', (event) => {
    if (event.awaited) monitors.add(event.connectionId)
  })
  const before = await hello(all)
  await until(() => monitors.size === 3)
  await rows(all).insertOne({ _id: 1 })
  const first = set.members[0]
  assert.deepEqual(
    before.hosts,
    set.members.map((n) => n.host),
  )
  await first.stop()
  assert.equal(first.online, false)
  assert.equal(set.primary.id, 1)
  assert.notEqual(original, set.client)
  await assert.rejects(rows(original).insertOne({ _id: 'stale' }), { code: 10107 })
  await rows(all).insertOne({ _id: 2 })
  await rows(set.client).insertOne({ _id: 3 })
  const after = await hello(all)
  assert.equal(after.me, set.primary.host)
  assert(after.electionId.toHexString() > before.electionId.toHexString())
  const report = await status(direct[2])
  assert.equal(report.members[0].state, 8)
  assert.equal(report.members[0].health, 0)
  assert.equal(report.term.toNumber(), 2)
  await first.restart()
  assert.equal(first.online, true)
  assert.equal(first.secondary, true)
  assert.deepEqual(await rows(direct[0]).find().toArray(), [{ _id: 1 }, { _id: 2 }, { _id: 3 }])
  assert.notDeepEqual(
    (await hello(direct[0])).topologyVersion.processId,
    before.topologyVersion.processId,
  )
  await rows(all).insertOne({ _id: 4 }, { writeConcern: { w: 3, wtimeoutMS: 2000 } })
  assert.equal(await rows(original).countDocuments(), 4)
})
test('when the majority is lost there is no primary, including for cached embedded handles', async (t) => {
  const { set, all, direct } = await cluster(t)
  await rows(all).insertOne({ _id: 1 })
  const original = set.db
  await Promise.all([set.members[1].stop(), set.members[2].stop()])
  assert.equal(set.primary, undefined)
  assert.throws(() => set.client, { code: 10107 })
  const info = await hello(direct[0])
  assert.equal(info.isWritablePrimary, false)
  assert.equal(info.primary, undefined)
  await assert.rejects(original.collection('items').insertOne({ _id: 2 }), { code: 10107 })
  await assert.rejects(rows(direct[0]).insertOne({ _id: 3 }), { code: 10107 })
  await set.members[2].restart()
  assert.equal(set.primary.id, 0)
  await rows(all).insertOne({ _id: 4 })
  await set.members[1].restart()
  assert.deepEqual(await rows(direct[1]).find().toArray(), [{ _id: 1 }, { _id: 4 }])
})
test('step-down wakes awaitable hello and streaming monitors before the next heartbeat', async (t) => {
  const { set, direct, driver } = await cluster(t)
  const client = driver(set.uri, { heartbeatFrequencyMS: 60000 })
  const awaited = new Set()
  client.on('serverHeartbeatStarted', (e) => {
    if (e.awaited) awaited.add(e.connectionId)
  })
  await client.connect()
  await until(() => awaited.size === 3)
  const version = (await hello(direct[0])).topologyVersion
  const watching = admin(direct[0], { hello: 1, topologyVersion: version, maxAwaitTimeMS: 10000 })
  await admin(direct[1], { replSetFreeze: 60 })
  await down(direct[0])
  const update = await watching
  assert(update.topologyVersion.counter.greaterThan(version.counter))
  assert.equal(update.primary, set.members[2].host)
  assert.equal(update.secondary, true)
  await until(
    () => client.topology.description.servers.get(set.members[2].host).type === 'RSPrimary',
  )
  await rows(client).insertOne({ _id: 1 })
  assert.equal(set.primary.id, 2)
  await assert.rejects(admin(direct[0], { replSetStepUp: 1 }), { code: 125 })
  await admin(direct[0], { replSetFreeze: 0 })
  await admin(direct[0], { replSetStepUp: 1 })
  await until(
    () => client.topology.description.servers.get(set.members[0].host).type === 'RSPrimary',
  )
  assert.equal((await rows(client).findOne())._id, 1)
})
test('step-down catches up a paused member, skips frozen peers and protects data on failure', async (t) => {
  const { set, direct } = await cluster(t)
  set.members[1].pauseReplication()
  await rows(set.client).insertOne({ _id: 1 })
  await admin(direct[2], { replSetFreeze: 60 })
  await assert.rejects(down(direct[0]), { code: 262 })
  await assert.rejects(admin(direct[1], { replSetStepUp: 1 }), { code: 125 })
  const waiting = admin(direct[0], { replSetStepDown: 60, secondaryCatchUpPeriodSecs: 5 })
  await delay(25)
  set.members[1].resumeReplication()
  await waiting
  assert.equal(set.primary.id, 1)
  assert.deepEqual(await rows(set.client).findOne(), { _id: 1 })
  await admin(direct[1], { replSetStepDown: 1, force: true })
  assert.equal(set.primary, undefined)
  await until(() => set.primary?.id === 1)
})
test('a retry sent to the elected server reuses the original statement and transaction commit', async (t) => {
  const { set, all, direct } = await cluster(t)
  const session = all.startSession()
  try {
    const cmd = {
      update: 'items',
      updates: [{ q: { _id: 1 }, u: { $inc: { n: 1 } } }],
      txnNumber: Long.fromNumber(42),
    }
    await rows(all).insertOne({ _id: 1, n: 0 })
    const write = () => all.db('shop').command(cmd, { session })
    assert.equal((await write()).nModified, 1)
    await down(direct[0])
    await until(() => all.topology.description.servers.get(set.primary.host).type === 'RSPrimary')
    assert.deepEqual((await write()).retriedStmtIds, [0])
    assert.equal((await rows(all).findOne()).n, 1)
    const committed = all.startSession()
    try {
      committed.startTransaction()
      await rows(all).insertOne({ _id: 2 }, { session: committed })
      await committed.commitTransaction()
      await down(direct[1])
      await until(() => all.topology.description.servers.get(set.primary.host).type === 'RSPrimary')
      await committed.commitTransaction()
    } finally {
      await committed.endSession()
    }
    assert.equal(await rows(all).countDocuments(), 2)
  } finally {
    await session.endSession()
  }
})
test('ongoing transactions on a former primary abort and stale handles stay fenced', async (t) => {
  const { set, direct } = await cluster(t)
  const tx = await set.client.beginTransaction()
  await rows(tx).insertOne({ _id: 1 })
  const s = direct[0].startSession()
  try {
    s.startTransaction()
    await rows(direct[0]).insertOne({ _id: 2 }, { session: s })
    await down(direct[0])
    await assert.rejects(tx.commit(), { code: 251 })
    await assert.rejects(s.commitTransaction(), (e) => [10107, 251].includes(e.code))
    assert.equal(await rows(set.client).countDocuments(), 0)
  } finally {
    await s.endSession()
  }
})
test('a commit already saving publishes before handoff and a stale queued write fails', async (t) => {
  const saving = Promise.withResolvers(),
    release = Promise.withResolvers()
  const owner = await EmbeddedClient.open({
    storage: {
      async load() {},
      async save() {
        saving.resolve()
        await release.promise
      },
    },
  })
  const set = await startReplicaSet({ client: owner })
  t.after(async () => {
    release.resolve()
    await set.close()
    await owner.close()
  })
  const write = rows(owner).insertOne({ _id: 1 })
  await saving.promise
  const second = assert.rejects(rows(owner).insertOne({ _id: 2 }), { code: 10107 })
  const stop = set.members[0].stop()
  await until(() => !set.primary)
  release.resolve()
  await Promise.all([stop, write, second])
  assert.deepEqual(await rows(set.client).find().toArray(), [{ _id: 1 }])
  await rows(set.client).insertOne({ _id: 3 })
  await set.close()
  assert.equal(await rows(owner).countDocuments(), 2)
  await rows(owner).insertOne({ _id: 4 })
})
for (const incremental of [false, true])
  test('the storage adapter follows the primary, incremental=' + incremental, async (t) => {
    const folder = await mkdtemp(join(tmpdir(), 'mdb-handoff-'))
    t.after(() => rm(folder, { recursive: true, force: true }))
    const clientPath = join(folder, 'data')
    const set = await startReplicaSet({ clientPath, incremental })
    try {
      for (let n = 0; n < 6; n++) {
        await rows(set.client).insertOne({ _id: n })
        const previous = set.primary
        await previous.stop()
        await previous.restart()
      }
      await rows(set.client).insertOne({ _id: 6 })
    } finally {
      await set.close()
    }
    const reopened = await EmbeddedClient.open(clientPath)
    try {
      assert.deepEqual(
        (await rows(reopened).find().toArray()).map((r) => r._id),
        [0, 1, 2, 3, 4, 5, 6],
      )
    } finally {
      await reopened.close()
    }
  })
test('a connected former primary enforces new management permissions after a role change', async (t) => {
  const password = randomUUID()
  const { direct } = await cluster(
    t,
    { auth: { users: [{ user: 'root', pwd: password, roles: ['root'] }] } },
    { authSource: 'admin', auth: { username: 'root', password } },
  )
  await Promise.all(direct.map((c) => c.connect()))
  await down(direct[0])
  await assert.rejects(admin(direct[0], { createUser: 'extra', pwd: password, roles: [] }), {
    code: 10107,
  })
  await admin(direct[1], { createUser: 'reader', pwd: password, roles: ['read'] })
  assert.equal((await admin(direct[2], { usersInfo: 'reader' })).users.length, 1)
})

test('single-database transactions cannot span re-election of their original primary', async (t) => {
  const { set, direct } = await cluster(t)
  const db = set.db
  const tx = await db.beginTransaction()
  await tx.db.collection('items').insertOne({ _id: 1 })
  await down(direct[0])
  await assert.rejects(db.beginTransaction(), { code: 10107 })
  await admin(direct[0], { replSetFreeze: 0 })
  await admin(direct[0], { replSetStepUp: 1 })
  assert.equal(set.db, db)
  await assert.rejects(tx.commit(), { code: 251 })
  assert.equal(await rows(set.client).countDocuments(), 0)
})
test('fixed primary mode waits for member zero to return', async (t) => {
  const { set, direct } = await cluster(t, { elections: false })
  await assert.rejects(admin(direct[1], { replSetStepUp: 1 }), { code: 125 })
  await set.members[0].stop()
  assert.equal(set.primary, undefined)
  assert.equal((await hello(direct[2])).primary, undefined)
  await set.members[0].restart()
  assert.equal(set.primary.id, 0)
})

test('an awaitable hello is active, cancellable and released on disconnect', async (t) => {
  const { set, direct, driver } = await cluster(t, {}, { serverMonitoringMode: 'poll' })
  const monitor = driver(set.members[1].uri, { appName: 'waiting-for-election' })
  const watch = async () => {
    const { topologyVersion } = await hello(monitor)
    return admin(monitor, { hello: 1, topologyVersion, maxAwaitTimeMS: 30000 })
  }
  const inspect = async () =>
    (
      await admin(direct[1], {
        currentOp: 1,
        appName: 'waiting-for-election',
        'command.maxAwaitTimeMS': 30000,
      })
    ).inprog
  const cancel = assert.rejects(watch(), { code: 11601 })
  await until(async () => (await inspect()).length === 1)
  const [op] = await inspect()
  assert.equal(op.active, true)
  const { connections } = await admin(direct[1], { serverStatus: 1 })
  assert.equal(connections.active, 2)
  await admin(direct[1], { killOp: 1, op: op.opid })
  await cancel
  await until(async () => (await inspect()).length === 0)
  const closed = assert.rejects(watch())
  await until(async () => (await inspect()).length === 1)
  await set.members[1].stop()
  await closed
  await set.members[1].restart()
  assert.equal((await inspect()).length, 0)
})
