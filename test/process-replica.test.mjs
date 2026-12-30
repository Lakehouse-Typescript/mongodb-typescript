import { test } from 'node:test'
import assert from 'node:assert/strict'
import { randomUUID } from 'node:crypto'
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { setTimeout as delay } from 'node:timers/promises'
import { MongoClient, Long } from 'mongodb'
import { startProcessReplicaSet } from '../dist/server.js'
import { readSnapshot } from '../dist/storage/storage.js'

const items = (c, name = 'shop') => c.db(name).collection('items')
const admin = (c, cmd) => c.db('admin').command(cmd)
async function until(fn) {
  const end = Date.now() + 12000
  while (!(await fn())) {
    assert(Date.now() < end, 'Timed out waiting for replica state')
    await delay(10)
  }
}
async function setup(t, options = {}, credentials = {}) {
  const directory = await mkdtemp(join(tmpdir(), 'mdb-process-'))
  const clients = [],
    sets = []
  function driver(uri, opts = {}) {
    const client = new MongoClient(uri, {
      heartbeatFrequencyMS: 500,
      serverSelectionTimeoutMS: 8000,
      ...credentials,
      ...opts,
    })
    clients.push(client)
    return client
  }
  async function open() {
    const set = await startProcessReplicaSet({ directory, ...options })
    sets.push(set)
    const close = set.close
    const first = clients.length
    set.close = async () => {
      await Promise.all(clients.slice(first).map((c) => c.close()))
      await close()
    }
    return {
      set,
      all: driver(set.uri),
      peers: set.members.map((n) => driver(n.uri, { retryWrites: false })),
    }
  }
  t.after(async () => {
    await Promise.all(clients.map((c) => c.close()))
    await Promise.all(sets.map((s) => s.close()))
    await rm(directory, { recursive: true, force: true })
  })
  const metadata = () => readFile(join(directory, 'replica.bson')).then(readSnapshot)
  return { directory, driver, metadata, open, ...(await open()) }
}

test('independent server processes elect a new primary after abrupt exit and preserve retryable writes and transaction history', async (t) => {
  const { set, all, peers } = await setup(t)
  const [old, other, third] = set.members
  const pids = new Set(set.members.map((m) => m.pid))
  assert.equal(pids.size, 3)
  assert(!pids.has(process.pid))
  const pid = old.pid
  await items(all).insertOne({ _id: 1, n: 0 })
  await items(all).createIndex({ n: 1 })
  await all
    .db('shop')
    .createCollection('public', { viewOn: 'items', pipeline: [{ $match: { n: 1 } }] })
  const session = all.startSession()
  const tx = all.startSession()
  try {
    const write = () =>
      all.db('shop').command(
        {
          update: 'items',
          updates: [{ q: { _id: 1 }, u: { $inc: { n: 1 } } }],
          txnNumber: Long.fromNumber(42),
        },
        { session },
      )
    assert.equal((await write()).nModified, 1)
    tx.startTransaction()
    await items(all).insertOne({ _id: 2 }, { session: tx })
    await items(all, 'logs').insertOne({ _id: 3 }, { session: tx })
    await tx.commitTransaction()
    process.kill(pid, 'SIGKILL')
    await until(
      () =>
        set.primary === other &&
        all.topology.description.servers.get(other.host)?.type === 'RSPrimary',
    )
    assert.equal(old.pid, undefined)
    assert.deepEqual((await write()).retriedStmtIds, [0])
    await tx.commitTransaction()
    assert.deepEqual(
      await items(all)
        .find({ n: 1 }, { hint: { n: 1 } })
        .toArray(),
      [{ _id: 1, n: 1 }],
    )
    await items(all, 'logs').drop()
    await old.restart()
    assert.notEqual(old.pid, pid)
    assert.equal(await items(peers[0], 'logs').countDocuments(), 0)
    assert.deepEqual(await peers[0].db('shop').collection('public').find().toArray(), [
      { _id: 1, n: 1 },
    ])
    assert.equal((await admin(peers[2], { hello: 1 })).primary, other.host)
    assert(third.secondary)
  } finally {
    await session.endSession()
    await tx.endSession()
  }
})

test('the durable generation survives corruption, preserves local data and refuses stale fallback', async (t) => {
  const { set, peers, all, open, metadata, directory } = await setup(t)
  await assert.rejects(startProcessReplicaSet({ directory }), { code: 112 })
  await items(all, 'local').insertOne({ _id: 17 })
  assert.equal(await items(peers[1], 'local').countDocuments(), 0)
  await items(all).insertOne({ _id: 1 })
  const change = items(peers[1]).watch([], { maxAwaitTimeMS: 100 })
  await change.tryNext()
  const token = change.resumeToken
  await items(all).insertOne({ _id: 2 }, { writeConcern: { w: 3, wtimeoutMS: 5000 } })
  assert.equal((await change.tryNext()).fullDocument._id, 2)
  await change.close()
  const head = await metadata()
  const files = set.members.map((n) =>
    join(n.directory, 'snapshot-' + (head.generation % 2) + '.bson'),
  )
  const copies = await Promise.all(files.map((file) => readFile(file)))
  assert(copies.every((bytes) => bytes.equals(copies[0])))
  await set.close()
  await writeFile(files[0], 'damaged')
  await assert.rejects(
    startProcessReplicaSet({ directory, setName: 'wrong' }),
    /configuration differs/,
  )
  const next = await open()
  assert.deepEqual(await items(next.all, 'local').findOne(), { _id: 17 })
  assert.equal(await items(next.peers[2], 'local').countDocuments(), 0)
  assert.deepEqual(await readFile(files[0]), copies[0])
  const saved = await metadata()
  assert.equal(saved.id, head.id)
  assert(saved.term > head.term)
  const resumed = items(next.all).watch([], { resumeAfter: token, maxAwaitTimeMS: 100 })
  assert.equal((await resumed.tryNext()).fullDocument._id, 2)
  await resumed.close()
  await next.set.close()
  for (const file of files) await writeFile(file, 'damaged')
  await assert.rejects(startProcessReplicaSet({ directory }), /No intact copy/)
})

test('an offline voter delays w:3, a lost majority fences writes and restart catches up before election', async (t) => {
  const { set, all, peers } = await setup(t)
  const [a, b, c] = set.members
  await c.stop()
  await assert.rejects(
    items(all).insertOne({ _id: 1 }, { writeConcern: { w: 3, wtimeoutMS: 50 } }),
    { code: 64 },
  )
  const pending = items(all).insertOne({ _id: 2 }, { writeConcern: { w: 3, wtimeoutMS: 10000 } })
  await until(async () => (await items(peers[1]).countDocuments()) === 2)
  await c.restart()
  assert.equal((await pending).insertedId, 2)
  await b.stop()
  await c.stop()
  assert.equal(set.primary, undefined)
  assert.equal((await admin(peers[0], { hello: 1 })).isWritablePrimary, false)
  await assert.rejects(items(peers[0]).insertOne({ _id: 3 }), { code: 10107 })
  await b.restart()
  assert.equal(set.primary, a)
  await items(peers[0]).insertOne({ _id: 4 })
  await c.restart()
  assert.deepEqual(await items(peers[2]).distinct('_id'), [1, 2, 4])
})

test('storage failures isolate a member, and a minority prepare stays invisible after reopening', async (t) => {
  const { set, peers, open, metadata } = await setup(t)
  const conflict = async (node) => {
    const slot = ((await metadata()).generation + 1) % 2
    await writeFile(join(node.directory, 'snapshot-' + slot + '.bson'), 'external edit')
  }
  await conflict(set.members[2])
  await items(peers[0]).insertOne({ _id: 1 })
  await until(() => !set.members[2].online)
  await conflict(set.members[1])
  await assert.rejects(items(peers[0]).insertOne({ _id: 2 }), { code: 10107 })
  await until(async () => !(await admin(peers[0], { hello: 1 })).isWritablePrimary)
  assert.deepEqual(await items(peers[0]).distinct('_id'), [1])
  await set.close()
  const next = await open()
  assert.deepEqual(await items(next.all).distinct('_id'), [1])
  await items(next.all).insertOne({ _id: 3 })
  assert.deepEqual(await items(next.peers[2]).distinct('_id'), [1, 3])
})

test('account changes, authorized output pipelines and local collections follow their respective owners', async (t) => {
  const password = randomUUID()
  const { peers, all, set, directory } = await setup(
    t,
    { auth: { users: [{ user: 'root', pwd: password, roles: ['root'] }] } },
    { authSource: 'admin', auth: { username: 'root', password } },
  )
  await items(all).insertOne({ _id: 1 })
  await items(all, 'local').insertOne({ _id: 0 })
  await items(peers[1])
    .aggregate([{ $project: { roles: '$$USER_ROLES' } }, { $out: 'copy' }])
    .toArray()
  const copy = peers[2].db('shop').collection('copy')
  assert((await copy.findOne()).roles.some((r) => r.role === 'root'))
  await admin(peers[0], { replSetStepDown: 30, secondaryCatchUpPeriodSecs: 0 })
  await admin(peers[1], { createUser: 'reader', pwd: password, roles: ['read'] })
  assert.equal((await admin(peers[2], { usersInfo: 'reader' })).users.length, 1)
  await items(peers[1], 'local').insertOne({ _id: 1 })
  assert.equal((await items(peers[0], 'local').findOne())._id, 0)
  await items(peers[2])
    .aggregate([{ $merge: 'copy' }])
    .toArray()
  await set.close()
  await assert.rejects(startProcessReplicaSet({ directory }), /configuration differs/)
})

for (const incremental of [false, true])
  test(
    'secondary snapshot accounting and surviving index usage, incremental=' + incremental,
    async (t) => {
      const { all, peers } = await setup(t, { incremental, snapshotHistory: { maxBytes: 2048 } })
      await items(all).createIndex({ n: 1 })
      await items(all).insertOne({ _id: 1, n: 1 })
      const c = items(peers[1])
      const usage = async () =>
        Number(
          (await c.aggregate([{ $indexStats: {} }, { $match: { name: 'n_1' } }]).next()).accesses
            .ops,
        )
      await c.find({ n: 1 }, { hint: { n: 1 } }).toArray()
      assert.equal(await usage(), 1)
      const snapshot = async (atClusterTime) =>
        (
          await peers[1].db('shop').command({
            find: 'items',
            filter: {},
            readConcern: { level: 'snapshot', atClusterTime },
          })
        ).cursor.firstBatch
      const before = (await admin(peers[1], { hello: 1 })).operationTime
      await items(all).updateOne({}, { $inc: { n: 1 } })
      assert.equal(await usage(), 1)
      assert.deepEqual(await snapshot(before), [{ _id: 1, n: 1 }])
      await items(all).insertOne({ _id: 2, n: 0, large: 'a'.repeat(8000) })
      const large = (await admin(peers[1], { hello: 1 })).operationTime
      await items(all).updateOne({ _id: 1 }, { $inc: { n: 1 } })
      if (incremental) {
        assert.deepEqual(
          (await snapshot(large)).map((r) => r.n),
          [2, 0],
        )
        await items(all).deleteOne({ _id: 2 })
      }
      await assert.rejects(snapshot(large), { code: 239 })
    },
  )

test('an occupied member port releases its startup lease and a one-member set can stop and rejoin', async (t) => {
  const { set } = await setup(t, { members: 1 })
  const directory = await mkdtemp(join(tmpdir(), 'mdb-rebind-'))
  t.after(() => rm(directory, { recursive: true, force: true }))
  await assert.rejects(
    startProcessReplicaSet({ directory, ports: [set.primary.port] }),
    /EADDRINUSE|address already in use/,
  )
  const second = await startProcessReplicaSet({ directory, members: 1 })
  try {
    const member = second.primary
    await member.stop()
    assert.equal(second.primary, undefined)
    await member.restart()
    assert.equal(second.primary, member)
    assert(member.pid)
  } finally {
    await Promise.all([second.close(), second.close()])
  }
  assert.equal(second.primary, undefined)
  await assert.rejects(second.members[0].restart(), { code: 91 })
})
