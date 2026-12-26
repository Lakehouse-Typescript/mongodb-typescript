import assert from 'node:assert/strict'
import { test } from 'node:test'
import { randomUUID } from 'node:crypto'
import { mkdtemp, rm } from 'node:fs/promises'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
import { MongoClient } from 'mongodb'
import { EmbeddedClient } from '../dist/index.js'
import { startReplicaSet, startServer } from '../dist/server.js'

async function setup(t, options = {}) {
  const set = await startReplicaSet(options)
  const clients = []
  function driver(index, opts = {}) {
    const client = new MongoClient(index === undefined ? set.uri : set.members[index].uri, {
      serverSelectionTimeoutMS: 3500,
      ...opts,
    })
    clients.push(client)
    return client
  }
  t.after(async () => {
    await Promise.all(clients.map((c) => c.close()))
    await set.close()
  })
  return { set, driver, all: driver(), first: driver(1), second: driver(2) }
}
const items = (c, name = 'shop') => c.db(name).collection('items')
const admin = (c, cmd, options) => c.db('admin').command(cmd, options)
const status = (c) => admin(c, { replSetGetStatus: 1 })

test('a single seed discovers the whole set and selects passive members for reads', async (t) => {
  const { set, all, driver } = await setup(t, {
    database: 'shop',
    setName: 'inventory',
    elections: false,
  })
  const client = new MongoClient(
    'mongodb://' + set.members[1].host + '/shop?replicaSet=inventory',
    { serverSelectionTimeoutMS: 3500 },
  )
  t.after(() => client.close())
  await client.db().collection('items').insertOne({ _id: 1 })
  const [primary, ...peers] = set.members.map((n) => n.host)
  const hello = await admin(all, { hello: 1 }, { readPreference: 'secondary' })
  assert.equal(hello.primary, primary)
  assert.equal(hello.secondary, true)
  assert.equal(hello.setName, 'inventory')
  assert(peers.includes(hello.me))
  assert.deepEqual(hello.passives, peers)
  assert.equal((await items(all).findOne({}, { readPreference: 'secondary' }))._id, 1)
  const ref = await admin(all, { replSetGetConfig: 1, commitmentStatus: true })
  assert(ref.commitmentStatus)
  for (const node of set.members) {
    const direct = driver(node.id)
    const report = await status(direct)
    assert.equal(report.writeMajorityCount, 2)
    assert.equal(report.members.find((m) => m.self).name, node.host)
    assert.deepEqual(
      report.members.map((m) => m.stateStr),
      ['PRIMARY', 'SECONDARY', 'SECONDARY'],
    )
    assert.deepEqual((await admin(direct, { replSetGetConfig: 1 })).config, ref.config)
    assert.equal((await admin(direct, { serverStatus: 1 })).repl.me, node.host)
    assert.equal((await admin(direct, { replSetGetRBID: 1 })).rbid, 1)
  }
})
test('lag is isolated, catch-up includes drops, view definitions, renamed data and indexes', async (t) => {
  const { set, all, first, second } = await setup(t)
  const a = set.members[1]
  await items(all).insertOne({ _id: 1, n: 1 })
  await items(all).createIndex({ n: 1 })
  const read = (c) =>
    items(c)
      .find({ n: { $gt: 0 } }, { hint: { n: 1 } })
      .toArray()
  a.pauseReplication()
  assert.throws(() => set.members[2].pauseReplication())
  await items(set.client).updateOne({}, { $inc: { n: 1 } })
  await items(all).insertOne({ _id: 2, n: 3 }, { writeConcern: { w: 'majority' } })
  assert.deepEqual(await read(first), [{ _id: 1, n: 1 }])
  assert.deepEqual(await read(second), [
    { _id: 1, n: 2 },
    { _id: 2, n: 3 },
  ])
  const report = await status(first)
  assert(report.optimes.appliedOpTime.ts.lessThan(report.optimes.lastCommittedOpTime.ts))
  await all
    .db('shop')
    .createCollection('public', { viewOn: 'items', pipeline: [{ $match: { n: 3 } }] })
  a.resumeReplication()
  assert.deepEqual(await read(first), await read(second))
  assert.deepEqual(await first.db('shop').collection('public').find().toArray(), [{ _id: 2, n: 3 }])
  a.pauseReplication()
  await admin(all, { renameCollection: 'shop.items', to: 'archive.items' })
  assert.equal(await items(first).countDocuments(), 2)
  a.resumeReplication()
  assert.equal(await items(first).countDocuments(), 0)
  assert.equal(await items(first, 'archive').countDocuments(), 2)
  await items(all, 'archive').drop()
  assert.equal(await items(first, 'archive').countDocuments(), 0)
})
test('per-member counters are local and output stages send the chosen snapshot to the primary', async (t) => {
  const { set, all, first, second } = await setup(t)
  await items(all).insertOne({ _id: 1 })
  const ops = async (c) =>
    (
      await items(c)
        .aggregate([{ $indexStats: {} }])
        .toArray()
    ).find((i) => i.name === '_id_').accesses.ops
  const a = await ops(first),
    b = await ops(second)
  await items(first).findOne({ _id: 1 })
  await items(all).insertOne({ _id: 2 })
  assert.equal(await ops(first), a + 1)
  assert.equal(await ops(second), b)
  set.members[1].pauseReplication()
  await items(all).insertOne({ _id: 3 })
  await items(first)
    .aggregate([{ $out: 'copy' }])
    .toArray()
  assert.equal(await all.db('shop').collection('copy').countDocuments(), 2)
  assert.equal(await first.db('shop').collection('copy').countDocuments(), 0)
  set.members[1].resumeReplication()
  await items(second)
    .aggregate([{ $merge: 'copy' }])
    .toArray()
  assert.equal(await first.db('shop').collection('copy').countDocuments(), 3)
})
test('acknowledgment waits for catch-up, times out with the write applied, and never double-applies', async (t) => {
  const { set, all, first } = await setup(t)
  const peer = set.members[1]
  peer.pauseReplication()
  await assert.rejects(
    items(all).insertOne({ _id: 1 }, { writeConcern: { w: 3, wtimeoutMS: 25 } }),
    { code: 64 },
  )
  assert.equal(await items(all).countDocuments(), 1)
  assert.equal(await items(first).countDocuments(), 0)
  const time = (await admin(all, { hello: 1 })).operationTime
  await assert.rejects(
    first.db('shop').command({
      find: 'items',
      filter: {},
      readConcern: { afterClusterTime: time },
      maxTimeMS: 25,
    }),
    { code: 50 },
  )
  const write = items(all).insertOne({ _id: 2 }, { writeConcern: { w: 3, wtimeoutMS: 3000 } })
  const read = first.db('shop').command({
    find: 'items',
    filter: {},
    readConcern: { afterClusterTime: time },
    maxTimeMS: 3000,
  })
  const deadline = Date.now() + 2000
  while ((await items(all).countDocuments()) !== 2) assert(Date.now() < deadline)
  peer.resumeReplication()
  assert.equal((await write).insertedId, 2)
  assert.equal((await read).cursor.firstBatch.length, 2)
  for (const [w, code] of [
    [4, 100],
    ['unknown', 79],
  ])
    await assert.rejects(items(all).insertOne({ _id: w }, { writeConcern: { w } }), { code })
  assert.equal(await items(first).countDocuments(), 4)
})
test('cross-database transactions publish once, preserve history, and resume streams across members', async (t) => {
  const { set, all, first, second } = await setup(t)
  await items(all).insertOne({ _id: 1, n: 1 })
  const before = (await admin(all, { hello: 1 })).operationTime
  const stream = items(first).watch([], { maxAwaitTimeMS: 50 })
  await stream.tryNext()
  const tx = await set.client.beginTransaction()
  await items(tx).updateOne({}, { $inc: { n: 1 } })
  await items(tx, 'bank').insertOne({ _id: 9 })
  assert.equal((await items(first).findOne()).n, 1)
  assert.equal(await items(second, 'bank').findOne(), null)
  await tx.commit()
  const change = await stream.tryNext()
  assert.equal(change.operationType, 'update')
  await stream.close()
  assert.equal((await items(first).findOne()).n, 2)
  assert.equal((await items(second, 'bank').findOne())._id, 9)
  const snapshot = await first.db('shop').command({
    find: 'items',
    filter: {},
    readConcern: { level: 'snapshot', atClusterTime: before },
  })
  assert.equal(snapshot.cursor.firstBatch[0].n, 1)
  const next = items(second).watch([], { resumeAfter: change._id, maxAwaitTimeMS: 50 })
  await items(all).insertOne({ _id: 3 })
  assert.equal((await next.tryNext()).fullDocument._id, 3)
  await next.close()
  const aborted = await set.client.beginTransaction()
  await items(aborted).deleteMany({})
  await aborted.abort()
  assert.equal(await items(second).countDocuments(), 2)
})
test('secondary data and catalog writes fail, primary local data stays local', async (t) => {
  const { all, driver } = await setup(t)
  await items(all, 'local').insertOne({ _id: 1 })
  const local = driver(1, { retryWrites: false })
  assert.equal(await items(local, 'local').countDocuments(), 0)
  for (const name of ['admin', 'local', 'config'])
    await assert.rejects(
      local.db(name).command({ aggregate: 1, pipeline: [{ $changeStream: {} }], cursor: {} }),
      { code: 73 },
    )
  for (const cmd of [
    { insert: 'items', documents: [{ _id: 1 }] },
    { dropDatabase: 1 },
    { create: 'x' },
    { createIndexes: 'items', indexes: [{ key: { n: 1 }, name: 'n_1' }] },
  ])
    await assert.rejects(driver(1, { retryWrites: false }).db('shop').command(cmd), {
      code: 10107,
      codeName: 'NotWritablePrimary',
    })
  assert.equal(await items(all).countDocuments(), 0)
})
test('account changes and monitoring permissions apply across members', async (t) => {
  const password = randomUUID()
  const { driver } = await setup(t, {
    auth: { users: [{ user: 'operator', pwd: password, roles: ['root'] }] },
  })
  const account = (username) => ({ authSource: 'admin', auth: { username, password } })
  const adminUser = driver(undefined, account('operator'))
  await items(adminUser).insertOne({ _id: 1 })
  await admin(adminUser, {
    createUser: 'reader',
    pwd: password,
    roles: [{ role: 'read', db: 'shop' }],
  })
  const reader = driver(1, account('reader'))
  assert.equal((await items(reader).findOne())._id, 1)
  await assert.rejects(status(reader), { code: 13 })
  await admin(adminUser, { grantRolesToUser: 'reader', roles: ['clusterMonitor'] })
  assert.equal((await status(reader)).myState, 2)
  await assert.rejects(admin(driver(2, account('operator')), { dropUser: 'reader' }), {
    code: 10107,
  })
  await admin(adminUser, { dropUser: 'reader' })
  await assert.rejects(items(reader).findOne(), (e) => [13, 18].includes(e.code))
})
test('durable bootstrap reopens primary data and supplied clients stay open', async (t) => {
  const folder = await mkdtemp(join(tmpdir(), 'replica-set-'))
  t.after(() => rm(folder, { recursive: true, force: true }))
  const clientPath = join(folder, 'data')
  const seed = await startReplicaSet({ members: 1, clientPath, incremental: true })
  await items(seed.client).insertOne({ _id: 1 })
  await seed.close()
  const persisted = await EmbeddedClient.open({ path: clientPath, incremental: true })
  try {
    const local = await startReplicaSet({ client: persisted, members: 2 })
    const direct = new MongoClient(local.members[1].uri)
    try {
      assert.equal((await items(direct).findOne())._id, 1)
    } finally {
      await direct.close()
      await local.close()
      await local.close()
    }
    assert.equal(await items(persisted).countDocuments(), 1)
  } finally {
    await persisted.close()
  }
})
test('invalid settings and failed binds cleanly release earlier members', async (t) => {
  for (const options of [
    { members: 0 },
    { members: 8 },
    { members: 1.5 },
    { setName: 'x&y' },
    { ports: [] },
    { ports: [-1] },
    { members: 2, ports: [0] },
  ])
    await assert.rejects(startReplicaSet(options))
  const client = new EmbeddedClient()
  t.after(() => client.close())
  const existing = await startServer()
  t.after(() => existing.close())
  await assert.rejects(startReplicaSet({ client, ports: [0, existing.port] }), {
    code: 'EADDRINUSE',
  })
  await items(client).insertOne({ _id: 1 })
  const fresh = await startReplicaSet({ client, members: 1 })
  await fresh.close()
})

test('publication waits for primary storage and a failed commit leaves every secondary unchanged', async (t) => {
  let rejectNext = false
  const storage = {
    async load() {
      return this.bytes
    },
    async save(bytes) {
      if (rejectNext) {
        rejectNext = false
        throw new Error('storage full')
      }
      this.bytes = bytes
    },
  }
  const owner = await EmbeddedClient.open({ storage })
  t.after(() => owner.close())
  const { first, second } = await setup(t, { client: owner })
  await items(owner).insertOne({ _id: 1, n: 1 })
  const before = (await status(first)).optimes.appliedOpTime
  rejectNext = true
  await assert.rejects(
    owner.transaction(async (tx) => {
      await items(tx).updateOne({}, { $inc: { n: 1 } })
      await items(tx, 'other').insertOne({ _id: 2 })
    }),
    /storage full/,
  )
  for (const client of [first, second]) {
    assert.equal((await items(client).findOne()).n, 1)
    assert.equal(await items(client, 'other').findOne(), null)
    assert.deepEqual((await status(client)).optimes.appliedOpTime, before)
  }
  await items(owner).updateOne({}, { $inc: { n: 1 } })
  assert.equal((await items(second).findOne()).n, 2)
})
test('time-series bucket changes stay isolated through a pause and TTL runs on the primary', async (t) => {
  const { set, all, first, second } = await setup(t, { ttlMonitorIntervalMS: 0 })
  await all.db('shop').createCollection('weather', {
    timeseries: { timeField: 'at', metaField: 'sensor' },
    expireAfterSeconds: 30,
  })
  const series = (c) => c.db('shop').collection('weather')
  const bucket = (c) => c.db('shop').collection('system.buckets.weather').findOne()
  await series(all).insertOne({ _id: 1, sensor: 'a', at: new Date(0), value: 1 })
  const initial = await bucket(first)
  set.members[1].pauseReplication()
  await series(all).insertOne({ _id: 2, sensor: 'a', at: new Date(1000), value: 2 })
  assert.deepEqual(await bucket(first), initial)
  assert.equal((await bucket(second)).control.count, 2)
  assert.equal(await series(first).countDocuments(), 1)
  set.members[1].resumeReplication()
  assert.deepEqual(await bucket(first), await bucket(all))
  await set.client.db('shop').runTTLPass()
  assert.equal(await bucket(first), null)
  assert.equal(await series(second).countDocuments(), 0)
})
