import assert from 'node:assert/strict'
import { randomUUID } from 'node:crypto'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { test } from 'node:test'
import { MongoClient, ServerApiVersion } from 'mongodb'
import { ApiMetrics } from '../dist/network/stable-api.js'
import { startServer, startReplicaSet, startShardedCluster } from '../dist/server.js'

const version = { apiVersion: '1' }
const strict = { ...version, apiStrict: true }
const serverApi = { version: ServerApiVersion.v1, strict: true, deprecationErrors: true }
const mismatch = { code: 347, codeName: 'APIMismatchError' }

async function setup(t, options = {}, start = startServer) {
  const server = await start(options)
  const clients = []
  t.after(async () => {
    await Promise.all(clients.map((c) => c.close()))
    await server.close()
  })
  return (settings = {}) => {
    const client = new MongoClient(server.uri, { serverSelectionTimeoutMS: 3000, ...settings })
    clients.push(client)
    return client
  }
}

test('version and flag errors precede writes, authorization and command execution', async (t) => {
  const connect = await setup(t)
  const db = connect().db()
  for (const [opts, code, codeName] of [
    [{ apiVersion: 1 }, 14, 'TypeMismatch'],
    [{ apiVersion: '2' }, 322, 'APIVersionError'],
    [{ apiVersion: '2', apiStrict: 1 }, 14, 'TypeMismatch'],
    [{ apiStrict: false }, 4886600, 'Location4886600'],
    [{ apiDeprecationErrors: false }, 4886600, 'Location4886600'],
    [{ ...version, apiDeprecationErrors: 0 }, 14, 'TypeMismatch'],
  ]) {
    await assert.rejects(db.command({ insert: 'rows', documents: [{ n: 1 }], ...opts }), {
      code,
      codeName,
    })
  }
  assert.equal(await db.collection('rows').countDocuments(), 0)
  await assert.rejects(db.command({ unknownCommand: 1, apiVersion: '2' }), { code: 59 })
  await assert.rejects(db.command({ getParameter: 1, ...strict }), { code: 323 })
  assert.equal((await db.command({ ping: 1, apiVersion: null, apiStrict: null })).ok, 1)
  assert.deepEqual(
    (
      await db.command({
        distinct: 'rows',
        key: 'n',
        ...version,
        apiStrict: false,
        apiDeprecationErrors: true,
      })
    ).values,
    [],
  )
})

test('driver Stable API works with mandatory versioning, SCRAM, bulk writes, transactions and repeated batches', async (t) => {
  const password = randomUUID()
  const connect = await setup(t, {
    transactions: true,
    requireApiVersion: true,
    auth: { users: [{ user: 'editor', pwd: password, roles: ['root'] }] },
  })
  const anonymous = connect({ serverSelectionTimeoutMS: 600 })
  await assert.rejects(anonymous.connect(), { code: 498870 })
  const auth = { username: 'editor', password }
  const client = connect({ serverApi, authSource: 'admin', auth, appName: 'versioned' })
  const db = client.db()
  const coll = await db.createCollection('rows')
  await coll.createIndex({ n: 1 })
  await coll.insertMany([{ n: 1 }, { n: 2 }])
  await client.withSession((session) =>
    session.withTransaction(async () => {
      await coll.updateOne({ n: 2 }, { $set: { n: 3 } }, { session })
      await coll.insertOne({ n: 2 }, { session })
    }),
  )
  await client.bulkWrite([{ namespace: coll.namespace, name: 'insertOne', document: { n: 4 } }])
  assert.deepEqual(
    (await coll.find().sort({ n: 1 }).batchSize(1).toArray()).map((d) => d.n),
    [1, 2, 3, 4],
  )
  assert.equal(await coll.countDocuments(), 4)
  await assert.rejects(coll.distinct('n'), { code: 323, codeName: 'APIStrictError' })
  const admin = connect({ auth, authSource: 'admin', serverApi: { version: '1' } }).db('admin')
  assert.deepEqual((await admin.command({ serverStatus: 1 })).metrics.apiVersions.versioned, ['1'])
  await assert.rejects(startServer({ requireApiVersion: 1 }), { code: 14 })
})

test('listCommands is public and describes the canonical command spelling and API metadata', async (t) => {
  const connect = await setup(t, {
    auth: { users: [{ user: 'root', pwd: randomUUID(), roles: ['root'] }] },
  })
  const db = connect().db()
  const { commands } = await db.command({ listCommands: 1, ...version })
  assert.equal(commands.listCommands.requiresAuth, false)
  assert.equal(commands.listCommands.adminOnly, false)
  assert.equal(commands.listCommands.secondaryOk, true)
  assert.deepEqual(commands.listCommands.apiVersions, [])
  assert.deepEqual(commands.find.apiVersions, ['1'])
  assert.deepEqual(commands.find.deprecatedApiVersions, [])
  assert.equal(commands.find.secondaryOverrideOk, true)
  assert.equal(commands.find.requiresAuth, true)
  assert.equal(commands.listDatabases.adminOnly, true)
  assert.equal(commands.findandmodify, undefined)
  assert.equal(commands.shardCollection, undefined)
  assert.ok(commands.findAndModify.help.length)
  await assert.rejects(db.command({ listCommands: 1, ...strict }), { code: 323 })
  await assert.rejects(db.command({ listCommands: 1, writeConcern: { w: 1 } }), { code: 72 })
  await assert.rejects(db.command({ find: 'rows', ...strict }), { code: 13 })
})

test('strict options follow pipeline grammar and preserve literal data', async (t) => {
  const connect = await setup(t)
  const db = connect().db()
  const fill = { $fill: { output: { n: { value: 5 } } } }
  for (const command of [
    { find: 'rows', showRecordId: false },
    { find: 'rows', min: { n: 1 } },
    { find: 'rows', projection: { k: { $meta: 'indexKey' } } },
    { find: 'rows', filter: { $and: [{ $expr: { $gt: [{ $meta: 'textScore' }, 2] } }] } },
    {
      aggregate: 'rows',
      pipeline: [{ $project: { score: { $meta: 'searchScore' } } }],
      cursor: {},
    },
    { explain: { find: 'rows', noCursorTimeout: false } },
    { listCollections: 1, includePendingDrops: false },
    { listIndexes: 'rows', includeBuildUUIDs: false },
    { create: 'v', viewOn: 'rows', pipeline: [fill] },
    { createIndexes: 'rows', indexes: [{ key: { n: 'text' }, name: 'text' }] },
    { insert: 'system.js', documents: [{ n: 1 }] },
    ...[
      fill,
      { $collStats: { storageStats: {} } },
      { $changeStream: { showExpandedEvents: false } },
      { $indexStats: {} },
      { $facet: { a: [fill] } },
      { $lookup: { from: 'rows', pipeline: [fill], as: 'a' } },
      { $unionWith: { coll: 'rows', pipeline: [fill] } },
    ].map((stage) => ({ aggregate: 'rows', pipeline: [stage], cursor: {} })),
  ])
    await assert.rejects(db.command({ ...command, ...strict }), {
      code: 323,
      codeName: 'APIStrictError',
    })
  for (const command of [
    { ping: 1 },
    { find: 'rows' },
    { aggregate: 'rows', pipeline: [], cursor: {} },
  ])
    await assert.rejects(db.command({ ...command, invalidOption: true, ...strict }), {
      code: 40415,
    })
  await db.command({
    insert: 'rows',
    documents: [{ apiVersion: '2', pipeline: [fill] }],
    ...strict,
  })
  const result = await db.command({
    aggregate: 'rows',
    pipeline: [{ $project: { _id: 0, data: { $literal: fill } } }],
    cursor: {},
    ...strict,
  })
  assert.deepEqual(result.cursor.firstBatch, [{ data: fill }])
  const literal = { $meta: 'indexKey' }
  const query = await db.command({
    find: 'rows',
    filter: { tag: { $ne: literal } },
    projection: { _id: 0, tag: { $literal: literal } },
    ...strict,
  })
  assert.deepEqual(query.cursor.firstBatch, [{ tag: literal }])
})

test('mismatched getMore preserves ordinary, catalog and change stream cursor positions', async (t) => {
  const connect = await setup(t, { transactions: true })
  const client = connect()
  const db = client.db()
  const coll = db.collection('rows')
  await coll.insertMany([{ n: 1 }, { n: 2 }, { n: 3 }])
  await coll.createIndex({ n: 1 })
  await db.createCollection('other')
  await client.withSession(async (session) => {
    const run = (cmd) => db.command(cmd, { session })
    for (const cmd of [
      { find: 'rows', sort: { n: 1 }, batchSize: 1 },
      { listCollections: 1, cursor: { batchSize: 1 } },
      { listIndexes: 'rows', cursor: { batchSize: 1 } },
      { aggregate: 'rows', pipeline: [{ $changeStream: {} }], cursor: { batchSize: 0 } },
    ]) {
      const { cursor } = await run({ ...cmd, ...strict })
      const collection = cursor.ns.slice(db.databaseName.length + 1)
      const more = { getMore: cursor.id, collection, batchSize: 1 }
      if (cmd.aggregate) await coll.insertOne({ n: 4 })
      for (const flags of [{}, version, { ...strict, apiDeprecationErrors: false }])
        await assert.rejects(run({ ...more, ...flags }), mismatch)
      const next = (await run({ ...more, ...strict })).cursor
      assert.equal(next.nextBatch.length, 1)
      if (cmd.find) assert.equal(next.nextBatch[0].n, 2)
      if (cmd.aggregate) assert.equal(next.nextBatch[0].fullDocument.n, 4)
      if (String(next.id) !== '0') await run({ killCursors: collection, cursors: [next.id] })
    }
  })
})

test('transaction API mismatches leave the transaction open for matching work or commit', async (t) => {
  const connect = await setup(t, { transactions: true })
  const client = connect()
  const db = client.db()
  await db.createCollection('rows')
  await client.withSession(async (session) => {
    session.startTransaction()
    const run = (cmd) => db.command(cmd, { session })
    await run({ insert: 'rows', documents: [{ n: 1 }], ...strict })
    await assert.rejects(run({ insert: 'rows', documents: [{ n: 2 }], ...version }), mismatch)
    for (const command of [{ abortTransaction: 1 }, { commitTransaction: 1 }])
      await assert.rejects(client.db('admin').command(command, { session }), mismatch)
    await run({ insert: 'rows', documents: [{ n: 3 }], ...strict })
    await client.db('admin').command({ commitTransaction: 1, ...strict }, { session })
  })
  assert.deepEqual(
    (await db.collection('rows').find().toArray()).map((x) => x.n),
    [1, 3],
  )
})

test('each replica and router enforces its API settings and reports its own command metadata', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'stable-api-'))
  for (const [start, config] of [
    [startReplicaSet, { members: 2 }],
    [startShardedCluster, { directory }],
  ]) {
    const connect = await setup(t, { ...config, requireApiVersion: true }, start)
    const router = start === startShardedCluster
    const client = connect({
      serverApi: { version: '1' },
      readPreference: router ? 'primary' : 'secondary',
    })
    const { commands } = await client.db().command({ listCommands: 1 })
    assert.equal(!!commands.listShards, router)
    assert.equal(commands.aggregate.secondaryOk, router)
    const legacy = connect({ serverSelectionTimeoutMS: 700 })
    await assert.rejects(
      legacy.connect(),
      (e) => e.code === 498870 || e.message.includes('apiVersion'),
    )
    const typed = connect({ serverApi })
    await typed.db().collection('rows').insertOne({ ok: true })
    assert.ok(await typed.db().collection('rows').findOne())
    if (router) {
      t.after(() => rm(directory, { recursive: true, force: true }))
      await assert.rejects(typed.db('admin').command({ listShards: 1 }), { code: 323 })
    }
  }
})

test('version usage includes both modes per application and expires each independently', async (t) => {
  const connect = await setup(t)
  const client = connect({ appName: 'shared' })
  const admin = client.db('admin')
  const versions = async () => (await admin.command({ serverStatus: 1 })).metrics.apiVersions
  await admin.command({ ping: 1, ...version })
  assert.deepEqual((await versions()).shared, ['default', '1'])
  const metrics = new ApiMetrics()
  t.mock.timers.enable({ apis: ['Date'], now: Date.now() })
  metrics.record('shared', undefined)
  t.mock.timers.tick(1000)
  metrics.record('shared', '1')
  t.mock.timers.tick(24 * 60 * 60 * 1000 - 500)
  assert.deepEqual(metrics.status(), { shared: ['1'] })
  t.mock.timers.tick(1000)
  assert.deepEqual(metrics.status(), {})
  t.mock.timers.reset()
})

test('version metrics bound reports and retain additional applications as older entries expire', (t) => {
  t.mock.timers.enable({ apis: ['Date'], now: Date.now() })
  const metrics = new ApiMetrics()
  for (let i = 0; i < 1000; i++) metrics.record('app' + i, '1')
  t.mock.timers.tick(1000)
  metrics.record('later', undefined)
  assert.equal(Object.keys(metrics.status()).length, 1000)
  t.mock.timers.tick(24 * 60 * 60 * 1000 - 500)
  assert.deepEqual(metrics.status(), { later: ['default'] })
})
