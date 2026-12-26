import assert from 'node:assert/strict'
import { randomUUID } from 'node:crypto'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { MongoClient, UUID } from 'mongodb'
import { startServer, startShardedCluster } from '../dist/server.js'
import { reference } from './reference.mjs'
import { shardedReference } from './sharded-reference.mjs'

const router = process.argv.includes('--sharded')
const replicaSet = process.argv.includes('--replica-set')
const auth = process.argv.includes('--auth')
  ? { username: 'operator', password: randomUUID() }
  : undefined
async function exercise(client, uri) {
  const db = client.db('shop'),
    admin = client.db('admin'),
    items = db.collection('items')
  const results = []
  const metadata = (await admin.command({ listCommands: 1 })).commands.reIndex
  if (metadata) delete metadata.help
  results.push(['metadata', metadata])
  async function attempt(label, cmd, target = db, options = {}) {
    try {
      const r = await target.command(cmd, options)
      const value =
        r.cursor?.nextBatch ??
        (r.indexes
          ? { nIndexesWas: r.nIndexesWas, nIndexes: r.nIndexes, indexes: r.indexes }
          : r.ok)
      results.push([label, value])
      return r
    } catch (e) {
      if (!e.errorResponse) throw e
      results.push([label, e.code, e.codeName])
    }
  }
  if (router) await admin.command({ enableSharding: 'shop', primaryShard: 'shard0' })
  await items.insertMany([
    { _id: 1, n: [1, 2], sku: 'a' },
    { _id: 2, n: 2, sku: 'b' },
    { _id: 3, n: 3, sku: 'c' },
    { _id: 4, n: 4, sku: 'd' },
  ])
  await items.createIndex({ n: 1 })
  await items.createIndex({ sku: 1 }, { unique: true, collation: { locale: 'en', strength: 2 } })
  await items.deleteOne({ _id: 1 })
  const id = async () => (await db.listCollections({ name: 'items' }).next()).info.uuid
  const before = await id()
  if (auth) {
    await db.createCollection('other')
    await admin.command({
      createRole: 'maintainer',
      roles: [],
      privileges: [{ resource: { db: 'shop', collection: 'items' }, actions: ['reIndex'] }],
    })
    for (const role of ['read', 'readWrite', 'dbAdmin', 'dbOwner', 'maintainer']) {
      const pwd = randomUUID(),
        username = role + 'User'
      await admin.command({
        createUser: username,
        pwd,
        roles: [{ role, db: role === 'maintainer' ? 'admin' : 'shop' }],
      })
      const user = new MongoClient(uri, { authSource: 'admin', auth: { username, password: pwd } })
      try {
        for (const name of ['items', 'other', 'missing'])
          await attempt(role + ' ' + name, { reIndex: name }, user.db('shop'))
      } finally {
        await user.close()
      }
    }
    return results
  }
  const cmd = { reIndex: 'items' }
  for (const name of ['missing', '', '.bad', 'test.$tmp', 1, true, null, {}, before])
    await attempt('target ' + typeof name, { reIndex: name })
  for (const extra of [
    {},
    { comment: 'maintenance' },
    ...[null, false, '1', -1, 0, 2.5, 2147483648, 30000].map((maxTimeMS) => ({ maxTimeMS })),
    { other: true },
    { collectionUUID: new UUID() },
    { collectionUUID: 'bad' },
    { writeConcern: { w: 1 } },
    { writeConcern: null },
    { apiVersion: '1' },
    { apiVersion: '1', apiStrict: true },
    ...['local', 'majority', 'available', 'snapshot', 'linearizable'].map((level) => ({
      readConcern: { level },
    })),
  ])
    await attempt('options ' + Object.keys(extra).join(','), { ...cmd, ...extra })
  await attempt('lowercase', { reindex: 'items' })
  await attempt('explain', { explain: cmd })
  if (router) return results
  await db.createCollection('view', { viewOn: 'items', pipeline: [] })
  await db.createCollection('log', { capped: true, size: 8192 })
  await db.createCollection('clustered', { clusteredIndex: { key: { _id: 1 }, unique: true } })
  await db.createCollection('measurements', {
    timeseries: { timeField: 'tm', metaField: 'station' },
  })
  await db.collection('measurements').createIndex({ n: -1 })
  for (const name of [
    'log',
    'view',
    'clustered',
    'measurements',
    'system.buckets.measurements',
    'system.views',
  ])
    await attempt(name, { reIndex: name })
  await db.collection('clustered').createIndex({ n: 1 })
  await attempt('clustered secondary', { reIndex: 'clustered' })
  const session = client.startSession({ causalConsistency: false })
  const opts = { session }
  try {
    if (replicaSet) {
      session.startTransaction()
      await attempt('transaction', cmd, db, opts)
      await session.abortTransaction().catch(() => {})
      return results
    }
    const usage = async () =>
      (await items.aggregate([{ $indexStats: {} }]).toArray())
        .map((r) => [r.name, Number(r.accesses.ops)])
        .sort()
    const scans = []
    for (const hint of ['_id_', 'n_1', { $natural: 1 }]) {
      const { cursor } = await db.command({ find: 'items', hint, batchSize: 1 }, opts)
      scans.push(cursor)
    }
    results.push(['before', await usage()])
    await attempt('rebuild', cmd)
    results.push(['after', await usage()])
    for (const cursor of scans)
      await attempt('getMore', { getMore: cursor.id, collection: 'items' }, db, opts)
  } finally {
    await session.endSession()
  }
  results.push(['same identity', before.equals(await id())])
  results.push(['records', await items.find().hint('n_1').toArray()])
  results.push(['valid', (await db.command({ validate: 'items', full: true })).valid])
  for (const [key, options] of [
    [{ hidden: 1 }, { hidden: true }],
    [{ category: 1 }, { sparse: true }],
    [{ active: 1 }, { partialFilterExpression: { n: { $gt: 2 } } }],
    [{ label: 'text' }, { weights: { label: 3 } }],
    [{ sku: 'hashed' }, {}],
    [{ 'attrs.$**': 1 }, {}],
    [{ location: '2dsphere' }, {}],
    [{ expiry: 1 }, { expireAfterSeconds: 3600 }],
  ]) {
    await items.createIndex(key, options)
    await attempt('index ' + Object.keys(key)[0], cmd)
  }
  results.push(['catalog', await items.listIndexes().toArray()])
  await items.insertOne({ _id: 5, sku: 'e', attrs: { retired: [1, 2] } })
  await items.deleteOne({ _id: 5 })
  results.push([
    'old wildcard metadata',
    (await db.command({ validate: 'items' })).keysPerIndex['attrs.$**_1'],
  ])
  await attempt('reset wildcard metadata', cmd)
  results.push([
    'new wildcard metadata',
    (await db.command({ validate: 'items' })).keysPerIndex['attrs.$**_1'],
  ])
  const cache = db.collection('cache')
  await cache.insertMany(Array.from({ length: 300 }, (_, i) => ({ _id: i, p: i % 3, q: i % 15 })))
  await cache.createIndex({ p: 1 })
  await cache.createIndex({ q: 1 })
  await db.command({ planCacheSetFilter: 'cache', query: { p: 1 }, indexes: ['p_1'] })
  for (let i = 0; i < 2; i++) await cache.find({ p: 1, q: 1 }).toArray()
  for (const phase of ['before', 'after']) {
    if (phase === 'after') await attempt('cache rebuild', { reIndex: 'cache' })
    results.push([phase + ' filter', (await db.command({ planCacheListFilters: 'cache' })).filters])
    results.push([
      phase + ' plans',
      (await cache.aggregate([{ $planCacheStats: {} }]).toArray()).length,
    ])
  }
  return results
}
let oracle, server, client, directory
try {
  if (router) directory = await mkdtemp(join(tmpdir(), 'reindex-'))
  oracle = router ? await shardedReference() : await reference({ replicaSet, auth })
  server = router
    ? await startShardedCluster({ directory })
    : await startServer({
        transactions: replicaSet,
        ...(auth && {
          auth: { users: [{ user: auth.username, pwd: auth.password, roles: ['root'] }] },
        }),
      })
  client = new MongoClient(server.uri, auth ? { authSource: 'admin', auth } : {})
  const [expected, actual] = await Promise.all([
    exercise(oracle.client, oracle.uri),
    exercise(client, server.uri),
  ])
  assert.equal(actual.length, expected.length)
  let failed = 0
  for (const [i, row] of expected.entries())
    try {
      assert.deepEqual(actual[i], row)
    } catch (e) {
      if (failed++ < 20) console.error(i, row[0], e.message.slice(0, 470).replaceAll('\n', ' '))
    }
  console.log({ router, replicaSet, auth: !!auth, compared: actual.length, failed })
  assert.equal(failed, 0)
} finally {
  await client?.close()
  await server?.close()
  await oracle?.close()
  if (directory) await rm(directory, { recursive: true, force: true })
}
