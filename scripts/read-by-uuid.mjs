import assert from 'node:assert/strict'
import { randomUUID } from 'node:crypto'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { Binary, Decimal128, Double, Long, MongoClient, UUID } from 'mongodb'
import { startServer, startShardedCluster } from '../dist/server.js'
import { reference } from './reference.mjs'
import { shardedReference } from './sharded-reference.mjs'

const router = process.argv.includes('--sharded')
const auth = process.argv.includes('--auth')
  ? { username: 'operator', password: randomUUID() }
  : undefined
const strict = { apiVersion: '1', apiStrict: true }
const read = (id) => [
  { find: id, filter: { qty: { $gte: 1 } }, sort: { _id: 1 }, projection: { qty: 1 } },
  { count: id, query: { qty: { $gte: 1 } } },
  { distinct: id, key: 'qty' },
  { listIndexes: id },
]
async function exercise(client, uri) {
  const db = client.db('shop'),
    admin = client.db('admin')
  const results = []
  async function attempt(label, cmd, target = db, opts = {}) {
    const key = Object.keys(cmd)[0]
    try {
      const r = await target.command(cmd, opts)
      let value = r.n ?? r.values ?? r.ok
      if (r.cursor) {
        const batch = r.cursor.firstBatch ?? r.cursor.nextBatch
        value = {
          ns: r.cursor.ns,
          more: String(r.cursor.id) !== '0',
          batch: batch.map((d) => (d.key ? { name: d.name, key: d.key } : d)),
        }
      }
      results.push([label, key, value])
      return r
    } catch (e) {
      if (!e.errorResponse) throw e
      results.push([label, key, e.code, e.codeName])
    }
  }
  if (router) await admin.command({ enableSharding: 'shop', primaryShard: 'shard0' })
  const x = db.collection('stock.items')
  await x.insertMany([
    { _id: 1, qty: 2 },
    { _id: 2, qty: 3 },
    { _id: 3, qty: 4 },
  ])
  await x.createIndex({ qty: 1 })
  const id = async (name) => (await db.listCollections({ name }).next()).info.uuid
  const current = await id('stock.items'),
    missing = new UUID()
  await db.createCollection('other')
  const other = await id('other')
  await db.createCollection('times', { timeseries: { timeField: 'when' } })
  const bucket = await id('system.buckets.times')
  if (auth) {
    const password = randomUUID()
    const use = { resource: { cluster: true }, actions: ['useUUID'] }
    const readRole = (collection, ...actions) => ({ resource: { db: 'shop', collection }, actions })
    for (const [role, privileges] of [
      ['namesOnly', [readRole('stock.items', 'find', 'listIndexes')]],
      ['idsOnly', [use]],
      ['stockRead', [use, readRole('stock.items', 'find')]],
      ['indexRead', [use, readRole('stock.items', 'listIndexes')]],
      ['allShop', [use, readRole('', 'find', 'listIndexes')]],
    ]) {
      await admin.command({ createRole: role, privileges, roles: [] })
      await admin.command({ createUser: role, pwd: password, roles: [role] })
      const user = new MongoClient(uri, { authSource: 'admin', auth: { username: role, password } })
      try {
        for (const ref of [current, other, missing])
          for (const c of read(ref)) await attempt(role, c, user.db('shop'))
        await x.rename('moved')
        for (const c of read(current)) await attempt(role + ' renamed', c, user.db('shop'))
        await db.collection('moved').rename('stock.items')
      } finally {
        await user.close()
      }
    }
    return results
  }
  for (const [kind, value] of [
    ['present', current],
    ['missing', missing],
    ['empty', other],
    ['bucket', bucket],
    ['general', new Binary(Buffer.alloc(16))],
    ['short', new Binary(Buffer.alloc(15), 4)],
    ['legacy', new Binary(Buffer.alloc(16), 3)],
    ['null', null],
    ['object', {}],
    ['int', 8],
  ]) {
    for (const command of read(value)) {
      await attempt(kind, command)
      await attempt(kind + ' strict', { ...command, ...strict })
      await attempt(kind + ' explain', { explain: command })
    }
  }
  for (const command of read(current))
    await attempt('wrong database', command, client.db('another'))
  for (const collectionUUID of [null, other, current, 'bad']) {
    await attempt('guard', { find: current, collectionUUID })
    await attempt('guard strict', { find: current, collectionUUID, ...strict })
  }
  for (const cmd of [
    {
      find: current,
      filter: { qty: { $lte: 3 } },
      hint: 'qty_1',
      skip: 1,
      limit: 1,
      sort: { qty: -1 },
    },
    { find: current, filter: { _id: 3 }, projection: { qty: 1, _id: 0 } },
    { count: current, limit: 2, skip: 1 },
    { distinct: current, key: 'qty', query: { qty: { $gt: 3 } } },
    { aggregate: current, pipeline: [], cursor: {} },
    { drop: current },
    { insert: current, documents: [{ _id: 10 }] },
    { update: current, updates: [{ q: {}, u: { $set: { qty: 9 } } }] },
    { delete: current, deletes: [{ q: {}, limit: 1 }] },
    { createIndexes: current, indexes: [{ name: 'next', key: { next: 1 } }] },
    { dropIndexes: current, index: 'qty_1' },
    { collMod: current, validationLevel: 'off' },
    { collStats: current },
    { findAndModify: current, remove: true },
    { validate: current },
  ])
    await attempt('options', cmd)
  for (const value of [
    Long.ONE,
    new Double(1),
    Decimal128.fromString('1'),
    new Double(1.2),
    Long.fromNumber(2),
  ]) {
    const cmd = { aggregate: value, pipeline: [{ $documents: [{ qty: 5 }] }], cursor: {} }
    await attempt('numeric target', cmd)
    await attempt('numeric explain', { explain: cmd })
  }
  if (!router) {
    const session = client.startSession()
    try {
      for (const cmd of read(current)) {
        session.startTransaction()
        await attempt('transaction', cmd, db, { session })
        await session.abortTransaction().catch(() => {})
      }
      for (const cmd of [
        { find: current, batchSize: 1, sort: { _id: 1 } },
        { listIndexes: current, cursor: { batchSize: 1 } },
      ]) {
        const first = await attempt('first batch', cmd, db, { session })
        assert(first?.cursor)
        await attempt('second batch', { getMore: first.cursor.id, collection: 'stock.items' }, db, {
          session,
        })
      }
    } finally {
      await session.endSession()
    }
    const point = (await db.command({ insert: 'stock.items', documents: [{ _id: 4, qty: 6 }] }))
      .operationTime
    const readConcern = { level: 'snapshot', atClusterTime: point }
    const first = await attempt('opened before rename', { find: current, batchSize: 1 })
    await x.rename('archive')
    await x.insertOne({ _id: 5, qty: 100 })
    await attempt('rename mid-batch', { getMore: first.cursor.id, collection: 'stock.items' })
    for (const cmd of read(current)) await attempt('renamed', cmd)
    for (const cmd of read(current).slice(0, 3))
      await attempt('before rename', { ...cmd, readConcern })
    await db.collection('archive').drop()
    for (const cmd of read(current)) await attempt('dropped', cmd)
    for (const cmd of read(current).slice(0, 3))
      await attempt('before drop', { ...cmd, readConcern })
    await db.createCollection('log', { capped: true, size: 4096 })
    const log = await id('log')
    await db.collection('log').insertOne({ _id: 1 })
    const tail = await attempt('tail', { find: log, tailable: true, batchSize: 1 })
    await db.collection('log').insertOne({ _id: 2 })
    await attempt('tail next', { getMore: tail.cursor.id, collection: 'log', batchSize: 1 })
  }
  results.push(['contents', await x.find().sort({ _id: 1 }).toArray()])
  return results
}
let server, oracle, directory, client
try {
  if (router) directory = await mkdtemp(join(tmpdir(), 'read-uuid-'))
  oracle = router ? await shardedReference() : await reference({ replicaSet: !auth, auth })
  server = router
    ? await startShardedCluster({ directory })
    : await startServer({
        transactions: !auth,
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
    } catch {
      if (failed++ < 24) console.error(JSON.stringify({ i, expected: row, actual: actual[i] }))
    }
  console.log({ router, auth: !!auth, compared: actual.length, failed })
  assert.equal(failed, 0)
} finally {
  await client?.close()
  await server?.close()
  await oracle?.close()
  if (directory) await rm(directory, { recursive: true, force: true })
}
