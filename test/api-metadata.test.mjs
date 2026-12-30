import assert from 'node:assert/strict'
import { randomUUID } from 'node:crypto'
import { test } from 'node:test'
import { mkdtemp, rm } from 'node:fs/promises'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
import { BSON, MongoClient } from 'mongodb'
import { EmbeddedClient, MongoDB } from '../dist/index.js'
import { mergeMetadata, validateMetadata } from '../dist/commands/api-metadata.js'
import { startServer, startShardedCluster } from '../dist/server.js'

const apiParameters = { version: '1', strict: true, deprecationErrors: true }
const options = { apiParameters }
const command = { validateDBMetadata: 1, apiParameters }
const strict = { apiVersion: '1', apiStrict: true }
const clean = { apiVersionErrors: [] }
const fill = { $fill: { output: { units: { value: 1 } } } }
const metadata = { $project: { source: { $meta: 'indexKey' } } }
const issue = (ns, name) => ({
  ns,
  code: 323,
  codeName: 'APIStrictError',
  errmsg: 'The index with name ' + name + ' is not allowed in API version 1.',
})
async function folder(t) {
  const directory = await mkdtemp(join(tmpdir(), 'db-metadata-'))
  t.after(() => rm(directory, { recursive: true, force: true }))
  return directory
}

test('database and client validation read the committed catalog and retain definitions across restart', async (t) => {
  const path = join(await folder(t), 'catalog.bson')
  let client = await EmbeddedClient.open(path)
  try {
    const db = client.db('shop')
    const items = db.collection('items')
    await items.insertMany([{ _id: 1, x: 2 }, { _id: 2 }])
    await items.createIndex({ x: 1 }, { sparse: true, hidden: true })
    await items.createIndex({ words: 'text' }, { name: 'words' })
    await items.createIndex({ a: 1 }, { partialFilterExpression: { a: { $exists: true } } })
    await items.createIndex({ tags: 'hashed' })
    await client.db('stock').collection('items').createIndex({ n: 1 }, { sparse: true })
    await client.db('stock').collection('nested.name').createIndex({ y: 1 }, { sparse: true })
    const errors = [issue('shop.items', 'x_1'), issue('shop.items', 'words')]
    assert.deepEqual(await db.validateDBMetadata(options), { apiVersionErrors: errors })
    assert.deepEqual(await client.validateDBMetadata({ ...options, db: 'shop' }), {
      apiVersionErrors: errors,
    })
    assert.deepEqual(await client.validateDBMetadata({ ...options, collection: 'items' }), {
      apiVersionErrors: [...errors, issue('stock.items', 'n_1')],
    })
    assert.deepEqual(await client.validateDBMetadata({ ...options, collection: 'nested.name' }), {
      apiVersionErrors: [issue('stock.nested.name', 'y_1')],
    })
    assert.deepEqual(await client.validateDBMetadata({ ...options, db: 'missing' }), clean)
    assert.deepEqual(
      await db.validateDBMetadata({ apiParameters: { version: '1', deprecationErrors: true } }),
      clean,
    )
    assert.deepEqual(
      await db.validateDBMetadata({ apiParameters: { version: '2', strict: true } }),
      clean,
    )
    await assert.rejects(
      db.transaction((tx) => tx.validateDBMetadata(options)),
      { code: 263 },
    )
    await client.close()
    await assert.rejects(client.validateDBMetadata(options), { code: 91 })
    client = await EmbeddedClient.open(path)
    const reopened = client.db('shop')
    assert.deepEqual(await reopened.validateDBMetadata(options), { apiVersionErrors: errors })
    await reopened.collection('items').dropIndex('words')
    await reopened.collection('items').dropIndex('x_1')
    assert.deepEqual(await reopened.validateDBMetadata(options), clean)
    assert.equal(await reopened.collection('items').countDocuments(), 2)
  } finally {
    await client.close()
  }
})

test('validation distinguishes view reports, stage errors, ordinary data and time-series buckets', async () => {
  const db = MongoDB.memory({ databaseName: 'store' })
  try {
    await db.createCollection('readings', { timeseries: { timeField: 'at', metaField: 'device' } })
    await db
      .collection('readings')
      .createIndex({ 'device.id': 1 }, { sparse: true, name: 'devices' })
    assert.deepEqual(await db.validateDBMetadata({ ...options, collection: 'readings' }), clean)
    const ts = issue('store.system.buckets.readings', 'devices')
    assert.deepEqual(
      await db.validateDBMetadata({ ...options, collection: 'system.buckets.readings' }),
      { apiVersionErrors: [ts] },
    )
    await db.createCollection('items')
    await db.createCollection('literal', {
      viewOn: 'items',
      pipeline: [{ $project: { m: { $literal: metadata }, data: { $literal: fill } } }],
    })
    await db.createCollection('meta', {
      viewOn: 'items',
      pipeline: [{ $facet: { a: [metadata] } }],
    })
    const { apiVersionErrors } = await db.validateDBMetadata(options)
    assert.equal(apiVersionErrors.length, 2)
    assert.equal(apiVersionErrors[0].ns, 'store.meta')
    assert.match(apiVersionErrors[0].errmsg, /Invalid \$project/)
    assert.deepEqual(apiVersionErrors[1], ts)
    await db.createCollection('filled', { viewOn: 'items', pipeline: [fill] })
    await db.createCollection('child', { viewOn: 'filled', pipeline: [] })
    assert.deepEqual(await db.validateDBMetadata({ ...options, collection: 'child' }), clean)
    await assert.rejects(db.validateDBMetadata(options), { code: 323 })
    assert.deepEqual(await db.validateDBMetadata({ ...options, collection: 'literal' }), clean)
  } finally {
    await db.close()
  }
})

test('wire metadata validation checks request fields and targets the mounted database name', async () => {
  const db = MongoDB.memory()
  const server = await startServer({ db, database: 'stock' })
  const client = new MongoClient(server.uri)
  try {
    await db.collection('items').createIndex({ x: 1 }, { sparse: true })
    const run = (c) => client.db('admin').command(c)
    const result = await run({ ...command, collection: 'items' })
    assert.deepEqual(result.apiVersionErrors, [issue('stock.items', 'x_1')])
    for (const [bad, code] of [
      [{ apiParameters: null }, 40414],
      [{ apiParameters: 1 }, 14],
      [{ apiParameters: {} }, 40414],
      [{ apiParameters: { version: 1 } }, 14],
      [{ apiParameters: { version: '1', strict: null } }, 14],
      [{ apiParameters: { version: '1', deprecationErrors: 1 } }, 14],
      [{ apiParameters: { apiVersion: '1' } }, 40415],
      [{ extra: 1 }, 40415],
      [{ db: '' }, 28539],
      [{ db: 'bad.name' }, 73],
      [{ db: 'bad name' }, 13280],
      [{ db: 'é'.repeat(32) }, 73],
      [{ db: 3 }, 14],
      [{ collection: 3 }, 14],
      [{ collection: '.x' }, 73],
      [{ writeConcern: { w: 1 } }, 72],
      [{ readConcern: { level: 'majority' } }, 72],
      [strict, 323],
    ])
      await assert.rejects(run({ ...command, ...bad }), { code })
    assert.deepEqual((await run({ ...command, db: 'other' })).apiVersionErrors, [])
    assert.equal((await run({ listCommands: 1 })).commands.validateDBMetadata.secondaryOk, true)
  } finally {
    await client.close()
    await server.close()
    await db.close()
  }
})

test('validate privilege follows the requested database even for collection filters', async () => {
  const password = randomUUID()
  const server = await startServer({
    auth: {
      users: [
        { user: 'operator', pwd: password, roles: [{ db: 'shop', role: 'dbAdmin' }] },
        { user: 'global', pwd: password, roles: ['dbAdminAnyDatabase'] },
        { user: 'reader', pwd: password, roles: [{ db: 'shop', role: 'read' }] },
      ],
    },
  })
  try {
    for (const username of ['operator', 'global', 'reader']) {
      const client = new MongoClient(server.uri, {
        auth: { username, password },
        authSource: 'admin',
      })
      try {
        for (const scope of [
          {},
          { db: 'shop' },
          { db: 'other' },
          { collection: 'items' },
          { db: 'shop', collection: 'items' },
        ]) {
          const run = client.db('shop').command({ ...command, ...scope })
          if (username === 'global' || (username === 'operator' && scope.db === 'shop'))
            assert.equal((await run).ok, 1)
          else await assert.rejects(run, { code: 13 })
        }
      } finally {
        await client.close()
      }
    }
  } finally {
    await server.close()
  }
})

test('strict planning excludes sparse and text indexes without disturbing ordinary reads or index maintenance', async () => {
  const server = await startServer()
  const client = new MongoClient(server.uri)
  const typed = new MongoClient(server.uri, { serverApi: apiParameters })
  try {
    const db = client.db(),
      rows = db.collection('rows'),
      stable = typed.db().collection('rows')
    await rows.insertMany([{ _id: 1, n: 1, s: 'apple' }, { _id: 2 }])
    await stable.createIndex({ n: 1 }, { sparse: true, unique: true })
    await rows.createIndex({ s: 'text' })
    await db.createCollection('filled', { viewOn: 'rows', pipeline: [fill] })
    await db.createCollection('child', { viewOn: 'filled', pipeline: [] })
    for (const cmd of [
      { find: 'rows', filter: { n: 1 } },
      { count: 'rows', query: { n: 1 } },
      { aggregate: 'rows', pipeline: [{ $match: { n: 1 } }], cursor: {} },
    ]) {
      const plan = async (opts) =>
        (await db.command({ explain: cmd, ...opts })).queryPlanner.winningPlan
      assert.match(JSON.stringify(await plan({})), /n_1/)
      assert.match(JSON.stringify(await plan(strict)), /COLLSCAN/)
      await assert.rejects(db.command({ ...cmd, hint: 'n_1', ...strict }), { code: 2 })
      await assert.rejects(db.command({ explain: { ...cmd, hint: { n: 1 } }, ...strict }), {
        code: 2,
      })
    }
    await assert.rejects(stable.find({ $text: { $search: 'apple' } }).toArray(), {
      code: 291,
      codeName: 'NoQueryExecutionPlans',
    })
    assert.equal((await rows.find({ $text: { $search: 'apple' } }).toArray()).length, 1)
    for (const coll of ['filled', 'child'])
      await assert.rejects(typed.db().collection(coll).findOne(), { code: 323 })
    for (const op of [
      () => stable.updateOne({ n: 1 }, { $set: { n: 2 } }, { hint: 'n_1' }),
      () => stable.deleteOne({ n: 1 }, { hint: 'n_1' }),
      () => stable.findOneAndUpdate({ n: 1 }, { $set: { n: 2 } }, { hint: 'n_1' }),
    ])
      await assert.rejects(op(), { code: 2 })
    const bulk = await typed.db('admin').command({
      bulkWrite: 1,
      nsInfo: [{ ns: rows.namespace }],
      ops: [{ delete: 0, filter: { n: 1 }, multi: false, hint: 'n_1' }],
    })
    assert.equal(bulk.cursor.firstBatch[0].code, 2)
    assert.equal((await stable.findOne({ n: 1 }))._id, 1)
    await stable.insertOne({ _id: 3, n: 3, s: 'pear' })
    await assert.rejects(stable.insertOne({ _id: 4, n: 3 }), { code: 11000 })
    assert.equal((await rows.find({ n: 3 }).hint('n_1').next())._id, 3)
    assert.equal((await rows.findOne({ $text: { $search: 'pear' } }))._id, 3)
  } finally {
    await typed.close()
    await client.close()
    await server.close()
  }
})

test('shard metadata retains the prior donor indexes through migration and restart', async (t) => {
  const directory = await folder(t)
  let cluster, client
  const open = async () => {
    cluster = await startShardedCluster({ directory, balancerIntervalMS: 60000 })
    client = new MongoClient(cluster.uri)
  }
  const close = async () => {
    await client?.close()
    await cluster?.close()
  }
  const run = (c) => client.db('admin').command(c)
  const move = (to) => run({ moveChunk: 'shop.items', find: { _id: 1 }, to })
  const check = async (pairs) => {
    const args = { ...options, db: 'shop', collection: 'items' }
    const expected = pairs.map(([shard, name]) => ({ shard, ...issue('shop.items', name) }))
    const byShard = (a, b) => a.shard.localeCompare(b.shard)
    for (const report of [
      await cluster.validateDBMetadata(args),
      await run({ validateDBMetadata: 1, ...args }),
    ])
      assert.deepEqual(report.apiVersionErrors.sort(byShard), expected)
  }
  try {
    await open()
    await run({ enableSharding: 'shop', primaryShard: 'shard0' })
    const c = client.db('shop').collection('items')
    await c.insertOne({ _id: 1 })
    await c.createIndex({ a: 1 }, { sparse: true })
    await run({ shardCollection: 'shop.items', key: { _id: 1 } })
    await move('shard1')
    await check([
      ['shard0', 'a_1'],
      ['shard1', 'a_1'],
    ])
    await c.dropIndex('a_1')
    await c.createIndex({ b: 1 }, { sparse: true })
    await check([
      ['shard0', 'a_1'],
      ['shard1', 'b_1'],
    ])
    await close()
    await open()
    await check([
      ['shard0', 'a_1'],
      ['shard1', 'b_1'],
    ])
    await move('shard0')
    await check([
      ['shard0', 'b_1'],
      ['shard1', 'b_1'],
    ])
  } finally {
    await close()
  }
})

test('metadata reports stop before the BSON limit and propagate shard truncation', () => {
  const name = 'é'.repeat(4096)
  const indexes = Array.from({ length: 2200 }, (_, i) => ({
    name: i + name,
    key: { a: 1 },
    sparse: true,
  }))
  const tables = [{ name: 'c', options: {}, indexes }]
  const report = validateMetadata([{ name: 'shop', tables }], options)
  assert.equal(report.hasMoreErrors, true)
  assert.ok(report.apiVersionErrors.length > 0 && report.apiVersionErrors.length < indexes.length)
  assert.ok(BSON.calculateObjectSize(report) < 16 * 1024 * 1024)
  const merged = mergeMetadata([['shard0', report]], [])
  assert.ok(merged.hasMoreErrors)
  assert.ok(merged.apiVersionErrors.length < report.apiVersionErrors.length)
  assert.ok(BSON.calculateObjectSize(merged) < 16 * 1024 * 1024)
  assert.deepEqual(mergeMetadata([['shard0', { ...clean, hasMoreErrors: true }]], []), {
    ...clean,
    hasMoreErrors: true,
  })
})
