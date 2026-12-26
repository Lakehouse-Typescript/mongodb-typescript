import { test } from 'node:test'
import assert from 'node:assert/strict'
import { randomUUID } from 'node:crypto'
import { MongoClient } from 'mongodb'
import { EmbeddedClient, MongoDB } from '../dist/index.js'
import { startServer } from '../dist/server.js'

const options = { tracked: true, shards: true, balancingConfiguration: true }
const source = { $listClusterCatalog: options }
const sorted = [source, { $sort: { ns: 1 } }]
async function connect(t, settings = {}, credentials) {
  const server = await startServer(settings)
  const client = new MongoClient(server.uri, credentials)
  t.after(async () => {
    await client.close()
    await server.close()
  })
  return client
}

test('embedded catalog uses the same collection identity and options as listCollections across databases', async (t) => {
  const c = new EmbeddedClient()
  t.after(() => c.close())
  const shop = c.db('shop')
  await shop.createCollection('events', { timeseries: { timeField: 'ts', metaField: 'sensor' } })
  await shop.createCollection('view', { viewOn: 'events', pipeline: [{ $match: { ok: true } }] })
  await c.db('other').createCollection('events')
  const local = await shop.listClusterCatalog(options).toArray()
  const entries = await shop.listCollections().toArray()
  assert.equal(local.length, 4)
  assert.deepEqual(
    local,
    entries.map(({ name, ...item }) => ({
      ns: 'shop.' + name,
      db: 'shop',
      ...item,
      sharded: false,
      tracked: false,
      shards: [null],
    })),
  )
  const all = await c.db('admin').aggregate(sorted).toArray()
  assert.deepEqual(
    all.map((r) => r.ns),
    ['other.events', 'shop.events', 'shop.system.buckets.events', 'shop.system.views', 'shop.view'],
  )
  all.at(-1).options.pipeline[0].$match.ok = false
  assert.equal(
    (await shop.aggregate([source, { $match: { type: 'view' } }]).next()).options.pipeline[0].$match
      .ok,
    true,
  )
  const plain = await c.db('other').listClusterCatalog().next()
  assert.deepEqual(Object.keys(plain), [
    'ns',
    'db',
    'type',
    'options',
    'info',
    'idIndex',
    'sharded',
  ])
  await c.db('other').collection('events').rename('history')
  const renamed = await c.db('other').listClusterCatalog().next()
  assert.equal(renamed.ns, 'other.history')
  assert.deepEqual(plain.info.uuid, renamed.info.uuid)
})

test('catalog stage validates options, scope, session read concern and expanded stage limits', async (t) => {
  const db = MongoDB.memory()
  t.after(() => db.close())
  for (const [spec, code] of [
    [null, 9621302],
    [[], 9621302],
    [{ tracked: 1 }, 14],
    [{ shards: null }, 14],
    [{ balancingConfiguration: 'true' }, 14],
    [{ extra: true }, 40415],
  ]) {
    await assert.rejects(db.aggregate([{ $listClusterCatalog: spec }]).toArray(), { code })
  }
  await assert.rejects(db.collection('data').aggregate([source]).toArray(), { code: 9621301 })
  await assert.rejects(db.aggregate([source, source]).toArray(), { code: 40602 })
  await assert.rejects(
    db.aggregate([{ $documents: [] }, { $facet: { sub: [source] } }]).toArray(),
    { code: 40600 },
  )
  await assert.rejects(db.aggregate([source], { readConcern: { level: 'snapshot' } }).toArray(), {
    code: 9089302,
  })
  await assert.rejects(
    db.transaction((tx) => tx.listClusterCatalog().toArray()),
    { code: 263 },
  )
  const limited = MongoDB.memory({ pipelineLengthLimit: 8 })
  t.after(() => limited.close())
  await limited.createCollection('items')
  assert.deepEqual(
    await limited
      .aggregate([{ $listClusterCatalog: { tracked: true } }, { $count: 'n' }])
      .toArray(),
    [{ n: 1 }],
  )
  await assert.rejects(
    limited.aggregate([{ $listClusterCatalog: {} }, { $count: 'n' }]).toArray(),
    { code: 5054701 },
  )
})

test('driver catalog pages retain their original snapshot while another database is renamed', async (t) => {
  const c = await connect(t)
  await c.db('book').createCollection('orders')
  await c.db('shop').createCollection('items')
  const admin = c.db('admin')
  const cursor = admin.aggregate(sorted, { batchSize: 1 })
  assert.equal((await cursor.next()).ns, 'book.orders')
  await c.db('shop').collection('items').rename('updated')
  assert.equal((await cursor.next()).ns, 'shop.items')
  assert.equal(await cursor.next(), null)
  const pipeline = [source, { $match: { ns: 'shop.updated' } }]
  const plan = await admin.command({
    explain: { aggregate: 1, pipeline, cursor: {} },
    verbosity: 'executionStats',
  })
  assert.equal(plan.stages.length, 10)
  assert.deepEqual(plan.stages[0].$_internalListCollections, {})
  assert.equal(Number(plan.stages[0].nReturned), 2)
  assert.equal(Number(plan.stages.at(-1).nReturned), 1)
  assert.equal((await admin.aggregate(pipeline).next()).ns, 'shop.updated')
  await assert.rejects(
    admin.command({
      aggregate: 1,
      pipeline: [source],
      cursor: {},
      apiVersion: '1',
      apiStrict: true,
    }),
    { code: 323 },
  )
})

test('mounted catalog uses the public database name and exposes only the mounted root', async (t) => {
  const c = new EmbeddedClient()
  t.after(() => c.close())
  await c.db('internal').collection('visible').insertOne({ _id: 1 })
  await c.db('other').createCollection('unmounted')
  const driver = await connect(t, { db: c.db('internal'), database: 'public' })
  const lookup = { $lookup: { from: 'visible', as: 'docs', pipeline: [] } }
  for (const db of ['public', 'admin']) {
    const joined = await driver.db(db).aggregate([source, lookup]).next()
    assert.deepEqual(joined.docs, db === 'public' ? [{ _id: 1 }] : [])
    const rows = await driver.db(db).aggregate(sorted).toArray()
    assert.deepEqual(
      rows.map((r) => r.ns),
      ['public.visible'],
    )
  }
  await assert.rejects(
    driver
      .db('admin')
      .aggregate([source, { $out: 'inventory' }])
      .toArray(),
    { code: 31321, codeName: 'Location31321' },
  )
  await driver
    .db('admin')
    .aggregate([source, { $out: { db: 'public', coll: 'inventory' } }])
    .toArray()
  assert.equal((await c.db('internal').collection('inventory').findOne()).ns, 'public.visible')
})

test('cluster and database catalog actions grant independent scopes', async (t) => {
  const users = ['global', 'local'].map((user) => ({ user, pwd: randomUUID(), roles: [user] }))
  const roles = [
    {
      role: 'global',
      db: 'admin',
      roles: [],
      privileges: [{ resource: { cluster: true }, actions: ['listClusterCatalog'] }],
    },
    {
      role: 'local',
      db: 'admin',
      roles: [],
      privileges: [{ resource: { db: 'shop', collection: '' }, actions: ['listCollections'] }],
    },
  ]
  const c = new EmbeddedClient()
  t.after(() => c.close())
  await c.db('shop').createCollection('items')
  await c.db('other').createCollection('also')
  const server = await startServer({ client: c, auth: { users, roles } })
  t.after(() => server.close())
  for (const { user, pwd } of users) {
    const driver = new MongoClient(server.uri, {
      auth: { username: user, password: pwd },
      authSource: 'admin',
    })
    try {
      const [ok, denied] = user === 'global' ? ['admin', 'shop'] : ['shop', 'admin']
      assert.equal(
        (await driver.db(ok).aggregate(sorted).toArray()).length,
        user === 'global' ? 2 : 1,
      )
      await assert.rejects(driver.db(denied).aggregate(sorted).toArray(), { code: 13 })
      await assert.rejects(
        driver
          .db(ok)
          .aggregate([...sorted, { $lookup: { from: 'items', as: 'joined', pipeline: [] } }])
          .toArray(),
        { code: 13 },
      )
    } finally {
      await driver.close()
    }
  }
})
