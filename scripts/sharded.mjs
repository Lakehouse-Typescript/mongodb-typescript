import assert from 'node:assert/strict'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { Long, MongoClient, MaxKey, MinKey } from 'mongodb'
import { shardFixture } from './shard-fixture.mjs'
import { shardedReference } from './sharded-reference.mjs'

function scenario(client) {
  // Keep this manually numbered session separate from automatically numbered transactions.
  return client.withSession((session) => compareRouting(client, session))
}
async function compareRouting(client, retrySession) {
  const admin = client.db('admin'),
    shop = client.db('shop'),
    config = client.db('config'),
    items = shop.collection('items')
  const ns = 'shop.items'
  const results = {}
  async function run(name, work) {
    try {
      results[name] = await work()
    } catch (e) {
      if (e.code === undefined) throw e
      results[name] = { code: e.code }
    }
  }
  const command = (name, doc) =>
    run(name, async () => {
      const r = await admin.command(doc)
      return r.collectionsharded ?? r.ok
    })
  await run('router', async () => (await admin.command({ hello: 1 })).msg)
  await run('shards', async () =>
    (await admin.command({ listShards: 1 })).shards.map((s) => s._id).sort(),
  )
  await command('enable', { enableSharding: 'shop', primaryShard: 'shard0' })
  await command('invalid key', { shardCollection: ns, key: { x: -1 } })
  await command('unique hashed', { shardCollection: ns, key: { x: 'hashed' }, unique: true })
  await command('create', { shardCollection: ns, key: { x: 1 } })
  await command('same key', { shardCollection: ns, key: { x: 1 } })
  await command('different key', { shardCollection: ns, key: { y: 1 } })
  await run('indexes', async () => (await items.indexes()).map(({ name, key }) => ({ name, key })))
  await run(
    'insert',
    async () =>
      (await items.insertMany([-4, -1, 0, 2, 5, 6].map((x) => ({ _id: x, x })))).insertedCount,
  )
  await run('array', async () => (await items.insertOne({ _id: 23, x: [12] })).insertedId)
  await run('missing', async () => (await items.insertOne({ _id: 20 })).insertedId)
  await run('incompatible unique', () => items.createIndex({ other: 1 }, { unique: true }))
  await command('split', { split: ns, middle: { x: 0 } })
  await command('absent namespace', { split: 'shop.missing', middle: { x: 0 } })
  await command('absent shard', {
    moveChunk: ns,
    _waitForDelete: true,
    find: { x: 1 },
    to: 'missing',
  })
  const retry = () =>
    shop.command(
      {
        update: 'items',
        updates: [{ q: { x: 2 }, u: { $inc: { attempts: 1 } } }],
        txnNumber: Long.ONE,
      },
      { session: retrySession },
    )
  await run('write before move', async () => (await retry()).nModified)
  await command('move', { moveChunk: ns, _waitForDelete: true, find: { x: 1 }, to: 'shard1' })
  await run('retry after move', async () => [
    (await retry()).nModified,
    (await items.findOne({ x: 2 })).attempts,
  ])

  await command('repeat move', {
    moveChunk: ns,
    _waitForDelete: true,
    find: { x: 1 },
    to: 'shard1',
  })
  async function chunks(name) {
    const { uuid } = await config.collection('collections').findOne({ _id: 'shop.' + name })
    return config.collection('chunks').find({ uuid }).sort({ min: 1 }).toArray()
  }
  const catalog = (label, db, options) =>
    run(label, async () => {
      const rows = await db
        .aggregate(
          [
            { $listClusterCatalog: options },
            { $match: { db: 'shop' } },
            { $unset: 'info.uuid' },
            { $sort: { ns: 1 } },
          ],
          { batchSize: 1 },
        )
        .toArray()
      assert(rows.some((r) => r.ns === ns))
      for (const row of rows) row.shards?.sort()
      return rows
    })
  const all = { tracked: true, shards: true, balancingConfiguration: true }
  await catalog('catalog with default fields', shop, {})
  await catalog('catalog of split collection', admin, all)
  await command('set catalog balancing', {
    configureCollectionBalancing: ns,
    enableBalancing: false,
    chunkSize: 17,
    enableAutoMerger: false,
  })
  await catalog('catalog balancing changes', shop, all)
  await command('reset catalog balancing', {
    configureCollectionBalancing: ns,
    enableBalancing: true,
    chunkSize: 0,
    enableAutoMerger: true,
  })
  await run('placement', async () =>
    (await chunks('items')).map(({ min, max, shard }) => [
      min.x._bsontype ?? min.x,
      max.x._bsontype ?? max.x,
      shard,
    ]),
  )
  for (const filter of [
    {},
    { x: 1 },
    { x: -1 },
    { x: { $gt: 1 } },
    { x: { $lt: 0 } },
    { x: { $in: [1, 2] } },
    { $or: [{ x: 2 }, { x: -1 }] },
  ]) {
    const label = JSON.stringify(filter)
    await run('explain ' + label, async () => {
      const plan = (await items.find(filter).explain()).queryPlanner.winningPlan
      return [plan.stage, plan.shards.map((s) => s.shardName).sort()]
    })
    await run('find ' + label, () => items.find(filter).sort({ _id: -1 }).batchSize(1).toArray())
  }
  await run('merge sort', () => items.find().sort({ x: 1 }).skip(2).limit(3).toArray())
  await run('group', () =>
    items
      .aggregate([{ $group: { _id: null, count: { $sum: 1 }, total: { $sum: '$x' } } }])
      .toArray(),
  )
  await run(
    'update',
    async () => (await items.updateMany({}, { $inc: { score: 1 } })).modifiedCount,
  )
  await run('delete', async () => (await items.deleteMany({ x: { $in: [-1, 5] } })).deletedCount)
  await run('transaction', async () => {
    const session = client.startSession()
    try {
      session.startTransaction()
      for (const x of [-8, 8]) await items.insertOne({ _id: x, x }, { session })
      await session.commitTransaction()
      return items.find().sort({ _id: 1 }).toArray()
    } finally {
      await session.endSession()
    }
  })
  await command('move by bounds', {
    moveChunk: ns,
    _waitForDelete: true,
    bounds: [{ x: 0 }, { x: new MaxKey() }],
    to: 'shard0',
  })
  await command('merge chunks', {
    mergeChunks: ns,
    bounds: [{ x: new MinKey() }, { x: new MaxKey() }],
  })
  await run('merged', async () => (await chunks('items')).length)
  await catalog('catalog after merge', shop, all)
  await command('hashed', { shardCollection: 'shop.hashed', key: { x: 'hashed' } })
  await run('hashed ranges', async () =>
    (await chunks('hashed')).map(({ min, max }) => [
      String(min.x._bsontype === 'MinKey' ? 'min' : min.x),
      String(max.x._bsontype === 'MaxKey' ? 'max' : max.x),
    ]),
  )
  await run('hashed results', async () => {
    const coll = shop.collection('hashed')
    await coll.insertMany(Array.from({ length: 24 }, (_, x) => ({ _id: x, x })))
    return coll
      .find({ x: { $in: [2, 4, 7, 10, 20] } })
      .sort({ x: 1 })
      .toArray()
  })
  await run('existing without prefix', async () => {
    await shop.collection('existing').insertOne({ _id: 1, k: 3 })
    return (await admin.command({ shardCollection: 'shop.existing', key: { k: 1 } })).ok
  })
  await run('existing with prefix', async () => {
    await shop.collection('existing').createIndex({ k: 1, extra: 1 })
    return (await admin.command({ shardCollection: 'shop.existing', key: { k: 1 } })).ok
  })
  await shop.createCollection('plain')
  await shop.createCollection('report', { viewOn: 'plain' })
  await shop.createCollection('events', { timeseries: { timeField: 'ts', metaField: 'owner' } })
  await catalog('catalog with hashed and unsharded collections', admin, all)
  await run('config catalog', async () =>
    admin
      .aggregate([
        { $listClusterCatalog: all },
        {
          $match: {
            ns: {
              $in: [
                'config.collections',
                'config.chunks',
                'config.databases',
                'config.settings',
                'config.shards',
                'config.tags',
              ],
            },
          },
        },
        { $project: { ns: 1, shards: 1, tracked: 1, sharded: 1 } },
        { $sort: { ns: 1 } },
      ])
      .toArray(),
  )
  return results
}
const directory = await mkdtemp(join(tmpdir(), 'mdb-shard-parity-'))
let reference, cluster, client
try {
  reference = await shardedReference()
  cluster = await shardFixture({ directory })
  client = new MongoClient(cluster.uri, { promoteLongs: false })
  const expected = await scenario(reference.client)
  const actual = await scenario(client)
  assert.equal(expected['write before move'], 1)
  assert.deepEqual(expected['retry after move'], [1, 1])
  for (const [name, value] of Object.entries(expected)) {
    assert.ok(
      !value?.code ||
        [
          'invalid key',
          'incompatible unique',
          'unique hashed',
          'different key',
          'array',
          'absent namespace',
          'absent shard',
          'existing without prefix',
        ].includes(name),
      name + ' failed on reference ' + value?.code,
    )
  }
  assert.deepEqual(actual, expected)
  console.log(Object.keys(actual).length, 'sharded comparisons passed')
} finally {
  await client?.close()
  await cluster?.close()
  await reference?.close()
  await rm(directory, { recursive: true, force: true })
}
