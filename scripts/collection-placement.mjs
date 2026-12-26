import assert from 'node:assert/strict'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { MongoClient } from 'mongodb'
import { shardedReference } from './sharded-reference.mjs'
import { shardFixture } from './shard-fixture.mjs'

async function exercise(c) {
  const a = c.db('admin'),
    d = c.db('shop'),
    config = c.db('config')
  const results = [],
    ns = 'shop.items',
    dest = 'shop.products'
  async function command(body, code) {
    let actual
    try {
      actual = (await a.command({ ...body, maxTimeMS: 60000 })).ok
    } catch (e) {
      if (!e.code) throw e
      actual = e.code
    }
    assert.equal(actual, code ?? 1, JSON.stringify(body))
    results.push([body, actual])
  }
  async function inventory(label) {
    const entries = await d
      .aggregate([
        { $listClusterCatalog: { tracked: true, shards: true, balancingConfiguration: true } },
        { $sort: { ns: 1 } },
      ])
      .toArray()
    for (const row of entries) {
      row.shards.sort()
      const route = await config.collection('collections').findOne({ _id: row.ns })
      assert.equal(!!route, row.tracked, row.ns)
      if (route) {
        assert.deepEqual(route.uuid, row.info.uuid)
        assert.equal(!!route.unsplittable, !row.sharded)
        assert.deepEqual(route.key, row.shardKey ?? { _id: 1 })
        const owners = await config.collection('chunks').distinct('shard', { uuid: route.uuid })
        assert.deepEqual(owners.sort(), row.shards)
      }
      delete row.info.uuid
    }
    results.push([label, entries])
  }
  await command({ enableSharding: 'shop', primaryShard: 'shard0' })
  await d.createCollection('plain')
  await d.createCollection('view', { viewOn: 'plain' })
  await command({ moveCollection: 'shop.view', toShard: 'shard0' }, 26)
  await command({ moveCollection: 'shop.missing', toShard: 'shard0' }, 26)
  await command({ unshardCollection: 'shop.plain' }, 26)
  await command({ moveCollection: 'shop.plain', toShard: 'absent' }, 70)
  await inventory('registration before missing destination')
  await command({ moveCollection: 'shop.plain' }, 40414)
  await command({ moveCollection: 'shop.plain', toShard: 12 }, 14)
  await command({ unshardCollection: 'shop.plain' })
  await command({ moveCollection: 'shop.plain', toShard: 'shard0' })
  await command({ moveCollection: 'shop.plain', toShard: 'shard0' })
  await command({ shardCollection: ns, key: { x: 1 } })
  await command({ moveCollection: ns, toShard: 'shard1' }, 26)
  await command({ split: ns, middle: { x: 0 } })
  await command({ moveChunk: ns, find: { x: 1 }, to: 'shard1' })
  await d.collection('items').insertMany([
    { _id: 1, x: -1 },
    { _id: 2, x: 1 },
  ])
  const uuid = async (coll) => (await d.listCollections({ name: coll }).next()).info.uuid.toString()
  const original = await uuid('items')
  await command({ unshardCollection: ns, toShard: 'shard1' })
  const single = await uuid('items')
  assert.notEqual(original, single)
  await inventory('unsharded')
  await command({ unshardCollection: ns, toShard: 'shard1' })
  await command({ unshardCollection: ns, toShard: 'shard0' }, 118)
  await command({ balancerCollectionStatus: ns }, 118)
  await command({ split: ns, middle: { _id: 1 } }, 118)
  await command({ movePrimary: 'shop', to: 'shard1' })
  await inventory('new primary')
  await command({ moveCollection: ns, toShard: 'shard0' })
  const moved = await uuid('items')
  assert.notEqual(moved, single)
  await command({ renameCollection: ns, to: dest })
  assert.equal(await uuid('products'), moved)
  await inventory('renamed')
  await command({ shardCollection: dest, key: { x: 1 } })
  await inventory('sharded again')
  results.push(['documents', await d.collection('products').find().sort({ _id: 1 }).toArray()])
  await d.collection('plain').drop()
  await d.createCollection('plain')
  await d.createCollection('events', { timeseries: { timeField: 'ts', metaField: 'source' } })
  await d.collection('events').insertOne({ ts: new Date(0), source: 'a' })
  await command({ moveCollection: 'shop.events', toShard: 'shard0' })
  await inventory('recreated collection and moved buckets')
  assert.equal(await d.collection('events').countDocuments(), 1)
  return results
}

const directory = await mkdtemp(join(tmpdir(), 'mdb-placement-'))
let real, local, client
try {
  real = await shardedReference()
  // Shorten the reference cluster's five-minute minimum for each data move.
  for (const node of [real.config[0], ...real.shards.flat()])
    await node.db('admin').command({
      setParameter: 1,
      reshardingMinimumOperationDurationMillis: 1000,
      reshardingDelayBeforeRemainingOperationTimeQueryMillis: 1000,
    })
  local = await shardFixture({ directory })
  client = new MongoClient(local.uri)
  const actual = await exercise(client)
  const expected = await exercise(real.client)
  assert.deepEqual(actual, expected)
  console.log(actual.length, 'collection placement comparisons passed')
} finally {
  await client?.close()
  await local?.close()
  await real?.close()
  await rm(directory, { recursive: true, force: true })
}
