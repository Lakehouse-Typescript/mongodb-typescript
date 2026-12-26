import assert from 'node:assert/strict'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { MongoClient, MinKey, MaxKey, UUID } from 'mongodb'
import { shardedReference } from './sharded-reference.mjs'
import { shardFixture } from './shard-fixture.mjs'

async function exercise(c) {
  const a = c.db('admin'),
    d = c.db('shop'),
    config = c.db('config')
  const results = [],
    ns = 'shop.items'
  async function command(body, code) {
    let actual
    try {
      actual = (await a.command({ ...body, maxTimeMS: 60000 })).ok
    } catch (e) {
      if (!e.code) throw e
      actual = e.code
      results.push([body, e.codeName])
    }
    assert.equal(actual, code ?? 1, JSON.stringify(body))
    results.push([body, actual])
  }
  const coll = d.collection('items')
  const route = () => config.collection('collections').findOne({ _id: ns })
  const chunks = async (uuid) =>
    config.collection('chunks').find({ uuid }).sort({ min: 1 }).toArray()
  async function snapshot(label) {
    const { key, uuid, unique, noBalance } = await route()
    const placement = (await chunks(uuid)).map(({ min, max, shard }) => ({ min, max, shard }))
    const zones = (await config.collection('tags').find({ ns }).sort({ min: 1 }).toArray()).map(
      ({ min, max, tag }) => ({ min, max, tag }),
    )
    const indexes = (await coll.indexes()).map((i) => i.key)
    assert.deepEqual((await d.listCollections({ name: 'items' }).next()).info.uuid, uuid)
    results.push([
      label,
      key,
      unique,
      noBalance,
      placement,
      zones,
      indexes,
      await coll.find().sort({ _id: 1 }).toArray(),
    ])
  }
  await command({ enableSharding: 'shop', primaryShard: 'shard0' })
  await d.createCollection('plain')
  for (const op of ['refineCollectionShardKey', 'reshardCollection']) {
    await command({ [op]: 'shop.missing', key: { x: 1 } }, 26)
    await command({ [op]: 'shop.plain', key: { x: 1 } }, op === 'reshardCollection' ? 26 : 118)
  }
  await command({ shardCollection: ns, key: { x: 1 } })
  await command({ split: ns, middle: { x: 0 } })
  await command({ moveChunk: ns, find: { x: 1 }, to: 'shard1' })
  await coll.insertMany([
    { _id: 1, x: -1, y: 2 },
    { _id: 2, x: 0, y: -3 },
    { _id: 3, x: 5, y: -1 },
  ])
  for (const op of ['refineCollectionShardKey', 'reshardCollection']) {
    await command({ [op]: ns }, 40414)
    await command({ [op]: ns, key: 1 }, 14)
    await command({ [op]: ns, key: {} }, 2)
    await command({ [op]: ns, key: { x: -1 } }, 2)
    await command({ [op]: ns, key: { x: 1 } })
    await command({ [op]: ns, key: { x: 1 }, collectionUUID: 2 }, 14)
    const stale = new UUID('10111111-2222-4333-8444-555555555555')
    await command({ [op]: ns, key: { x: 1 }, collectionUUID: stale }, 361)
    const uuid = (await route()).uuid
    assert.equal((await a.command({ [op]: ns, key: { x: 1 }, collectionUUID: uuid })).ok, 1)
    results.push([op, 'matching UUID'])
  }
  const next = { x: 1, y: 1 },
    refine = { refineCollectionShardKey: ns, key: next }
  await command({ ...refine, key: { y: 1, x: 1 } }, 72)
  await command({ ...refine, enforceUniquenessCheck: 1 }, 14)
  await command(refine, 72)
  await coll.createIndex({ ...next, z: 1 })
  await command({ addShardToZone: 'shard0', zone: 'west' })
  await command({ updateZoneKeyRange: ns, min: { x: new MinKey() }, max: { x: 0 }, zone: 'west' })
  const original = (await route()).uuid
  const ids = async () => (await chunks(original)).map((row) => row._id.toString())
  const prior = await ids()
  const changes = coll.watch([], { showExpandedEvents: true, maxAwaitTimeMS: 250 })
  assert.equal(await changes.tryNext(), null)
  async function event(type, uuid) {
    const deadline = Date.now() + 35000
    while (Date.now() < deadline) {
      const row = await changes.tryNext()
      if (!row) continue
      assert.equal(row.operationType, type)
      assert.deepEqual(row.collectionUUID, uuid)
      const description = row.operationDescription
      if (type === 'reshardCollection') {
        assert.deepEqual(description.reshardUUID, (await route()).uuid)
        delete description.reshardUUID
      }
      results.push([type, description, row.documentKey])
      return
    }
    throw Error('Missing ' + type + ' event')
  }
  try {
    await command(refine)
    await event('refineCollectionShardKey', original)
    await command(refine)
    await event('refineCollectionShardKey', original)
    assert.deepEqual(await ids(), prior)
    assert.deepEqual((await route()).uuid, original)
    await snapshot('refined')
    const key = { y: 1 },
      min = { y: new MinKey() },
      max = { y: new MaxKey() }
    const change = { reshardCollection: ns, key, zones: [] }
    await command({ reshardCollection: ns, key }, 2)
    for (const [options, code] of [
      [{ unique: true }, 2],
      [{ collation: { locale: 'en' } }, 2],
      [{ collation: {} }, 40414],
      [{ collation: { locale: 1 } }, 14],
      [{ collation: { locale: 'simple', bad: true } }, 40415],
      [{ shardDistribution: [{ shard: 'shard0', bad: true }] }, 40415],
      [{ forceRedistribution: 1 }, 14],
      [{ numInitialChunks: '1' }, 14],
      [{ numInitialChunks: 0 }, 4952602],
      [{}, 4952606],
      [{ zones: [{}] }, 40414],
      [
        {
          zones: [
            { zone: 'west', min, max },
            { zone: 'west', min, max },
          ],
        },
        2,
      ],
      [{ shardDistribution: [] }, 72],
      [{ shardDistribution: [{}] }, 40414],
      [{ shardDistribution: [{ shard: 'missing' }] }, 70],
      [{ shardDistribution: [{ shard: 'shard0', min }] }, 72],
      [{ shardDistribution: [{ shard: 'shard0', min, max: { y: 0 } }] }, 72],
      [{ shardDistribution: [{ shard: 'shard0' }, { shard: 'shard0' }] }, 72],
      [{ samplesPerChunk: 5 }, 40415],
    ])
      await command({ ...change, ...options }, code)
    await snapshot('rejected plans')
    const shardDistribution = [
      { min, max: { y: 0 }, shard: 'shard0' },
      { min: { y: 0 }, max, shard: 'shard1' },
    ]
    await command({ ...change, shardDistribution })
    await event('reshardCollection', original)
    assert.deepEqual(await ids(), [])
    const replacement = (await route()).uuid
    assert.notDeepEqual(replacement, original)
    await command({ reshardCollection: ns, key })
    assert.deepEqual((await route()).uuid, replacement)
    await snapshot('explicit placement')
    await command({
      ...change,
      forceRedistribution: true,
      numInitialChunks: 1,
      zones: [{ min, max, zone: 'west' }],
    })
    await event('reshardCollection', replacement)
    await snapshot('forced zone placement')
    await coll.insertOne({ _id: 4, x: 8, y: 6 })
    await event('insert', (await route()).uuid)
    const zoned = (await route()).uuid
    const hashed = { x: 'hashed' }
    await command({
      ...change,
      key: hashed,
      shardDistribution: [{ shard: 'shard1' }],
      numInitialChunks: 1,
    })
    await event('reshardCollection', zoned)
    await snapshot('hashed recipient')
    assert.equal((await coll.findOne({ x: 8 }))._id, 4)
    await changes.close()
    // Small collections use all available samples, including a partial
    // final group. A single recipient fixes placement for exact comparison.
    await command({ ...change, numInitialChunks: 2, shardDistribution: [{ shard: 'shard0' }] })
    await snapshot('partial sample')
    // Random split points can differ. Compare the partition invariants and
    // reads for a sample small enough to use a random cursor.
    await coll.insertMany(
      Array.from({ length: 1000 }, (_, i) => ({ _id: i + 5, x: i + 10, y: -i })),
    )
    await command({ reshardCollection: ns, key: { x: 1 }, numInitialChunks: 4 })
    const sampled = await chunks((await route()).uuid)
    assert.equal(sampled.length, 4)
    assert.deepEqual(sampled[0].min, { x: new MinKey() })
    assert.deepEqual(sampled.at(-1).max, { x: new MaxKey() })
    for (let i = 1; i < sampled.length; i++) assert.deepEqual(sampled[i - 1].max, sampled[i].min)
    const owners = sampled.map((chunk) => chunk.shard).sort()
    results.push([
      'sampled owners and reads',
      owners,
      await coll.countDocuments(),
      await coll
        .find({ x: { $in: [-1, 8, 101, 999] } })
        .sort({ _id: 1 })
        .toArray(),
    ])
    return results
  } finally {
    await changes.close()
  }
}

const directory = await mkdtemp(join(tmpdir(), 'mdb-key-change-'))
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
  client = new MongoClient(local.uri, { promoteLongs: false })
  const actual = await exercise(client)
  const expected = await exercise(real.client)
  assert.deepEqual(actual, expected)
  console.log(actual.length, 'shard key comparisons passed')
} finally {
  await client?.close()
  await local?.close()
  await real?.close()
  await rm(directory, { recursive: true, force: true })
}
