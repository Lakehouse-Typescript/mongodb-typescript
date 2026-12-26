import assert from 'node:assert/strict'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { MongoClient } from 'mongodb'
import { shardedReference } from './sharded-reference.mjs'
import { shardFixture } from './shard-fixture.mjs'

const stage = { $shardedDataDistribution: {} }
const ns = 'shop.items'
const order = (rows) =>
  rows
    .sort((a, b) => a.ns.localeCompare(b.ns))
    .map(({ ns, shards }) => ({
      ns,
      shards: shards.sort((a, b) => a.shardName.localeCompare(b.shardName)),
    }))
async function exercise(client, cluster) {
  const a = client.db('admin'),
    db = client.db('shop'),
    items = db.collection('items')
  const results = []
  const check = async (op, code) => {
    try {
      const value = await op
      assert.equal(code, undefined)
      results.push(value)
    } catch (e) {
      if (!e.code || e.code !== code) throw e
      results.push([e.code, e.codeName])
    }
  }
  async function list(opts = {}) {
    const rows = order(
      await a
        .aggregate([stage, { $match: { ns: /^shop\./ } }, { $sort: { ns: 1 } }], {
          batchSize: 1,
          ...opts,
        })
        .toArray(),
    )
    if (cluster) assert.deepEqual(order(await cluster.shardedDataDistribution()), rows)
    results.push(rows)
  }
  function fields(row) {
    const { ns, count, size, avgObjSize, nindexes, scaleFactor, capped, numOrphanDocs } = row
    return { ns, count, size, avgObjSize, nindexes, scaleFactor, capped, numOrphanDocs }
  }
  async function stats(name = 'items', scale = 1) {
    const coll = db.collection(name)
    await check(
      db.command({ collStats: name, scale }).then((row) => {
        const { sharded, primary, nchunks, shards } = row
        const parts = Object.entries(shards).map(([id, v]) => [id, fields(v)])
        for (const key of ['size', 'storageSize', 'totalIndexSize', 'totalSize'])
          assert.equal(
            Number(row[key]),
            Object.values(shards).reduce((s, v) => s + Number(v[key]), 0),
          )
        return { ...fields(row), sharded, primary, nchunks, shards: Object.fromEntries(parts) }
      }),
      name === 'view' ? 166 : undefined,
    )
    await check(
      coll
        .aggregate([
          { $collStats: { count: {}, storageStats: { scale } } },
          { $sort: { shard: 1 } },
        ])
        .toArray()
        .then((rows) =>
          rows.map(({ ns, shard, host, localTime, count, storageStats }) => {
            assert.ok(host && localTime instanceof Date)
            return { ns, shard, count, storage: fields(storageStats) }
          }),
        ),
      name === 'view' ? 166 : name === 'missing' ? 26 : undefined,
    )
    await check(
      coll
        .aggregate([
          { $indexStats: {} },
          { $sort: { shard: 1, name: 1 } },
          { $project: { shard: 1, name: 1, key: 1 } },
        ])
        .toArray(),
    )
  }
  await a.command({ enableSharding: 'shop', primaryShard: 'shard1' })
  await db.createCollection('plain')
  await db.collection('plain').insertOne({ _id: 0, x: 0 })
  await db.createCollection('view', { viewOn: 'items', pipeline: [] })
  await list()
  await a.command({ shardCollection: ns, key: { x: 1 } })
  await a.command({ split: ns, middle: { x: 0 } })
  await list()
  await a.command({ moveChunk: ns, find: { x: -1 }, to: 'shard0', _waitForDelete: true })
  await list()
  await items.insertMany([
    { _id: 1, x: 1 },
    { _id: 2, x: 2, n: 'a' },
    { _id: 3, x: 1, n: 'abcdf' },
    { _id: 4, x: -1 },
    { _id: 5, x: -3, n: '123456789012345' },
  ])
  await a.command({ shardCollection: 'shop.empty', key: { _id: 1 } })
  await list()
  await stats()
  await stats('items', 8)
  for (const name of ['items', 'plain', 'missing'])
    for (const source of [
      { $collStats: { count: {}, storageStats: { scale: 8 } } },
      { $indexStats: {} },
    ]) {
      const plan = await db.command({
        explain: { aggregate: name, pipeline: [source], cursor: {} },
        verbosity: 'queryPlanner',
      })
      results.push([
        plan.mergeType,
        plan.splitPipeline?.shardsPart,
        Object.fromEntries(Object.entries(plan.shards).map(([id, part]) => [id, part.stages])),
      ])
    }
  for (const name of ['plain', 'empty', 'view', 'missing']) await stats(name)
  for (const opts of [{ readConcern: { level: 'local' } }, { readConcern: { level: 'majority' } }])
    await list(opts)
  const pipeline = [stage, { $match: { ns } }, { $sort: { ns: 1 } }]
  const command = { aggregate: 1, pipeline, cursor: {} }
  await check(
    a
      .command({ ...command, apiVersion: '1', apiStrict: true })
      .then((r) => order(r.cursor.firstBatch)),
  )
  const plan = await a.command({ explain: command, verbosity: 'queryPlanner' })
  results.push([
    plan.mergeType,
    Object.keys(plan.shards).sort(),
    plan.splitPipeline.shardsPart,
    plan.splitPipeline.mergerPart.slice(1),
  ])
  await check(
    a
      .aggregate([
        stage,
        { $match: { ns: /^shop\./ } },
        { $unwind: '$shards' },
        {
          $group: {
            _id: '$ns',
            n: { $sum: '$shards.numOwnedDocuments' },
            bytes: { $sum: '$shards.ownedSizeBytes' },
          },
        },
        { $sort: { _id: 1 } },
      ])
      .toArray(),
  )
  for (const spec of [null, 1, [], { ns }])
    await check(a.aggregate([{ $shardedDataDistribution: spec }]).toArray(), 6789100)
  for (const source of [db, items, a.collection('items')])
    await check(source.aggregate([stage]).toArray(), 6789102)
  await check(a.aggregate([{ $match: {} }, stage]).toArray(), 73)
  await check(a.aggregate([{ $documents: [] }, stage]).toArray(), 40602)
  await check(a.aggregate([stage, stage]).toArray(), 40602)
  await check(a.aggregate([stage, { $facet: { f: [stage] } }]).toArray(), 40600)
  await check(
    a
      .command({ ...command, readConcern: { level: 'snapshot' } })
      .then((r) => order(r.cursor.firstBatch)),
  )
  await check(a.command({ ...command, pipeline: [stage], readConcern: { level: 'snapshot' } }), 246)
  await items.updateOne({ x: 2 }, { $set: { n: 'ü'.repeat(21) } })
  await items.deleteMany({ x: { $lt: 0 } })
  await list()
  await stats()
  await a.command({ moveChunk: ns, find: { x: 1 }, to: 'shard0', _waitForDelete: true })
  await list()
  await stats()
  await a.command({ moveCollection: 'shop.plain', toShard: 'shard0', maxTimeMS: 60000 })
  await list()
  await stats('plain')
  await a.command({ unshardCollection: ns, toShard: 'shard0', maxTimeMS: 60000 })
  await list()
  await stats()
  await db.collection('empty').drop()
  await list()
  return results
}
const directory = await mkdtemp(join(tmpdir(), 'mdb-shard-stats-'))
let real, local, client
try {
  real = await shardedReference()
  for (const node of [real.config[0], ...real.shards.flat()])
    await node.db('admin').command({
      setParameter: 1,
      reshardingMinimumOperationDurationMillis: 1000,
      reshardingDelayBeforeRemainingOperationTimeQueryMillis: 1000,
    })
  local = await shardFixture({ directory })
  client = new MongoClient(local.uri, { promoteLongs: false })
  const actual = await exercise(client, local)
  const expected = await exercise(real.client)
  assert.equal(actual.length, expected.length)
  for (const [i, value] of actual.entries())
    assert.deepEqual(value, expected[i], 'comparison ' + (i + 1))
  console.log(actual.length, 'shard distribution and statistics comparisons passed')
} finally {
  await client?.close()
  await local?.close()
  await real?.close()
  await rm(directory, { recursive: true, force: true })
}
