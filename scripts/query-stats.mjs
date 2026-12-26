import assert from 'node:assert/strict'
import { Binary, MongoClient } from 'mongodb'
import { mkdtemp, rm } from 'node:fs/promises'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'
import { shardedReference } from './sharded-reference.mjs'
import { shardFixture } from './shard-fixture.mjs'

const router = process.argv.includes('--sharded')
const replicaSet = !process.argv.includes('--standalone')
const transform = (n = 32, t = 8) => ({
  transformIdentifiers: {
    algorithm: 'hmac-sha-256',
    hmacKey: new Binary(new Uint8Array(n).fill(1), t),
  },
})
async function exercise(client) {
  const a = client.db('admin'),
    db = client.db('shop'),
    items = db.collection('items')
  const results = []
  const rate = (internalQueryStatsRateLimit) =>
    a.command({ setParameter: 1, internalQueryStatsRateLimit })
  const size = (internalQueryStatsCacheSize) =>
    a.command({ setParameter: 1, internalQueryStatsCacheSize })
  const list = (options = {}) => a.aggregate([{ $queryStats: options }]).toArray()
  const run = async (body, expected, where = a) => {
    try {
      const { ok, operationTime, $clusterTime, ...row } = await where.command(body)
      assert.equal(ok, 1)
      assert.equal(expected, undefined, JSON.stringify(body))
      results.push(row)
    } catch (e) {
      if (!e.code || typeof e.code !== 'number') throw e
      assert.equal(e.code, expected, JSON.stringify(body) + ' ' + e.message)
      results.push([e.code, e.codeName])
    }
  }
  const agg = { aggregate: 1, pipeline: [{ $queryStats: {} }], cursor: {} }
  await run({ getParameter: 1, internalQueryStatsRateLimit: 1, internalQueryStatsCacheSize: 1 })
  await run(agg, 73, db)
  await run({ ...agg, aggregate: 'items' }, 73)
  await run({ ...agg, apiVersion: '1', apiStrict: true }, 323)
  for (const [s, code] of [
    [1, 9],
    [[], 9],
    [{ bad: 1 }, 40415],
    [{ transformIdentifiers: 'bad' }, 14],
    [{ transformIdentifiers: {} }, 40414],
    [{ transformIdentifiers: { algorithm: 'bad' } }, 2],
    [{ transformIdentifiers: { algorithm: 'none' } }, 9],
    [{ transformIdentifiers: { algorithm: 'hmac-sha-256' } }, 9],
    [transform(31), 2],
    [transform(32, 0), 14],
  ])
    await run({ ...agg, pipeline: [{ $queryStats: s }] }, code)
  for (const [p, code] of [
    [[{ $documents: [] }, ...agg.pipeline], 40602],
    [[{ $match: {} }, ...agg.pipeline], 73],
    [[...agg.pipeline, ...agg.pipeline], 40602],
    [[...agg.pipeline, { $facet: { q: agg.pipeline } }], 40600],
  ])
    await run({ ...agg, pipeline: p }, code)
  for (const v of [-2, '1']) await run({ setParameter: 1, internalQueryStatsRateLimit: v }, 2)
  await run({ setParameter: 1, internalQueryStatsCacheSize: '12KB' }, 6007012)
  if (router) await a.command({ enableSharding: 'shop', primaryShard: 'shard0' })
  await items.insertMany(
    Array.from({ length: 12 }, (_, i) => ({ _id: i, x: i % 3, b: 'label-' + i })),
  )
  const distributed = db.collection('partitioned')
  if (router) {
    const ns = 'shop.partitioned'
    await a.command({ shardCollection: ns, key: { x: 1 } })
    await a.command({ split: ns, middle: { x: 0 } })
    await a.command({ moveChunk: ns, find: { x: 2 }, to: 'shard1' })
    await distributed.insertMany(
      Array.from({ length: 30 }, (_, i) => ({ _id: i, x: i - 15, y: i % 3 })),
    )
  }
  await items.createIndex({ x: 1 })
  await db.createCollection('view', { viewOn: 'items' })
  await items.findOne({ x: 1 })
  assert.deepEqual(await list(), [])
  assert.equal((await rate(-1)).was, 0)
  if (router) {
    assert.equal((await distributed.find({ x: 8 }).toArray()).length, 1)
    const page = await distributed
      .find({ x: { $gte: 0 } })
      .skip(2)
      .limit(3)
      .toArray()
    assert.deepEqual(
      page.map((row) => row.x),
      [2, 3, 4],
    )
    assert.equal((await distributed.find({ y: 1 }).batchSize(3).toArray()).length, 10)
    assert.equal(
      (
        await distributed
          .aggregate([{ $match: { y: 0 } }, { $group: { _id: '$y', count: { $sum: 1 } } }])
          .toArray()
      )[0].count,
      10,
    )
  }
  await items.find({ x: 1 }).toArray()
  await items.find({ x: 2 }).toArray()
  await items.findOne({ x: 1 })
  await items.find({ x: 2 }).batchSize(2).toArray()
  const partial = items.find({ b: { $exists: true } }).batchSize(2)
  await partial.next()
  await partial.close()
  await items
    .find({ x: 2 })
    .sort({ b: 1 })
    .hint('x_1')
    .comment('query-statistics')
    .maxTimeMS(4000)
    .toArray()
  await items.find({ x: 2 }).project({ x: 1, _id: 0 }).toArray()
  await items.find({ 'a.b': 42 }).toArray()
  await items.find({ x: 1 }).explain()
  await items.find({}).skip(1).limit(2).toArray()
  await items.aggregate([{ $match: { x: 1 } }]).toArray()
  await items
    .aggregate([{ $match: { x: 2 } }, { $project: { z: '$b', foo: { $add: ['$x', 2] } } }])
    .toArray()
  await items.aggregate([{ $group: { _id: '$x', total: { $sum: 1 } } }]).toArray()
  await items
    .aggregate([{ $lookup: { from: 'other', localField: 'x', foreignField: 'k', as: 'joined' } }])
    .toArray()
  await items.aggregate([{ $out: 'reports' }]).toArray()
  await items
    .aggregate([
      { $merge: { into: 'reports', whenMatched: [{ $set: { internal: 'sensitive' } }] } },
    ])
    .toArray()
  await items.distinct('b')
  await db.command({ count: 'items' })
  await items.updateOne({ x: 1 }, { $set: { price: 3 } })
  await db.collection('nothing').find({}).toArray()
  await db.collection('view').find({ x: 2 }).toArray()
  assert.equal((await rate(0)).was, -1)
  const rows = await list(),
    masked = await list(transform())
  const sorted = (r) => r.sort((x, y) => JSON.stringify(x.key).localeCompare(JSON.stringify(y.key)))
  for (const group of [sorted(rows), sorted(masked)]) {
    for (const { key, keyHash, queryShapeHash, metrics, asOf } of group) {
      const {
        execCount,
        docsReturned,
        keysExamined,
        docsExamined,
        hasSortStage,
        usedDisk,
        firstSeenTimestamp,
        latestSeenTimestamp,
      } = metrics
      assert.ok(firstSeenTimestamp <= latestSeenTimestamp && latestSeenTimestamp <= asOf)
      for (const k of [
        'totalExecMicros',
        'firstResponseExecMicros',
        'workingTimeMillis',
        'readTimeMicros',
        'bytesRead',
      ]) {
        const m = metrics[k]
        assert.ok(
          Number(m.min) >= 0 && Number(m.min) <= Number(m.max) && Number(m.max) <= Number(m.sum),
        )
      }
      results.push({
        key,
        keyHash,
        queryShapeHash,
        execCount,
        docsReturned,
        keysExamined,
        docsExamined,
        hasSortStage,
        usedDisk,
      })
    }
  }
  const explain = await a.command({ explain: agg, verbosity: 'queryPlanner' })
  if (router) {
    assert.equal(explain.splitPipeline, null)
    assert.equal(typeof explain.mongos.host, 'string')
    results.push(explain.mongos.stages)
  } else results.push(explain.stages)
  assert.equal((await size('0MB')).was, '1%')
  await run(agg, 6579000)
  assert.equal((await size('1MB')).was, '0MB')
  assert.deepEqual(await list(), [])
  return results
}
let real, local, client
const directory = await mkdtemp(join(tmpdir(), 'mdb-query-stats-'))
try {
  real = router ? await shardedReference() : await reference({ replicaSet })
  const expected = await exercise(real.client)
  local = router
    ? await shardFixture({ directory })
    : await startServer({ database: 'shop', transactions: replicaSet })
  client = new MongoClient(local.uri, { promoteLongs: false })
  const actual = await exercise(client)
  assert.equal(actual.length, expected.length)
  for (const [i, row] of expected.entries()) assert.deepEqual(actual[i], row)
  console.log(
    actual.length,
    router ? 'router' : replicaSet ? 'replica set' : 'standalone',
    'query statistics comparisons passed',
  )
} finally {
  await client?.close()
  await local?.close()
  await real?.close()
  await rm(directory, { recursive: true, force: true })
}
