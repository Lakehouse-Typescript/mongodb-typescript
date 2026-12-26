import assert from 'node:assert/strict'
import { mkdtemp, rm } from 'node:fs/promises'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
import { setTimeout as wait } from 'node:timers/promises'
import { MongoClient } from 'mongodb'
import { reference } from './reference.mjs'
import { shardedReference } from './sharded-reference.mjs'
import { shardFixture } from './shard-fixture.mjs'
import { startServer } from '../dist/server.js'

const router = process.argv.includes('--sharded')
const ns = 'shop.items'
async function exercise(client, warmups) {
  const db = client.db('shop'),
    a = client.db('admin'),
    items = db.collection('items')
  const results = []
  async function run(cmd, code, where = a) {
    let row
    try {
      const { ok, operationTime, $clusterTime, ...value } = await where.command({
        ...cmd,
        maxTimeMS: 45000,
      })
      assert.equal(ok, 1)
      row = value
    } catch (e) {
      if (!e.code) throw e
      assert.equal(e.code, code, JSON.stringify(cmd) + ' ' + e.message)
      results.push([cmd, e.code, e.codeName])
      return
    }
    assert.equal(code, undefined, JSON.stringify(cmd))
    if (row.keyCharacteristics) {
      const k = row.keyCharacteristics
      // MongoDB selects an arbitrary subset for ties. Compare frequencies
      // and validate the returned values against the source documents.
      if (k.numDistinctValues > 5) {
        for (const { value, frequency } of k.mostCommonValues)
          assert.equal(await items.countDocuments(value), frequency)
        k.mostCommonValues = k.mostCommonValues.map((v) => v.frequency)
      } else
        k.mostCommonValues.sort((x, y) =>
          JSON.stringify(x.value).localeCompare(JSON.stringify(y.value)),
        )
    }
    results.push([cmd, row])
    return row
  }
  const key = { x: 1 },
    cmd = { analyzeShardKey: ns, key, readWriteDistribution: false }
  const configure = { configureQueryAnalyzer: ns, mode: 'full', samplesPerSecond: 50 }
  const off = { configureQueryAnalyzer: ns, mode: 'off' }
  const list = { aggregate: 1, pipeline: [{ $listSampledQueries: { namespace: ns } }], cursor: {} }
  if (router) await a.command({ enableSharding: 'shop', primaryShard: 'shard0' })
  await db.createCollection('plain')
  await db.createCollection('view', { viewOn: 'plain' })
  await db.createCollection('events', { timeseries: { timeField: 'ts' } })
  for (const body of [cmd, configure]) {
    const op = Object.keys(body)[0]
    for (const [name, code] of [
      ['shop.none', 26],
      ['shop.view', 166],
      ['shop.events', 20],
      ['bad', 73],
      ['admin.system', 20],
    ])
      await run({ ...body, [op]: name }, code)
    await run(body, 13, db)
    await run({ ...body, writeConcern: { w: 1 } }, 72)
  }
  await run({ ...cmd, analyzeShardKey: 'shop.plain' }, 20)
  await run({ ...list, pipeline: [{ $listSampledQueries: 1 }] }, 6876000)
  await run({ ...list, pipeline: [{ $listSampledQueries: { namespace: 1 } }] }, 14)
  await run({ ...list, pipeline: [{ $listSampledQueries: { namespace: 'bad' } }] }, 73)
  await run(list, 73, db)
  await items.insertMany(
    Array.from({ length: 1000 }, (_, i) => ({
      _id: i,
      x: i,
      y: i % 5,
      z: 999 - i,
      info: { tier: i % 4 },
    })),
  )
  for (const pattern of [key, { y: 1 }, { 'info.tier': 1 }]) await items.createIndex(pattern)
  await items.createIndex({ z: 1 }, { unique: !router })
  if (router) await a.command({ shardCollection: ns, key })
  for (const [patch, code] of [
    [{ key: 1 }, 14],
    [{ key: {} }, 2],
    [{ key: { x: -1 } }, 2],
    [{ key: { missing: 1 } }, 20],
    [{ keyCharacteristics: false }, 72],
    [{ keyCharacteristics: 1 }, 14],
    [{ sampleRate: 0 }, 2],
    [{ sampleRate: 1.1 }, 2],
    [{ sampleRate: 1, sampleSize: 20 }, 72],
    [{ sampleSize: 4 }, 72],
    [{ sampleSize: '4' }, 14],
  ])
    await run({ ...cmd, ...patch }, code)
  for (const pattern of [key, { _id: 1 }, { y: 1 }, { z: 1 }, { z: 'hashed' }, { 'info.tier': 1 }])
    await run({ ...cmd, key: pattern })
  await run({ analyzeShardKey: ns, key })
  await run({ analyzeShardKey: ns, key: { y: 1 } }, 4952606)
  await run({ analyzeShardKey: ns, key, keyCharacteristics: false })
  for (const [patch, code] of [
    [{ mode: 'other' }, 2],
    [{ samplesPerSecond: 0 }, 72],
    [{ samplesPerSecond: 51 }, 72],
    [{ samplesPerSecond: '1' }, 14],
    [{ mode: 'off' }, 72],
  ])
    await run({ ...configure, ...patch }, code)
  await run({ configureQueryAnalyzer: ns, mode: 'full' }, 72)
  await run(off)
  await run({ ...configure, samplesPerSecond: 2.5 })
  await run(off)
  await run(off)
  await run(configure)
  const samples = () => a.aggregate(list.pipeline).toArray()
  const warm = () => items.findOne({ x: 35 })
  const deadline = Date.now() + 50000
  if (warmups === undefined) {
    while (Date.now() < deadline) {
      await warm()
      await wait(1000)
      if ((await samples()).length) break
    }
    await wait(2200)
    warmups = (await samples()).length
    assert.ok(warmups, 'Reference sampler did not start')
  } else for (let i = 0; i < warmups; i++) await warm()
  await items.findOne({ x: 412 })
  await items.findOne({ x: { $lt: 239 } })
  await items.findOne({ x: { $gte: 321, $lt: 325 } })
  await items.findOne({ x: { $in: [12, 503, 891] } })
  await items.aggregate([{ $match: { x: 524 } }, { $count: 'n' }]).toArray()
  await items.distinct('y', { x: 224 })
  await db.command({ count: 'items', query: { y: 2 } })
  await items.bulkWrite([
    { updateOne: { filter: { x: 12 }, update: { $set: { z: 987 }, $inc: { y: 2 } } } },
    { updateOne: { filter: { x: 13 }, update: [{ $set: { z: 1986 } }] } },
    { updateOne: { filter: { x: 1800 }, update: { $inc: { z: 1 } } } },
  ])
  await items.deleteMany({ y: 25 })
  await items.findOneAndUpdate({ x: 85 }, { $inc: { z: 1000 } })
  let rows = await samples()
  while (rows.length < warmups + 12 && Date.now() < deadline) {
    await wait(250)
    rows = await samples()
  }
  assert.equal(rows.length, warmups + 12, 'Sample count')
  await run(off)
  const uuid = (await db.listCollections({ name: 'items' }).next()).info.uuid
  const observed = rows
    .map(({ _id, ns: source, collectionUuid, cmdName, cmd, expireAt }) => {
      assert.equal(ns, source)
      assert.deepEqual(collectionUuid, uuid)
      assert.ok(expireAt instanceof Date && expireAt > Date.now())
      const statement = cmd.updates?.[0] ?? cmd.deletes?.[0] ?? cmd
      if (statement.sampleId) {
        assert.deepEqual(statement.sampleId, _id)
        delete statement.sampleId
      }
      return { cmdName, cmd }
    })
    .sort((a, b) => JSON.stringify(a).localeCompare(JSON.stringify(b)))
  results.push(...observed)
  await run({ analyzeShardKey: ns, key, keyCharacteristics: false })
  await run({ analyzeShardKey: ns, key: { z: 1 }, keyCharacteristics: false })
  return { results, warmups }
}
let real, local, client
const directory = await mkdtemp(join(tmpdir(), 'mdb-ana-compare-'))
try {
  real = router ? await shardedReference() : await reference({ replicaSet: true })
  const nodes = router ? [real.client, real.config[0], ...real.shards.flat()] : [real.client]
  for (const node of nodes) {
    for (const k of [
      'queryAnalysisSamplerConfigurationRefreshSecs',
      'queryAnalysisWriterIntervalSecs',
    ]) {
      if (router && node === real.client && k === 'queryAnalysisWriterIntervalSecs') continue
      await node.db('admin').command({ setParameter: 1, [k]: 1 })
    }
  }
  const expected = await exercise(real.client)
  local = router
    ? await shardFixture({ directory })
    : await startServer({ database: 'shop', transactions: true })
  client = new MongoClient(local.uri, { promoteLongs: false })
  const actual = await exercise(client, expected.warmups)
  assert.deepEqual(actual, expected)
  console.log(
    actual.results.length,
    router ? 'router' : 'replica set',
    'shard analysis comparisons passed',
  )
} finally {
  await client?.close()
  await local?.close()
  await real?.close()
  await rm(directory, { recursive: true, force: true })
}
