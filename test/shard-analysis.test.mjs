import assert from 'node:assert/strict'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { test } from 'node:test'
import { MongoClient } from 'mongodb'
import { MongoDB, EmbeddedClient } from '../dist/index.js'
import { startServer } from '../dist/server.js'

const ns = 'shop.items',
  enable = { mode: 'full', samplesPerSecond: 50 },
  off = { mode: 'off' }
const stats = { readWriteDistribution: false }
const dbFor = () => MongoDB.memory({ databaseName: 'shop' })
const list = { $listSampledQueries: { namespace: ns } }
async function populate(db, n = 1000) {
  const items = db.collection('items')
  await items.insertMany(
    Array.from({ length: n }, (_, i) => ({ _id: i, x: i, z: 999 - i, nested: { y: i % 5 } })),
  )
  await items.createIndex({ x: 1 })
  await items.createIndex({ 'nested.y': 1 })
  await items.createIndex({ z: 1 }, { unique: true })
  return items
}

test('key metrics use the index order, ascending and descending correlation and BSON sizes', async () => {
  const db = dbFor(),
    items = await populate(db)
  const result = async (key) => (await db.analyzeShardKey('items', key, stats)).keyCharacteristics
  const x = await result({ x: 1 }),
    z = await result({ z: 1 })
  assert.equal(x.isUnique, false)
  assert.equal(z.isUnique, true)
  assert.deepEqual(x.monotonicity, { type: 'monotonic', recordIdCorrelationCoefficient: 1 })
  assert.deepEqual(z.monotonicity, { type: 'monotonic', recordIdCorrelationCoefficient: -1 })
  assert.equal(x.numDocsTotal, 1000)
  assert.equal(x.numDocsSampled, 1000)
  assert.equal(x.numDistinctValues, 1000)
  assert.equal(x.avgDocSizeBytes, (await items.stats()).avgObjSize)
  const repeated = await result({ 'nested.y': 1 })
  assert.equal(repeated.numDistinctValues, 5)
  assert.deepEqual(repeated.monotonicity, {
    type: 'not monotonic',
    recordIdCorrelationCoefficient: 0.2047952048,
  })
  assert.deepEqual(
    repeated.mostCommonValues.map((v) => v.frequency),
    [200, 200, 200, 200, 200],
  )
  assert.equal((await result({ z: 'hashed' })).monotonicity.recordIdCorrelationCoefficient, 0)
  assert.equal((await result({ _id: 1 })).isUnique, true)
  await assert.rejects(db.analyzeShardKey('items', { missing: 1 }, stats), { code: 20 })
  await assert.rejects(db.analyzeShardKey('items', { 'nested.y': 1 }), { code: 4952606 })
  await assert.rejects(db.analyzeShardKey('items', { x: 1 }, { ...stats, sampleSize: 4 }), {
    code: 72,
  })
  await assert.rejects(
    db.analyzeShardKey('items', { x: 1 }, { ...stats, sampleSize: 50, sampleRate: 1 }),
    { code: 72 },
  )
  const empty = await db.analyzeShardKey('items', { x: 1 }, { keyCharacteristics: false })
  assert.deepEqual(empty, {
    readDistribution: { sampleSize: { total: 0, find: 0, aggregate: 0, count: 0, distinct: 0 } },
    writeDistribution: { sampleSize: { total: 0, update: 0, delete: 0, findAndModify: 0 } },
  })
  await db.close()
})
test('sampled operations classify scatter, range and point targeting and retain detached commands', async () => {
  const db = dbFor(),
    items = await populate(db)
  const token = items.watch().resumeToken
  assert.deepEqual(await db.configureQueryAnalyzer('items', enable), { newConfiguration: enable })
  const filter = { x: 105 }
  await items.findOne(filter)
  filter.x = -10
  await items
    .find({ x: { $gte: 235, $lt: 630 } })
    .limit(1)
    .toArray()
  await items.aggregate([{ $match: { 'nested.y': 2 } }, { $limit: 1 }]).toArray()
  await items.distinct('z', { x: 23 })
  assert.deepEqual(items.watch().resumeToken, token)
  await items.updateOne({ x: 12 }, { $set: { x: 1010 } })
  await items.updateMany({ z: 2000 }, { $inc: { x: 2 } })
  await items.deleteOne({ 'nested.y': 42 })
  await items.findOneAndUpdate({ x: 222 }, { $inc: { z: 2000 } })
  assert.deepEqual(await db.configureQueryAnalyzer('items', off), {
    newConfiguration: off,
    oldConfiguration: enable,
  })
  await items.findOne({ x: 51 })
  const rows = await db.listSampledQueries({ namespace: ns }).toArray()
  assert.equal(rows.length, 8)
  assert.deepEqual(rows[0].cmd.filter, { x: 105 })
  rows[0].cmd.filter.x = -1
  const found = await db.listSampledQueries({ namespace: ns }).next()
  assert.equal(found.cmd.filter.x, 105)
  assert.ok(found.expireAt > Date.now() + 6 * 86400000)
  assert.deepEqual(await db.listSampledQueries({ namespace: 'shop.other' }).toArray(), [])
  const { readDistribution: r, writeDistribution: w } = await db.analyzeShardKey('items', { x: 1 })
  assert.deepEqual(r.sampleSize, { total: 4, find: 2, aggregate: 1, count: 0, distinct: 1 })
  assert.equal(r.percentageOfSingleShardReads, 50)
  assert.equal(r.percentageOfMultiShardReads, 25)
  assert.equal(r.percentageOfScatterGatherReads, 25)
  assert.equal(r.numReadsByRange.length, 100)
  assert.deepEqual(w.sampleSize, { total: 4, update: 2, delete: 1, findAndModify: 1 })
  assert.equal(w.percentageOfShardKeyUpdates, 25)
  assert.equal(w.percentageOfSingleWritesWithoutShardKey, 25)
  assert.equal(w.percentageOfMultiWritesWithoutShardKey, 25)
  assert.equal(
    w.numWritesByRange.reduce((a, b) => a + b),
    202,
  )
  await db.close()
})
test('sampled key updates use actual changes for each statement and replacement', async (t) => {
  const db = dbFor(),
    items = await populate(db)
  t.after(() => db.close())
  await db.configureQueryAnalyzer('items', enable)
  const inc = { $inc: { x: 2000 } }
  await items.bulkWrite([
    { updateOne: { filter: { _id: 3 }, update: { $set: { x: 3, extra: 1 } } } },
    { updateOne: { filter: { _id: 4 }, update: inc } },
    { updateOne: { filter: { _id: -4 }, update: inc } },
    { updateOne: { filter: { _id: 5 }, update: [{ $set: { x: 2005 } }] } },
  ])
  await items.replaceOne({ _id: 1 }, { z: 998 })
  await items.findOneAndReplace({ _id: 2 }, { x: 2, z: 997 })
  await items.findOneAndUpdate({ _id: 6 }, { $set: { x: 6, extra: 1 } })
  await items.updateMany({ _id: { $in: [7, 8] } }, { $inc: { x: 2000 } })
  const { writeDistribution: w } = await db.analyzeShardKey('items', { x: 1 })
  assert.deepEqual(w.sampleSize, { total: 8, update: 6, delete: 0, findAndModify: 2 })
  assert.equal(w.percentageOfShardKeyUpdates, 50)
})
test('narrow ranges and partial bulk successes retain their targeting and statement options', async (t) => {
  const db = dbFor(),
    items = await populate(db)
  t.after(() => db.close())
  await db.configureQueryAnalyzer('items', enable)
  await items.findOne({ x: { $gte: 321, $lt: 325 } })
  for (const ordered of [true, false]) {
    await assert.rejects(
      items.bulkWrite(
        [
          { updateOne: { filter: { x: 3 }, update: { $set: { foo: 2 } }, hint: 'x_1' } },
          { updateOne: { filter: { x: 4 }, update: { $set: { _id: 8 } } } },
          { updateOne: { filter: { x: 6 }, update: { $set: { foo: 3 } } } },
        ],
        { ordered },
      ),
      { code: 66 },
    )
  }
  const rows = await db.listSampledQueries().toArray()
  assert.deepEqual(
    rows.slice(1).map((r) => r.cmd.updates[0].q.x),
    [3, 3, 6],
  )
  assert.equal(rows[1].cmd.updates[0].hint, 'x_1')
  assert.equal(rows[2].cmd.ordered, false)
  const { readDistribution: r, writeDistribution: w } = await db.analyzeShardKey('items', { x: 1 })
  assert.equal(r.percentageOfMultiShardReads, 100)
  assert.equal(r.numReadsByRange.filter(Boolean).length, 1)
  assert.equal(w.percentageOfSingleShardWrites, 100)
  assert.equal(w.percentageOfShardKeyUpdates, 0)
})
for (const shared of [false, true])
  for (const incremental of [false, { checkpointInterval: 3 }])
    test(
      'samples and analyzer identity survive restart and collection replacement shared=' +
        shared +
        ' incremental=' +
        !!incremental,
      async (t) => {
        const dir = await mkdtemp(join(tmpdir(), 'query-analysis-'))
        t.after(() => rm(dir, { force: true, recursive: true }))
        async function open() {
          const path = join(dir, 'store')
          const owner = shared
            ? await EmbeddedClient.open({ path, incremental })
            : await MongoDB.open({ databaseName: 'shop', path, incremental })
          const db = shared ? owner.db('shop') : owner
          return { owner, db, items: db.collection('items') }
        }
        let s = await open()
        await s.items.insertOne({ _id: 1, x: 5 })
        await s.db.configureQueryAnalyzer('items', enable)
        await s.items.findOne({ x: 5 })
        await s.items.insertOne({ _id: 2, x: 9 })
        await s.owner.close()
        s = await open()
        await s.items.updateOne({ x: 5 }, { $set: { y: 6 } })
        const samples = await s.db.listSampledQueries().toArray()
        assert.deepEqual(
          samples.map((x) => x.cmdName),
          ['find', 'update'],
        )
        assert.deepEqual(samples[0].collectionUuid, samples[1].collectionUuid)
        await s.items.drop()
        await s.items.insertOne({ _id: 3, x: 5 })
        await s.items.findOne({ x: 5 })
        assert.equal((await s.db.listSampledQueries().toArray()).length, 2)
        assert.deepEqual(await s.db.configureQueryAnalyzer('items', enable), {
          newConfiguration: enable,
        })
        await s.items.findOne({ x: 5 })
        await s.owner.close()
        s = await open()
        const rows = await s.db.listSampledQueries().toArray()
        assert.equal(rows.length, 3)
        assert.notDeepEqual(rows[0].collectionUuid, rows[2].collectionUuid)
        await s.owner.close()
      },
    )
test('replica set roles separate query inspection, sampling and document reads', async (t) => {
  const pwd = 'analysis-password'
  const svc = await startServer({
    database: 'shop',
    transactions: true,
    auth: {
      users: [
        { user: 'root', pwd, roles: ['root'] },
        { user: 'rd', pwd, db: 'shop', roles: ['read'] },
        { user: 'view', pwd, roles: ['clusterMonitor'] },
        { user: 'manage', pwd, roles: ['clusterManager'] },
      ],
    },
  })
  t.after(() => svc.close())
  const client = (user) => {
    const c = new MongoClient(svc.uri, {
      auth: { username: user, password: pwd },
      authSource: user === 'rd' ? 'shop' : 'admin',
    })
    t.after(() => c.close())
    return c
  }
  const root = client('root'),
    rd = client('rd'),
    monitor = client('view'),
    mgr = client('manage')
  await populate(root.db('shop'), 12)
  const configure = { configureQueryAnalyzer: ns, ...enable },
    analyze = { analyzeShardKey: ns, key: { x: 1 }, ...stats }
  for (const body of [configure, analyze]) {
    await assert.rejects(rd.db('admin').command(body), { code: 13 })
    await assert.rejects(monitor.db('admin').command(body), { code: 13 })
    await mgr.db('admin').command(body)
  }
  await rd.db('shop').collection('items').findOne({ x: 3 })
  for (const c of [rd, mgr])
    await assert.rejects(c.db('admin').aggregate([list]).toArray(), { code: 13 })
  const rows = await monitor
    .db('admin')
    .aggregate([list, { $project: { cmdName: 1, _id: 0 } }])
    .toArray()
  assert.deepEqual(rows, [{ cmdName: 'find' }])
  assert.equal(
    (await root.db('config').collection('queryAnalyzers').findOne({ _id: ns })).mode,
    'full',
  )
  assert.equal(await root.db('config').collection('sampledQueries').countDocuments({ ns }), 1)
})
test('standalone wire clients receive the deployment error for query analysis', async (t) => {
  const server = await startServer({ database: 'shop' })
  const client = new MongoClient(server.uri)
  t.after(async () => {
    await client.close()
    await server.close()
  })
  for (const body of [
    { analyzeShardKey: ns, key: { x: 1 } },
    { configureQueryAnalyzer: ns, ...enable },
    { aggregate: 1, pipeline: [list], cursor: {} },
  ])
    await assert.rejects(client.db('admin').command(body), { code: 20 })
})

test('embedded and standalone pipelines validate distribution arguments before deployment', async (t) => {
  const db = dbFor()
  const server = await startServer({ database: 'shop' })
  const client = new MongoClient(server.uri)
  t.after(async () => {
    await client.close()
    await server.close()
    await db.close()
  })
  for (const source of [
    db,
    db.collection('items'),
    client.db('admin'),
    client.db('shop').collection('items'),
  ]) {
    await assert.rejects(source.aggregate([{ $shardedDataDistribution: {} }]).next(), {
      code: 6789101,
    })
    await assert.rejects(source.aggregate([{ $shardedDataDistribution: 1 }]).next(), {
      code: 6789100,
    })
  }
})
