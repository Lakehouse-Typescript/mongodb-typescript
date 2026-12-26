import assert from 'node:assert/strict'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { test } from 'node:test'
import { MongoClient } from 'mongodb'
import { MongoDB, EmbeddedClient } from '../dist/index.js'
import { startServer } from '../dist/server.js'

const filter = { p: 1, q: 1 },
  ns = { db: 'alpha', coll: 'source' }
const find = { find: 'source', filter, $db: 'alpha' }
const agg = { aggregate: 'source', pipeline: [{ $match: filter }], $db: 'alpha' }
const distinct = { distinct: 'source', query: filter, key: 'r', $db: 'alpha' }
const hash = '8C363FD5174A245ECBB9ED6F6C906C3586C22F04EF9C5582FFD28A6C19C6B4FA'
const hints = (...allowedIndexes) => ({ indexHints: { ns, allowedIndexes } })
function memory() {
  return MongoDB.memory({ databaseName: 'alpha' })
}
async function fixture(db) {
  const c = db.collection('source')
  await c.insertMany(
    Array.from({ length: 300 }, (_, i) => ({ _id: i, p: i % 3, q: i % 15, r: i % 2 })),
  )
  await c.createIndex({ p: 1 })
  await c.createIndex({ q: 1 })
  return c
}
test('query settings merge by typed shape, retain the latest example and detach returned documents', async () => {
  const db = memory(),
    c = await fixture(db)
  const before = c.find({ p: 2, q: 2 })
  const res = await db.setQuerySettings(find, { ...hints('p_1'), comment: { ticket: 49 } })
  assert.equal(res.queryShapeHash, hash)
  res.settings.indexHints[0].allowedIndexes.length = 0
  res.representativeQuery.filter.p = 0
  const settings = await db.querySettings({ showDebugQueryShape: true }).next()
  assert.deepEqual(settings.settings.indexHints, [hints('p_1').indexHints])
  assert.deepEqual(settings.representativeQuery, find)
  assert.deepEqual(settings.debugQueryShape, {
    cmdNs: ns,
    command: 'find',
    filter: { $and: [{ p: { $eq: '?number' } }, { q: { $eq: '?number' } }] },
  })
  assert.equal((await before.explain()).indexName, 'p_1')
  assert.equal(
    (await c.find(filter).hint('missing').explain('executionStats')).planCacheKey,
    '5D17D112',
  )
  const second = { ...find, filter: { p: 7, q: 8 } }
  await db.setQuerySettings(second, { reject: true })
  await assert.rejects(before.toArray(), { code: 411 })
  await assert.rejects(c.find({ $and: [{ p: 1 }, { q: 1 }] }).toArray(), { code: 411 })
  assert.equal((await c.find({ q: 1, p: 1 }).toArray()).length, 20)
  assert.equal((await c.find({ p: '1', q: 1 }).toArray()).length, 0)
  assert.equal((await c.find(filter).limit(2).toArray()).length, 2)
  const plan = await c.find(filter).explain('executionStats')
  assert.equal(plan.queryShapeHash, hash)
  assert.equal(plan.querySettings.reject, true)
  const updated = await db.setQuerySettings(hash.toLowerCase(), { reject: false })
  assert.deepEqual(updated.representativeQuery, second)
  assert.deepEqual(updated.settings.comment, { ticket: 49 })
  assert.equal(updated.settings.reject, undefined)
  await db.removeQuerySettings(find)
  assert.equal(await db.querySettings().next(), null)
  assert.equal((await c.find(filter).explain()).indexName, 'q_1')
})
test('aggregate, distinct and find are isolated, including hash-only settings and sessions', async () => {
  const db = memory(),
    c = await fixture(db)
  await db.setQuerySettings(hash, { reject: true })
  assert.equal(
    (await db.querySettings({ showDebugQueryShape: true }).next()).debugQueryShape,
    undefined,
  )
  await assert.rejects(c.find(filter).next(), { code: 411 })
  assert.equal((await c.aggregate(agg.pipeline).toArray()).length, 20)
  assert.deepEqual((await c.distinct('r', filter)).sort(), [0, 1])
  await db.setQuerySettings(agg, hints({ $natural: -1 }))
  assert.equal((await c.aggregate(agg.pipeline).next())._id, 286)
  await db.setQuerySettings(distinct, hints({ p: 1 }))
  assert.equal((await c.explainDistinct('r', filter)).indexName, 'p_1')
  await db.setQuerySettings(agg, { reject: true })
  await db.setQuerySettings(distinct, { reject: true })
  await assert.rejects(c.distinct('r', filter), { code: 411 })
  await assert.rejects(c.aggregate(agg.pipeline).toArray(), { code: 411 })
  assert.equal((await c.aggregate(agg.pipeline).explain('queryPlanner')).querySettings.reject, true)
  assert.equal(
    (
      await db
        .aggregate([
          { $querySettings: {} },
          { $match: { 'settings.reject': true } },
          { $count: 'n' },
        ])
        .next()
    ).n,
    3,
  )
  const s = db.startSession()
  await assert.rejects(s.collection('source').find(filter).next(), { code: 411 })
  await s.endSession()
  await db.transaction(async (tx) => {
    await assert.rejects(tx.collection('source').find(filter).next(), { code: 411 })
    await assert.rejects(tx.setQuerySettings(find, hints('p_1')), { code: 263 })
    await assert.rejects(tx.querySettings().toArray(), { code: 263 })
  })
  await db.removeQuerySettings(hash)
  assert.equal((await c.find(filter).toArray()).length, 20)
})
test('settings partition cached plans and fall back when allowed indexes are unavailable', async () => {
  const db = memory(),
    c = await fixture(db)
  const warm = async () => {
    for (let i = 0; i < 2; i++) await c.find(filter).toArray()
  }
  await warm()
  await db.setQuerySettings(find, hints('q_1', 'p_1'))
  await warm()
  const plans = await c.planCacheStats().toArray()
  assert.deepEqual(plans.map((p) => p.planCacheKey).sort(), ['2F319596', '623A1017'])
  await db.setQuerySettings(find, hints('missing'))
  assert.equal((await c.find(filter).explain()).indexName, 'q_1')
  await db.setQuerySettings(find, hints('p_1'))
  await c.planCacheSetFilter({ query: filter, indexes: ['q_1'] })
  const plan = await c.find(filter).explain('executionStats')
  assert.equal(plan.indexName, 'p_1')
  assert.equal(plan.indexFilterSet, false)
  await c.dropIndex('p_1')
  assert.equal((await c.find(filter).toArray()).length, 20)
  await db.removeQuerySettings(find)
  assert.equal((await c.find(filter).explain('executionStats')).indexFilterSet, true)
})
test('foreign index settings drive both equality and classic lookup execution', async () => {
  const db = memory(),
    c = await fixture(db),
    foreign = db.collection('foreign')
  await foreign.insertMany([
    { _id: 1, v: 1 },
    { _id: 2, v: 1 },
  ])
  await foreign.createIndex({ v: 1 })
  await foreign.createIndex({ v: 1, _id: -1 })
  const pipeline = [
    ...agg.pipeline,
    { $lookup: { from: 'foreign', localField: 'p', foreignField: 'v', as: 'items' } },
  ]
  for (const queryFramework of ['classic', 'sbe']) {
    await db.setQuerySettings(
      { ...agg, pipeline },
      {
        queryFramework,
        indexHints: [
          { ns: { db: 'alpha', coll: 'foreign' }, allowedIndexes: ['v_1__id_-1'] },
          hints('p_1').indexHints,
        ],
      },
    )
    assert.deepEqual(
      (await c.aggregate(pipeline).next()).items.map((d) => d._id),
      [2, 1],
    )
    const plan = await c.aggregate(pipeline).explain('executionStats')
    if (queryFramework === 'classic')
      assert.deepEqual(plan.lookupStats[0].indexesUsed, ['v_1__id_-1'])
    else assert.equal(plan.indexName, 'v_1__id_-1')
  }
})
for (const incremental of [false, { checkpointInterval: 4 }])
  for (const shared of [false, true])
    test(
      'settings survive publication, ordinary writes and removal, shared=' +
        shared +
        ' incremental=' +
        !!incremental,
      async (t) => {
        const dir = await mkdtemp(join(tmpdir(), 'mdb-settings-'))
        t.after(() => rm(dir, { force: true, recursive: true }))
        const path = join(dir, 'test')
        const open = async () => {
          const owner = shared
            ? await EmbeddedClient.open({ path, incremental })
            : await MongoDB.open({ path, incremental, databaseName: 'alpha' })
          const db = shared ? owner.db('alpha') : owner
          return { db, control: shared ? owner.db('admin') : db, owner }
        }
        const one = await open()
        const c = await fixture(one.db)
        const token = c.watch().resumeToken
        await Promise.all([
          one.control.setQuerySettings(find, { reject: true }),
          one.db.setQuerySettings(agg, hints('p_1')),
        ])
        assert.deepEqual(c.watch().resumeToken, token)
        await c.insertOne({ _id: 901, p: 2, q: 2 })
        await one.owner.close()
        const two = await open()
        assert.equal((await two.control.querySettings().toArray()).length, 2)
        await assert.rejects(two.db.collection('source').find(filter).next(), { code: 411 })
        if (shared)
          assert.equal(
            (await two.owner.db('other').collection('source').find(filter).toArray()).length,
            0,
          )
        await two.control.removeQuerySettings(find)
        await two.db.removeQuerySettings(agg)
        await two.db.collection('source').insertOne({ _id: 902, p: 1, q: 1 })
        await two.owner.close()
        const three = await open()
        assert.equal((await three.db.querySettings().toArray()).length, 0)
        assert.equal((await three.db.collection('source').find(filter).toArray()).length, 21)
        await three.owner.close()
      },
    )
test('a failed settings commit leaves the previous policy visible and the queue usable', async () => {
  let fail = false,
    bytes
  const db = await MongoDB.open({
    databaseName: 'alpha',
    storage: {
      load: async () => bytes,
      save: async (data) => {
        if (fail) throw Error('publication failed')
        bytes = data
      },
    },
  })
  const c = await fixture(db)
  await db.setQuerySettings(find, { reject: true })
  fail = true
  await assert.rejects(db.removeQuerySettings(hash), /publication failed/)
  await assert.rejects(c.find(filter).next(), { code: 411 })
  fail = false
  await db.removeQuerySettings(hash)
  assert.equal((await c.find(filter).toArray()).length, 20)
  await db.close()
})
test('driver settings use the mounted namespace and support batched administrative listing', async (t) => {
  const db = memory(),
    server = await startServer({ db, database: 'alpha', transactions: true })
  const client = new MongoClient(server.uri)
  t.after(async () => {
    await client.close()
    await server.close()
    await db.close()
  })
  const admin = client.db('admin')
  const c = await fixture(db)
  for (const target of [find, agg, distinct])
    await admin.command({ setQuerySettings: target, settings: { reject: true } })
  const list = admin.aggregate(
    [{ $querySettings: { showDebugQueryShape: true } }, { $sort: { queryShapeHash: 1 } }],
    { batchSize: 1 },
  )
  assert.equal((await list.toArray()).length, 3)
  await assert.rejects(c.find(filter).next(), { code: 411 })
  await assert.rejects(client.db('alpha').collection('source').find(filter).next(), {
    code: 411,
    codeName: 'QueryRejectedBySettings',
  })
  await db.removeQuerySettings(hash)
  assert.equal((await client.db('alpha').collection('source').find(filter).toArray()).length, 20)
})
test('collectionless settings apply after queued updates and keep inspection available', async () => {
  const db = memory()
  const pipeline = [{ $documents: [{ a: 1 }] }]
  const pending = db.setQuerySettings({ aggregate: 1, pipeline, $db: 'alpha' }, { reject: true })
  const blocked = assert.rejects(db.aggregate([{ $documents: [{ b: 2 }, { b: 3 }] }]).toArray(), {
    code: 411,
  })
  const [record] = await Promise.all([pending, blocked])
  assert.equal(
    record.queryShapeHash,
    '31919DB05C8B45B94D3845A9BE1E77D5345F23ADAF878E1CB5A17328A1B26384',
  )
  assert.equal((await db.querySettings().next()).queryShapeHash, record.queryShapeHash)
  assert.deepEqual(await db.aggregate([{ $documents: [] }]).toArray(), [])
  await db.removeQuerySettings(record.queryShapeHash)
  assert.deepEqual(await db.aggregate(pipeline).toArray(), [{ a: 1 }])
})
test('equivalent bit positions, text searches and expanded aggregation stages use the same policies', async () => {
  const db = memory(),
    c = await fixture(db)
  await db.setQuerySettings({ ...find, filter: { p: { $bitsAnySet: 3 } } }, { reject: true })
  await assert.rejects(c.find({ p: { $bitsAnySet: [3, 4, 5] } }).next(), { code: 411 })
  assert.equal(await c.find({ p: { $bitsAnySet: [] } }).next(), null)
  await db.setQuerySettings({ ...find, filter: { p: { $all: [] } } }, { reject: true })
  assert.equal((await c.find({}).toArray()).length, 300)
  await db.setQuerySettings({ ...find, filter: { $text: { $search: 'sample' } } }, { reject: true })
  await assert.rejects(c.find({ $text: { $search: 'other', $language: 'english' } }).next(), {
    code: 411,
  })
  await db.setQuerySettings({ ...agg, pipeline: [{ $sortByCount: '$p' }] }, { reject: true })
  await assert.rejects(
    c
      .aggregate([{ $group: { count: { $count: {} }, _id: '$p' } }, { $sort: { count: -1 } }])
      .next(),
    { code: 411 },
  )
  await db.close()
})
