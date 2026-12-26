import assert from 'node:assert/strict'
import { test } from 'node:test'
import { MongoClient } from 'mongodb'
import { MongoDB } from '../dist/index.js'
import { startServer } from '../dist/server.js'

const match = { $match: { team: 1 } }
const sort = { $sort: { rank: -1 } }
const projection = { _id: 0, team: 1, rank: 1 }
const fixture = async (t) => {
  const db = MongoDB.memory()
  t.after(() => db.close())
  const source = db.collection('source')
  await source.insertMany(
    Array.from({ length: 30 }, (_, i) => ({
      _id: i,
      team: i % 3,
      rank: i,
      denom: i === 3 ? 0 : 1,
      tags: [i, i + 1],
    })),
  )
  await source.createIndex({ team: 1, rank: -1 })
  const active = await db.createCollection('active', { viewOn: 'source', pipeline: [match] })
  const top = await db.createCollection('top', {
    viewOn: 'active',
    pipeline: [sort, { $limit: 3 }],
  })
  return { db, source, active, top }
}
test('nested view filters and caller pages share one covered scan', async (t) => {
  const { db, active, source } = await fixture(t)
  const ranked = await db.createCollection('ranked', {
    viewOn: 'active',
    pipeline: [{ $project: projection }],
  })
  const query = () =>
    ranked
      .find({ rank: { $gte: 10 } })
      .skip(2)
      .limit(3)
  const usage = async () =>
    Number(
      (await source.aggregate([{ $indexStats: {} }, { $match: { name: 'team_1_rank_-1' } }]).next())
        .accesses.ops,
    )
  const before = await usage()
  const plan = await query().explain('executionStats')
  assert.equal(await usage(), before)
  assert.equal(plan.view.source, 'source')
  assert.equal(plan.indexName, 'team_1_rank_-1')
  assert.equal(plan.totalDocsExamined, 0)
  assert.equal(plan.totalKeysExamined, 5)
  assert.deepEqual(
    await query().toArray(),
    [22, 19, 16].map((rank) => ({ team: 1, rank })),
  )
  assert.equal(await usage(), before + 1)
  assert.equal(await active.estimatedDocumentCount(), 10)
  assert.equal(await usage(), before + 2)
  assert.deepEqual(
    await active
      .aggregate([
        { $match: { rank: { $gte: 10 } } },
        { $skip: 2 },
        { $limit: 3 },
        { $project: projection },
      ])
      .toArray(),
    await query().toArray(),
  )
})
test('a view limit is a barrier to later filters, sorts and counts', async (t) => {
  const { top } = await fixture(t)
  assert.equal(await top.findOne({ rank: 1 }), null)
  assert.deepEqual(
    (await top.find().sort({ rank: 1 }).toArray()).map((r) => r.rank),
    [22, 25, 28],
  )
  assert.deepEqual(
    (await top.find().skip(1).limit(10).toArray()).map((r) => r.rank),
    [25, 22],
  )
  assert.equal(await top.count({ rank: { $gte: 25 } }, { skip: 1 }), 1)
  assert.equal(await top.countDocuments({ rank: { $lte: 5 } }), 0)
  assert.equal(await top.countDocuments(), 3)
  assert.equal(await top.estimatedDocumentCount(), 3)
  assert.deepEqual(await top.distinct('rank'), [22, 25, 28])
  const count = await top.explainCount()
  assert.equal(count.totalDocsExamined, 0)
  assert.equal(count.totalKeysExamined, 3)
})
test('independent predicates and limits run before calculated fields', async (t) => {
  const { db } = await fixture(t)
  const v = await db.createCollection('calculated', {
    viewOn: 'source',
    pipeline: [{ $set: { alias: '$team', ratio: { $divide: [1, '$denom'] } } }],
  })
  assert.equal((await v.find({ alias: 1 }).toArray()).length, 10)
  assert.equal((await v.find({ alias: 1 }).explain('executionStats')).indexName, 'team_1_rank_-1')
  assert.deepEqual(
    (await v.find().limit(2).toArray()).map((r) => r._id),
    [0, 1],
  )
  await v.find().explain('queryPlanner')
  await assert.rejects(v.find().toArray(), { code: 2 })
  await assert.rejects(v.find({ ratio: 1 }).toArray(), { code: 2 })
})
test('view find projections follow aggregation rules and validate hints', async (t) => {
  const { active } = await fixture(t)
  await assert.rejects(active.find({ tags: 1 }).project({ 'tags.$': 1 }).next(), { code: 31324 })
  await assert.rejects(
    active
      .find()
      .project({ tags: { $elemMatch: { $gt: 0 } } })
      .next(),
    { code: 168 },
  )
  await assert.rejects(
    active
      .find()
      .project({ tags: { $slice: 1 } })
      .next(),
    { code: 28667 },
  )
  await assert.rejects(active.find().hint('missing').next(), { code: 2 })
  await assert.rejects(active.find().showRecordId().next(), { code: 168 })
  await assert.rejects(active.find().collation({ locale: 'en' }).next(), { code: 167 })
  const natural = await active.find().hint({ $natural: 1 }).limit(2).toArray()
  assert.deepEqual(
    natural.map((r) => r.rank),
    [1, 4],
  )
})
test('view collation, multikey indexes and command variables follow the source scan', async (t) => {
  const { db, source } = await fixture(t)
  const collation = { locale: 'en', strength: 2 }
  await source.insertOne({ _id: 31, tags: ['Blue', 'BLUE'] })
  await source.createIndex({ tags: 1 }, { collation })
  const v = await db.createCollection('byTag', { viewOn: 'source', collation })
  const cursor = () =>
    v.find({ tags: 'blue' }, { let: { label: 'one' } }).project({ label: '$$label' })
  assert.deepEqual(await cursor().toArray(), [{ _id: 31, label: 'one' }])
  assert.equal((await cursor().explain('executionStats')).indexName, 'tags_1')
  assert.deepEqual(await v.aggregate([{ $match: { tags: 'blue' } }, { $count: 'n' }]).toArray(), [
    { n: 1 },
  ])
})
test('unwound views report the rows pulled from the scan for a page', async (t) => {
  const { db } = await fixture(t)
  const v = await db.createCollection('tags', {
    viewOn: 'source',
    pipeline: [{ $unwind: '$tags' }],
  })
  const cursor = () => v.find({ team: 1 }).sort({ rank: -1 }).skip(1).limit(2)
  assert.deepEqual(
    (await cursor().toArray()).map((r) => r.tags),
    [29, 25],
  )
  const plan = await cursor().explain('executionStats')
  assert.equal(plan.view.pipeline.nReturned, 2)
  assert.equal(plan.view.pipeline.executorReturned, 10)
  assert.deepEqual(
    plan.view.pipeline.stages.map((s) => s.nReturned),
    [3, 2, 2],
  )
})
test('embedded view iterators retain their snapshot and rewind against current state', async (t) => {
  const { source, active } = await fixture(t)
  const cursor = active.find().project(projection)
  assert.equal((await cursor.next()).rank, 28)
  await source.insertOne({ _id: 31, rank: 27, team: 1 })
  assert.equal((await cursor.next()).rank, 25)
  cursor.rewind()
  assert.deepEqual(
    (await cursor.toArray()).slice(0, 2).map((r) => r.rank),
    [28, 27],
  )
})
test('driver view reads resume an index and retain its identity across batches', async (t) => {
  const server = await startServer(),
    client = new MongoClient(server.uri)
  t.after(async () => {
    await client.close()
    await server.close()
  })
  const db = client.db(),
    source = db.collection('source')
  await source.insertMany([
    { team: 1, rank: 1 },
    { team: 1, rank: 3 },
    { team: 1, rank: 7 },
  ])
  await source.createIndex({ team: 1, rank: -1 })
  const view = await db.createCollection('active', { viewOn: 'source', pipeline: [match] })
  const find = view.find({}, { batchSize: 1, projection })
  const aggregate = view.aggregate([{ $project: projection }], { batchSize: 1 })
  for (const cursor of [find, aggregate]) assert.equal((await cursor.next()).rank, 7)
  await source.insertOne({ team: 1, rank: 5 })
  await db.command({ collMod: 'active', viewOn: 'source', pipeline: [{ $match: { team: 4 } }] })
  for (const cursor of [find, aggregate]) assert.equal((await cursor.next()).rank, 5)
  assert.equal(await view.findOne(), null)
  await source.dropIndex('team_1_rank_-1')
  for (const cursor of [find, aggregate]) await assert.rejects(cursor.next(), { code: 175 })
})
