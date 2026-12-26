import assert from 'node:assert/strict'
import { test } from 'node:test'
import { MongoClient } from 'mongodb'
import { MongoDB, EmbeddedClient } from '../dist/index.js'
import { startServer } from '../dist/server.js'

const raw = { code: 7749501 },
  parsed = { code: 5054701 }
const name = 'internalPipelineLengthLimit'
const stages = (n, stage = { $match: {} }) => Array(n).fill(stage)
const lookup = (pipeline) => ({ $lookup: { from: 'items', as: 'joined', pipeline } })
const union = (pipeline) => ({ $unionWith: { coll: 'items', pipeline } })
const count = { $count: 'n' }
async function fixture(t, pipelineLengthLimit) {
  const db = MongoDB.memory({ pipelineLengthLimit })
  t.after(() => db.close())
  const c = db.collection('items')
  await c.insertOne({ _id: 1, k: 5 })
  return { db, c }
}

test('the submitted and expanded pipeline lengths are checked before optimization', async (t) => {
  const { db, c } = await fixture(t)
  const docs = await c.aggregate(stages(1000)).toArray()
  assert.deepEqual(docs, [{ _id: 1, k: 5 }])
  assert.deepEqual(await c.aggregate([...stages(998), count]).toArray(), [{ n: 1 }])
  for (const pipeline of [
    stages(1001),
    stages(1001, { $sort: { k: 1 } }),
    [...stages(1000), count],
  ]) {
    await assert.rejects(c.aggregate(pipeline).toArray(), raw)
    await assert.rejects(c.aggregate(pipeline).explain('queryPlanner'), raw)
  }
  await assert.rejects(c.aggregate([...stages(999), count]).toArray(), parsed)
  await assert.rejects(c.aggregate([...stages(1000), { $unknown: 1 }]).toArray(), { code: 40324 })
  await assert.rejects(db.aggregate([{ $documents: [] }, ...stages(997)]).toArray(), parsed)
  assert.deepEqual(await db.aggregate([{ $documents: docs }, ...stages(996)]).toArray(), docs)
})

test('every facet, lookup and union has an independent stage budget on empty input', async (t) => {
  const { db, c } = await fixture(t, 4)
  const empty = db.collection('empty')
  const facet = { $facet: { a: stages(4), b: stages(4) } }
  assert.deepEqual(await c.aggregate([...stages(3), facet]).next(), {
    a: [{ _id: 1, k: 5 }],
    b: [{ _id: 1, k: 5 }],
  })
  for (const wrap of [lookup, union, (pipeline) => ({ $facet: { a: pipeline } })]) {
    await assert.rejects(empty.aggregate([wrap(stages(5))]).toArray(), raw)
    await assert.rejects(empty.aggregate([wrap([...stages(3), count])]).toArray(), parsed)
  }
  const eq = lookup(stages(4))
  Object.assign(eq.$lookup, { localField: '_id', foreignField: '_id' })
  assert.deepEqual(await empty.aggregate([eq]).toArray(), [])
  await c.aggregate([eq]).explain('queryPlanner')
  await assert.rejects(c.aggregate([eq]).toArray(), raw)
})

test('foreign depth counts lookup, union and graph subqueries while facets share their parent depth', async (t) => {
  const { db } = await fixture(t, 4)
  const empty = db.collection('empty')
  function nested(stages) {
    for (let i = 0; i < 20; i++) stages = [(i % 2 ? union : lookup)(stages)]
    return stages
  }
  await empty.aggregate(nested([{ $facet: { a: [] } }])).explain('queryPlanner')
  for (const last of [
    lookup([]),
    { $unionWith: 'items' },
    {
      $graphLookup: {
        from: 'items',
        startWith: 1,
        connectFromField: 'k',
        connectToField: '_id',
        as: 'links',
      },
    },
    { $facet: { a: [union([])] } },
  ]) {
    await assert.rejects(empty.aggregate(nested([last])).toArray(), { code: 232 })
  }
})

test('computed partitions, window sorting and fill replacement count separately', async (t) => {
  const { c } = await fixture(t, 4)
  const stage = (partitionBy, sortBy) => ({
    $setWindowFields: { partitionBy, sortBy, output: { n: { $sum: '$k' } } },
  })
  const page = async (n, last) => c.aggregate([...stages(n), last]).next()
  const part = { $add: ['$k', 1] }
  assert.equal((await page(0, stage(part, { k: 1 }))).n, 5)
  await assert.rejects(page(1, stage(part, { k: 1 })), parsed)
  for (const key of ['$k', '$$ROOT.k', '$$CURRENT.k']) {
    assert.equal((await page(2, stage(key, { k: 1 }))).n, 5)
    await assert.rejects(page(3, stage(key, { k: 1 })), parsed)
  }
  await assert.rejects(page(0, stage('$$ROOT', {})), { code: 16409 })
  assert.equal((await page(3, stage({ $add: [1, 2] }, {}))).n, 5)
  await assert.rejects(
    page(0, {
      $fill: {
        partitionByFields: ['k'],
        sortBy: { k: 1 },
        output: { v: { method: 'locf' }, a: { value: 1 } },
      },
    }),
    parsed,
  )
  assert.equal((await page(3, { $fill: { sortBy: { k: 1 }, output: { a: { value: 1 } } } })).a, 1)
})

test('views count the resolved query, preserve existing definitions on error and honor custom limits', async (t) => {
  const { db } = await fixture(t, 5)
  const v = await db.createCollection('page', { viewOn: 'items', pipeline: stages(4) })
  await assert.rejects(db.createCollection('bad', { viewOn: 'items', pipeline: stages(6) }), raw)
  assert.equal(await db.listCollections({ name: 'bad' }).next(), null)
  await assert.rejects(db.modifyCollection('page', { pipeline: [...stages(4), count] }), parsed)
  assert.equal((await v.find({ _id: 1 }).next()).k, 5)
  await assert.rejects(v.find({ _id: 1 }).limit(1).next(), parsed)
  await assert.rejects(v.aggregate([count]).next(), parsed)
  await assert.rejects(v.distinct('k'), parsed)
  const outer = await db.createCollection('outer', { viewOn: 'page', pipeline: stages(2) })
  await assert.rejects(outer.find().toArray(), raw)
  const other = await fixture(t, 1002)
  const long = await other.db.createCollection('long', { viewOn: 'items', pipeline: stages(1001) })
  assert.equal((await long.find({ _id: 1 }).next()).k, 5)
})

test('time-series bucket unpacking and resolved foreign views consume stages', async (t) => {
  const { db, c } = await fixture(t, 3)
  const ts = await db.createCollection('ts', { timeseries: { timeField: 'time' } })
  const v = await db.createCollection('v', { viewOn: 'items', pipeline: stages(1) })
  assert.deepEqual(await ts.aggregate(stages(2)).toArray(), [])
  await assert.rejects(ts.aggregate(stages(3)).toArray(), raw)
  await assert.rejects(v.aggregate(stages(3)).toArray(), parsed)
  for (const from of ['ts', 'v']) {
    const pipe = [{ $lookup: { from, as: 'joined', pipeline: stages(3) } }]
    await assert.rejects(db.collection('empty').aggregate(pipe).toArray(), raw)
    await assert.rejects(
      c.aggregate([{ $unionWith: { coll: from, pipeline: stages(3) } }]).toArray(),
      raw,
    )
  }
})

test('invalid update and output pipelines leave stored rows unchanged', async (t) => {
  const { db, c } = await fixture(t, 3)
  const updates = stages(4, { $set: { k: 42 } })
  await assert.rejects(c.updateMany({}, updates), raw)
  await assert.rejects(c.findOneAndUpdate({}, updates), raw)
  await assert.rejects(
    db.transaction((tx) => tx.collection('items').updateOne({}, updates)),
    raw,
  )
  const dest = db.collection('saved')
  await dest.insertOne({ _id: 1, k: 9 })
  await assert.rejects(c.aggregate([...stages(3), { $out: 'saved' }]).toArray(), raw)
  await assert.rejects(
    c.aggregate([{ $merge: { into: 'saved', whenMatched: updates } }]).toArray(),
    raw,
  )
  assert.equal((await c.findOne()).k, 5)
  assert.equal((await dest.findOne()).k, 9)
  await c.updateOne({}, updates.slice(0, 3))
  assert.equal((await c.findOne()).k, 42)
})

test('change stream budgets include the source and its image and event filtering stages', async (t) => {
  const { c } = await fixture(t, 8)
  const a = c.watch(stages(2)),
    b = c.watch(stages(3), { showExpandedEvents: true })
  await a.close()
  await b.close()
  assert.throws(() => c.watch(stages(3)), parsed)
  assert.throws(() => c.watch(stages(2), { fullDocument: 'updateLookup' }), parsed)
  assert.throws(() => c.watch(stages(2), { fullDocumentBeforeChange: 'whenAvailable' }), parsed)
  assert.throws(() => c.watch(stages(8)), raw)
  await assert.rejects(c.aggregate([{ $changeStream: {} }, ...stages(3)]).explain(), parsed)
})

test('the driver exposes startup-only limits across databases and preserves ordered write errors', async (t) => {
  const owner = await EmbeddedClient.open({ pipelineLengthLimit: 3 })
  const server = await startServer({ client: owner })
  const client = new MongoClient(server.uri, { serverSelectionTimeoutMS: 3000 })
  t.after(async () => {
    await client.close()
    await server.close()
    await owner.close()
  })
  const admin = client.db('admin')
  assert.equal((await admin.command({ getParameter: 1, [name]: 1 }))[name], 3)
  await assert.rejects(admin.command({ setParameter: 1, [name]: 4 }), {
    code: 20,
    codeName: 'IllegalOperation',
  })
  for (const database of ['one', 'two']) {
    const db = client.db(database),
      c = db.collection('items')
    await c.insertOne({ _id: 1, k: 0 })
    await assert.rejects(c.aggregate([...stages(2), count]).toArray(), {
      ...parsed,
      codeName: 'Location5054701',
    })
    await assert.rejects(c.aggregate(stages(4)).toArray(), { ...raw, codeName: 'Location7749501' })
    const result = await db.command({
      update: 'items',
      updates: [
        { q: {}, u: stages(4, { $set: { k: 1 } }) },
        { q: {}, u: { $set: { k: 2 } } },
      ],
      ordered: true,
    })
    assert.equal(result.writeErrors[0].code, raw.code)
    assert.equal(result.n, 0)
    assert.equal((await c.findOne()).k, 0)
  }
  await assert.rejects(startServer({ client: owner, pipelineLengthLimit: 3 }))
})

test('pipeline limits accept positive int32 stage counts at startup', async () => {
  for (const pipelineLengthLimit of [0, -1, 0.5, null, '12', NaN, Infinity, 2147483648]) {
    const config = { pipelineLengthLimit }
    assert.throws(() => MongoDB.memory(config), { code: 2 })
    assert.throws(() => new EmbeddedClient(config), { code: 2 })
    await assert.rejects(startServer(config), { code: 2 })
  }
})

test('query settings validate representative pipelines before publishing a change', async (t) => {
  const { db } = await fixture(t, 3)
  const target = (pipeline) => ({ aggregate: 'items', pipeline, $db: 'test' })
  const ok = await db.setQuerySettings(target(stages(3)), { queryFramework: 'classic' })
  for (const [pipeline, error] of [
    [stages(4), raw],
    [[...stages(2), count], parsed],
    [[lookup(stages(4))], raw],
  ]) {
    await assert.rejects(db.setQuerySettings(target(pipeline), { reject: true }), error)
    await assert.rejects(db.removeQuerySettings(target(pipeline)), error)
  }
  assert.deepEqual(await db.querySettings().toArray(), [ok])
  await db.removeQuerySettings(ok.queryShapeHash)
  assert.equal(await db.querySettings().next(), null)
})
