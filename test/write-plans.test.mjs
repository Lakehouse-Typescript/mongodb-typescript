import assert from 'node:assert/strict'
import { test } from 'node:test'
import { MongoClient } from 'mongodb'
import { MongoDB } from '../dist/index.js'
import { startServer } from '../dist/server.js'

const fixture = () => [
  { _id: 1, k: 1, n: 2, a: [1, 2] },
  { _id: 2, k: 0, n: 'two', a: [2] },
  { _id: 3, k: 1, n: 5, a: [] },
]
const inc = { $inc: { n: 1 } }
async function items(t) {
  const db = MongoDB.memory()
  t.after(() => db.close())
  const x = db.collection('items')
  await x.insertMany(fixture())
  await x.createIndex({ k: 1 })
  return x
}
async function wire(t) {
  const server = await startServer()
  const client = new MongoClient(server.uri)
  t.after(async () => {
    await client.close()
    await server.close()
  })
  const x = client.db().collection('items')
  await x.insertMany(fixture())
  return x
}

test('embedded write plans leave storage, records, catalog and index usage unchanged', async (t) => {
  let saves = 0
  const db = await MongoDB.open({
    storage: {
      async load() {},
      async save() {
        saves++
      },
    },
  })
  t.after(() => db.close())
  const x = db.collection('items')
  await x.insertMany(fixture())
  await x.createIndex({ k: 1 })
  const initial = saves
  const change = await x.explainUpdate(
    { k: 1 },
    { $inc: { 'a.$[v]': 1 } },
    { arrayFilters: [{ v: 2 }], multi: true },
  )
  assert.equal(change.stage, 'UPDATE')
  assert.equal(change.input.indexName, 'k_1')
  assert.equal(change.nWouldModify, 2)
  assert.equal(change.totalKeysExamined, 2)
  assert.equal(change.totalDocsExamined, 2)
  const removal = await x.explainDelete({ k: 1 }, { multi: true })
  assert.equal(removal.stage, 'BATCHED_DELETE')
  assert.equal(removal.nWouldDelete, 2)
  assert.equal(
    (await db.collection('absent').explainUpdate({}, inc, { upsert: true })).stage,
    'EOF',
  )
  assert.deepEqual(
    (await db.listCollections().toArray()).map((c) => c.name),
    ['items'],
  )
  assert.equal(saves, initial)
  for (const stat of await x.aggregate([{ $indexStats: {} }]).toArray())
    assert.equal(Number(stat.accesses.ops), 0)
  assert.deepEqual(await x.find().toArray(), fixture())
})

test('single writes explain direct id lookups, replacements, ordered updates and upserts', async (t) => {
  const x = await items(t)
  const same = await x.explainUpdate({ _id: 1 }, { $set: { n: 2 } })
  assert.equal(same.stage, 'EXPRESS_UPDATE')
  assert.equal(same.nWouldModify, 0)
  assert.equal(same.nMatched, 1)
  assert.equal((await x.explainUpdate({ _id: 2 }, { n: 3 })).nWouldModify, 1)
  assert.equal((await x.explainDelete({ _id: 2 }, { multi: true })).stage, 'EXPRESS_DELETE')
  const sorted = await x.explainUpdate({}, inc, { sort: { k: 1 } })
  assert.equal(sorted.errorCode, 14)
  assert.equal(sorted.totalKeysExamined, 1)
  const upsert = await x.explainUpdate({ _id: 99 }, inc, { upsert: true })
  assert.equal(upsert.input.stage, 'IDHACK')
  assert.equal(upsert.nWouldUpsert, 1)
  assert.equal(upsert.nMatched, 0)
  assert.deepEqual(await x.find().toArray(), fixture())
})

test('execution errors preserve partial scan counts and planning errors reject', async (t) => {
  const x = await items(t)
  for (const hint of [undefined, '_id_']) {
    const partial = await x.explainUpdate({}, inc, { multi: true, hint })
    assert.equal(partial.executionSuccess, false)
    assert.equal(partial.errorCode, 14)
    assert.equal(partial.nMatched, 1)
    assert.equal(partial.nWouldModify, 1)
    assert.equal(partial.input.nReturned, 2)
    assert.equal(partial.totalDocsExamined, 2)
    assert.equal(partial.totalKeysExamined, hint ? 2 : 0)
  }
  const filter = await x.explainDelete({ $expr: { $divide: [1, '$k'] } }, { multi: true })
  assert.equal(filter.errorCode, 2)
  assert.equal(filter.nWouldDelete, 1)
  assert.equal(filter.totalDocsExamined, 2)
  await assert.rejects(x.explainUpdate({}, { n: 3 }, { multi: true }), { code: 9 })
  await assert.rejects(x.explainDelete({}, { hint: 'absent' }), { code: 2 })
  await assert.rejects(x.explainUpdate({}, { $unknown: { n: 1 } }), { code: 9 })
  assert.deepEqual(await x.find().toArray(), fixture())
})

test('expression point bounds use constants and retain array and field comparison semantics', async (t) => {
  const x = await items(t)
  await x.createIndex({ a: 1 })
  for (const pair of [
    ['$k', '$$selected'],
    ['$$selected', '$k'],
    ['$k', { $literal: 1 }],
    ['$k', 1],
  ]) {
    const filter = { $expr: { $eq: pair } }
    const options = { let: { selected: 1 }, multi: true }
    const plan = await x.explainDelete(filter, options)
    assert.equal(plan.input.indexName, 'k_1')
    assert.equal(plan.totalKeysExamined, 2)
    assert.equal(plan.nWouldDelete, 2)
    assert.equal(await x.countDocuments(filter, options), 2)
  }
  for (const pair of [
    ['$a', 2],
    ['$k', '$_id'],
  ]) {
    const plan = await x.explainDelete({ $expr: { $eq: pair } }, { multi: true })
    assert.equal(plan.input.stage, 'COLLSCAN')
    assert.equal(plan.nWouldDelete, pair[0] === '$a' ? 0 : 1)
  }
})

test('the official driver explains updates, replacements and deletes at each verbosity', async (t) => {
  const x = await wire(t)
  const opts = { explain: 'executionStats' }
  for (const [call, stage] of [
    [() => x.updateOne({ _id: 1 }, inc, opts), 'EXPRESS_UPDATE'],
    [
      () =>
        x.db.command({
          explain: { update: 'items', updates: [{ q: { k: 1 }, u: { n: 3 } }] },
          verbosity: 'executionStats',
        }),
      'UPDATE',
    ],
    [() => x.updateMany({ k: 1 }, inc, opts), 'UPDATE'],
    [() => x.deleteOne({ k: 1 }, opts), 'DELETE'],
    [() => x.deleteMany({ k: 1 }, opts), 'BATCHED_DELETE'],
  ]) {
    const result = await call()
    assert.equal(result.queryPlanner.winningPlan.stage, stage)
    assert.equal(result.executionStats.executionStages.stage, stage)
    assert.equal(result.executionStats.nReturned, 0)
    assert.equal(result.executionStats.executionSuccess, true)
  }
  const planned = await x.updateMany({}, inc, { explain: 'queryPlanner' })
  assert.equal(planned.queryPlanner.winningPlan.stage, 'UPDATE')
  assert.equal(planned.executionStats, undefined)
  const failed = await x.updateMany({}, inc, { explain: 'allPlansExecution' })
  assert.equal(failed.executionStats.errorCode, 14)
  assert.equal(failed.executionStats.executionStages.nWouldModify, 1)
  assert.deepEqual(failed.executionStats.allPlansExecution, [])
  assert.deepEqual(await x.find().toArray(), fixture())
})

test('wire batch validation precedes writes and per-statement errors respect ordered', async (t) => {
  const x = await wire(t)
  const first = { q: { _id: 1 }, u: inc }
  const batch = { update: 'items', updates: [first, { q: { _id: 3 }, u: inc }] }
  await assert.rejects(x.db.command({ explain: batch }), { code: 16 })
  await assert.rejects(x.db.command({ ...batch, updates: [first, { q: 1, u: inc }] }), { code: 14 })
  await assert.rejects(x.db.command({ delete: 'items', deletes: [{ q: {}, limit: 2 }] }), {
    code: 9,
  })
  await assert.rejects(
    x.db.command({ update: 'items', updates: [{ ...first, multi: true, sort: { n: 1 } }] }),
    { code: 9 },
  )
  assert.deepEqual(await x.find().toArray(), fixture())
  const r = await x.db.command({
    update: 'items',
    ordered: false,
    updates: [{ q: {}, u: { n: 1 }, multi: true }, first],
  })
  assert.equal(r.writeErrors[0].code, 9)
  assert.equal(r.writeErrors[0].index, 0)
  assert.equal(r.nModified, 1)
  assert.equal((await x.findOne({ _id: 1 })).n, 3)
})

test('per-statement pipeline constants shadow let and supplied inserts bypass the pipeline', async (t) => {
  const x = await wire(t)
  const cmd = {
    update: 'items',
    let: { rate: 0 },
    updates: [
      {
        q: { $expr: { $eq: ['$k', '$$rate'] } },
        c: { rate: 1, literal: '$n' },
        multi: true,
        u: [{ $set: { n: '$$literal' } }],
      },
    ],
  }
  const stats = (await x.db.command({ explain: cmd })).executionStats
  assert.equal(stats.executionStages.nMatched, 2)
  assert.deepEqual(await x.find().toArray(), fixture())
  assert.equal((await x.db.command(cmd)).nModified, 2)
  assert.equal((await x.findOne({ _id: 1 })).n, '$n')
  const supplied = {
    q: { _id: 10, k: 4 },
    u: [{ $set: { n: { $divide: [1, 0] } } }],
    upsert: true,
    upsertSupplied: true,
    c: { new: { n: 8 } },
  }
  const insert = { update: 'items', updates: [supplied] }
  assert.equal(
    (await x.db.command({ explain: insert })).executionStats.executionStages.nWouldUpsert,
    1,
  )
  assert.equal(await x.findOne({ _id: 10 }), null)
  assert.equal((await x.db.command(insert)).upserted[0]._id, 10)
  assert.deepEqual(await x.findOne({ _id: 10 }), { _id: 10, n: 8 })
  const errors = await x.db.command({
    update: 'items',
    ordered: false,
    updates: [
      { q: {}, u: inc, c: {} },
      { ...supplied, c: {} },
      { ...supplied, c: { NOW: 1, new: {} } },
      { ...supplied, q: { _id: 11 }, c: { new: { _id: 12 } } },
    ],
  })
  assert.deepEqual(
    errors.writeErrors.map((e) => e.code),
    [51198, 9, 17275, 66],
  )
})
