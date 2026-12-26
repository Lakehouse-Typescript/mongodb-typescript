import assert from 'node:assert/strict'
import { test } from 'node:test'
import { MongoClient } from 'mongodb'
import { MongoDB, ObjectId } from '../dist/index.js'
import { startServer } from '../dist/server.js'

const meta = { includeResultMetadata: true }
const after = { ...meta, returnDocument: 'after' }
const inc = { $inc: { n: 1 } }
function memory(t) {
  const db = MongoDB.memory()
  t.after(() => db.close())
  return db
}
async function connect(t) {
  const server = await startServer({ transactions: true })
  const client = new MongoClient(server.uri, { serverSelectionTimeoutMS: 3000 })
  t.after(async () => {
    await client.close()
    await server.close()
  })
  return client
}

test('find and modify reports matched records independently of the returned image', async (t) => {
  const x = memory(t).collection('items')
  assert.deepEqual(await x.findOneAndUpdate({}, inc, meta), {
    value: null,
    lastErrorObject: { n: 0, updatedExisting: false },
    ok: 1,
  })
  const inserted = await x.findOneAndUpdate({ name: 'tea' }, inc, { ...meta, upsert: true })
  const id = inserted.lastErrorObject.upserted
  assert(id instanceof ObjectId)
  assert.equal(inserted.value, null)
  assert.equal(inserted.lastErrorObject.n, 1)
  assert.equal(inserted.lastErrorObject.updatedExisting, false)
  const same = await x.findOneAndUpdate(
    { _id: id },
    { $set: { n: 1 } },
    { ...after, upsert: true, projection: { _id: 0, absent: 1 } },
  )
  assert.deepEqual(same, { value: {}, lastErrorObject: { n: 1, updatedExisting: true }, ok: 1 })
  const replacement = await x.findOneAndReplace(
    { _id: id },
    { n: 4 },
    { ...after, projection: { _id: 0, n: 1 } },
  )
  assert.deepEqual(replacement, {
    value: { n: 4 },
    lastErrorObject: { n: 1, updatedExisting: true },
    ok: 1,
  })
  assert.equal((await x.findOneAndUpdate({}, inc)).n, 4)
  assert.deepEqual(await x.findOneAndDelete({}, { ...meta, projection: { n: 1, _id: 0 } }), {
    value: { n: 5 },
    lastErrorObject: { n: 1 },
    ok: 1,
  })
  assert.deepEqual(await x.findOneAndDelete({}, meta), {
    value: null,
    lastErrorObject: { n: 0 },
    ok: 1,
  })
})

test('upsert identifiers preserve BSON values and remain separate from storage and the projected image', async (t) => {
  const x = memory(t).collection('items')
  for (const _id of [0, null, false, 'tea', { a: 1 }]) {
    const result = await x.findOneAndReplace({ _id }, { n: 5 }, { ...after, upsert: true })
    assert.deepEqual(result, {
      value: { _id, n: 5 },
      lastErrorObject: { n: 1, updatedExisting: false, upserted: _id },
      ok: 1,
    })
    if (_id?.a) {
      result.lastErrorObject.upserted.a = 3
      assert.equal(result.value._id.a, 1)
      result.value._id.a = 8
      assert.equal((await x.findOne({ _id })).n, 5)
    }
  }
})

test('unacknowledged find and modify supports collection and operation write concern', async (t) => {
  const db = memory(t)
  const x = db.collection('items', { writeConcern: { w: 0 } })
  await x.insertOne({ _id: 1, n: 0 })
  assert.deepEqual(await x.findOneAndUpdate({}, inc, meta), { ok: 1 })
  assert.equal(await x.findOneAndUpdate({}, inc), null)
  assert.equal((await x.findOneAndUpdate({}, inc, { ...after, writeConcern: { w: 1 } })).value.n, 3)
  const other = db.collection('items')
  assert.deepEqual(await other.findOneAndDelete({}, { ...meta, writeConcern: { w: 0 } }), { ok: 1 })
  assert.equal(await other.findOne(), null)
})

test('projection planning precedes writes, runtime projection errors follow them, and transactions roll back', async (t) => {
  const db = memory(t),
    x = db.collection('items')
  await x.insertOne({ _id: 1, n: 1, z: 0, a: [1, 2] })
  const stream = x.watch()
  const bad = { projection: { v: { $divide: [1, '$z'] } } }
  for (const filter of [{ _id: 1 }, { _id: 2 }]) {
    await assert.rejects(x.findOneAndDelete(filter, { projection: { v: 1, z: 0 } }), {
      code: 31254,
    })
    await assert.rejects(
      x.findOneAndUpdate(filter, inc, { projection: { v: { $divide: [1, 0] } } }),
      { code: 2 },
    )
    await assert.rejects(x.findOneAndUpdate(filter, inc, { ...after, projection: { 'a.$': 1 } }), {
      code: 2,
    })
  }
  assert.equal((await x.findOne()).n, 1)
  assert.equal(await stream.tryNext(), null)
  await assert.rejects(x.findOneAndUpdate({}, inc, bad), { code: 2 })
  assert.equal((await x.findOne()).n, 2)
  assert.equal((await stream.tryNext()).operationType, 'update')
  await assert.rejects(
    db.transaction((tx) => tx.collection('items').findOneAndUpdate({}, inc, bad)),
    { code: 2 },
  )
  assert.equal((await x.findOne()).n, 2)
  assert.equal(await stream.tryNext(), null)
  await assert.rejects(x.findOneAndDelete({}, bad), { code: 2 })
  assert.equal(await x.findOne(), null)
  assert.equal((await stream.tryNext()).operationType, 'delete')
  await stream.close()
})

test('nested logical predicates bind one identifier per array filter', async (t) => {
  const x = memory(t).collection('items')
  await x.insertOne({
    _id: 1,
    a: [
      { k: 1, n: 0 },
      { k: 2, n: 2 },
      { k: 3, n: 4 },
    ],
  })
  const update = { $inc: { 'a.$[it].n': 10 } }
  const arrayFilters = [
    { $and: [{ $or: [{ 'it.k': 1 }, { 'it.k': 3 }] }, { $nor: [{ 'it.n': 0 }] }] },
  ]
  const change = await x.findOneAndUpdate({}, update, { ...after, arrayFilters })
  assert.deepEqual(
    change.value.a.map((v) => v.n),
    [0, 2, 14],
  )
  for (const [filters, code] of [
    [[{ it: 1 }, { it: 2 }], 9],
    [[{ $or: [{ it: 1 }, { other: 2 }] }], 9],
    [[{}], 9],
    [[{ unused: 1 }], 2],
    [[{ $expr: true }], 224],
  ]) {
    await assert.rejects(x.updateOne({}, update, { arrayFilters: filters }), { code })
  }
  await assert.rejects(x.findOneAndUpdate({}, []), { name: 'MongoInvalidArgumentError' })
  await assert.rejects(x.findOneAndUpdate({}, [{ $set: { n: 5 } }], { arrayFilters: [] }), {
    code: 9,
  })
  assert.deepEqual(await x.findOne(), change.value)
})

test('driver write results and projected images follow transaction commit and abort', async (t) => {
  const client = await connect(t),
    x = client.db().collection('items')
  await x.insertOne({ _id: 1, n: 0, z: 0 })
  await client.withSession(async (session) => {
    session.startTransaction({ readConcern: { level: 'snapshot' } })
    const { operationTime, $clusterTime, ...reply } = await x.findOneAndUpdate({ _id: 1 }, inc, {
      ...after,
      session,
    })
    assert(operationTime.equals($clusterTime.clusterTime))
    assert.deepEqual(reply, {
      value: { _id: 1, n: 1, z: 0 },
      lastErrorObject: { n: 1, updatedExisting: true },
      ok: 1,
    })
    assert.equal((await x.findOne()).n, 0)
    await session.commitTransaction()
    session.startTransaction()
    await x.findOneAndReplace({ _id: 1 }, { n: 10, z: 0 }, { ...meta, session })
    await assert.rejects(
      x.findOneAndDelete({}, { session, projection: { v: { $divide: [1, '$z'] } } }),
      { code: 2 },
    )
    await session.abortTransaction()
  })
  assert.equal((await x.findOne()).n, 1)
})

test('driver write explain measures selected records without modifying data, indexes or events', async (t) => {
  const client = await connect(t),
    db = client.db(),
    x = db.collection('items')
  const input = Array.from({ length: 10 }, (_, i) => ({ _id: i, n: 9 - i }))
  await x.insertMany(input)
  const events = x.watch([], { maxAwaitTimeMS: 30 })
  assert.equal(await events.tryNext(), null)
  const explain = async (spec, verbosity = 'executionStats') =>
    db.command({ explain: { findAndModify: 'items', ...spec }, verbosity })
  const direct = await explain({ query: { _id: 2 }, update: inc })
  assert.equal(direct.queryPlanner.winningPlan.stage, 'EXPRESS_UPDATE')
  assert.equal(direct.executionStats.executionStages.nWouldModify, 1)
  const ordered = await explain({ sort: { n: 1 }, remove: true, fields: { n: 1 } })
  const root = ordered.executionStats.executionStages
  assert.equal(root.stage, 'PROJECTION_DEFAULT')
  assert.equal(root.inputStage.nWouldDelete, 1)
  assert.equal(root.inputStage.inputStage.stage, 'SORT')
  assert.equal(root.inputStage.inputStage.limitAmount, 1)
  assert.equal(ordered.executionStats.totalDocsExamined, 10)
  await x.createIndex({ n: 1 })
  const indexed = await explain({ sort: { n: 1 }, update: inc })
  assert.equal(indexed.executionStats.totalDocsExamined, 1)
  assert.equal(indexed.executionStats.totalKeysExamined, 1)
  const upsert = await explain({ query: { _id: 42 }, update: inc, upsert: true, new: true })
  assert.equal(upsert.executionStats.executionStages.nWouldUpsert, 1)
  assert.equal(upsert.executionStats.nReturned, 1)
  const failure = await explain({ update: { $inc: { _id: 1 } } })
  assert.equal(failure.executionStats.executionSuccess, false)
  assert.equal(failure.executionStats.errorCode, 66)
  const plan = await explain({ remove: true }, 'queryPlanner')
  assert.equal(plan.executionStats, undefined)
  assert.equal(plan.queryPlanner.winningPlan.stage, 'DELETE')
  const missing = await explain({ findAndModify: 'absent', update: inc, upsert: true, new: true })
  assert.equal(missing.queryPlanner.winningPlan.stage, 'EOF')
  assert.equal((await db.listCollections({ name: 'absent' }).toArray()).length, 0)
  assert.equal(await events.tryNext(), null)
  await events.close()
  assert.deepEqual(await x.find().sort({ _id: 1 }).toArray(), input)
  assert.equal(
    (await x.aggregate([{ $indexStats: {} }, { $match: { name: 'n_1' } }]).next()).accesses.ops,
    0,
  )
})

test('concurrent upserts return one insert and a distinct post-image for every writer', async (t) => {
  const db = memory(t)
  const client = await connect(t)
  for (const x of [db.collection('counter'), client.db().collection('counter')]) {
    const calls = Array.from({ length: 64 }, () =>
      x.findOneAndUpdate({ _id: 'tea' }, inc, { ...after, upsert: true }),
    )
    const results = await Promise.all(calls)
    const inserted = results.filter((row) => !row.lastErrorObject.updatedExisting)
    assert.equal(inserted.length, 1)
    assert.equal(inserted[0].lastErrorObject.upserted, 'tea')
    assert.equal(inserted[0].value.n, 1)
    assert.deepEqual(
      results.map((r) => r.value.n).sort((a, b) => a - b),
      Array.from({ length: calls.length }, (_, i) => i + 1),
    )
    assert.deepEqual(await x.findOne(), { _id: 'tea', n: calls.length })
  }
})
