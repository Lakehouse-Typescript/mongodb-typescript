import assert from 'node:assert/strict'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { test } from 'node:test'
import { BSON, MongoClient } from 'mongodb'
import { EmbeddedClient, MongoDB, Timestamp } from '../dist/index.js'
import { startServer } from '../dist/server.js'

const zero = new Timestamp(0n)
const literal = { bypassEmptyTsReplacement: true }
const fields = { z: zero, a: zero, nested: { t: zero }, list: [zero], small: new Timestamp(1n) }

function database(t) {
  const db = MongoDB.memory()
  t.after(() => db.close())
  return db
}

function checkRow(row, filled) {
  assert.ok(row.a instanceof Timestamp && row.z instanceof Timestamp)
  if (filled) {
    assert.ok(row.z.compare(zero) > 0)
    assert.ok(row.z.compare(row.a) < 0)
  } else {
    assert.deepEqual(row.z, zero)
    assert.deepEqual(row.a, zero)
  }
  assert.deepEqual(row.nested, fields.nested)
  assert.deepEqual(row.list, fields.list)
  assert.deepEqual(row.small, fields.small)
}

test('inserts fill only top-level timestamp placeholders, in source order, before validation and indexing', async (t) => {
  const db = database(t)
  const c = await db.createCollection('items', { validator: { z: { $gt: zero } } })
  await c.createIndex({ z: 1 }, { unique: true })
  const input = Object.freeze({ _id: zero, ...fields })
  const stream = c.watch()
  const result = await c.insertOne(input)
  assert.deepEqual(result.insertedId, zero)
  checkRow(input, false)
  const row = await c.findOne({ _id: zero })
  checkRow(row, true)
  const event = await stream.tryNext()
  assert.deepEqual(event.fullDocument, row)
  assert.ok(row.a.compare(event.clusterTime) < 0)
  await c.insertMany([
    { _id: 1, ...fields },
    { _id: 2, ...fields },
  ])
  const rows = await c
    .find({ z: { $gt: row.a } }, { hint: { z: 1 } })
    .sort({ z: 1 })
    .toArray()
  assert.deepEqual(
    rows.map((r) => r._id),
    [1, 2],
  )
  assert.ok(rows[0].a.compare(rows[1].z) < 0)
  await assert.rejects(c.insertOne({ _id: 3, ...fields }, literal), { code: 121 })
  await c.insertOne({ _id: 3, ...fields }, { ...literal, bypassDocumentValidation: true })
  checkRow(await c.findOne({ _id: 3 }), false)
})

test('replacements, operator and pipeline upserts apply distinct timestamp rules', async (t) => {
  const c = database(t).collection('rows')
  await c.insertMany([{ _id: 1, ...fields }], literal)
  const preview = await c.explainUpdate({ _id: 1 }, fields)
  assert.equal(preview.nWouldModify, 1)
  assert.equal((await c.explainUpdate({ _id: 1 }, fields, literal)).nWouldModify, 0)
  checkRow(await c.findOne(), false)
  checkRow(await c.findOneAndReplace({ _id: 1 }, fields, { returnDocument: 'after' }), true)
  await c.replaceOne({ _id: 1 }, fields, literal)
  checkRow(await c.findOne(), false)
  for (const [i, update] of [{ $set: fields }, [{ $set: fields }]].entries()) {
    await c.updateOne({ _id: i + 2 }, update, { upsert: true })
    checkRow(await c.findOne({ _id: i + 2 }), false)
  }
  await c.replaceOne({ _id: 4 }, fields, { upsert: true })
  checkRow(await c.findOne({ _id: 4 }), true)
  await c.updateOne({ _id: 4 }, { $set: fields })
  checkRow(await c.findOne({ _id: 4 }), false)
  await c.updateOne({ _id: 4 }, { $currentDate: { z: { $type: 'timestamp' } } }, literal)
  assert.ok((await c.findOne({ _id: 4 })).z.compare(zero) > 0)
  checkRow(fields, false)
})

test('collection and cross-database batches share a clock and honor command-level bypass', async (t) => {
  const client = new EmbeddedClient()
  t.after(() => client.close())
  const c = client.db('shop').collection('rows')
  const ops = [
    { insertOne: { document: { _id: 1, ...fields } } },
    { replaceOne: { filter: { _id: 2 }, replacement: fields, upsert: true } },
  ]
  await c.bulkWrite(ops, literal)
  for (const row of await c.find().toArray()) checkRow(row, false)
  const models = [
    { namespace: 'shop.rows', name: 'replaceOne', filter: { _id: 1 }, replacement: fields },
    { namespace: 'other.rows', name: 'insertOne', document: { _id: 1, ...fields } },
  ]
  await client.transaction(async (tx) => tx.bulkWrite(models))
  const first = await c.findOne({ _id: 1 }),
    other = client.db('other').collection('rows')
  const second = await other.findOne()
  checkRow(first, true)
  checkRow(second, true)
  assert.ok(first.a.compare(second.z) < 0)
  await other.deleteMany({})
  await client.bulkWrite(models, literal)
  checkRow(await c.findOne({ _id: 1 }), false)
  checkRow(await other.findOne(), false)
})

test('aggregation fills output documents according to the merge strategy', async (t) => {
  const db = database(t),
    source = db.collection('source'),
    dest = db.collection('dest')
  await source.insertOne({ _id: 1, ...fields }, literal)
  await source.aggregate([{ $out: 'dest' }]).toArray()
  checkRow(await dest.findOne(), true)
  for (const whenMatched of [
    'merge',
    'replace',
    'keepExisting',
    'fail',
    [{ $set: { z: '$$new.z', a: '$$new.a' } }],
  ]) {
    await dest.deleteMany({})
    const pipeline = [{ $merge: { into: 'dest', whenMatched } }]
    await source.aggregate(pipeline).toArray()
    checkRow(
      await dest.findOne(),
      whenMatched === 'replace' || whenMatched === 'fail' || Array.isArray(whenMatched),
    )
    if (whenMatched !== 'fail') {
      await source.aggregate(pipeline).toArray()
      checkRow(await dest.findOne(), whenMatched === 'replace')
    }
  }
  checkRow(await source.findOne(), false)
})

test('literal zero timestamps survive time-series writes, file reloads and later updates', async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'ts-write-'))
  t.after(() => rm(dir, { recursive: true, force: true }))
  const path = join(dir, 'state')
  const db = await MongoDB.open(path)
  const series = await db.createCollection('series', {
    timeseries: { timeField: 'at', metaField: 'z' },
  })
  await series.insertOne({ _id: 1, at: new Date(1000), ...fields })
  checkRow(await series.findOne(), false)
  const c = db.collection('items')
  await c.insertOne({ _id: 1, ...fields }, literal)
  await c.insertOne({ _id: 2, ...fields })
  const committed = db.operationTime
  await db.close()
  const reopened = await MongoDB.open(path)
  try {
    const items = reopened.collection('items')
    checkRow(await reopened.collection('series').findOne(), false)
    await items.updateOne({ _id: 1 }, { $set: { count: 2 } })
    checkRow(await items.findOne({ _id: 1 }), false)
    const original = await items.findOne({ _id: 2 })
    checkRow(original, true)
    assert.ok(original.a.compare(committed) < 0)
    const next = await items.findOneAndReplace({ _id: 2 }, fields, { returnDocument: 'after' })
    assert.ok(next.z.compare(committed) > 0)
  } finally {
    await reopened.close()
  }
})

test('wire options reject malformed batches and retries replay the original timestamps', async (t) => {
  const server = await startServer({ transactions: true })
  const client = new MongoClient(server.uri)
  t.after(async () => {
    await client.close()
    await server.close()
  })
  const db = client.db(),
    z = new BSON.Timestamp(0n)
  const cmd = {
    insert: 'rows',
    documents: [
      { _id: 1, t: z },
      { _id: 2, t: z },
    ],
  }
  for (const bypassEmptyTsReplacement of [null, 1, 'true', {}]) {
    await assert.rejects(db.command({ ...cmd, bypassEmptyTsReplacement }), { code: 14 })
  }
  await assert.rejects(db.command({ ...cmd, ...literal, apiVersion: '1', apiStrict: true }), {
    code: 323,
  })
  assert.equal(await db.collection('rows').countDocuments(), 0)
  await db.command({ ...cmd, ...literal })
  assert.equal((await db.collection('rows').findOne()).t.toBigInt(), 0n)
  await client.withSession({ causalConsistency: false }, async (session) => {
    const request = {
      findAndModify: 'rows',
      query: { _id: 1 },
      update: { t: z },
      new: true,
      txnNumber: BSON.Long.ONE,
    }
    const first = await db.command(request, { session })
    assert.ok(first.value.t.toBigInt() > 0n)
    const replay = await db.command(request, { session })
    assert.deepEqual(replay.value, first.value)
  })
  const model = {
    update: 0,
    filter: { _id: 3 },
    updateMods: [{ $set: { t: z, n: '$$n' } }],
    upsert: true,
    constants: { new: { t: z, n: 7 }, n: 8 },
    upsertSupplied: true,
  }
  const bulk = {
    bulkWrite: 1,
    nsInfo: [{ ns: db.databaseName + '.rows' }],
    ops: [model],
    ...literal,
  }
  const admin = client.db('admin')
  await assert.rejects(admin.command({ ...bulk, ops: [{ ...model, ...literal }] }), { code: 40415 })
  assert.equal((await admin.command(bulk)).nUpserted, 1)
  const row = await db.collection('rows').findOne({ _id: 3 })
  assert.ok(row.t.toBigInt() > 0n)
  assert.equal(row.n, 7)
  assert.equal((await admin.command(bulk)).nModified, 1)
  assert.deepEqual(await db.collection('rows').findOne({ _id: 3 }), { _id: 3, t: z, n: 8 })
})
