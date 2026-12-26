import assert from 'node:assert/strict'
import { test } from 'node:test'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { MongoClient } from 'mongodb'
import {
  MongoDB,
  EmbeddedClient,
  Code,
  BSONError,
  serialize,
  deserialize,
  calculateObjectSize,
} from '../dist/index.js'
import { startServer } from '../dist/server.js'

function nest(n, leaf = 1, kind = 'object') {
  while (n > 0) {
    leaf = kind === 'array' || (kind === 'mixed' && n % 2) ? [leaf] : { x: leaf }
    n--
  }
  return leaf
}
const path = (n) => Array(n).fill('x').join('.')
const wrap = (n) => Array(n).fill({ $replaceWith: { x: '$$ROOT' } })
const overflow = { code: 15 }
function fixture(t, maxBSONDepth = 24) {
  const db = MongoDB.memory({ maxBSONDepth })
  t.after(() => db.close())
  return db
}

test('default storage depth counts fields inside arrays and documents, including the root', async (t) => {
  const db = MongoDB.memory()
  t.after(() => db.close())
  const c = db.collection('items')
  for (const kind of ['object', 'array', 'mixed']) {
    const row = { _id: kind, v: nest(179, 1, kind) }
    await c.insertOne(row)
    assert.deepEqual(await c.findOne({ _id: kind }), row)
    await assert.rejects(
      c.insertOne({ v: nest(180, 1, kind) }, { bypassDocumentValidation: true }),
      { ...overflow, message: 'cannot insert document because it exceeds 180 levels of nesting' },
    )
  }
  await assert.rejects(c.insertOne({ v: nest(10000) }), overflow)
  assert.equal(await c.countDocuments(), 3)
})

test('empty children, repeated references and scoped code retain their BSON semantics', async (t) => {
  const c = fixture(t).collection('items')
  const v = nest(3)
  for (const leaf of [{}, [], { ignored: undefined }]) await c.insertOne({ v: nest(3, leaf) })
  await c.insertOne({ _id: 4, v, also: v, code: new Code('return x', nest(10)) })
  assert.deepEqual((await c.findOne({ _id: 4 })).code.scope, nest(10))
  for (const leaf of [{ x: null }, [null]])
    await assert.rejects(c.insertOne({ v: nest(3, leaf) }), overflow)
  const cycle = {}
  cycle.self = cycle
  await assert.rejects(c.insertOne({ v: cycle }), BSONError)
  const standalone = nest(200)
  assert.equal(calculateObjectSize(standalone), serialize(standalone).length)
  assert.deepEqual(deserialize(serialize(standalone)), standalone)
  assert.throws(() => serialize(nest(201)), BSONError)
  assert.throws(() => calculateObjectSize(nest(201)), BSONError)
})

test('depth failures preserve unique indexes, transaction state and change history', async (t) => {
  const db = fixture(t)
  const c = db.collection('items')
  await c.createIndex({ k: 1 }, { unique: true })
  await c.insertOne({ _id: 1, k: 1 })
  const stream = c.watch()
  t.after(() => stream.close())
  const v = nest(4),
    veryDeep = nest(1000)
  for (const write of [
    () => c.updateOne({}, { $set: { v: veryDeep } }),
    () => c.replaceOne({}, { v: veryDeep }),
    () => c.updateOne({}, { $set: { v, k: 2 } }),
    () => c.updateOne({}, [{ $set: { v, k: 2 } }]),
    () => c.replaceOne({}, { v, k: 2 }),
    () => c.updateOne({ _id: 3 }, { $set: { v, k: 2 } }, { upsert: true }),
    () => c.findOneAndUpdate({}, { $set: { [path(5)]: 1 } }),
  ])
    await assert.rejects(write(), {
      ...overflow,
      message: 'Document exceeds maximum nesting depth of 4',
    })
  await assert.rejects(
    db.transaction(async (tx) => {
      await tx.collection('items').insertOne({ _id: 2, k: 2 })
      await tx.collection('items').insertOne({ _id: 3, k: 3, v })
    }),
    overflow,
  )
  assert.deepEqual(await c.find().toArray(), [{ _id: 1, k: 1 }])
  assert.equal(await stream.tryNext(), null)
  await c.insertOne({ _id: 2, k: 2 })
  assert.deepEqual((await stream.tryNext()).documentKey, { _id: 2 })
})

test('bulk writes report the original error index and keep the accepted statements', async (t) => {
  const db = fixture(t)
  for (const ordered of [true, false]) {
    const c = db.collection('bulk' + ordered)
    await assert.rejects(
      c.insertMany([{ _id: 1 }, { _id: 2, v: nest(4) }, { _id: 3 }], { ordered }),
      (e) => {
        assert.deepEqual(
          e.writeErrors.map(({ index, code }) => ({ index, code })),
          [{ index: 1, code: 15 }],
        )
        assert.equal(e.result.insertedCount, ordered ? 1 : 2)
        return true
      },
    )
    assert.deepEqual(await c.find().toArray(), ordered ? [{ _id: 1 }] : [{ _id: 1 }, { _id: 3 }])
  }
})

test('query paths, variable references and materialized documents use separate depth checks', async (t) => {
  const c = fixture(t).collection('items')
  await c.insertOne({ _id: 1 })
  assert.equal(await c.findOne({ [path(4)]: 1 }), null)
  await assert.rejects(c.findOne({ [path(5)]: 1 }), { code: 5729100 })
  await assert.rejects(c.aggregate([{ $match: { [path(5)]: 1 } }]).toArray(), { code: 5729100 })
  await assert.rejects(
    c
      .find()
      .sort({ [path(25)]: 1 })
      .toArray(),
    overflow,
  )
  await assert.rejects(
    c
      .find()
      .project({ [path(25)]: 1 })
      .toArray(),
    overflow,
  )
  await assert.rejects(c.aggregate([{ $project: { x: '$' + path(24) } }]).toArray(), overflow)
  assert.deepEqual(await c.aggregate([{ $project: { x: '$$ROOT.' + path(23) } }]).toArray(), [
    { _id: 1 },
  ])
  await assert.rejects(
    c.aggregate([{ $project: { [path(24)]: { $literal: 1 } } }]).toArray(),
    overflow,
  )
  await assert.rejects(c.aggregate([{ $unwind: '$' + path(24) }]).toArray(), { code: 5984700 })
  const max = await c.aggregate(wrap(23)).next()
  assert.deepEqual(max, nest(23, { _id: 1 }))
  await assert.rejects(c.aggregate(wrap(24)).toArray(), overflow)
  await assert.rejects(c.aggregate(wrap(24)).next(), overflow)
  assert.deepEqual(await c.aggregate([...wrap(24), { $replaceWith: { ok: 1 } }]).toArray(), [
    { ok: 1 },
  ])
})

test('nested paths distinguish direct writes, query plans and document traversal', async (t) => {
  const c = fixture(t).collection('items')
  await c.insertOne({ _id: 1 })
  const sort = { [path(25)]: 1 }
  const update = { $set: { k: 1 } }
  assert.deepEqual(await c.findOneAndUpdate({ _id: 1 }, update, { sort }), { _id: 1 })
  for (const options of [
    { hint: '_id_' },
    { projection: { k: 1 } },
    { collation: { locale: 'en' } },
  ]) {
    await assert.rejects(c.findOneAndUpdate({ _id: 1 }, update, { sort, ...options }), overflow)
  }
  await assert.rejects(c.findOneAndDelete({ k: 1 }, { sort }), overflow)
  const p = path(24)
  const graph = {
    from: 'items',
    startWith: 1,
    connectFromField: 'next',
    connectToField: '_id',
    as: 'hits',
  }
  for (const stage of [
    { $graphLookup: { ...graph, as: p } },
    { $graphLookup: { ...graph, depthField: p } },
    { $lookup: { from: 'empty', pipeline: [], as: p } },
    { $unwind: { path: '$items', includeArrayIndex: p, preserveNullAndEmptyArrays: true } },
    { $densify: { field: p, range: { step: 1, bounds: 'full' } } },
  ])
    await assert.rejects(c.aggregate([stage]).toArray(), { code: 5984700 })
  for (const stage of [
    { $fill: { output: { [p]: { value: 1 } } } },
    { $setWindowFields: { sortBy: { [p]: 1 }, output: { v: { $sum: 1 } } } },
    { $setWindowFields: { partitionBy: '$' + p, output: { v: { $sum: 1 } } } },
    { $merge: { into: 'saved', on: path(25) } },
  ])
    await assert.rejects(c.aggregate([stage]).toArray(), overflow)
  assert.deepEqual(await c.distinct(p), [])
  await c.createIndex({ [p]: 1 })
  await assert.rejects(c.distinct(p), { code: 5984700 })
})

test('output stages validate destination depth before publishing writes', async (t) => {
  const db = fixture(t)
  const source = db.collection('source'),
    target = db.collection('saved')
  await source.insertOne({ _id: 1 })
  await target.insertOne({ _id: 1, k: 9 })
  for (const stage of [
    { $out: 'saved' },
    { $merge: 'saved' },
    { $merge: { into: 'saved', whenMatched: 'replace' } },
    { $merge: { into: 'saved', whenMatched: [{ $set: { [path(5)]: 1 } }] } },
  ]) {
    await assert.rejects(
      source
        .aggregate([{ $set: { [path(5)]: 1 } }, stage], { bypassDocumentValidation: true })
        .toArray(),
      overflow,
    )
    assert.deepEqual(await target.findOne(), { _id: 1, k: 9 })
  }
  await source.aggregate([{ $set: { [path(4)]: 1 } }, { $out: 'saved' }]).toArray()
  assert.deepEqual(await target.findOne(), { _id: 1, ...nest(4) })
})

test('the upper startup boundary survives commits, indexing and storage round trips', async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'bson-depth-'))
  t.after(() => rm(dir, { recursive: true, force: true }))
  for (const incremental of [false, true]) {
    const options = { path: join(dir, String(incremental) + '.db'), incremental, maxBSONDepth: 250 }
    const client = await EmbeddedClient.open(options)
    const row = { _id: 1, v: nest(229) }
    try {
      await client.transaction((tx) => tx.db('test').collection('items').insertOne(row))
      const c = client.db('test').collection('items')
      await c.createIndex({ ['v.' + path(229)]: 1 })
      await assert.rejects(c.insertOne({ _id: 2, v: nest(230) }), overflow)
    } finally {
      await client.close()
    }
    const reopened = await EmbeddedClient.open(options)
    try {
      assert.deepEqual(
        await reopened
          .db('test')
          .collection('items')
          .findOne({ ['v.' + path(229)]: 1 }),
        row,
      )
    } finally {
      await reopened.close()
    }
  }
})

test('the driver receives a write error for a deep document and a command error for an oversized envelope', async (t) => {
  const owner = new EmbeddedClient({ maxBSONDepth: 24 })
  const server = await startServer({ client: owner })
  const client = new MongoClient(server.uri, {
    maxPoolSize: 1,
    serverSelectionTimeoutMS: 3000,
    monitorCommands: true,
  })
  t.after(async () => {
    await client.close()
    await server.close()
    await owner.close()
  })
  const admin = client.db('admin')
  const connections = new Set()
  client.on('commandStarted', (e) => connections.add(e.connectionId))
  assert.equal((await admin.command({ getParameter: 1, maxBSONDepth: 1 })).maxBSONDepth, 24)
  await assert.rejects(admin.command({ setParameter: 1, maxBSONDepth: 25 }), {
    code: 20,
    codeName: 'IllegalOperation',
  })
  for (const db of [client.db('one'), client.db('two')]) {
    const r = await db.command({
      insert: 'items',
      documents: [{ _id: 1 }, { _id: 2, v: nest(22) }, { _id: 3 }],
      ordered: false,
    })
    assert.equal(r.n, 2)
    assert.equal(r.writeErrors[0].code, 15)
    assert.equal(r.writeErrors[0].index, 1)
    await assert.rejects(
      db.command({ insert: 'items', documents: [{ _id: 4 }, { _id: 5, v: nest(23) }] }),
      { ...overflow, codeName: 'Overflow', message: /documents\.1\.v/ },
    )
    assert.equal((await db.command({ ping: 1 })).ok, 1)
    const c = db.collection('items')
    assert.equal(await c.countDocuments(), 2)
    await assert.rejects(c.aggregate(wrap(300)).toArray(), { ...overflow, codeName: 'Overflow' })
    await assert.rejects(c.aggregate(wrap(24)).toArray(), { ...overflow, codeName: 'Overflow' })
    await assert.rejects(c.find({ [path(5)]: 1 }).toArray(), {
      code: 5729100,
      codeName: 'Location5729100',
    })
  }
  assert.equal(connections.size, 1)
  await assert.rejects(startServer({ client: owner, maxBSONDepth: 25 }))
})

test('startup accepts integer depths from 21 to 250', async (t) => {
  for (const maxBSONDepth of [0, 20, 21.1, 251, NaN, Infinity, '200', null]) {
    assert.throws(() => MongoDB.memory({ maxBSONDepth }), { code: 2 })
    assert.throws(() => new EmbeddedClient({ maxBSONDepth }), { code: 2 })
    await assert.rejects(startServer({ maxBSONDepth }), { code: 2 })
  }
  const c = fixture(t, 21).collection('items')
  await c.insertOne({ _id: 1, a: [], b: {} })
  await assert.rejects(c.insertOne({ v: [1] }), overflow)
})
