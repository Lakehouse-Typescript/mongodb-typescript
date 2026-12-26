import assert from 'node:assert/strict'
import { test } from 'node:test'
import { MongoClient } from 'mongodb'
import { MongoDB } from '../dist/index.js'
import { startServer } from '../dist/server.js'

function fixture(t) {
  const db = MongoDB.memory()
  t.after(() => db.close())
  return db
}

async function ids(cursor) {
  return (await cursor.toArray()).map((d) => d._id).sort((a, b) => a - b)
}

test('wildcard keys follow dynamic leaves and cover scalar reads', async (t) => {
  const c = fixture(t).collection('products')
  assert.equal(await c.createIndex({ '$**': 1 }), '$**_1')
  await c.insertMany([
    { _id: 1, attributes: { color: 'red', price: 5 } },
    { _id: 2, attributes: { color: 'blue', price: 4 } },
    { _id: 3, attributes: { price: 5 } },
    { _id: 4 },
  ])
  const query = { 'attributes.price': 5 }
  const plan = await c.find(query).explain('executionStats')
  assert.equal(plan.indexName, '$**_1')
  assert.deepEqual(plan.keyPattern, { $_path: 1, 'attributes.price': 1 })
  assert.deepEqual(plan.indexBounds, {
    $_path: ['["attributes.price", "attributes.price"]'],
    'attributes.price': ['[5, 5]'],
  })
  assert.equal(plan.totalKeysExamined, 2)
  const read = c.find(query).project({ _id: 0, 'attributes.price': 1 })
  assert.equal((await read.explain('executionStats')).totalDocsExamined, 0)
  assert.deepEqual(await read.toArray(), [
    { attributes: { price: 5 } },
    { attributes: { price: 5 } },
  ])
  assert.equal((await c.explainCount(query)).stage, 'COUNT_SCAN')
  assert.deepEqual(
    await c.distinct('attributes.price', { 'attributes.price': { $gte: 4 } }),
    [4, 5],
  )
  assert.equal((await c.validate()).keysPerIndex['$**_1'], 5)
  assert.deepEqual(await ids(c.find({ 'attributes.color': null })), [3, 4])
  await assert.rejects(c.find({ 'attributes.color': null }).hint('$**_1').toArray(), { code: 291 })
  await assert.rejects(c.countDocuments({}, { hint: '$**_1' }), { code: 291 })
  assert.equal((await c.find({ _id: 1 }).explain('executionStats')).indexName, '_id_')
  await c.updateOne({ _id: 4 }, { $set: { 'attributes.shape': 'round' } })
  assert.deepEqual(await ids(c.find({ 'attributes.shape': 'round' }).hint('$**_1')), [4])
  await c.deleteMany(query, { hint: '$**_1' })
  assert.equal(await c.countDocuments(query), 0)
  assert.ok((await c.validate()).valid)
})

test('scoped wildcards track array paths, duplicate leaves and empty arrays', async (t) => {
  const c = fixture(t).collection('items')
  await c.insertMany([
    { _id: 1, x: [] },
    { _id: 2, x: [1, 1, 2] },
    { _id: 3, x: [[], [1, 2]] },
    { _id: 4, x: [{ a: 1 }, { a: 2 }] },
    { _id: 5, x: {} },
    { _id: 6, x: null },
    { _id: 7, other: 1 },
  ])
  await c.createIndex({ 'x.$**': -1 }, { name: 'values' })
  assert.equal((await c.validate()).keysPerIndex.values, 10)
  assert.deepEqual(await ids(c.find({ x: [] }).hint('values')), [1, 3])
  assert.deepEqual(await ids(c.find({ x: { $in: [1, 2] } })), [2])
  const scan = await c.find({ 'x.a': 1 }).explain('executionStats')
  assert.deepEqual(scan.multiKeyPaths, { $_path: [], 'x.a': ['x'] })
  assert.equal((await c.find({ other: 1 }).explain('executionStats')).stage, 'COLLSCAN')
  assert.equal(await c.countDocuments({ x: { $exists: true } }), 6)
  const exists = await c.find({ x: { $exists: true } }).explain('executionStats')
  assert.deepEqual(exists.indexBounds['$_path'], ['["x", "x"]', '["x.", "x/")'])
  assert.equal(await c.count({ x: { $type: 'object' } }), 2)
  assert.deepEqual(await ids(c.find({ 'x.0.a': 1 })), [4])
  assert.deepEqual(await ids(c.find({ 'x.1.0': 1 })), [3])
  await assert.rejects(c.find({ 'x.1.0': 1 }).hint('values').toArray(), { code: 291 })
  await c.insertOne({ _id: 8, x: [[{ a: 1 }]] })
  assert.deepEqual(await ids(c.find({ 'x.0.a': 1 })), [4, 8])
  await c.insertOne({ _id: 9, x: { 'a.b': 1 } })
  assert.equal(await c.countDocuments({ x: { $exists: true } }), 8)
  assert.deepEqual(await ids(c.find({ $or: [{ x: 1 }, { 'x.a': 2 }] }).hint('values')), [2, 4])
})

test('wildcard projection preserves object equality and excluded fields', async (t) => {
  const c = fixture(t).collection('customers')
  await c.insertMany([
    { _id: 1, x: {} },
    { _id: 2, x: { hidden: 1 } },
    { _id: 3, x: { visible: 1, hidden: 2 } },
    { _id: 4 },
  ])
  const spec = { 'x.hidden': 0 }
  await c.createIndex({ '$**': 1 }, { name: 'public', wildcardProjection: spec })
  spec['x.hidden'] = 1
  assert.deepEqual((await c.indexes()).find((i) => i.name === 'public').wildcardProjection, {
    'x.hidden': 0,
  })
  assert.equal((await c.find({ 'x.hidden': 1 }).explain('executionStats')).stage, 'COLLSCAN')
  assert.equal((await c.find({ 'x.visible': 1 }).explain('executionStats')).indexName, 'public')
  assert.equal(await c.countDocuments({ x: {} }), 1)
  assert.equal(await c.count({ x: { $in: [{}] } }), 1)
  assert.deepEqual(await c.find({ x: {} }).project({ _id: 0, x: 1 }).toArray(), [{ x: {} }])
  await c.dropIndex('public')
  await c.createIndex(
    { '$**': 1 },
    { name: 'included', wildcardProjection: { x: { visible: 1 }, _id: 1 } },
  )
  assert.equal((await c.validate()).keysPerIndex.included, 5)
  assert.deepEqual(await ids(c.find({ _id: 4 }).hint('included')), [4])
  await assert.rejects(
    c
      .find({ x: { $exists: true } })
      .hint('included')
      .toArray(),
    { code: 291 },
  )
})

test('compound wildcard prefixes include records without dynamic leaves and reject array prefixes', async (t) => {
  const c = fixture(t).collection('accounts')
  const key = { tenant: 1, 'attrs.$**': 1, rank: -1 }
  await c.insertMany([
    { _id: 1, tenant: 1, attrs: { k: 1, z: 2 }, rank: 2 },
    { _id: 2, tenant: 1, attrs: { k: 1 }, rank: 3 },
    { _id: 3, tenant: 1 },
    { _id: 4, tenant: 2, attrs: { k: 2 } },
    { _id: 5 },
  ])
  await c.createIndex(key, { name: 'byTenant' })
  const cursor = c.find({ tenant: 1, 'attrs.k': 1 }).sort({ rank: -1 })
  assert.equal((await cursor.explain('executionStats')).inMemorySort, false)
  assert.deepEqual(
    (await cursor.toArray()).map((r) => r._id),
    [2, 1],
  )
  assert.deepEqual(await ids(c.find({ tenant: 1 }).hint(key)), [1, 2, 3])
  assert.equal(await c.count({ tenant: 1 }), 3)
  const prefix = await c.find({ tenant: 1 }).explain('executionStats')
  assert.deepEqual(prefix.keyPattern, { tenant: 1, $_path: 1, rank: -1 })
  assert.deepEqual(Object.keys(prefix.indexBounds), Object.keys(prefix.keyPattern))
  assert.equal(await c.countDocuments({ tenant: { $gt: 0 }, 'attrs.k': 1 }, { hint: key }), 2)
  await assert.rejects(c.insertOne({ _id: 6, tenant: [1], attrs: { k: 1 } }), { code: 7246301 })
  await assert.rejects(c.updateOne({ _id: 1 }, { $set: { rank: [] } }), { code: 7246301 })
  assert.equal((await c.findOne({ _id: 1 })).rank, 2)
  assert.equal(await c.countDocuments(), 5)
  assert.ok((await c.validate()).valid)
})

test('wildcard projections and multikey metadata persist across rollback and reopening', async (t) => {
  let bytes
  const storage = {
    load: async () => bytes,
    save: async (b) => {
      bytes = b
    },
  }
  let db = await MongoDB.open({ storage })
  t.after(() => db.close())
  const c = await db.createCollection('catalog', { collation: { locale: 'en', strength: 2 } })
  await c.createIndex({ '$**': 1 }, { name: 'properties', wildcardProjection: { properties: 1 } })
  await c.insertMany([
    { _id: 1, properties: { name: 'Blue', Name: 'Red', tags: [1, 2] } },
    { _id: 2, properties: { name: 'blue' } },
  ])
  assert.equal(await c.countDocuments({ 'properties.name': 'BLUE' }), 2)
  assert.equal(await c.countDocuments({ 'properties.Name': 'BLUE' }), 0)
  await assert.rejects(
    db.transaction(async (tx) => {
      const temp = tx.collection('catalog')
      await temp.updateOne({ _id: 1 }, { $set: { 'properties.name': ['Green'] } })
      assert.equal(await temp.count({ 'properties.name': 'green' }), 1)
      throw Error('cancel')
    }),
    /cancel/,
  )
  await c.deleteOne({ _id: 1 })
  await db.close()
  db = await MongoDB.open({ storage })
  const restored = db.collection('catalog')
  assert.equal(
    (await restored.find({ 'properties.tags': 1 }).explain('executionStats')).isMultiKey,
    true,
  )
  assert.equal(
    (await restored.find({ 'properties.name': 'BLUE' }).explain('executionStats')).isMultiKey,
    false,
  )
  assert.equal(await restored.countDocuments({ 'properties.name': 'BLUE' }), 1)
  assert.ok((await restored.validate()).valid)
  await db.modifyCollection('catalog', { index: { name: 'properties', hidden: true } })
  assert.equal(
    (await restored.find({ 'properties.name': 'BLUE' }).explain('executionStats')).stage,
    'COLLSCAN',
  )
})

test('wildcard index creation validates projection scope, compound keys and options atomically', async (t) => {
  const c = fixture(t).collection('options')
  await c.insertOne({ g: [], x: 1 })
  for (const [key, options, code] of [
    [{ '$**': 1 }, { unique: true }, 67],
    [{ '$**': 1 }, { sparse: true }, 67],
    [{ '$**': 1 }, { expireAfterSeconds: 1 }, 67],
    [{ 'x.$**': 1 }, { wildcardProjection: { a: 1 } }, 9],
    [{ a: 1 }, { wildcardProjection: { x: 1 } }, 2],
    [{ 'x.$**': 1, 'y.$**': 1 }, {}, 7246201],
    [{ g: 1, '$**': 1 }, {}, 67],
    [{ g: 1, '$**': 1 }, { wildcardProjection: { g: 1 } }, 7246208],
    [{ g: 1, '$**': 1 }, { wildcardProjection: { g: 0 } }, 7246301],
    [{ x: 1, 'x.$**': 1 }, {}, 7246204],
  ])
    await assert.rejects(c.createIndex(key, options), { code })
  assert.deepEqual(
    (await c.indexes()).map((i) => i.name),
    ['_id_'],
  )
  await c.createIndex({ 'x.$**': 1 }, { partialFilterExpression: { x: { $gt: 0 } } })
  assert.equal((await c.find({ x: 1 }).explain('executionStats')).indexName, 'x.$**_1')
  assert.equal((await c.find({ x: -1 }).explain('executionStats')).stage, 'COLLSCAN')
})

test('driver creates and explains projected compound wildcard indexes', async (t) => {
  const server = await startServer()
  const client = new MongoClient(server.uri)
  t.after(async () => {
    await client.close()
    await server.close()
  })
  const c = client.db().collection('events')
  const key = { tenant: 1, '$**': 1 }
  const wildcardProjection = { tenant: 0, internal: 0 }
  await c.createIndex(key, { name: 'events', wildcardProjection })
  await c.insertMany([
    { _id: 1, tenant: 3, data: { status: 'ok' } },
    { _id: 2, tenant: 3, data: { status: 'later' } },
  ])
  const filter = { tenant: 3, 'data.status': 'ok' }
  const plan = await c.find(filter).hint('events').explain('executionStats')
  const scan = plan.queryPlanner.winningPlan.inputStage
  assert.deepEqual(scan.keyPattern, { tenant: 1, $_path: 1, 'data.status': 1 })
  assert.deepEqual(scan.indexBounds['$_path'], ['["data.status", "data.status"]'])
  assert.equal(plan.executionStats.totalDocsExamined, 1)
  assert.deepEqual(
    (await c.indexes()).find((i) => i.name === 'events').wildcardProjection,
    wildcardProjection,
  )
  assert.equal(await c.countDocuments(filter, { hint: key }), 1)
  assert.equal(
    (await c.updateOne(filter, { $set: { 'data.status': 'later' } }, { hint: key })).modifiedCount,
    1,
  )
  assert.equal(await c.countDocuments(filter), 0)
  await c.dropIndex('events')
})

test('time-series wildcard indexes serve metadata paths', async (t) => {
  const c = await fixture(t).createCollection('readings', {
    timeseries: { timeField: 'at', metaField: 'meta' },
  })
  await c.insertMany([
    { at: new Date(0), meta: { station: 'A' }, n: 10 },
    { at: new Date(1), meta: { station: 'B' }, n: 11 },
  ])
  await c.createIndex({ 'meta.$**': 1 })
  const query = { 'meta.station': 'A' }
  assert.equal((await c.find(query).hint('meta.$**_1').next()).n, 10)
  assert.equal(await c.countDocuments(query), 1)
  await assert.rejects(c.createIndex({ 'n.$**': 1 }), { code: 7246201 })
  assert.ok((await c.validate()).valid)
})

test('compound wildcard scans skip unrelated paths inside a leading range', async (t) => {
  const c = fixture(t).collection('ranges')
  const rows = Array.from({ length: 50 }, (_, g) => ({
    _id: g,
    g,
    x: {
      ...Object.fromEntries(Array.from({ length: 30 }, (_, k) => ['attr' + k, k])),
      target: g % 2,
      z: g,
    },
  }))
  await c.insertMany(rows)
  await c.createIndex({ g: 1, 'x.$**': 1 })
  const f = { g: { $gte: 10, $lt: 30 }, 'x.target': 1 }
  const cursor = c.find(f).sort({ g: -1 })
  const p = await cursor.explain('executionStats')
  assert.deepEqual(p.keyPattern, { g: 1, $_path: 1, 'x.target': 1 })
  assert.equal(p.totalDocsExamined, 10)
  assert.ok(p.totalKeysExamined < 90)
  assert.deepEqual(
    (await cursor.toArray()).map((r) => r.g),
    [29, 27, 25, 23, 21, 19, 17, 15, 13, 11],
  )
  assert.equal(await c.count(f), 10)
  assert.equal(await c.countDocuments(f, { skip: 3, limit: 4 }), 4)
})
