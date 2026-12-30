import assert from 'node:assert/strict'
import { test } from 'node:test'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { MongoClient } from 'mongodb'
import { Binary, Code, BSONSymbol, EmbeddedClient, MongoDB, UUID } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { validationSnapshot } from '../dist/catalog/validate.js'
import { TreeMap } from '../dist/storage/tree.js'

function fixture(t) {
  const db = MongoDB.memory({ databaseName: 'warehouse' })
  t.after(() => db.close())
  return db
}
async function serverFixture(t, options) {
  const server = await startServer(options)
  const client = new MongoClient(server.uri, { serverSelectionTimeoutMS: 3000 })
  t.after(async () => {
    await client.close()
    await server.close()
  })
  return client
}
const inspect = (c) => c.find().hint('a_1').explain('executionStats')
async function stale(c) {
  await c.createIndex({ a: 1 })
  await c.insertMany([
    { _id: 1, a: [1, 2] },
    { _id: 2, a: 2 },
  ])
  await c.deleteOne({ _id: 1 })
  assert.equal((await inspect(c)).isMultiKey, true)
}

test('metadata returns a detached catalog identity and scans no rows or index entries', async (t) => {
  const db = fixture(t)
  const c = await db.createCollection('items', { validator: { x: 1 } })
  await c.insertOne({ _id: 1 }, { bypassDocumentValidation: true })
  const tab = db[validationSnapshot]().state.get('items')
  const docs = tab.docs
  tab.docs = new Proxy(docs, {
    get() {
      throw Error('unexpected scan')
    },
  })
  const report = await c.validate({ metadata: true })
  tab.docs = docs
  assert.deepEqual(report, {
    ns: 'warehouse.items',
    uuid: tab.uuid,
    valid: true,
    repaired: false,
    warnings: [],
    errors: [],
    extraIndexEntries: [],
    missingIndexEntries: [],
    corruptRecords: [],
  })
  assert(report.uuid instanceof UUID)
  report.uuid.buffer.fill(0)
  assert.notDeepEqual(report.uuid, tab.uuid)
  assert.equal((await c.validate()).nNonCompliantDocuments, 1)
  await assert.rejects(db.collection('missing').validate(), { code: 26 })
  const v = await db.createCollection('active', { viewOn: 'items', pipeline: [] })
  await assert.rejects(v.validate({ metadata: true }), { code: 166 })
})

test('schema and BSON warnings count independently and preserve the original documents', async (t) => {
  const db = fixture(t)
  const c = await db.createCollection('items', {
    validator: { n: { $type: 'number' } },
    validationLevel: 'moderate',
  })
  const docs = [
    { _id: 1, n: 'old', v: new Binary(new Uint8Array(2), 4) },
    { _id: 2, n: 1, v: [new Code('x', { x: 1 }), new BSONSymbol('a')] },
    { _id: 3, n: 1, v: new UUID() },
  ]
  await c.insertMany(docs, { bypassDocumentValidation: true })
  for (const options of [
    {},
    { full: true },
    { repair: true },
    { checkBSONConformance: true },
    { checkBSONConformance: false },
  ]) {
    const report = await c.validate(options)
    assert.equal(report.valid, true)
    assert.equal(report.repaired, false)
    assert.equal(report.nInvalidDocuments, 0)
    assert.equal(report.nNonCompliantDocuments, 3)
    assert.equal(report.warnings.length, 2)
    assert.match(report.warnings[0], /BSON/)
    assert.match(report.warnings[1], /schema/)
  }
  assert.deepEqual(await c.find().toArray(), docs)
  await db.modifyCollection('items', { validationLevel: 'off' })
  assert.equal((await c.validate()).nNonCompliantDocuments, 2)
})

test('standalone validation recomputes stale compound paths and maintains the plan cache', async (t) => {
  const db = fixture(t)
  const c = db.collection('parts')
  await c.createIndex({ a: 1, b: 1 }, { name: 'parts' })
  await c.insertMany([
    { _id: 1, a: [1, 2], b: 3 },
    { _id: 2, a: 0, b: [1, 2] },
  ])
  const scan = () => c.find().hint('parts').explain('executionStats')
  await c.deleteOne({ _id: 1 })
  assert.deepEqual((await scan()).multiKeyPaths, { a: ['a'], b: ['b'] })
  assert.equal((await c.validate({ enforceFastCount: true })).repaired, false)
  assert.equal((await c.validate({ metadata: true })).repaired, false)
  const stream = c.watch([], { showExpandedEvents: true })
  const report = await c.validate()
  assert.equal(report.repaired, true)
  assert.deepEqual(report.warnings, ['Updated index multikey metadata: parts'])
  assert.deepEqual((await scan()).multiKeyPaths, { a: [], b: ['b'] })
  assert.equal(report.numInsertedMissingIndexEntries, 0)
  assert.equal(report.numRemovedExtraIndexEntries, 0)
  assert.equal((await c.validate()).repaired, false)
  assert.equal(await stream.tryNext(), null)
  await stream.close()
})

test('repair rebuilds missing and extra entries from records and keeps old snapshot roots intact', async (t) => {
  const db = fixture(t)
  const c = db.collection('items')
  await c.insertMany([
    { _id: 1, a: 1 },
    { _id: 2, a: 2 },
  ])
  await c.createIndex({ a: 1 }, { unique: true })
  const before = db[validationSnapshot]().state.get('items')
  const index = before.indexes.get('a_1')
  index.buckets.delete([1])
  const stray = new TreeMap((a, b) => a - b)
  stray.set(100, [42])
  index.buckets.set([42], stray)
  const report = await c.validate({ full: true })
  assert.equal(report.valid, false)
  assert.equal(report.repaired, false)
  assert.equal(report.indexDetails._id_.valid, true)
  assert.equal(report.indexDetails.a_1.valid, false)
  assert.deepEqual(report.missingIndexEntries, [
    { indexName: 'a_1', recordId: 1, indexKey: { a: 1 }, idKey: { _id: 1 } },
  ])
  assert.deepEqual(report.extraIndexEntries, [
    { indexName: 'a_1', recordId: 100, indexKey: { a: 42 } },
  ])
  const fixed = await c.validate({ repair: true })
  assert.equal(fixed.valid, true)
  assert.equal(fixed.repaired, true)
  assert.equal(fixed.numInsertedMissingIndexEntries, 1)
  assert.equal(fixed.numRemovedExtraIndexEntries, 1)
  assert.equal(index.buckets.get([1]), undefined)
  assert(index.buckets.get([42]))
  assert.deepEqual(await c.find().hint('a_1').toArray(), [
    { _id: 1, a: 1 },
    { _id: 2, a: 2 },
  ])
  assert.equal((await c.validate({ repair: true })).repaired, false)
  await assert.rejects(c.insertOne({ _id: 3, a: 1 }), { code: 11000 })
})

test('duplicate source values and malformed BSON remain available for diagnosis', async (t) => {
  const db = fixture(t)
  const c = db.collection('items')
  await c.insertMany([
    { _id: 1, a: 1 },
    { _id: 2, a: 2 },
  ])
  await c.createIndex({ a: 1 }, { unique: true })
  const tab = db[validationSnapshot]().state.get('items')
  tab.docs.set(2, { _id: 2, a: 1 })
  const report = await c.validate({ repair: true })
  assert.equal(report.valid, false)
  assert.equal(report.repaired, false)
  assert(report.errors.some((s) => s.includes('duplicate key')))
  assert.equal(tab.docs.size, 2)
  tab.docs.set(2, { _id: 2, a: 2, 'bad\0key': 1 })
  const invalid = await c.validate({ full: true, repair: true })
  assert.equal(invalid.nInvalidDocuments, 1)
  assert.deepEqual(invalid.corruptRecords, [2])
  assert.equal(invalid.valid, false)
  assert.equal(invalid.repaired, false)
})

test('metadata repair is atomic across save failure and becomes durable on retry', async (t) => {
  let saved,
    reject = false,
    saves = 0
  const storage = {
    async load() {
      return saved
    },
    async save(data) {
      saves++
      if (reject) throw Error('failed publication')
      saved = data.slice()
    },
  }
  const db = await MongoDB.open({ storage })
  const c = db.collection('items')
  await stale(c)
  const before = saves
  reject = true
  await assert.rejects(c.validate(), /failed publication/)
  assert.equal((await inspect(c)).isMultiKey, true)
  reject = false
  assert.equal((await c.validate()).repaired, true)
  assert.equal((await c.validate()).repaired, false)
  assert.equal(saves, before + 2)
  await db.close()
  const reopened = await MongoDB.open({ storage })
  t.after(() => reopened.close())
  assert.equal((await inspect(reopened.collection('items'))).isMultiKey, false)
})

test('wildcard metadata keys survive repeated validation and incremental recovery', async (t) => {
  const folder = await mkdtemp(join(tmpdir(), 'mdb-validate-'))
  t.after(() => rm(folder, { recursive: true, force: true }))
  for (const incremental of [false, true]) {
    const options = { path: join(folder, String(incremental)), incremental }
    const db = await MongoDB.open(options)
    const c = db.collection('items')
    await c.createIndex({ '$**': 1 }, { name: 'paths' })
    for (const [i, key] of ['a', 'b'].entries()) {
      await c.insertOne({ _id: i, [key]: [1, 2] })
      await c.deleteMany({})
      const r = await c.validate()
      assert.equal(r.repaired, true)
      assert.equal(r.keysPerIndex.paths, i + 1)
      assert.equal((await c.validate()).repaired, false)
    }
    await db.close()
    const reopened = await MongoDB.open(options)
    try {
      const result = await reopened.collection('items').validate()
      assert.equal(result.valid, true)
      assert.equal(result.repaired, false)
      assert.equal(result.keysPerIndex.paths, 2)
    } finally {
      await reopened.close()
    }
  }
})

test('time-series validation reports bucket records and physical keys through both names', async (t) => {
  const db = fixture(t)
  const c = await db.createCollection('readings', {
    timeseries: { timeField: 'at', metaField: 'sensor' },
  })
  const time = new Date('2026-01-01T00:00:00Z')
  await c.insertMany([1, 1, 2, 2].map((sensor, i) => ({ _id: i, sensor, at: time, x: i })))
  await c.createIndex({ x: 1 })
  const report = await c.validate({ full: true })
  assert.equal(report.ns, 'warehouse.system.buckets.readings')
  assert.equal(report.nrecords, 2)
  assert.equal(report.valid, true)
  assert.deepEqual(report.keysPerIndex, { sensor_1_at_1: 2, x_1: 2 })
  assert.deepEqual(await db.collection('system.buckets.readings').validate(), report)
  assert.equal(await c.countDocuments(), 4)
})

test('validate respects command policy, mounted names and transaction boundaries', async (t) => {
  const db = fixture(t)
  const c = db.collection('items')
  await c.insertOne({ _id: 1 })
  const client = await serverFixture(t, { db, database: 'mounted' })
  const wire = client.db('mounted')
  const result = await wire.command({ validate: 'items' }, { promoteValues: false })
  assert.equal(result.ns, 'mounted.items')
  assert.equal(result.uuid.toString(), (await c.validate()).uuid.toString())
  assert.equal(result.nrecords._bsontype, 'Int32')
  assert.equal(result.ok._bsontype, 'Double')
  for (const combo of [
    { background: true, full: true },
    { checkBSONConformance: false, full: true },
    { metadata: true, repair: true },
    { repair: true, enforceFastCount: true },
  ]) {
    await assert.rejects(c.validate(combo), { code: 72 })
    await assert.rejects(wire.command({ validate: 'items', ...combo }), {
      code: 72,
      codeName: 'InvalidOptions',
    })
  }
  await assert.rejects(wire.command({ validate: 'items', background: true }), {
    code: 115,
    codeName: 'CommandNotSupported',
  })
  await assert.rejects(wire.command({ validate: 1 }), { code: 73 })
  await assert.rejects(wire.command({ validate: 'missing' }), {
    code: 26,
    codeName: 'NamespaceNotFound',
  })
  await assert.rejects(
    db.transaction((tx) => tx.collection('items').validate()),
    { code: 263 },
  )
  const snapshot = db.startSession({ snapshot: true })
  for (const options of [{}, { metadata: true }, { repair: true }]) {
    await assert.rejects(snapshot.collection('items').validate(options), { code: 72 })
  }
  await snapshot.endSession()
})

test('replica-mode validation pins checkpoint roots across writes, drops and recreations', async (t) => {
  const owner = new EmbeddedClient()
  t.after(() => owner.close())
  const client = await serverFixture(t, { client: owner, transactions: true })
  const db = client.db('test'),
    admin = client.db('admin')
  const check = (options = {}) => db.command({ validate: 'items', ...options })
  const c = owner.db('test').collection('items')
  await stale(c)
  const session = client.startSession()
  try {
    session.startTransaction()
    await assert.rejects(db.command({ validate: 'items' }, { session }), { code: 263 })
    await session.abortTransaction()
  } finally {
    await session.endSession()
  }
  await assert.rejects(check({ background: true }), { code: 26 })
  await assert.rejects(check({ repair: true }), { code: 72 })
  await assert.rejects(db.command({ fsync: 1 }), { code: 13 })
  assert.equal((await admin.command({ fsync: 1, lock: true })).lockCount, 1)
  assert.equal((await admin.command({ fsyncUnlock: 1 })).lockCount, 0)
  await admin.command({ fsync: 1 })
  const a = await check({ background: true })
  assert.equal(a.nrecords, 1)
  assert.equal(a.repaired, false)
  assert.equal(a.readTimestamp._bsontype, 'Timestamp')
  assert.equal((await inspect(c)).isMultiKey, true)
  await c.insertOne({ _id: 3, a: 5 })
  assert.equal((await check()).nrecords, 2)
  assert.equal((await check({ background: true })).nrecords, 1)
  await c.drop()
  await c.insertOne({ _id: 4 })
  const b = await check()
  assert.notEqual(b.uuid.toString(), a.uuid.toString())
  assert.equal((await check({ background: true })).uuid.toString(), a.uuid.toString())
  await admin.command({ fsync: 1 })
  const fresh = await check({ background: true })
  assert.equal(fresh.uuid.toString(), b.uuid.toString())
  assert(fresh.readTimestamp.compare(a.readTimestamp) > 0)
})

test('full checks detect invalid tree statistics and enforceFastCount independently counts records', async (t) => {
  const db = fixture(t)
  const c = db.collection('items')
  await c.insertMany([
    { _id: 1, a: 1 },
    { _id: 2, a: 1 },
  ])
  await c.createIndex({ a: 1 })
  const tab = db[validationSnapshot]().state.get('items')
  tab.docs.root.size = 17
  const checked = await c.validate({ enforceFastCount: true })
  assert.equal(checked.valid, false)
  assert.equal(checked.nrecords, 2)
  assert(checked.errors.some((s) => s.includes('record count')))
  tab.docs.root.size = 2
  const idx = tab.indexes.get('a_1')
  idx.buckets.root.height++
  const full = await c.validate({ full: true })
  assert.equal(full.indexDetails.a_1.valid, false)
  assert.equal(full.indexDetails._id_.valid, true)
  assert.equal((await c.validate({ full: true, repair: true })).repaired, true)
  assert.equal((await c.validate({ full: true })).valid, true)
})

test('catalog damage cancels all repairs and reports the original missing keys', async (t) => {
  const db = fixture(t)
  const c = db.collection('items')
  await c.insertOne({ _id: 1, a: 1, b: 2 })
  await c.createIndex({ a: 1 })
  await c.createIndex({ b: 1 })
  const tab = db[validationSnapshot]().state.get('items')
  tab.indexes.get('a_1').buckets.delete([1])
  tab.indexes.get('b_1').spec.name = 'wrong'
  assert.equal((await c.validate({ metadata: true })).valid, false)
  const result = await c.validate({ repair: true })
  assert.equal(result.valid, false)
  assert.equal(result.repaired, false)
  assert.equal(result.indexDetails.b_1.valid, false)
  assert.equal(result.indexDetails.a_1.valid, false)
  assert.equal(result.missingIndexEntries.length, 1)
  assert.equal(result.numInsertedMissingIndexEntries, undefined)
  assert.equal(db[validationSnapshot]().state.get('items').indexes.get('a_1').buckets.size, 0)
})

test('a missing time-series position is reported as damage', async (t) => {
  const db = fixture(t)
  const c = await db.createCollection('ts', { timeseries: { timeField: 'at' } })
  await c.insertOne({ _id: 1, at: new Date(0) })
  const tab = db[validationSnapshot]().state.get('ts')
  tab.docs.set(1, { ...tab.docs.get(1) })
  const result = await c.validate({ full: true })
  assert.equal(result.valid, false)
  assert(result.errors.some((s) => s.includes('position')))
})

test('large diagnostic keys share a bounded sample while repairs count every key', async (t) => {
  const db = fixture(t)
  const c = db.collection('items')
  const value = 'a'.repeat(600000)
  await c.insertOne({ _id: 1, a: value, b: value })
  await c.createIndex({ a: 1 })
  await c.createIndex({ b: 1 })
  const tab = db[validationSnapshot]().state.get('items')
  for (const name of ['a_1', 'b_1']) tab.indexes.get(name).buckets.delete([value])
  const r = await c.validate()
  assert.equal(r.missingIndexEntries.length, 1)
  assert.equal(r.errors.length, 2)
  const fixed = await c.validate({ repair: true })
  assert.equal(fixed.numInsertedMissingIndexEntries, 2)
  assert.equal(fixed.valid, true)
})

test('metadata checks key order, direction and multikey structure before scanning the index', async (t) => {
  const db = fixture(t)
  const c = db.collection('items')
  await c.createIndex({ a: -1, b: 1 })
  const index = db[validationSnapshot]().state.get('items').indexes.get('a_-1_b_1')
  for (const key of [
    { a: 1, b: 1 },
    { b: 1, a: -1 },
    { a: -1, d: 1 },
  ]) {
    index.spec.key = key
    assert.equal((await c.validate({ metadata: true })).valid, false)
  }
  index.spec.key = { a: -1, b: 1 }
  index.multiKeyPaths = [['a', 'a'], []]
  assert.equal((await c.validate({ metadata: true })).valid, false)
  index.multiKeyPaths = [[], []]
  assert.equal((await c.validate({ metadata: true })).valid, true)
})
