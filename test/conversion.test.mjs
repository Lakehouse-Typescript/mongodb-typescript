import assert from 'node:assert/strict'
import { test } from 'node:test'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import 'fake-indexeddb/auto'
import { MongoClient } from 'mongodb'
import { MongoDB, IndexConversionError, Long, ObjectId } from '../dist/index.js'
import { startServer } from '../dist/server.js'

const input = [
  { _id: 9, x: 'b' },
  { _id: 2, x: 'a' },
  { _id: 3, x: ['a', 'b', 'a'] },
  { _id: 8, x: 'a' },
  { _id: 7 },
  { _id: 0, x: null },
]
const conflicts = [{ ids: [7, 0] }, { ids: [2, 3, 8] }, { ids: [9, 3] }]
const prepare = { name: 'x', prepareUnique: true }
const convert = { name: 'x', unique: true }
const dry = { index: convert, dryRun: true }
const violations = (expected) => (e) => {
  assert(e instanceof IndexConversionError)
  assert.equal(e.code, 359)
  assert.equal(e.codeName, 'CannotConvertIndexToUnique')
  assert.equal(e.truncated, false)
  assert.deepEqual(e.violations, expected)
  assert.deepEqual(e.details.violations, expected)
  return true
}
test('preparation preserves existing pairs, constrains new keys, and reports violations in key and record order', async (t) => {
  const db = MongoDB.memory()
  t.after(() => db.close())
  const c = db.collection('docs')
  await c.insertMany(input)
  await c.createIndex({ x: 1 }, { name: 'x' })
  await assert.rejects(db.modifyCollection('docs', dry), { code: 72 })
  const stream = c.watch([], { showExpandedEvents: true })
  assert.deepEqual(await db.modifyCollection('docs', { index: prepare }), {
    ok: 1,
    prepareUnique_old: false,
    prepareUnique_new: true,
  })
  const change = await stream.tryNext()
  assert.deepEqual(change.operationDescription.index, prepare)
  assert.deepEqual(change.stateBeforeChange.indexOptions, { prepareUnique: false })
  await assert.rejects(db.modifyCollection('docs', dry), violations(conflicts))
  await assert.rejects(
    db.modifyCollection('docs', { index: { ...convert, hidden: true, expireAfterSeconds: 100 } }),
    violations(conflicts),
  )
  assert.deepEqual((await c.indexes())[1], { key: { x: 1 }, ...prepare })
  await assert.rejects(c.insertOne({ _id: 12, x: 'b' }), { code: 11000 })
  await assert.rejects(c.updateOne({ _id: 2 }, { $set: { x: ['a', 'b'] } }), { code: 11000 })
  await assert.rejects(c.replaceOne({ _id: 9 }, { x: 'a' }), { code: 11000 })
  assert.equal(await stream.tryNext(), null)
  await c.updateOne({ _id: 2 }, { $set: { note: 'retained' } })
  await c.updateOne({ _id: 3 }, { $set: { x: ['b', 'a', 'c'] } })
  assert.equal((await c.validate()).valid, true)
  await assert.rejects(db.modifyCollection('docs', dry), violations(conflicts))
  await c.deleteMany({ _id: { $in: [7, 3, 8] } })
  while (await stream.tryNext()) {}
  assert.deepEqual(await db.modifyCollection('docs', dry), { ok: 1 })
  assert.equal(await stream.tryNext(), null)
  assert.deepEqual((await c.indexes())[1], { key: { x: 1 }, ...prepare })
  assert.deepEqual(
    await db.modifyCollection('docs', { index: { keyPattern: { x: 1 }, unique: true } }),
    { ok: 1, unique_new: true },
  )
  const converted = await stream.tryNext()
  assert.deepEqual(converted.operationDescription.index, convert)
  assert.deepEqual(converted.stateBeforeChange.indexOptions, {})
  assert.deepEqual((await c.indexes())[1], { key: { x: 1 }, ...convert })
  await assert.rejects(c.insertOne({ _id: 14, x: 'a' }), { code: 11000 })
  assert.deepEqual(await db.modifyCollection('docs', { index: convert }), { ok: 1 })
  await assert.rejects(db.modifyCollection('docs', { index: { name: 'x', unique: false } }), {
    code: 2,
  })
  assert.equal((await c.validate()).valid, true)
  await stream.close()
})

test('prepared indexes respect partial filters, correlated multikey fields, collation and hidden flags', async (t) => {
  const db = MongoDB.memory()
  t.after(() => db.close())
  const c = db.collection('docs')
  const values = [
    { s: 'ABC', q: 1 },
    { s: 'def', q: 2 },
  ]
  await c.insertMany([
    { _id: 1, active: true, a: values },
    { _id: 2, active: true, a: [{ s: 'abc', q: 1 }] },
    { _id: 3, active: false, a: values },
  ])
  await c.createIndex(
    { 'a.s': 1, 'a.q': -1 },
    {
      name: 'x',
      prepareUnique: true,
      hidden: true,
      partialFilterExpression: { active: true },
      collation: { locale: 'en', strength: 2 },
    },
  )
  await assert.rejects(db.modifyCollection('docs', dry), violations([{ ids: [1, 2] }]))
  await assert.rejects(c.updateOne({ _id: 3 }, { $set: { active: true } }), { code: 11000 })
  await c.updateOne({ _id: 1 }, { $set: { 'a.0.s': 'Abc' } })
  await c.insertOne({ _id: 4, active: true, a: [{ s: 'abc', q: 2 }] })
  await c.updateOne({ _id: 2 }, { $set: { active: false } })
  await db.modifyCollection('docs', { index: { ...convert, hidden: false } })
  assert.equal((await c.indexes())[1].unique, true)
  assert.equal((await c.indexes())[1].hidden, undefined)
  await assert.rejects(c.insertOne({ _id: 5, active: true, a: values }), { code: 11000 })
  assert.equal((await c.validate()).valid, true)
})

test('grouped duplicate ids are BSON copies and dry runs leave storage and transactions unchanged', async (t) => {
  let saves = 0,
    fail = false
  const db = await MongoDB.open({
    storage: {
      async load() {},
      async save() {
        if (fail) throw Error('write rejected')
        saves++
      },
    },
  })
  t.after(() => db.close())
  const c = db.collection('docs')
  const ids = [{ part: 'one' }, new ObjectId(), Long.fromNumber(44)]
  await c.insertMany(ids.map((_id) => ({ _id, x: 1 })))
  await c.createIndex({ x: 1 }, { name: 'x', prepareUnique: true })
  const before = saves
  await assert.rejects(db.modifyCollection('docs', dry), (e) => {
    violations([{ ids }])(e)
    e.violations[0].ids[0].part = 'mutated'
    return true
  })
  assert(await c.findOne({ _id: { part: 'one' } }))
  assert.equal(saves, before)
  await c.deleteMany({ _id: { $in: ids.slice(1) } })
  const tx = await db.beginTransaction()
  await tx.db.modifyCollection('docs', { index: convert })
  await db.modifyCollection('docs', dry)
  await tx.commit()
  assert.equal(saves, before + 2)
  await c.createIndex({ other: 1 }, { name: 'other' })
  fail = true
  await assert.rejects(
    db.modifyCollection('docs', { index: { name: 'other', prepareUnique: true } }),
    /write rejected/,
  )
  fail = false
  await c.insertOne({ _id: 22, x: 2 })
  assert.equal((await c.indexes())[2].prepareUnique, undefined)
})

for (const adapter of ['file', 'indexedDB'])
  test(
    adapter +
      ' preserves prepared duplicates, rollback, unique conversion and equivalent converted indexes',
    async (t) => {
      const dir = await mkdtemp(join(tmpdir(), 'mdb-prepared-'))
      t.after(() => rm(dir, { recursive: true, force: true }))
      const source = adapter === 'file' ? join(dir, 'test') : { indexedDB: crypto.randomUUID() }
      const db = await MongoDB.open(source)
      await db.collection('docs').insertMany(input)
      await db.collection('docs').createIndex({ x: 1 }, { name: 'x', prepareUnique: true })
      await db.close()
      const loaded = await MongoDB.open(source)
      const c = loaded.collection('docs')
      await assert.rejects(loaded.modifyCollection('docs', dry), violations(conflicts))
      await assert.rejects(c.insertOne({ _id: 10, x: 'a' }), { code: 11000 })
      await loaded.modifyCollection('docs', { index: { name: 'x', prepareUnique: false } })
      await c.insertOne({ _id: 10, x: 'a' })
      await c.deleteMany({ _id: { $in: [7, 3, 8, 10] } })
      await c.createIndex({ x: 1 }, { name: 'other', unique: true })
      await assert.rejects(
        loaded.modifyCollection('docs', { index: { keyPattern: { x: 1 }, prepareUnique: true } }),
        { code: 181 },
      )
      await loaded.modifyCollection('docs', { index: prepare })
      await loaded.modifyCollection('docs', { index: convert })
      await loaded.close()
      const last = await MongoDB.open(source)
      t.after(() => last.close())
      const final = last.collection('docs')
      assert.deepEqual(
        (await final.indexes()).slice(1).map((x) => [x.name, x.unique]),
        [
          ['x', true],
          ['other', true],
        ],
      )
      await assert.rejects(final.insertOne({ _id: 15, x: 'b' }), { code: 11000 })
      assert.equal((await final.validate()).valid, true)
    },
  )

test('unknown options and invalid combinations reject without changing the index', async (t) => {
  const db = MongoDB.memory()
  t.after(() => db.close())
  const c = db.collection('docs')
  await c.createIndex({ x: 1 }, { name: 'x' })
  for (const [options, code] of [
    [{ dryRun: true }, 72],
    [{ index: prepare, dryRun: true }, 72],
    [{ index: prepare, validator: {} }, 72],
    [{ index: { ...prepare, hidden: false } }, 72],
    [{ index: { ...prepare, expireAfterSeconds: 1 } }, 72],
    [{ index: { ...prepare, unique: true } }, 72],
    [{ index: { name: 'x', unique: false } }, 2],
    [{ index: { name: 'x', prepareUnique: 'yes' } }, 14],
    [{ index: convert, dryRun: 'yes' }, 14],
    [{ index: { ...convert, unknown: true } }, 40415],
    [{ index: { name: 'missing', prepareUnique: true } }, 27],
  ]) {
    await assert.rejects(db.modifyCollection('docs', options), { code })
  }
  await assert.rejects(c.createIndex({ y: 1 }, { unique: true, prepareUnique: true }), { code: 67 })
  await assert.rejects(c.createIndex({ _id: 1 }, { prepareUnique: true }), { code: 197 })
  assert.deepEqual((await c.indexes())[1], { name: 'x', key: { x: 1 } })
})

test('official driver returns duplicate groups, permits repairs and finalizes without a rebuild', async (t) => {
  const server = await startServer()
  const client = new MongoClient(server.uri)
  t.after(async () => {
    await client.close()
    await server.close()
  })
  const db = client.db(),
    c = db.collection('docs')
  await c.insertMany(structuredClone(input))
  await c.createIndex({ x: 1 }, { name: 'x' })
  await db.command({ collMod: 'docs', index: prepare })
  await assert.rejects(db.command({ collMod: 'docs', ...dry }), (e) => {
    assert.equal(e.codeName, 'CannotConvertIndexToUnique')
    assert.equal(e.code, 359)
    assert.deepEqual(e.violations, conflicts)
    return true
  })
  await assert.rejects(c.insertOne({ _id: 10, x: 'a' }), { code: 11000 })
  await c.deleteMany({ _id: { $in: [7, 3, 8] } })
  assert.equal((await db.command({ collMod: 'docs', ...dry })).ok, 1)
  assert.equal((await c.indexes())[1].prepareUnique, true)
  assert.equal((await db.command({ collMod: 'docs', index: convert })).unique_new, true)
  assert.deepEqual((await c.indexes())[1], { v: 2, key: { x: 1 }, ...convert })
})

test('multi-update keeps successful records on conflict and a transaction can roll them back', async (t) => {
  const db = MongoDB.memory()
  t.after(() => db.close())
  const c = db.collection('records')
  await c.insertMany([
    { _id: 1, x: 'a' },
    { _id: 2, x: 'b' },
    { _id: 3, x: 'c' },
  ])
  await c.createIndex({ x: 1 }, { prepareUnique: true })
  const stream = c.watch()
  await assert.rejects(
    db.transaction(async (tx) => tx.collection('records').updateMany({}, { $set: { x: 'z' } })),
    { code: 11000 },
  )
  assert.equal(await stream.tryNext(), null)
  assert.equal(await c.countDocuments({ x: 'z' }), 0)
  await assert.rejects(c.updateMany({}, { $set: { x: 'z' } }), { code: 11000 })
  assert.equal((await stream.tryNext()).documentKey._id, 1)
  assert.equal(await stream.tryNext(), null)
  assert.deepEqual(
    (await c.find().sort({ _id: 1 }).toArray()).map((d) => d.x),
    ['z', 'b', 'c'],
  )
  assert.equal((await c.validate()).valid, true)
  await stream.close()
})
