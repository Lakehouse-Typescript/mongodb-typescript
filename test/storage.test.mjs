import { test } from 'node:test'
import assert from 'node:assert/strict'
import { mkdtemp, readFile, writeFile, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import 'fake-indexeddb/auto'
import { MongoDB, Long } from '../dist/index.js'
async function temporary(t) {
  const dir = await mkdtemp(join(tmpdir(), 'mdb-ts-'))
  t.after(() => rm(dir, { recursive: true, force: true }))
  return join(dir, 'nested', 'db')
}
for (const adapter of ['file', 'indexedDB'])
  test(
    adapter + ' persists documents, BSON, indexes, deletes and rejects stale writers',
    async (t) => {
      const source = adapter === 'file' ? await temporary(t) : { indexedDB: crypto.randomUUID() }
      const a = await MongoDB.open(source),
        b = await MongoDB.open(source)
      const c = a.collection('users')
      await c.createIndex({ name: 1 }, { unique: true })
      const doc = { _id: 1, n: Long.fromString('9007199254740993'), name: 'Ada', at: new Date(3) }
      await c.insertOne(doc)
      await assert.rejects(b.collection('users').insertOne({ _id: 3 }), { code: 112 })
      await a.close()
      await b.close()
      const reopened = await MongoDB.open(source)
      assert.deepEqual(await reopened.collection('users').findOne(), doc)
      await assert.rejects(reopened.collection('users').insertOne({ name: 'Ada' }), { code: 11000 })
      await reopened.collection('users').deleteOne({ _id: 1 })
      await reopened.close()
      const last = await MongoDB.open(source)
      assert.equal(await last.collection('users').countDocuments(), 0)
      await last.close()
    },
  )
test('detects corrupt snapshots', async (t) => {
  const path = await temporary(t)
  const db = await MongoDB.open(path)
  await db.createCollection('items')
  await db.close()
  const data = await readFile(path)
  data[data.length - 1] ^= 1
  await writeFile(path, data)
  await assert.rejects(MongoDB.open(path), /checksum/)
})
test('failed storage commits do not leak through memory or poison the queue', async () => {
  let fail = true
  const db = await MongoDB.open({
    storage: {
      async load() {},
      async save() {
        if (fail) throw new Error('disk error')
      },
    },
  })
  const c = db.collection('items')
  await assert.rejects(c.insertOne({ _id: 1 }), /disk error/)
  assert.equal(await c.countDocuments(), 0)
  fail = false
  await c.insertOne({ _id: 1 })
  assert.equal(await c.countDocuments(), 1)
})
test('transaction isolation, rollback, single publication and conflict detection', async () => {
  let saves = 0
  const db = await MongoDB.open({
    storage: {
      async load() {},
      async save() {
        saves++
      },
    },
  })
  const c = db.collection('items')
  let handle
  await db.transaction(async (tx) => {
    handle = tx.collection('items')
    await handle.insertOne({ _id: 1, n: 0 })
    await tx.collection('log').insertOne({ value: 1 })
    assert.equal(await c.countDocuments(), 0)
  })
  assert.equal(saves, 1)
  await assert.rejects(handle.findOne(), { code: 91 })
  await assert.rejects(
    db.transaction(async (tx) => {
      await tx.dropCollection('items')
      throw new Error('cancel')
    }),
    /cancel/,
  )
  assert.equal(await c.countDocuments(), 1)
  await assert.rejects(
    db.transaction(async (tx) => {
      await tx.collection('items').updateOne({}, { $inc: { n: 10 } })
      await c.updateOne({}, { $inc: { n: 1 } })
    }),
    { code: 112 },
  )
  await Promise.all(Array.from({ length: 50 }, () => c.updateOne({}, { $inc: { n: 1 } })))
  assert.equal((await c.findOne()).n, 51)
})
test('views and schema validators persist and follow changes to source data', async (t) => {
  const path = await temporary(t)
  let db = await MongoDB.open(path)
  const schema = {
    bsonType: 'object',
    required: ['name', 'n'],
    properties: {
      name: { bsonType: 'string', minLength: 1 },
      n: { bsonType: 'int', minimum: 0 },
      tags: { bsonType: 'array', uniqueItems: true, items: { bsonType: 'string' } },
    },
  }
  const source = await db.createCollection('items', { validator: { $jsonSchema: schema } })
  await source.insertOne({ _id: 1, name: 'Paper', n: 2 })
  await assert.rejects(source.insertOne({ _id: 2, name: 'A', n: 1, tags: ['a', 'a'] }), {
    code: 121,
  })
  await assert.rejects(source.updateOne({ _id: 1 }, { $inc: { n: -3 } }), { code: 121 })
  await source.insertOne({ _id: 2 }, { bypassDocumentValidation: true })
  await db.createCollection('available', {
    viewOn: 'items',
    pipeline: [{ $match: { n: { $gt: 0 } } }, { $project: { name: 1 } }],
  })
  await db.close()
  db = await MongoDB.open(path)
  const view = db.collection('available')
  assert.deepEqual(await view.find().toArray(), [{ _id: 1, name: 'Paper' }])
  await assert.rejects(view.insertOne({ name: 'extra' }), { code: 166 })
  await assert.rejects(db.modifyCollection('available', { viewOn: 'available' }), { code: 166 })
  await db.collection('items').updateOne({ _id: 1 }, { $set: { n: 0 } })
  assert.equal(await view.estimatedDocumentCount(), 0)
  await assert.rejects(db.collection('items').insertOne({ _id: 3 }), { code: 121 })
  await db.close()
})
