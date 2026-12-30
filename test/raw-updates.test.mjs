import { test } from 'node:test'
import assert from 'node:assert/strict'
import { MongoClient } from 'mongodb'
import { Long, MongoDB } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { decode, encode } from '../dist/storage/storage.js'

const raw = { showRawUpdateDescription: true }
const images = { changeStreamPreAndPostImages: { enabled: true } }
const pad = 'x'.repeat(80)
function database(t) {
  const db = MongoDB.memory()
  t.after(() => db.close())
  return db
}

test('raw and expanded watches share a token and preserve typed paths and sparse writes', async (t) => {
  const c = await database(t).createCollection('docs', images)
  await c.insertOne({ _id: 1, n: 1, z: true, a: [{ 1: 2 }] })
  const normal = c.watch([], { showExpandedEvents: true })
  const stream = c.watch([], {
    ...raw,
    fullDocument: 'required',
    fullDocumentBeforeChange: 'required',
  })
  await c.updateOne(
    {},
    { $set: { 'p.y': 1, 'a.4.k': 1, 'a.0.1': 4, n: Long.ONE, 'p.x': 2 }, $unset: { z: 1 } },
  )
  const a = await stream.tryNext(),
    b = await normal.tryNext()
  assert.deepEqual(a._id, b._id)
  assert(!('updateDescription' in a))
  assert(!('rawUpdateDescription' in b))
  const diff = a.rawUpdateDescription.diff
  assert.equal(a.rawUpdateDescription.$v, 2)
  assert.deepEqual(Object.keys(diff), ['d', 'u', 'i', 'sa'])
  assert.deepEqual(diff, {
    d: { z: false },
    u: { n: Long.ONE },
    i: { p: { x: 2, y: 1 } },
    sa: { a: true, s0: { u: { 1: 4 } }, u4: { k: 1 } },
  })
  assert.deepEqual(a.fullDocument.a, [{ 1: 4 }, null, null, null, { k: 1 }])
  assert.equal(a.fullDocumentBeforeChange.n, 1)
  assert.deepEqual(b.updateDescription, {
    updatedFields: { n: Long.ONE, p: { x: 2, y: 1 }, 'a.0.1': 4, 'a.4': { k: 1 } },
    removedFields: ['z'],
    truncatedArrays: [],
    disambiguatedPaths: { 'a.0.1': ['a', 0, '1'] },
  })
  diff.i.p.x = 9
  assert.equal((await c.findOne()).p.x, 2)
  assert.throws(() => c.watch([], { showRawUpdateDescription: 1 }), { code: 14 })
})

test('array filters choose nested edits, element replacements and whole arrays by match count', async (t) => {
  const c = database(t).collection('docs')
  await c.insertOne({ _id: 1, a: [{ n: 1 }, { n: 2 }] })
  const stream = c.watch([], raw)
  const apply = async (pred, value) => {
    await c.updateOne({}, { $set: { 'a.$[i].n': value } }, { arrayFilters: [{ 'i.n': pred }] })
    return (await stream.tryNext()).rawUpdateDescription.diff
  }
  assert.deepEqual(await apply(1, 3), { sa: { a: true, s0: { u: { n: 3 } } } })
  assert.deepEqual(await apply({ $gt: 0 }, 3), { sa: { a: true, u1: { n: 3 } } })
  assert.deepEqual(await apply({ $gt: 0 }, 4), { u: { a: [{ n: 4 }, { n: 4 }] } })
  await c.updateOne({}, { $push: { a: { $each: [{ n: 5 }, { n: 6 }] } } })
  assert.deepEqual((await stream.tryNext()).rawUpdateDescription.diff, {
    sa: { a: true, u2: { n: 5 }, u3: { n: 6 } },
  })
  await c.updateOne({}, { $push: { a: { $each: [{ n: 0 }], $position: 0, $slice: 2 } } })
  assert.deepEqual((await stream.tryNext()).rawUpdateDescription.diff, {
    u: { a: [{ n: 0 }, { n: 4 }] },
  })
})

test('positional conflicts fail before mutation and disjoint paths share a subdocument', async (t) => {
  const c = database(t).collection('docs')
  await c.insertOne({ _id: 1, a: [{ x: 1 }, { x: 2 }] })
  const stream = c.watch([], raw)
  const arrayFilters = [{ 'k.x': 1 }, { 'l.x': 1 }]
  await assert.rejects(c.updateOne({ _id: 9 }, { $set: { 'a.$[].x': 3, 'a.0.y': 4 } }), {
    code: 40,
  })
  await assert.rejects(
    c.updateOne({}, { $set: { 'a.$[k].x': 3, 'a.$[l].x': 4 } }, { arrayFilters }),
    { code: 40 },
  )
  await assert.rejects(c.updateOne({ 'a.x': 1 }, { $set: { 'a.$.x': 4, 'a.0.x': 3 } }), {
    code: 40,
  })
  assert.equal(await stream.tryNext(), null)
  assert.equal((await c.findOne()).a[0].x, 1)
  await c.updateOne({}, { $set: { 'a.$[k].x': 3, 'a.$[l].y': 4 } }, { arrayFilters })
  assert.deepEqual((await stream.tryNext()).rawUpdateDescription.diff, {
    sa: { a: true, s0: { u: { x: 3 }, i: { y: 4 } } },
  })
})

test('renames log overwritten destinations, including equal values, and preserve literal keys', async (t) => {
  const c = await database(t).createCollection('docs', images)
  await c.insertOne({ _id: 1, source: 1, dest: 1, ['__proto__']: { a: 2 }, constructor: 0 })
  const stream = c.watch([], { ...raw, fullDocument: 'required' })
  await c.updateOne({}, { $rename: { source: 'dest' }, $set: { '__proto__.a': 3, constructor: 4 } })
  const event = await stream.tryNext()
  assert.deepEqual(event.rawUpdateDescription.diff, {
    d: { source: false },
    u: { constructor: 4, dest: 1 },
    s__proto__: { u: { a: 3 } },
  })
  assert.deepEqual(event.fullDocument, { _id: 1, dest: 1, ['__proto__']: { a: 3 }, constructor: 4 })
  assert.equal(Object.getPrototypeOf(event.fullDocument), Object.prototype)
  await assert.rejects(c.updateOne({}, { $rename: { dest: 'dest.n' } }), { code: 2 })
  assert.equal(await stream.tryNext(), null)
})

test('update pipelines use strict size thresholds at the document and nested levels', async (t) => {
  const c = database(t).collection('docs')
  for (const size of [6, 7]) {
    await c.insertOne({ _id: size, x: 1, p: 'x'.repeat(size) })
    const stream = c.watch([], raw)
    await c.updateOne({ _id: size }, [{ $set: { x: 2 } }])
    const event = await stream.tryNext()
    assert.equal(event.operationType, size === 6 ? 'replace' : 'update')
    if (size === 6) {
      assert.equal(event.fullDocument.x, 2)
      assert.equal(event.rawUpdateDescription, undefined)
    } else assert.deepEqual(event.rawUpdateDescription, { $v: 2, diff: { u: { x: 2 } } })
    await stream.close()
  }
  await c.insertOne({ _id: 3, pad, o: { x: 1, p: '' }, q: { x: 1, p: 'a' } })
  const stream = c.watch([], raw)
  await c.updateOne({ _id: 3 }, [{ $set: { 'o.x': 2, 'q.x': 2 } }])
  assert.deepEqual((await stream.tryNext()).rawUpdateDescription.diff, {
    u: { o: { x: 2, p: '' } },
    sq: { u: { x: 2 } },
  })
})

test('pipeline truncation and literal dotted keys expand without losing path boundaries', async (t) => {
  const c = await database(t).createCollection('docs', images)
  await c.insertOne({ _id: 1, pad, o: { 'a.b': [1, 2, 3, 4, 5], pad } })
  const stream = c.watch([], { ...raw, fullDocument: 'required' })
  const expanded = c.watch([], { showExpandedEvents: true })
  await c.updateOne({}, [{ $set: { o: { $literal: { 'a.b': [1, 2], pad } } } }])
  const event = await stream.tryNext()
  assert.deepEqual(event.rawUpdateDescription.diff, { so: { 'sa.b': { a: true, l: 2 } } })
  assert.deepEqual(event.fullDocument.o['a.b'], [1, 2])
  assert.deepEqual((await expanded.tryNext()).updateDescription, {
    updatedFields: {},
    removedFields: [],
    truncatedArrays: [{ field: 'o.a.b', newSize: 2 }],
    disambiguatedPaths: { 'o.a.b': ['o', 'a.b'] },
  })
})

test('historical post-images replay insertion order separately from current lookups', async (t) => {
  const c = await database(t).createCollection('docs', images)
  await c.insertOne({ _id: 1, k: 1, pad, o: { x: 1, pad } })
  const stream = c.watch([], { ...raw, fullDocument: 'required' })
  const latest = c.watch([], { fullDocument: 'updateLookup' })
  await c.updateOne({}, [{ $unset: 'k' }, { $set: { k: 2 } }])
  assert.deepEqual(Object.keys((await stream.tryNext()).fullDocument), ['_id', 'k', 'pad', 'o'])
  assert.deepEqual(Object.keys((await latest.tryNext()).fullDocument), ['_id', 'pad', 'o', 'k'])
  await c.updateOne({}, [{ $unset: 'o.x' }, { $set: { 'o.x': 4 } }])
  assert.deepEqual(Object.keys((await stream.tryNext()).fullDocument.o), ['x', 'pad'])
  assert.deepEqual(Object.keys((await latest.tryNext()).fullDocument.o), ['pad', 'x'])
  await c.updateOne({}, [{ $unset: '_id' }])
  const event = await stream.tryNext()
  assert.deepEqual(event.rawUpdateDescription.diff, { d: { _id: false } })
  assert.equal(event.fullDocument._id, 1)
})

test('merge and bulk writes share raw updates and pipeline replacement rules', async (t) => {
  const db = database(t)
  const c = db.collection('docs')
  await c.insertOne({ _id: 1, k: 1 })
  const stream = c.watch([], raw)
  const merge = (whenMatched) =>
    db
      .aggregate([
        { $documents: [{ _id: 1, k: 2, z: 3 }] },
        { $merge: { into: 'docs', whenMatched } },
      ])
      .toArray()
  await merge('merge')
  await merge([{ $set: { k: 4 } }])
  await c.bulkWrite([{ updateOne: { filter: {}, update: { $inc: { k: 1 } } } }])
  assert.deepEqual((await stream.tryNext()).rawUpdateDescription.diff, { u: { k: 2 }, i: { z: 3 } })
  assert.equal((await stream.tryNext()).operationType, 'replace')
  assert.deepEqual((await stream.tryNext()).rawUpdateDescription.diff, { u: { k: 5 } })
})

test('durable transactions retain one delta and rebuild both event formats across reopen', async (t) => {
  let bytes
  const storage = {
    async load() {
      return bytes
    },
    async save(data) {
      bytes = data
    },
  }
  const db = await MongoDB.open({ storage })
  const c = await db.createCollection('docs', images)
  await c.insertOne({ _id: 1, a: [1], pad })
  const stream = c.watch([], raw)
  const resumeAfter = stream.resumeToken
  await db.transaction(async (tx) => {
    await tx.collection('docs').updateOne({}, { $push: { a: 2 } })
    assert.equal(await stream.tryNext(), null)
  })
  const event = await stream.tryNext()
  await db.close()
  const { state, history } = await decode(bytes)
  const last = history.entries.at(-1)
  assert.deepEqual(last.rawUpdateDescription, event.rawUpdateDescription)
  assert(!Object.hasOwn(last, 'updateDescription'))
  assert(!Object.hasOwn(last, 'after'))
  const saved = await MongoDB.open({ storage })
  const replay = saved.collection('docs').watch([], { resumeAfter, fullDocument: 'required' })
  const standard = await replay.tryNext()
  assert.deepEqual(standard._id, event._id)
  assert.deepEqual(standard.updateDescription.updatedFields, { 'a.1': 2 })
  assert.deepEqual(standard.fullDocument.a, [1, 2])
  await saved.close()
  // Emulate the flattened history written in older snapshots.
  last.updateDescription = standard.updateDescription
  last.after = standard.fullDocument
  delete last.rawUpdateDescription
  bytes = await encode(state, history)
  const legacy = await MongoDB.open({ storage })
  t.after(() => legacy.close())
  const docs = legacy.collection('docs')
  assert.deepEqual(
    await docs.watch([], { resumeAfter, fullDocument: 'required' }).tryNext(),
    standard,
  )
  const unavailable = docs.watch([], { ...raw, resumeAfter })
  await assert.rejects(unavailable.tryNext(), {
    code: 280,
    details: { codeName: 'ChangeStreamFatalError', errorLabels: ['NonResumableChangeStreamError'] },
  })
  assert(unavailable.closed)
  const fresh = docs.watch([], { ...raw, resumeAfter: standard._id })
  await docs.updateOne({}, { $push: { a: 3 } })
  assert.deepEqual((await fresh.tryNext()).rawUpdateDescription.diff, { sa: { a: true, u2: 3 } })
})

test('driver aggregations filter raw deltas and resume through a standard watch', async (t) => {
  const server = await startServer({ database: 'events' })
  const client = new MongoClient(server.uri)
  t.after(async () => {
    await client.close()
    await server.close()
  })
  const c = client.db().collection('docs')
  await c.insertOne({ _id: 1, n: 0 })
  const stream = c.aggregate(
    [{ $changeStream: raw }, { $match: { 'rawUpdateDescription.diff.u.n': 2 } }],
    { maxAwaitTimeMS: 100 },
  )
  assert.equal(await stream.tryNext(), null)
  for (let n = 1; n <= 3; n++) await c.updateOne({}, { $set: { n } })
  const event = await stream.tryNext()
  assert.deepEqual(event.rawUpdateDescription, { $v: 2, diff: { u: { n: 2 } } })
  assert(!('updateDescription' in event))
  const next = c.watch([], { resumeAfter: event._id, maxAwaitTimeMS: 100 })
  assert.deepEqual((await next.next()).updateDescription.updatedFields, { n: 3 })
  await next.close()
  await stream.close()
})

test('array actions that rewrite the same value still count as writes and publish events', async (t) => {
  const c = database(t).collection('docs')
  await c.insertOne({ _id: 1, a: [1], b: [null] })
  const stream = c.watch([], raw)
  for (const op of [
    { $push: { a: { $each: [2], $slice: 1 } } },
    { $push: { a: { $each: [], $sort: 1 } } },
    { $unset: { 'b.0': 1 } },
  ]) {
    assert.equal((await c.updateOne({}, op)).modifiedCount, 1)
    assert.deepEqual(
      (await stream.tryNext()).rawUpdateDescription.diff,
      op.$unset ? { sb: { a: true, u0: null } } : { u: { a: [1] } },
    )
  }
  await c.updateOne({}, { $push: { a: { $each: [2], $position: 1 } } })
  assert.deepEqual((await stream.tryNext()).rawUpdateDescription.diff, { u: { a: [1, 2] } })
  for (const op of [
    { $push: { a: { $each: [] } } },
    { $set: { 'b.0': null } },
    { $addToSet: { a: 1 } },
  ]) {
    assert.equal((await c.updateOne({}, op)).modifiedCount, 0)
  }
  assert.equal(await stream.tryNext(), null)
})

test('numeric components follow the container type and nonviable unsets leave no event', async (t) => {
  const c = database(t).collection('docs')
  await c.insertOne({ _id: 1, a: ['str', { n: 1 }], o: { '01': 1 }, b: [] })
  const stream = c.watch([], { showExpandedEvents: true })
  for (const op of [
    { $unset: { 'a.0.1': 1, 'a.1.n.q': 1 } },
    { $rename: { 'a.9': 'z' } },
    { $push: { b: { $each: [], $sort: 1 } } },
  ]) {
    assert.equal((await c.updateOne({}, op)).modifiedCount, 0)
  }
  await assert.rejects(c.updateOne({}, { $pull: { 'a.0.k': 1 } }), { code: 28 })
  await assert.rejects(c.updateOne({}, { $pop: { 'a.01': 1 } }), { code: 14 })
  assert.equal(await stream.tryNext(), null)
  await c.updateOne({}, { $inc: { 'a.01.n': 1, 'o.01': 2 }, $push: { b: { $each: [], $sort: 1 } } })
  const { updateDescription } = await stream.tryNext()
  assert.deepEqual(updateDescription.updatedFields, { 'a.1.n': 2, 'o.01': 3, b: [] })
  assert.deepEqual(updateDescription.disambiguatedPaths, {})
  assert.deepEqual(await c.findOne(), { _id: 1, a: ['str', { n: 2 }], o: { '01': 3 }, b: [] })
})
