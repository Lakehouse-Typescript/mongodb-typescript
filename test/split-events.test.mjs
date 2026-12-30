import { test } from 'node:test'
import assert from 'node:assert/strict'
import { MongoClient } from 'mongodb'
import { MongoDB, EmbeddedClient, calculateObjectSize } from '../dist/index.js'
import { splitEvent } from '../dist/change-streams/split-event.js'
import { startServer } from '../dist/server.js'

const M = 1024 ** 2
const split = { $changeStreamSplitLargeEvent: {} }
const start = { $changeStream: {} }
const copies = (n) => Array(n).fill('$fullDocument.payload')
const triple = { $project: { z: copies(9), b: copies(9), a: copies(9) } }
const payload = 'x'.repeat(M)
function database(t, options) {
  const db = MongoDB.memory(options)
  t.after(() => db.close())
  return db
}

test('a live aggregation opens on first read, rewinds and cancels a waiting reader', async (t) => {
  const db = database(t)
  const c = db.collection('items')
  const cur = c.aggregate(
    [start, { $match: { $expr: { $eq: ['$fullDocument.kind', '$$kind'] } } }, split],
    { let: { kind: 'keep' } },
  )
  assert.equal((await cur.explain()).stage, 'CHANGE_STREAM')
  assert.equal(cur.resumeToken, undefined)
  await c.insertOne({ _id: 1, kind: 'keep' })
  assert.equal(await cur.tryNext(), null)
  const before = cur.resumeToken
  await c.insertMany([{ _id: 2 }, { _id: 3, kind: 'keep' }])
  assert.equal(await cur.hasNext(), true)
  const event = await cur.next()
  assert.equal(event.documentKey._id, 3)
  assert.notDeepEqual(event._id, before)
  assert.deepEqual(cur.resumeToken, event._id)
  cur.rewind()
  assert.equal(cur.resumeToken, undefined)
  assert.equal(await cur.tryNext(), null)
  const pending = cur.next()
  await cur.close()
  assert.equal(await pending, null)
  assert.equal(cur.closed, true)
  assert.equal(await cur.next(), null)
})

test('live aggregations handle invalidation, filtering and database scope', async (t) => {
  const db = database(t)
  const c = db.collection('data')
  const cur = c.aggregate([start, split])
  assert.equal(await cur.tryNext(), null)
  const all = db.aggregate([start, { $match: { operationType: 'insert' } }, split])
  assert.equal(await all.tryNext(), null)
  await db.collection('other').insertOne({ _id: 1 })
  await c.insertOne({ _id: 2 })
  await c.drop()
  const rows = await cur.toArray()
  assert.deepEqual(
    rows.map((r) => r.operationType),
    ['insert', 'drop', 'invalidate'],
  )
  assert.ok(rows.every((row) => !Object.hasOwn(row, 'splitEvent')))
  assert.deepEqual([(await all.next()).ns.coll, (await all.next()).ns.coll], ['other', 'data'])
  await all.close()
})

test('client-wide aggregate and watch see the same update lookup across databases', async (t) => {
  const client = new EmbeddedClient()
  t.after(() => client.close())
  const cluster = client
    .db('admin')
    .aggregate([
      { $changeStream: { allChangesForCluster: true, fullDocument: 'updateLookup' } },
      split,
    ])
  const watch = client.watch([split], { fullDocument: 'updateLookup' })
  assert.equal(await cluster.tryNext(), null)
  for (const name of ['red', 'green']) {
    const c = client.db(name).collection('items')
    await c.insertOne({ _id: 1 })
    await c.updateOne({}, { $set: { name } })
    assert.deepEqual(await cluster.next(), await watch.next())
    const row = await cluster.next()
    assert.deepEqual(row, await watch.next())
    assert.equal(row.fullDocument.name, name)
  }
  await cluster.close()
  await watch.close()
})

test('the split stage requires an empty spec and the final position of a stream', async (t) => {
  const db = database(t)
  const c = db.collection('items')
  for (const arg of [1, '', null, [], { extra: 1 }]) {
    const bad = { $changeStreamSplitLargeEvent: arg }
    assert.throws(() => c.watch([bad]), { code: 7182800 })
    await assert.rejects(c.aggregate([bad]).tryNext(), { code: 7182800 })
    await assert.rejects(c.updateOne({}, [bad]), { code: 7182800 })
  }
  assert.throws(() => c.watch([split, split]), { code: 7182802 })
  assert.throws(() => c.watch([split, { $match: {} }]), { code: 7182802 })
  await assert.rejects(c.aggregate([start, split]).project({ x: 1 }).tryNext(), { code: 7182802 })
  await assert.rejects(c.aggregate([split]).tryNext(), { code: 20 })
  await assert.rejects(c.aggregate([{ $facet: { x: [split] } }]).toArray(), { code: 40600 })
  await assert.rejects(c.updateOne({}, [split]), { code: 20 })
  await assert.rejects(db.createCollection('bad', { viewOn: 'items', pipeline: [split] }), {
    code: 20,
  })
  await assert.rejects(
    db.createCollection('stream', { viewOn: 'items', pipeline: [start, split] }),
    { code: 167 },
  )
  await assert.rejects(
    db.transaction((tx) => tx.collection('docs').aggregate([start, split]).tryNext()),
    { code: 263 },
  )
})

test('a one-byte boundary accounts for BSON element names, sort key and post-batch token', () => {
  const _id = { _data: 'ab'.repeat(12) + ':4' }
  const budget = 16 * M + 8192 - calculateObjectSize(_id)
  const row = { _id, a: '', b: 'b'.repeat(8 * M) }
  row.a = 'a'.repeat(budget - calculateObjectSize(row))
  assert.equal(calculateObjectSize(row), budget)
  assert.equal(splitEvent(row, budget, _id), undefined)
  row.b += 'b'
  const fragments = splitEvent(row, calculateObjectSize(row), _id)
  assert.deepEqual(
    fragments.map((r) => r.splitEvent),
    [
      { fragment: 1, of: 2 },
      { fragment: 2, of: 2 },
    ],
  )
  const second = { _data: _id._data + ':f2' }
  const overhead = calculateObjectSize({
    _id: second,
    splitEvent: { fragment: 2, of: 2 },
    $sortKey: [second],
    b: '',
  })
  const doc = { _id, x: 'x'.repeat(4096), b: 'b'.repeat(budget - overhead) }
  assert.equal(splitEvent(doc, calculateObjectSize(doc), _id).length, 2)
  doc.b += 'b'
  assert.throws(() => splitEvent(doc, calculateObjectSize(doc), _id), { code: 7182500 })
})

test('fragment checkpoints survive peeks, byte-limited batches, and later writes', async (t) => {
  const db = database(t)
  const c = db.collection('docs')
  const stream = c.watch([triple, split])
  await c.insertOne({ _id: 1, payload })
  const initial = stream.resumeToken
  assert.ok(await stream.hasNext())
  const before = stream.resumeToken
  assert.notDeepEqual(initial, before)
  assert.equal(await stream.tryNext(0, 100), null)
  assert.deepEqual(stream.resumeToken, before)
  const first = await stream.tryNext()
  const checkpoint = stream.resumeToken
  assert.deepEqual(first._id, checkpoint)
  assert.deepEqual(first.splitEvent, { fragment: 1, of: 3 })
  first._id._data = 'changed'
  first.a[0] = 'changed'
  assert.notEqual(stream.resumeToken._data, 'changed')
  const resume = c.watch([triple, split], { resumeAfter: checkpoint })
  const again = c.watch([triple, split], { startAfter: checkpoint })
  for (const key of ['b', 'z']) {
    const next = await stream.tryNext()
    assert.deepEqual(Object.keys(next), ['_id', 'splitEvent', key])
    assert.equal(next[key][0], payload)
    assert.deepEqual(await resume.tryNext(), next)
    assert.deepEqual(await again.tryNext(), next)
  }
  const done = c.watch([triple, split], { resumeAfter: stream.resumeToken })
  assert.equal(await done.tryNext(), null)
  await c.insertOne({ _id: 2, payload: 'small' })
  const small = await done.tryNext()
  assert.equal(small.splitEvent, undefined)
  assert.equal(small.a[0], 'small')
  assert.deepEqual(await stream.tryNext(), small)
  assert.equal(await stream.tryNext(), null)
})

test('a fragment resume detects a missing split stage, a smaller event and a shorter split', async (t) => {
  const db = database(t)
  const c = db.collection('docs')
  const stream = c.watch([triple, split])
  await c.insertOne({ _id: 1, payload })
  const first = await stream.next()
  const fatal = {
    code: 280,
    details: { codeName: 'ChangeStreamFatalError', errorLabels: ['NonResumableChangeStreamError'] },
  }
  assert.throws(() => c.watch([], { resumeAfter: first._id }), fatal)
  const small = c.watch([split], { resumeAfter: first._id })
  await assert.rejects(small.tryNext(), fatal)
  assert.equal(small.closed, true)
  await stream.next()
  const last = await stream.next()
  const shorter = c.watch([{ $project: { a: copies(9), b: copies(9) } }, split], {
    resumeAfter: last._id,
  })
  await assert.rejects(shorter.tryNext(), fatal)
  const filtered = c.watch([{ $match: { 'documentKey._id': 2 } }, split], { startAfter: first._id })
  await c.insertOne({ _id: 2 })
  assert.equal((await filtered.tryNext()).documentKey._id, 2)
})
test('history eviction keeps buffered parts readable and rejects an expired resume', async (t) => {
  const db = database(t, { changeHistory: { maxEvents: 1 } })
  const c = await db.createCollection('docs')
  const stream = c.watch([triple, split])
  await c.insertOne({ _id: 1, payload })
  const first = await stream.next()
  await c.insertOne({ _id: 2, payload: 'small' })
  assert.throws(() => c.watch([triple, split], { resumeAfter: first._id }), { code: 286 })
  assert.equal((await stream.next()).splitEvent.fragment, 2)
  assert.equal((await stream.next()).splitEvent.fragment, 3)
  assert.equal((await stream.next()).a[0], 'small')
})
test('stored checkpoints reopen inside a fragmented transaction and retain the next event', async (t) => {
  let data
  const storage = {
    async load() {
      return data
    },
    async save(bytes) {
      data = bytes
    },
  }
  const db = await MongoDB.open({ storage })
  const stream = db.watch([triple, split])
  await db.transaction(async (tx) => {
    await tx.collection('docs').insertMany([
      { _id: 1, payload },
      { _id: 2, payload: 'next' },
    ])
  })
  const first = await stream.next()
  await db.close()
  const restored = await MongoDB.open({ storage })
  t.after(() => restored.close())
  const resumed = restored.watch([triple, split], { resumeAfter: first._id })
  assert.equal((await resumed.next()).splitEvent.fragment, 2)
  assert.equal((await resumed.next()).splitEvent.fragment, 3)
  assert.equal((await resumed.next()).a[0], 'next')
})
test('oversized output errors, safe projection and counters use post-pipeline BSON size', async (t) => {
  const db = database(t)
  const c = await db.createCollection('docs')
  const unsplit = c.watch([triple])
  const indivisible = c.watch([{ $project: { nested: { a: copies(17) } } }, split])
  const small = c.watch([triple, { $unset: ['a', 'b'] }, split])
  const works = c.watch([triple, split], { showExpandedEvents: true })
  await c.insertOne({ _id: 1, payload })
  await assert.rejects(unsplit.next(), { code: 10334 })
  await assert.rejects(indivisible.next(), { code: 7182500 })
  assert.ok(unsplit.closed && indivisible.closed)
  assert.equal((await small.next()).splitEvent, undefined)
  assert.equal((await works.next()).splitEvent.of, 3)
  assert.deepEqual(db.changeStreamStats, {
    largeEventsFailed: 1,
    largeEventsSplit: 1,
    showExpandedEvents: 1,
  })
})
test(
  'official driver watch resumes inside a batch and receives each fragment once',
  { timeout: 15000 },
  async (t) => {
    const server = await startServer({ database: 'watch' })
    const client = new MongoClient(server.uri)
    t.after(async () => {
      await client.close()
      await server.close()
    })
    const c = client.db().collection('docs')
    const stream = c.watch([triple, split], { batchSize: 20, maxAwaitTimeMS: 100 })
    assert.equal(await stream.tryNext(), null)
    await c.insertOne({ _id: 1, payload })
    const first = await stream.next()
    assert.deepEqual(stream.resumeToken, first._id)
    await stream.close()
    const resumed = c.watch([triple, split], {
      resumeAfter: first._id,
      batchSize: 1,
      maxAwaitTimeMS: 100,
    })
    const second = await resumed.next(),
      third = await resumed.next()
    assert.deepEqual([second.splitEvent.fragment, third.splitEvent.fragment], [2, 3])
    assert.deepEqual(resumed.resumeToken, third._id)
    await c.insertOne({ _id: 2, payload: 'last' })
    assert.equal((await resumed.next()).a[0], 'last')
    await resumed.close()
    const result = await client.db().admin().command({ serverStatus: 1 })
    assert.equal(result.metrics.changeStreams.largeEventsSplit, 2)
  },
)
