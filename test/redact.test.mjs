import { test } from 'node:test'
import assert from 'node:assert/strict'
import { MongoClient } from 'mongodb'
import { MongoDB, EmbeddedClient, Timestamp, Binary, ObjectId, Decimal128 } from '../dist/index.js'
import { startServer } from '../dist/server.js'

function database(t) {
  const db = MongoDB.memory()
  t.after(() => db.close())
  return db
}
const policy = {
  $redact: {
    $switch: {
      branches: [
        { case: { $eq: ['$visibility', 'private'] }, then: '$$PRUNE' },
        { case: { $eq: ['$$CURRENT.visibility', 'public'] }, then: '$$KEEP' },
      ],
      default: '$$DESCEND',
    },
  },
}
const hidden = { visibility: 'private' }
const snapshot = (db) =>
  db
    .aggregate([
      { $documents: [{}] },
      { $set: { time: '$$CLUSTER_TIME', now: '$$NOW', roles: '$$USER_ROLES' } },
    ])
    .next()

test('redaction prunes whole documents, preserves array nesting and stops at KEEP', async (t) => {
  const db = database(t)
  const c = db.collection('docs')
  const open = { visibility: 'public', detail: hidden }
  const doc = {
    _id: 1,
    items: [hidden, [], [hidden], null, false, 0, '', {}, [[open, hidden]]],
    drop: hidden,
    keep: open,
  }
  await c.insertMany([doc, { _id: 2, ...hidden }])
  const [result] = await c.aggregate([{ $facet: { original: [], visible: [policy] } }]).toArray()
  assert.deepEqual(result.visible, [
    { _id: 1, items: [[], [], null, false, 0, '', {}, [[open]]], keep: open },
  ])
  assert.deepEqual(result.original, [doc, { _id: 2, ...hidden }])
  assert.deepEqual(await c.findOne({ _id: 1 }), doc)
  assert.deepEqual(await c.aggregate([policy, { $count: 'n' }]).toArray(), [{ n: 1 }])
})
test('a policy keeps BSON scalars intact and treats special keys as data', async (t) => {
  const c = database(t).collection('bson')
  const data = {
    at: new Date(100),
    value: Decimal128.fromString('3.125'),
    stamp: new Timestamp({ t: 9, i: 17 }),
    bytes: new Binary(new Uint8Array([1, 2])),
    id: new ObjectId(),
  }
  const keys = JSON.parse(
    '{"__proto__":{"visibility":"private"},"constructor":{"x":1},"toString":{"visibility":"private"}}',
  )
  await c.insertOne({ _id: 1, keys, values: [data, hidden] })
  const row = await c.aggregate([policy]).next()
  assert.deepEqual(row, { _id: 1, keys: { constructor: { x: 1 } }, values: [data] })
  assert.equal(Object.hasOwn((await c.findOne()).keys, '__proto__'), true)
})
test('CURRENT changes at each document while ROOT retains pruned siblings', async (t) => {
  const db = database(t)
  const docs = [{ first: { deny: true, key: 2 }, second: { id: 2 }, third: { id: 3 } }]
  const rule = {
    $redact: {
      $cond: [
        { $or: ['$deny', { $eq: ['$$CURRENT.id', '$$ROOT.first.key'] }] },
        '$$PRUNE',
        '$$DESCEND',
      ],
    },
  }
  assert.deepEqual(await db.aggregate([{ $documents: docs }, rule]).toArray(), [
    { third: { id: 3 } },
  ])
  const letPolicy = {
    $redact: {
      $let: { vars: { CURRENT: { x: '$deny' } }, in: { $cond: ['$x', '$$PRUNE', '$$DESCEND'] } },
    },
  }
  assert.deepEqual(await db.aggregate([{ $documents: docs }, letPolicy]).toArray(), [
    { second: { id: 2 }, third: { id: 3 } },
  ])
})
test('redaction validates declarations before scanning and checks decisions only when reached', async (t) => {
  const c = database(t).collection('empty')
  const run = (...stages) => c.aggregate(stages).toArray()
  await assert.rejects(run({ $redact: '$$bad' }), { code: 17276 })
  await assert.rejects(run(policy, { $project: { decision: '$$KEEP' } }), { code: 17276 })
  await assert.rejects(run({ $redact: { $divide: [1, 0] } }), { code: 2 })
  assert.deepEqual(await run({ $redact: 'wrong' }), [])
  await c.insertMany([
    { _id: 1, action: 'keep' },
    { _id: 2, action: 'KEEP' },
  ])
  assert.deepEqual(await run({ $redact: '$action' }, { $limit: 1 }), [{ _id: 1, action: 'keep' }])
  await assert.rejects(
    c.aggregate([{ $redact: '$action' }], { collation: { locale: 'en', strength: 1 } }).toArray(),
    { code: 17053 },
  )
  await assert.rejects(run({ $redact: { $literal: '$$KEEP' } }), { code: 17053 })
  await assert.rejects(c.updateOne({}, [policy]), { code: 72 })
})
test('generated rows and output writers can stop after a redacted prefix', async (t) => {
  const db = database(t)
  const c = db.collection('samples')
  await c.insertOne({ _id: 0, n: 0 })
  await c
    .aggregate([
      { $densify: { field: 'n', range: { step: 1, bounds: [0, 1000000] } } },
      { $redact: { $cond: [{ $lt: ['$n', 3] }, '$$PRUNE', '$$KEEP'] } },
      { $limit: 2 },
      { $out: 'filtered' },
    ])
    .toArray()
  assert.deepEqual(await db.collection('filtered').distinct('n'), [3, 4])
})
test('command bindings observe lexical scope, declaration order and input dependencies', async (t) => {
  const db = database(t)
  const bind = (bindings) =>
    db
      .aggregate([{ $documents: [{ x: 9 }] }, { $project: { result: '$$result' } }], {
        let: bindings,
      })
      .next()
  assert.deepEqual(await bind({ é: 2, result: { $multiply: ['$$é', 4] } }), { result: 8 })
  assert.deepEqual(await bind({ CURRENT: { x: 4 }, result: '$x' }), { result: 4 })
  assert.deepEqual(await bind({ result: { $literal: '$x' } }), { result: '$x' })
  assert.deepEqual(
    await bind({ result: { $map: { as: 'CURRENT', input: [{ x: 3 }], in: '$x' } } }),
    { result: [3] },
  )
  for (const result of [
    '$x',
    '$$ROOT',
    '$$CURRENT',
    { $getField: 'x' },
    { $cond: [false, '$a', 2] },
  ])
    await assert.rejects(bind({ result }), { code: 4890500 })
  await assert.rejects(bind({ result: '$$later', later: 1 }), { code: 17276 })
  await assert.rejects(bind({ result: '$$NOW' }), { code: 51144 })
  await assert.rejects(bind({ NOW: 1 }), { code: 4738901 })
  await assert.rejects(bind({ 'a.b': 2 }), { code: 9 })
  await assert.rejects(bind([]), { code: 14 })
})
test('the logical clock tracks committed events and isolates transaction snapshots', async (t) => {
  const db = database(t)
  const first = await snapshot(db)
  assert.ok(first.time instanceof Timestamp)
  assert.ok(first.now instanceof Date)
  assert.deepEqual(first.roles, [])
  const stream = db.watch()
  const c = db.collection('items')
  await c.insertOne({ _id: 1 })
  const event = await stream.tryNext()
  const current = await snapshot(db)
  assert.equal(current.time.compare(first.time), 1)
  assert.deepEqual(current.time, event.clusterTime)
  const tx = await db.beginTransaction()
  await tx.db.collection('items').insertOne({ _id: 2 })
  await c.insertOne({ _id: 3 })
  assert.deepEqual((await snapshot(tx.db)).time, current.time)
  await tx.abort()
  assert.deepEqual((await snapshot(db)).time, (await stream.tryNext()).clusterTime)
  const before = await snapshot(db)
  await assert.rejects(c.insertOne({ _id: 1 }), { code: 11000 })
  assert.deepEqual((await snapshot(db)).time, before.time)
  await stream.close()
})
test('command clocks span views, joins, projections and the destination merge', async (t) => {
  const db = database(t)
  const c = db.collection('source')
  await c.insertMany([{ _id: 1, x: hidden }, { _id: 2 }])
  const fields = { instant: '$$NOW', tick: '$$CLUSTER_TIME' }
  const view = await db.createCollection('visible', {
    viewOn: 'source',
    pipeline: [policy, { $set: fields }],
  })
  const current = await snapshot(db)
  assert.equal(await view.estimatedDocumentCount(), 2)
  const docs = await view
    .aggregate([
      { $set: { at: '$$NOW', stamp: '$$CLUSTER_TIME' } },
      { $lookup: { from: 'visible', as: 'all', pipeline: [] } },
    ])
    .toArray()
  for (const doc of docs) {
    assert.deepEqual(doc.stamp, current.time)
    assert.equal(doc.at.valueOf(), doc.instant.valueOf())
    assert.deepEqual(
      doc.all.map((row) => [row.instant, row.tick]),
      [
        [doc.at, doc.stamp],
        [doc.at, doc.stamp],
      ],
    )
  }
  await c
    .aggregate([
      { $set: fields },
      {
        $merge: {
          into: 'source',
          whenMatched: [
            {
              $set: {
                same: {
                  $and: [
                    { $eq: ['$$new.instant', '$$NOW'] },
                    { $eq: ['$$new.tick', '$$CLUSTER_TIME'] },
                  ],
                },
              },
            },
          ],
        },
      },
    ])
    .toArray()
  assert.equal(await c.countDocuments({ same: true }), 2)
})
test('bulk writes, find filters and projections share command constants', async (t) => {
  const client = new EmbeddedClient()
  t.after(() => client.close())
  const db = client.db('a'),
    c = db.collection('docs')
  await c.insertMany([{ _id: 1 }, { _id: 2 }])
  await client.db('b').collection('docs').insertOne({ _id: 3 })
  const before = await snapshot(db)
  assert.deepEqual(before.time, (await snapshot(client.db('b'))).time)
  await c.bulkWrite(
    [1, 2].map((_id) => ({
      updateOne: { filter: { _id }, update: [{ $set: { at: '$$at', tick: '$$tick' } }] },
    })),
    { let: { at: '$$NOW', tick: '$$CLUSTER_TIME' } },
  )
  const rows = await c
    .find(
      { $expr: { $lt: ['$tick', '$$CLUSTER_TIME'] } },
      { projection: { at: 1, tick: 1, roles: '$$USER_ROLES', observed: '$$CLUSTER_TIME' } },
    )
    .toArray()
  assert.equal(rows.length, 2)
  assert.deepEqual(rows[0].tick, before.time)
  assert.deepEqual(rows[0].at, rows[1].at)
  assert.deepEqual(rows[1].roles, [])
  assert.deepEqual(rows[0].observed, (await snapshot(db)).time)
})
test('redacted change streams advance over skipped events and protect resume tokens', async (t) => {
  const c = database(t).collection('source')
  const stream = c.watch([
    { $redact: { $cond: ['$fullDocument.skip', '$$PRUNE', '$$DESCEND'] } },
    policy,
  ])
  const initial = stream.resumeToken
  await c.insertOne({ _id: 1, skip: true })
  assert.equal(await stream.tryNext(), null)
  assert.notDeepEqual(stream.resumeToken, initial)
  const resume = c.watch([policy], { resumeAfter: stream.resumeToken })
  const invalid = c.watch([{ $redact: { $cond: ['$_data', '$$PRUNE', '$$DESCEND'] } }])
  await c.insertOne({ _id: 2, x: hidden })
  assert.deepEqual((await stream.tryNext()).fullDocument, { _id: 2 })
  assert.deepEqual((await resume.tryNext()).fullDocument, { _id: 2 })
  await assert.rejects(invalid.tryNext(), { code: 280 })
  assert.equal(invalid.closed, true)
  await stream.close()
  await resume.close()
})
test('driver cursors retain the same constants across batches and return redacted rows', async (t) => {
  const server = await startServer({ database: 'scope' })
  const client = new MongoClient(server.uri)
  t.after(async () => {
    await client.close()
    await server.close()
  })
  const c = client.db().collection('docs')
  await c.insertMany([
    { _id: 1, x: hidden },
    { _id: 2, items: [hidden, {}] },
  ])
  const cur = c.aggregate(
    [policy, { $set: { at: '$$NOW', tick: '$$CLUSTER_TIME', roles: '$$USER_ROLES' } }],
    { batchSize: 1 },
  )
  const one = await cur.next()
  await c.insertOne({ _id: 3 })
  const two = await cur.next()
  assert.equal(one.x, undefined)
  assert.deepEqual(two.items, [{}])
  assert.deepEqual(two.at, one.at)
  assert.ok(two.tick.equals(one.tick))
  assert.deepEqual(one.roles, [])
  assert.equal(await cur.next(), null)
})

test('persisted views and bounded change history recover the last committed clock', async (t) => {
  let data
  const options = {
    storage: {
      async load() {
        return data
      },
      async save(bytes) {
        data = bytes
      },
    },
    changeHistory: { maxEvents: 1 },
  }
  const db = await MongoDB.open(options)
  await db.createCollection('public', {
    viewOn: 'docs',
    pipeline: [policy, { $set: { clock: '$$CLUSTER_TIME' } }],
  })
  const c = db.collection('docs')
  await c.insertOne({ _id: 1, a: hidden })
  await c.insertOne({ _id: 2, ...hidden })
  const before = await snapshot(db)
  await db.close()
  const restored = await MongoDB.open(options)
  t.after(() => restored.close())
  assert.deepEqual((await snapshot(restored)).time, before.time)
  assert.deepEqual(await restored.collection('public').find().toArray(), [
    { _id: 1, clock: before.time },
  ])
  await restored.collection('docs').insertOne({ _id: 3 })
  assert.equal((await snapshot(restored)).time.compare(before.time), 1)
})

test('command expressions distinguish missing search metadata, document dependencies and invalid names', async (t) => {
  const db = database(t)
  const bind = ($meta) =>
    db
      .aggregate([{ $documents: [{}] }, { $project: { v: { $type: '$$v' } } }], {
        let: { v: { $meta } },
      })
      .next()
  assert.deepEqual(await bind('searchScore'), { v: 'missing' })
  await assert.rejects(bind('textScore'), { code: 4890500 })
  await assert.rejects(bind('unknown'), { code: 17308 })
  await assert.rejects(bind(null), { code: 17307 })
})
