import { test } from 'node:test'
import assert from 'node:assert/strict'
import { Binary as WireBinary, MongoClient } from 'mongodb'
import { Binary, EmbeddedClient, MongoDB, Long, Decimal128 } from '../dist/index.js'
import { startServer } from '../dist/server.js'

const on = { samplesPerSecond: -1 }
const off = { samplesPerSecond: 0 }
const transform = (Type = Binary, n = 32) => ({
  transformIdentifiers: {
    algorithm: 'hmac-sha-256',
    hmacKey: new Type(new Uint8Array(n).fill(1), 8),
  },
})
const fixture = async (t) => {
  const db = MongoDB.memory({ databaseName: 'shop' })
  t.after(() => db.close())
  const items = db.collection('items')
  await items.insertMany(
    Array.from({ length: 12 }, (_, i) => ({ _id: i, x: i % 3, label: 'sensitive-' + i })),
  )
  await items.createIndex({ x: 1 })
  return { db, items }
}
test('statistics coalesce matching typed shapes, track index work and return independent BSON snapshots', async (t) => {
  const { db, items } = await fixture(t)
  await items.findOne({ x: 1 })
  assert.deepEqual(await db.queryStats().toArray(), [])
  db.configureQueryStats(on)
  await Promise.all([1, 2, 42].map((x) => items.find({ x }).toArray()))
  await items.find({ x: 'sensitive-4' }).toArray()
  await items.find({ x: 0 }).explain('executionStats')
  await items.updateOne({ x: 1 }, { $set: { label: 'updated' } })
  db.configureQueryStats(off)
  const rows = await db.queryStats().toArray()
  assert.equal(rows.length, 2)
  const row = rows.find((r) => r.key.queryShape.filter.x.$eq === '?number')
  assert.equal(
    row.queryShapeHash,
    '21BE0AF90C00D02FCD4B4676CA489ACDF28BEACA4AE33DA7CFAD4BFB7A5CDF51',
  )
  assert.match(row.keyHash, /^[A-Za-z0-9+/]{43}=$/)
  assert.ok(row.metrics.execCount instanceof Long)
  assert.equal(Number(row.metrics.execCount), 3)
  for (const k of ['docsReturned', 'docsExamined', 'keysExamined']) {
    const m = row.metrics[k]
    assert.ok(m.sumOfSquares instanceof Decimal128)
    assert.deepEqual(
      [Number(m.min), Number(m.max), Number(m.sum), String(m.sumOfSquares)],
      [0, 4, 8, '32'],
    )
  }
  assert.equal(Number(row.metrics.hasSortStage.false), 3)
  assert.ok(
    row.metrics.firstSeenTimestamp <= row.metrics.latestSeenTimestamp &&
      row.metrics.latestSeenTimestamp <= row.asOf,
  )
  assert.ok(!JSON.stringify(rows).includes('sensitive-4'))
  row.key.queryShape.cmdNs.db = 'edited'
  row.metrics.firstSeenTimestamp.setTime(0)
  const again = (await db.queryStats().toArray()).find((r) => r.keyHash === row.keyHash)
  assert.equal(again.key.queryShape.cmdNs.db, 'shop')
  assert.ok(again.metrics.firstSeenTimestamp.getTime() > 0)
})
test('embedded statistics follow partial reads, rewind, explicit close and exhaustion', async (t) => {
  const { db, items } = await fixture(t)
  db.configureQueryStats(on)
  const cursor = items.find({}).batchSize(3)
  assert.ok(await cursor.hasNext())
  await cursor.next()
  await cursor.next()
  cursor.rewind()
  await cursor.next()
  await cursor.close()
  await cursor.close()
  await items.find({}).batchSize(5).toArray()
  db.configureQueryStats(off)
  const [row] = await db.queryStats().toArray()
  assert.equal(Number(row.metrics.execCount), 3)
  assert.equal(Number(row.metrics.docsReturned.sum), 15)
  assert.equal(String(row.metrics.docsReturned.sumOfSquares), '149')
})
test('masked query statistics preserve shapes and identifiers across joins and dotted paths', async (t) => {
  const { db, items } = await fixture(t)
  db.configureQueryStats(on)
  await items.find({ 'contact.label': 'secret' }).hint('x_1').toArray()
  await items
    .aggregate([
      {
        $lookup: {
          from: 'others',
          as: 'matched',
          localField: 'contact.label',
          foreignField: 'otherLabel',
        },
      },
      { $group: { _id: '$contact.label', total: { $sum: 1 } } },
    ])
    .toArray()
  db.configureQueryStats(off)
  const raw = await db.queryStats().toArray(),
    masked = await db.queryStats(transform()).toArray()
  assert.deepEqual(
    masked.map((x) => x.keyHash),
    raw.map((x) => x.keyHash),
  )
  assert.deepEqual(
    masked.map((x) => x.queryShapeHash),
    raw.map((x) => x.queryShapeHash),
  )
  const shape = masked[0].key.queryShape
  assert.equal(shape.cmdNs.db, 'N+439/B6QvVe7f1l+1dqm0rlHFr2BN1U3dtH7WWHn1k=')
  const [path] = Object.keys(shape.filter)
  assert.equal(path.split('.').length, 2)
  const [join, group] = masked[1].key.queryShape.pipeline
  assert.equal(join.$lookup.from, masked[1].key.otherNss[0].coll)
  assert.equal(join.$lookup.localField, path)
  assert.equal(group.$group._id, '$' + path)
  const text = JSON.stringify(masked)
  for (const s of [
    'contact',
    'label',
    'others',
    'secret',
    'x_1',
    'otherLabel',
    'matched',
    'items',
    'shop',
  ])
    assert.ok(!text.includes(s), s)
  await assert.rejects(db.queryStats(transform(Binary, 31)).toArray(), { code: 2 })
})
test('statistics are shared by one embedded client and bounded by the configured cache size', async (t) => {
  const owner = new EmbeddedClient()
  t.after(() => owner.close())
  const a = owner.db('a'),
    b = owner.db('b')
  a.configureQueryStats({ ...on, cacheSize: '0.01MB' })
  for (let i = 0; i < 60; i++)
    await a
      .collection('events')
      .find({ ['field' + i]: i })
      .toArray()
  await b.collection('events').find({ last: 1 }).toArray()
  a.configureQueryStats(off)
  const all = await b.queryStats().toArray()
  assert.ok(all.length > 1 && all.length < 61)
  assert.ok(all.some((r) => r.key.queryShape.cmdNs.db === 'b'))
  assert.ok(!all.some((r) => r.key.queryShape.filter.field0))
  const pipeline = [
    { $queryStats: {} },
    { $group: { _id: '$key.queryShape.cmdNs.db', n: { $sum: 1 } } },
    { $sort: { _id: 1 } },
  ]
  await assert.rejects(a.aggregate(pipeline).toArray(), { code: 73 })
  const counts = await owner.db('admin').aggregate(pipeline).toArray()
  assert.deepEqual(counts, [
    { _id: 'a', n: all.length - 1 },
    { _id: 'b', n: 1 },
  ])
  b.configureQueryStats({ cacheSize: '0MB' })
  await assert.rejects(a.queryStats().toArray(), { code: 6579000 })
  a.configureQueryStats({ cacheSize: '1MB' })
  assert.deepEqual(await b.queryStats().toArray(), [])
})
test('the driver counts a cursor once at close, reports rate limits and preserves pipeline semantics', async (t) => {
  const s = await startServer({ database: 'shop' })
  const client = new MongoClient(s.uri)
  t.after(async () => {
    await client.close()
    await s.close()
  })
  const d = client.db('shop'),
    a = client.db('admin'),
    items = d.collection('items')
  const rate = (internalQueryStatsRateLimit) =>
    a.command({ setParameter: 1, internalQueryStatsRateLimit })
  const summary = () =>
    a
      .aggregate([
        { $queryStats: {} },
        { $match: { 'key.queryShape.command': 'find' } },
        { $project: { _id: 0, n: '$metrics.execCount', docs: '$metrics.docsReturned.sum' } },
      ])
      .toArray()
  await items.insertMany(Array.from({ length: 12 }, (_, x) => ({ x })))
  assert.equal((await rate(-1)).was, 0)
  const cursor = items.find({}).batchSize(3)
  await cursor.next()
  assert.deepEqual(await summary(), [])
  await cursor.close()
  assert.deepEqual(await summary(), [{ n: 1, docs: 3 }])
  await items.find({}).batchSize(4).toArray()
  assert.deepEqual(await summary(), [{ n: 2, docs: 15 }])
  await rate(1)
  for (let i = 0; i < 5; i++) await items.findOne({ x: i })
  await rate(0)
  const { metrics } = await a.command({ serverStatus: 1 })
  assert.ok(metrics.queryStats.queryStatsStoreSizeEstimateBytes > 0)
  assert.equal(metrics.queryStats.numRateLimitedRequests, 4)
  await assert.rejects(rate(-2), { code: 2 })
  await assert.rejects(a.command({ setParameter: 1, internalQueryStatsCacheSize: '3KB' }), {
    code: 6007012,
  })
  await assert.rejects(a.aggregate([{ $queryStats: { unknown: true } }]).toArray(), { code: 40415 })
})
test('cluster privileges distinguish clear and transformed query statistics', async (t) => {
  const pwd = 'stats-password'
  const s = await startServer({
    database: 'shop',
    auth: {
      users: [
        { user: 'root', pwd, roles: ['root'] },
        { user: 'viewer', pwd, roles: ['masked'] },
        { user: 'monitor', pwd, roles: ['clusterMonitor'] },
        { user: 'reader', pwd, roles: ['readAnyDatabase'] },
      ],
      roles: [
        {
          role: 'masked',
          db: 'admin',
          roles: [],
          privileges: [{ resource: { cluster: true }, actions: ['queryStatsReadTransformed'] }],
        },
      ],
    },
  })
  const clients = []
  t.after(async () => {
    await Promise.all(clients.map((c) => c.close()))
    await s.close()
  })
  const use = (user) => {
    const c = new MongoClient(s.uri, {
      auth: { username: user, password: pwd },
      authSource: 'admin',
    })
    clients.push(c)
    return c
  }
  const root = use('root'),
    viewer = use('viewer'),
    monitor = use('monitor'),
    reader = use('reader')
  const list = (client, params = {}) =>
    client
      .db('admin')
      .aggregate([{ $queryStats: params }])
      .toArray()
  await root.db('admin').command({ setParameter: 1, internalQueryStatsRateLimit: -1 })
  await root.db('shop').collection('items').findOne({ x: 1 })
  await root.db('admin').command({ setParameter: 1, internalQueryStatsRateLimit: 0 })
  await assert.rejects(list(reader), { code: 13 })
  await assert.rejects(list(reader, transform(WireBinary)), { code: 13 })
  await assert.rejects(list(viewer), { code: 13 })
  const [masked] = await list(viewer, transform(WireBinary))
  const [raw] = await list(monitor)
  assert.equal(raw.key.queryShape.cmdNs.db, 'shop')
  assert.notEqual(masked.key.queryShape.cmdNs.db, 'shop')
  assert.equal(masked.keyHash, raw.keyHash)
})

test('output stages keep destination identities separate from literal values', async (t) => {
  const { db, items } = await fixture(t)
  db.configureQueryStats(on)
  await items.aggregate([{ $out: 'rollups' }]).toArray()
  await items
    .aggregate([
      { $merge: { into: 'rollups', whenMatched: [{ $set: { details: 'private data' } }] } },
    ])
    .toArray()
  db.configureQueryStats(off)
  const rows = await db.queryStats().toArray()
  assert.equal(rows.length, 2)
  for (const row of rows) {
    assert.deepEqual(row.key.otherNss, [{ db: 'shop', coll: 'rollups' }])
    assert.equal(row.key.collectionType, 'collection')
    assert.equal(Number(row.metrics.docsReturned.sum), 0)
  }
  const entry = rows.find((r) => r.key.queryShape.pipeline[0].$merge)
  assert.equal(entry.key.queryShape.pipeline[0].$merge.whenMatched[0].$set.details, '?string')
  assert.ok(!JSON.stringify(rows).includes('private data'))
  const masked = await db.queryStats(transform()).toArray()
  const text = JSON.stringify(masked)
  for (const term of ['private data', 'details', 'rollups', 'items', 'shop'])
    assert.ok(!text.includes(term))
  for (const row of masked) {
    const stage = row.key.queryShape.pipeline[0]
    assert.deepEqual(stage.$out ?? stage.$merge.into, row.key.otherNss[0])
  }
})
