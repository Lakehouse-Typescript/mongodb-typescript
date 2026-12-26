import { test } from 'node:test'
import assert from 'node:assert/strict'
import { MongoClient } from 'mongodb'
import { Double, MongoDB } from '../dist/index.js'
import { startServer } from '../dist/server.js'

function memory(t) {
  const db = MongoDB.memory({ ttlMonitorIntervalMS: 0 })
  t.after(() => db.close())
  return db
}
const point = (x, y) => ({ type: 'Point', coordinates: [x, y] })
const near = (x, y, options = {}) => ({ p: { $near: { $geometry: point(x, y), ...options } } })
const ids = async (cursor) => (await cursor.toArray()).map((d) => d._id)
const degree = (6378100 * Math.PI) / 180
const close = (actual, expected) =>
  assert(Math.abs(Number(actual) - expected) < 1e-6, actual + ' vs ' + expected)
const square = (a, b) => [
  [a, a],
  [b, a],
  [b, b],
  [a, b],
  [a, a],
]
const randomSource = () => {
  let state = 593
  return () => (state = (Math.imul(1664525, state) + 1013904223) >>> 0) / 2 ** 32
}

test('spherical nearest neighbors match a full angular sort at poles and across the date line', async (t) => {
  const c = memory(t).collection('world'),
    rand = randomSource()
  const location = () => [rand() * 360 - 180, rand() * 180 - 90]
  const rows = Array.from({ length: 3000 }, (_, i) => ({ _id: i, p: location() }))
  await c.insertMany(rows)
  await c.createIndex({ p: '2dsphere' })
  const rad = Math.PI / 180
  for (const center of [
    [179.99, 0],
    [-179.99, -10],
    [0, 90],
    [0, -90],
    [102, 88],
    [0, 0],
    ...Array.from({ length: 14 }, location),
  ]) {
    const [lon, lat] = center.map((x) => x * rad)
    const full = rows
      .map(({ _id, p }) => {
        const [x, y] = p.map((v) => v * rad)
        const distance = Math.acos(
          Math.sin(y) * Math.sin(lat) + Math.cos(y) * Math.cos(lat) * Math.cos(x - lon),
        )
        return { _id, distance }
      })
      .sort((a, b) => a.distance - b.distance)
    const top = () =>
      c
        .find({ p: { $nearSphere: center } })
        .skip(3)
        .limit(7)
    assert.deepEqual(
      await ids(top()),
      full.slice(3, 10).map((r) => r._id),
    )
    const plan = await top().explain('executionStats')
    assert.equal(plan.stage, 'GEO_NEAR_2DSPHERE')
    assert(plan.totalDocsExamined < rows.length / 2)
    const radius = full[35].distance + 1e-9
    const selected = c
      .find({ p: { $geoWithin: { $centerSphere: [center, radius] } } })
      .sort({ _id: 1 })
    assert.deepEqual(
      await ids(selected),
      full
        .slice(0, 36)
        .map((r) => r._id)
        .sort((a, b) => a - b),
    )
  }
  for (const radius of [0.2, 1.6, 2.9, Math.PI]) {
    const filter = { p: { $geoWithin: { $centerSphere: [[175, 70], radius] } } }
    assert.deepEqual(
      await ids(c.find(filter).sort({ _id: 1 })),
      await ids(c.find(filter).hint({ $natural: 1 }).sort({ _id: 1 })),
    )
  }
})

test('planar scans refine colliding cells, honor bounds, and keep the closest of multiple locations', async (t) => {
  const c = memory(t).collection('plane')
  await c.createIndex({ p: '2d' }, { min: -1000, max: 1000, bits: 4 })
  await c.insertMany([
    {
      _id: 1,
      p: [
        [9, 10],
        [3, 4],
      ],
    },
    { _id: 2, p: [1, 1] },
    { _id: 3, p: [600, 800] },
    {
      _id: 4,
      p: [
        [0, 0],
        [2, 2],
      ],
    },
    { _id: 5 },
  ])
  assert.deepEqual(
    await ids(c.find({ p: { $near: [0, 0], $minDistance: 1, $maxDistance: 5 } })),
    [2, 1],
  )
  const stage = {
    $geoNear: {
      near: [0, 0],
      distanceField: 'result.d',
      includeLocs: 'result.p',
      query: { _id: { $ne: 4 } },
      distanceMultiplier: 2,
    },
  }
  const found = await c.aggregate([stage, { $skip: 1 }, { $limit: 1 }]).next()
  assert.deepEqual(found.result, { d: new Double(10), p: [3, 4] })
  assert.deepEqual(
    await ids(
      c.find({
        p: {
          $geoWithin: {
            $box: [
              [500, 700],
              [700, 900],
            ],
          },
        },
      }),
    ),
    [3],
  )
  await assert.rejects(c.insertOne({ _id: 6, p: [1001, 9] }), { code: 13027 })
  assert.equal(await c.countDocuments(), 5)
  assert((await c.validate()).valid)
})

test('near metadata exposes the matched location, with meters for GeoJSON and radians for legacy origins', async (t) => {
  const c = memory(t).collection('cities')
  await c.insertMany([
    { _id: 1, p: point(1, 0) },
    { _id: 2, p: [2, 0] },
    { _id: 3, p: null },
    { _id: 4 },
  ])
  await c.createIndex({ p: '2dsphere' })
  const projection = { d: { $meta: 'geoNearDistance' }, location: { $meta: 'geoNearPoint' } }
  const first = await c.find(near(0, 0), { projection }).next()
  close(first.d, degree)
  assert.deepEqual(first.location, point(1, 0))
  first.location.coordinates[0] = 17
  assert.deepEqual((await c.findOne({ _id: 1 })).p, point(1, 0))
  close((await c.find({ p: { $nearSphere: [0, 0] } }, { projection }).next()).d, Math.PI / 180)
  assert.deepEqual(
    await ids(c.find(near(0, 0, { $minDistance: 150000, $maxDistance: 250000 }))),
    [2],
  )
  assert.deepEqual(await ids(c.find(near(0, 0)).sort({ _id: -1 }).limit(1)), [2])
  assert.equal((await c.validate()).keysPerIndex.p_2dsphere, 2)
})

test('polygon holes and crossing lines distinguish containment from intersection', async (t) => {
  const c = memory(t).collection('regions')
  const polygon = { type: 'Polygon', coordinates: [square(-10, 10), square(-2, 2).reverse()] }
  await c.insertMany([
    { _id: 1, p: point(0, 0) },
    { _id: 2, p: point(3, 3) },
    {
      _id: 3,
      p: {
        type: 'LineString',
        coordinates: [
          [-5, 0],
          [5, 0],
        ],
      },
    },
    {
      _id: 4,
      p: {
        type: 'LineString',
        coordinates: [
          [-20, 5],
          [20, 5],
        ],
      },
    },
    { _id: 5, p: point(45, 0) },
  ])
  const inside = { p: { $geoWithin: { $geometry: polygon } } }
  const hits = { p: { $geoIntersects: { $geometry: polygon } } }
  for (const indexed of [false, true]) {
    if (indexed) await c.createIndex({ p: '2dsphere' })
    assert.deepEqual(await ids(c.find(inside)), [2])
    assert.deepEqual(await ids(c.find(hits).sort({ _id: 1 })), [2, 3, 4])
    assert.equal(await c.countDocuments(hits), 3)
  }
  const closest = await c
    .aggregate([{ $geoNear: { near: point(0, 0), distanceField: 'distance' } }, { $limit: 2 }])
    .toArray()
  assert.deepEqual(closest.map((d) => d._id).sort(), [1, 3])
  for (const row of closest) close(row.distance, 0)
})

test('partial and hidden geographic indexes require eligible filters and track executed reads', async (t) => {
  const db = memory(t),
    c = db.collection('venues')
  await c.insertMany([
    { _id: 1, active: false, p: [1, 0] },
    { _id: 2, active: true, p: [2, 0] },
  ])
  await c.createIndex(
    { p: '2dsphere' },
    { name: 'activeLocations', partialFilterExpression: { active: true } },
  )
  const query = { active: true, ...near(0, 0) }
  await assert.rejects(c.find(near(0, 0)).toArray(), { code: 291 })
  assert.deepEqual(await ids(c.find(query)), [2])
  const stat = await c
    .aggregate([{ $indexStats: {} }, { $match: { name: 'activeLocations' } }])
    .next()
  assert.equal(Number(stat.accesses.ops), 1)
  await db.modifyCollection('venues', { index: { name: 'activeLocations', hidden: true } })
  await assert.rejects(c.find(query).toArray(), { code: 291 })
  await db.modifyCollection('venues', { index: { name: 'activeLocations', hidden: false } })
  assert.deepEqual(await ids(c.find(query)), [2])
})

test('updates, failed writes, transaction rollback and recovery keep spatial entries consistent', async (t) => {
  let image
  const storage = {
    async load() {
      return image
    },
    async save(bytes) {
      image = bytes
    },
  }
  const open = () => MongoDB.open({ storage, ttlMonitorIntervalMS: 0 })
  const db = await open(),
    c = db.collection('routes')
  await c.createIndex({ p: '2dsphere' })
  await c.insertMany([
    { _id: 1, p: [1, 0] },
    { _id: 2, p: [2, 0] },
    { _id: 3, p: [3, 0] },
  ])
  const order = async (db) => ids(db.collection('routes').find(near(0, 0)))
  await assert.rejects(c.updateOne({ _id: 1 }, { $set: { p: [200, 0] } }), { code: 16755 })
  assert.deepEqual(await order(db), [1, 2, 3])
  for (const commit of [false, true]) {
    const tx = await db.beginTransaction()
    await tx.db.collection('routes').updateOne({ _id: 1 }, { $set: { p: [4, 0] } })
    await tx.db.collection('routes').deleteOne({ _id: 2 })
    assert.deepEqual(await order(tx.db), [3, 1])
    assert.deepEqual(await order(db), [1, 2, 3])
    if (commit) await tx.commit()
    else await tx.abort()
  }
  assert.deepEqual(await order(db), [3, 1])
  await db.close()
  const restored = await open()
  t.after(() => restored.close())
  assert.deepEqual(await order(restored), [3, 1])
  assert((await restored.collection('routes').validate()).valid)
})

test('near validation separates index, query and aggregation errors on empty input', async (t) => {
  const db = memory(t),
    c = db.collection('empty')
  const geo = { $geoNear: { near: point(0, 0), distanceField: 'd' } }
  await assert.rejects(c.aggregate([geo]).toArray(), { code: 26 })
  await db.createCollection('empty')
  await assert.rejects(c.aggregate([geo]).toArray(), { code: 27 })
  await assert.rejects(c.find(near(0, 0)).toArray(), { code: 291 })
  await assert.rejects(c.countDocuments(near(0, 0)), { code: 5626500 })
  await assert.rejects(c.aggregate([{ $match: {} }, geo]).toArray(), { code: 27 })
  await assert.rejects(c.aggregate([{ $match: { g: 1 } }, geo]).toArray(), { code: 40603 })
  await assert.rejects(c.aggregate([{ $facet: { places: [geo] } }]).toArray(), { code: 40600 })
  await c.createIndex({ p: '2dsphere' })
  await assert.rejects(c.find({ p: { $near: [0, 0] } }).toArray(), { code: 291 })
  await assert.rejects(c.find(near(0, 0, { $maxDistance: -1 })).toArray(), { code: 2 })
  await c.createIndex({ q: '2dsphere' })
  await assert.rejects(c.aggregate([geo]).toArray(), { code: 27 })
})

test('driver cursors and correlated lookups resolve a separate origin for each input', async (t) => {
  const db = memory(t),
    server = await startServer({ database: 'localgeo', db })
  const client = new MongoClient(server.uri)
  try {
    const places = client.db().collection('places'),
      starts = client.db().collection('starts')
    await places.createIndex({ p: '2dsphere' })
    await places.insertMany([
      { _id: 1, p: point(-179, 0) },
      { _id: 2, p: point(150, 0) },
      { _id: 3, p: point(1, 0) },
    ])
    assert.deepEqual(await ids(places.find(near(179, 0)).batchSize(1)), [1, 2, 3])
    await starts.insertMany([
      { _id: 1, p: point(179, 0) },
      { _id: 2, p: point(0, 0) },
    ])
    const rows = await starts
      .aggregate(
        [
          {
            $lookup: {
              from: 'places',
              as: 'closest',
              let: { origin: '$p' },
              pipeline: [
                {
                  $geoNear: {
                    near: '$$origin',
                    key: 'p',
                    distanceField: 'km',
                    distanceMultiplier: 0.001,
                  },
                },
                { $limit: 1 },
              ],
            },
          },
          { $sort: { _id: 1 } },
        ],
        { batchSize: 1 },
      )
      .toArray()
    assert.deepEqual(
      rows.map((r) => r.closest[0]._id),
      [1, 3],
    )
    close(rows[0].closest[0].km, degree * 0.002)
    close(rows[1].closest[0].km, degree * 0.001)
  } finally {
    await client.close()
    await server.close()
  }
})

test('geoNear preserves raw distances through row transformations and fan-out, with double BSON types', async (t) => {
  const c = memory(t).collection('map')
  await c.createIndex({ p: '2d' })
  await c.insertMany([
    { _id: 1, p: [0, 0] },
    { _id: 2, p: [3, 4] },
  ])
  const stage = { $geoNear: { near: [0, 0], distanceMultiplier: 2, distanceField: 'd' } }
  const dist = { $meta: 'geoNearDistance' }
  const rows = await c
    .aggregate([
      stage,
      { $addFields: { t: { $type: '$d' } } },
      { $unwind: '$p' },
      { $project: { t: 1, d: 1, raw: dist, loc: { $meta: 'geoNearPoint' } } },
    ])
    .toArray()
  assert.deepEqual(
    rows.map((r) => [r.t, r.d, r.raw, r.loc]),
    [0, 0, 5, 5].map((d) => ['double', new Double(d * 2), new Double(d), d ? [3, 4] : [0, 0]]),
  )
  const replaced = await c
    .aggregate([stage, { $replaceWith: { $literal: { a: 1 } } }, { $project: { d: dist } }])
    .toArray()
  assert.deepEqual(replaced, [{ d: new Double(0) }, { d: new Double(5) }])
  assert.deepEqual(
    await c.aggregate([stage, { $group: { _id: null } }, { $project: { d: dist } }]).toArray(),
    [{ _id: null }],
  )
})

test('time-series points use measurement keys in bucket listings and reject shapes atomically', async (t) => {
  const db = memory(t)
  const c = await db.createCollection('telemetry', {
    timeseries: { timeField: 't', metaField: 'tag' },
  })
  await c.createIndex({ p: '2dsphere' })
  await c.createIndex({ 'tag.p': '2dsphere' })
  const buckets = db.collection('system.buckets.telemetry')
  const keys = Object.fromEntries((await buckets.indexes()).map((r) => [r.name, r.key]))
  assert.deepEqual(keys.p_2dsphere, { 'data.p': '2dsphere_bucket' })
  assert.deepEqual(keys['tag.p_2dsphere'], { 'meta.p': '2dsphere' })
  const line = {
    type: 'LineString',
    coordinates: [
      [0, 0],
      [1, 1],
    ],
  }
  await assert.rejects(c.insertOne({ t: new Date(0), p: line }), { code: 183493 })
  await assert.rejects(c.insertOne({ t: new Date(0), p: [201, 0] }), { code: 167551 })
  await c.insertOne({ _id: 1, t: new Date(0), tag: { p: line }, p: point(1, 0) })
  const row = await c
    .aggregate([{ $geoNear: { near: point(0, 0), key: 'p', distanceField: 'meters' } }])
    .next()
  close(row.meters, degree)
  assert.equal(await c.countDocuments(), 1)
  assert((await c.validate()).valid)
})
