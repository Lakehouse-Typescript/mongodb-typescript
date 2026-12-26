import { test } from 'node:test'
import assert from 'node:assert/strict'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import 'fake-indexeddb/auto'
import { MongoClient } from 'mongodb'
import { startServer } from '../dist/server.js'
import {
  BSONDate,
  BSONError,
  EJSON,
  Long,
  MongoDB,
  serialize,
  deserialize,
  Decimal128,
} from '../dist/index.js'

const earliest = -(1n << 63n),
  latest = (1n << 63n) - 1n
test('BSON and Extended JSON round-trip every bit of extreme date values', () => {
  for (const ms of [
    earliest,
    earliest + 1n,
    -8640000000000001n,
    8640000000000001n,
    latest - 1n,
    latest,
  ]) {
    const input = new BSONDate(ms)
    const doc = { at: input }
    const encoded = serialize(doc)
    assert.equal(new DataView(encoded.buffer, encoded.byteOffset).getBigInt64(8, true), ms)
    const decoded = deserialize(encoded)
    assert.ok(decoded.at instanceof Date)
    assert.ok(decoded.at instanceof BSONDate)
    assert.equal(decoded.at.toBigInt(), ms)
    for (const relaxed of [true, false]) {
      const json = EJSON.serialize(doc, { relaxed })
      assert.deepEqual(json, { at: { $date: { $numberLong: String(ms) } } })
      assert.equal(EJSON.deserialize(json, { relaxed }).at.toBigInt(), ms)
    }
  }
  for (const n of [-8640000000000000, 0, 8640000000000000]) {
    const { at } = deserialize(serialize({ at: new Date(n) }))
    assert.equal(at.constructor, Date)
    assert.equal(+at, n)
  }
  assert.throws(() => new BSONDate(latest + 1n), BSONError)
  assert.throws(
    () => EJSON.parse('{"at":{"$date":{"$numberLong":"9223372036854775808"}}}'),
    BSONError,
  )
})
test('extreme dates stay distinct in unique indexes, sorted reads and TTL scans', async (t) => {
  const db = MongoDB.memory({ ttlMonitorIntervalMS: 0 })
  t.after(() => db.close())
  const c = db.collection('extremes')
  await c.createIndex({ at: 1 }, { unique: true, expireAfterSeconds: 0 })
  await c.insertMany(
    [latest, earliest + 1n, latest - 1n, earliest].map((ms, i) => ({
      _id: i,
      at: new BSONDate(ms),
    })),
  )
  await c.insertOne({ _id: 4, at: new Date(0) })
  assert.deepEqual(
    (await c.find().sort({ at: 1 }).toArray()).map((d) => d._id),
    [3, 1, 4, 2, 0],
  )
  assert.equal((await c.findOne({ at: new BSONDate(latest - 1n) }))._id, 2)
  await assert.rejects(c.insertOne({ _id: 5, at: new BSONDate(earliest) }), { code: 11000 })
  assert.equal((await db.runTTLPass(new Date(-1))).deletedCount, 2)
  assert.deepEqual(
    (await c.find().sort({ at: 1 }).toArray()).map((d) => d._id),
    [4, 2, 0],
  )
})
test('extreme dates retain millisecond resolution in arithmetic and calendar expressions', async (t) => {
  const db = MongoDB.memory()
  t.after(() => db.close())
  const low = { $toDate: Long.MIN_VALUE },
    high = { $toDate: Long.MAX_VALUE }
  const run = (output) => db.aggregate([{ $documents: [{}] }, { $project: output }]).next()
  const r = await run({
    min: { $dateToParts: { date: low } },
    max: { $dateToParts: { date: high } },
    ms: { $toLong: { $subtract: [high, 1] } },
    n: { $toDecimal: low },
    diff: { $subtract: [high, low] },
    date: { $add: [new Date(0), Long.MAX_VALUE] },
    decimal: { $add: [new Date(0), Decimal128.fromString('2.5')] },
    neg: { $add: [new Date(0), -0.5] },
  })
  assert.deepEqual(r.min, {
    year: -292275055,
    month: 5,
    day: 16,
    hour: 16,
    minute: 47,
    second: 4,
    millisecond: 192,
  })
  assert.deepEqual(r.max, {
    year: 292278994,
    month: 8,
    day: 17,
    hour: 7,
    minute: 12,
    second: 55,
    millisecond: 807,
  })
  assert.equal(r.ms.toBigInt(), latest - 1n)
  assert.equal(String(r.n), String(earliest))
  assert.equal(r.diff.toBigInt(), -1n)
  assert.equal(r.date.toBigInt(), latest)
  assert.equal(+r.decimal, 2)
  assert.equal(+r.neg, -1)
  for (const [expr, code] of [
    [{ $add: [high, 1] }, 15],
    [{ $subtract: [low, 1] }, 15],
    [{ $add: [low, high] }, 16612],
    [{ $toString: high }, 18537],
    [{ $dateDiff: { startDate: low, endDate: high, unit: 'millisecond' } }, 5166308],
    [{ $dateAdd: { startDate: high, amount: 1, unit: 'millisecond' } }, 159],
  ])
    await assert.rejects(run({ v: expr }), { code })
})

test('file and IndexedDB recovery retain exact dates for driver projections', async (t) => {
  const folder = await mkdtemp(join(tmpdir(), 'mongo-dates-'))
  t.after(() => rm(folder, { recursive: true, force: true }))
  for (const options of [{ path: join(folder, 'dates') }, { indexedDB: 'extreme-dates' }]) {
    const db = await MongoDB.open(options)
    try {
      const c = db.collection('events')
      await c.createIndex({ at: 1 }, { unique: true })
      await c.insertMany([latest, earliest].map((ms, _id) => ({ _id, at: new BSONDate(ms) })))
    } finally {
      await db.close()
    }
    const reopened = await MongoDB.open(options)
    const server = await startServer({ db: reopened })
    const client = new MongoClient(server.uri, { promoteLongs: false })
    try {
      const rows = await reopened.collection('events').find().sort({ at: 1 }).toArray()
      assert.deepEqual(
        rows.map((row) => row.at.toBigInt()),
        [earliest, latest],
      )
      const projected = await client
        .db()
        .collection('events')
        .aggregate([{ $project: { ms: { $toLong: '$at' } } }, { $sort: { ms: 1 } }])
        .toArray()
      assert.deepEqual(
        projected.map((row) => row.ms.toBigInt()),
        [earliest, latest],
      )
    } finally {
      await client.close()
      await server.close()
      await reopened.close()
    }
  }
})
