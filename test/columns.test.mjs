import { test } from 'node:test'
import assert from 'node:assert/strict'
import {
  Binary,
  BSONError,
  Double,
  Long,
  Decimal128,
  ObjectId,
  Timestamp,
  MongoDB,
  serialize,
  deserialize,
  fromHex,
  hex,
} from '../dist/index.js'
import { encodeColumn, decodeColumn } from '../dist/bson/bson-column.js'
import { packable, packWords, unpackWord } from '../dist/bson/simple8b.js'

const column = (hex) => new Binary(fromHex(hex), 7)
const unpack = {
  $_internalUnpackBucket: { timeField: 't', metaField: 'sensor', bucketMaxSpanSeconds: 3600 },
}
const at = new Date('2025-04-01T12:34:56.789Z')
const range = (length, fn) => Array.from({ length }, (_, i) => fn(i))
function roundTrip(values) {
  const bin = encodeColumn(values)
  assert.equal(bin.sub_type, 7)
  const decoded = decodeColumn(bin, values.length)
  // Compare BSON bytes to distinguish Int32, Double, signed zero and Decimal128 cohorts.
  assert.deepEqual(
    serialize({ rows: decoded.map((v) => ({ v })) }),
    serialize({ rows: values.map((v) => ({ v })) }),
  )
  return bin
}

test('MongoDB 8.0.12 scalar, skipped, date and interleaved column fixtures', () => {
  const fixtures = [
    ['100001000000802a0002200002200000', range(6, (i) => i + 1)],
    ['0900950059f195010000800a7d00000000000000', range(6, (i) => new Date(+at + 1000 * i))],
    [
      '80feffffffffffffff10000100000080fbff2700fcffffff00',
      [undefined, 1, undefined, 3, undefined, undefined],
    ],
    [
      'f1220000001061000000000004620013000000103000020000001031000000000000008009800002082080008009000000000000008009800002082080000000',
      range(6, (i) => ({ a: i, b: [2, i] })),
    ],
    [
      'f2130000001030000000000010310001000000008009800002082080008009800002082080000000',
      range(6, (i) => [i, i + 1]),
    ],
    [
      '01000000000000000000a02d00000008000000814e33333333333301cecccccccccccc00a02e0000000000000000',
      range(6, (i) => new Double(i * 0.1)),
    ],
    ['100003000000800f0000000000000000', range(121, () => 3)],
  ]
  for (const [bytes, values] of fixtures) {
    assert.equal(hex(roundTrip(values).buffer), bytes)
    assert.deepEqual(
      serialize({ rows: decodeColumn(column(bytes), values.length) }),
      serialize({ rows: values }),
    )
  }
})

test('Simple8b preserves extended selectors, skips and repeated word boundaries', () => {
  let seed = 73
  const random = () => (seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0)
  const seen = new Set()
  for (let i = 0; i < 100; i++) {
    const values = range(1000, () => {
      if (random() % 11 === 0) return undefined
      const n = BigInt(random() & 65535) << BigInt(random() % 110)
      return packable(n) ? n : n & 255n
    })
    values.splice(12, 370, ...Array(370).fill(i % 2 ? undefined : 0n))
    let prev = 0n
    const decoded = []
    for (const { word, count } of packWords(values, prev)) {
      seen.add(Number(word & 15n))
      const slots = [...unpackWord(word, prev)]
      assert.equal(slots.length, count)
      decoded.push(...slots)
      prev = slots.at(-1)
    }
    assert.deepEqual(decoded, values)
  }
  for (const selector of [7, 8, 15]) assert.ok(seen.has(selector))
  assert.equal(packable((1n << 128n) - 1n), false)
})

test('mixed sparse scalars retain BSON type, sign, precision, and zero bytes', () => {
  const values = [
    null,
    false,
    true,
    0,
    new Double(0),
    -0,
    NaN,
    Infinity,
    -Infinity,
    1e-15,
    999.125,
    new Double(3),
    1.125,
    Long.MIN_VALUE,
    Long.MAX_VALUE,
    new Date(-100),
    new Date(0),
    new Date(-100),
    new Timestamp({ t: 10, i: 4 }),
    new Timestamp({ t: 9, i: 2 }),
    Decimal128.fromString('1E-6143'),
    Decimal128.fromString('1.0000'),
    Decimal128.fromString('-0.00'),
    new ObjectId(),
    new ObjectId(),
    new Binary(Uint8Array.of(0, 1, 2), 2),
    new Binary(Uint8Array.of(2, 2, 2), 2),
    'a\0',
    '\0s',
    'a',
    'x'.repeat(18),
    '',
    '☂',
    '☂☂',
    '🍵',
    'a'.repeat(40),
    'a'.repeat(40),
  ]
  roundTrip(range(870, (i) => (i % 7 === 0 ? undefined : values[i % values.length])))
  roundTrip(
    range(650, (i) =>
      i % 11 === 0
        ? undefined
        : new Double(i % 23 === 0 ? -0 : i % 5 === 0 ? Math.sin(i) : i / (i % 2 ? 10 : 100)),
    ),
  )
  roundTrip(
    range(1000, (i) => (i % 3 === 0 ? undefined : Long.fromBigInt((BigInt(i) << 48n) - 1n))),
  )
})

test('nested runs preserve empty objects, changing field order, arrays and literal field names', () => {
  const fields = [
    { a: 1, b: 2 },
    { b: 3, a: 4 },
    undefined,
    { a: 1 },
    [],
    { x: [] },
    { x: [], y: 2 },
    undefined,
    [1, 2],
    [],
    {},
    [1, [3]],
    { ['__proto__']: { toString: 1 } },
    { ['__proto__']: { toString: 2 } },
  ]
  roundTrip(fields)
  roundTrip(
    range(1000, (i) => ({
      k: i % 7 === 0 ? {} : { a: i, b: Long.fromNumber(i * 51) },
      items: [i, { p: 'x' + i }],
    })),
  )
  roundTrip(
    range(601, (i) => ({
      labels: [i, 'n' + i],
      value: {
        ...(i % 3 ? { amount: new Double(Math.sin(i)) } : {}),
        credit: Long.fromNumber(i * 16),
      },
    })),
  )
})

test('malformed column lengths, controls and interleaved streams fail before publishing values', () => {
  for (const data of [
    '',
    '80',
    '00ff',
    '100161000000000000',
    '10000000000080000000000000000000',
    '80f70000000000000000',
    '800f0000000000000000',
    'f105000000000000',
    'f10c00000010610001000000000000',
    'e000',
  ]) {
    assert.throws(() => decodeColumn(column(data), 1), BSONError)
  }
  assert.throws(() => decodeColumn(new Binary(Uint8Array.of(0), 0), 0), BSONError)
  const b = encodeColumn([1, 2, 3])
  for (const n of [1, 2, 4]) assert.throws(() => decodeColumn(b, n), BSONError)
})

test('version 1 snapshots reopen, migrate on a successful write, and retain bucket identity', async (t) => {
  let bytes
  const storage = {
    load: async () => bytes,
    save: async (value) => {
      bytes = value
    },
  }
  const options = { storage, ttlMonitorIntervalMS: 0 }
  const db = await MongoDB.open(options)
  const c = await db.createCollection('s', { timeseries: { timeField: 't', metaField: 'sensor' } })
  await c.insertMany([
    { _id: 1, t: at, sensor: 'a' },
    { _id: 1, t: at, sensor: 'a', n: 6 },
  ])
  await db.close()
  const file = deserialize(bytes.subarray(32), { promoteLongs: false })
  const old = file.tables[0].buckets[0]
  old.control.version = 1
  old.data = { t: { 0: at, 1: at }, _id: { 0: 1, 1: 1 }, n: { 1: 6 } }
  const payload = serialize(file)
  bytes = new Uint8Array(payload.length + 32)
  bytes.set(new Uint8Array(await crypto.subtle.digest('SHA-256', payload)))
  bytes.set(payload, 32)
  const restored = await MongoDB.open(options)
  const legacyBytes = bytes
  assert.equal(await restored.collection('s').countDocuments({ _id: 1 }), 2)
  assert.equal(bytes, legacyBytes)
  await restored.collection('s').insertOne({ _id: 2, t: at, sensor: 'a', n: 7 })
  await restored.close()
  const bucket = deserialize(bytes.subarray(32)).tables[0].buckets[0]
  assert.ok(bucket._id.equals(old._id))
  assert.equal(bucket.control.version, 2)
  assert.equal(bucket.control.count, 3)
  assert.ok(Object.values(bucket.data).every((v) => v.sub_type === 7))
  const reader = await MongoDB.open(options)
  t.after(() => reader.close())
  const rows = await reader.collection('system.buckets.s').aggregate([unpack]).toArray()
  assert.deepEqual(
    rows.map((r) => r.n),
    [undefined, 6, 7],
  )
  assert.equal((await reader.collection('s').validate()).valid, true)
})

test('version switches with late arrivals and the unpacking stage restores projected events', async (t) => {
  const db = MongoDB.memory()
  t.after(() => db.close())
  const c = await db.createCollection('s', { timeseries: { timeField: 't', metaField: 'sensor' } })
  const bucket = db.collection('system.buckets.s')
  for (const n of [1, 4, 2]) await c.insertOne({ _id: n, t: new Date(n), sensor: 's', n })
  assert.equal((await bucket.findOne()).control.version, 3)
  const stage = {
    $_internalUnpackBucket: {
      ...unpack.$_internalUnpackBucket,
      include: ['n', 'sensor'],
      eventFilter: { n: { $gte: 2 } },
    },
  }
  assert.deepEqual(await bucket.aggregate([stage]).toArray(), [
    { sensor: 's', n: 4 },
    { sensor: 's', n: 2 },
  ])
  await c.deleteOne({ n: 2 })
  assert.equal((await bucket.findOne()).control.version, 2)
  const bad = await bucket.findOne()
  bad.data.n = new Binary(Uint8Array.of(0x80), 7)
  await assert.rejects(db.aggregate([{ $documents: [{ $literal: bad }] }, unpack]).toArray(), {
    code: 5857700,
  })
  assert.equal((await bucket.aggregate([unpack]).toArray()).length, 2)
})
