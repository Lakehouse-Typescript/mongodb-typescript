import assert from 'node:assert/strict'
import {
  Binary,
  Double,
  Long,
  ObjectId,
  Timestamp,
  Decimal128,
  Code,
  MinKey,
  MaxKey,
  BSONRegExp,
  serialize,
  deserialize,
} from 'bson'
import { MongoDB, serialize as localBytes, deserialize as read } from '../dist/index.js'
import { unpack } from '../dist/timeseries/timeseries.js'
import { MongoClient } from 'mongodb'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'
const { client, close } = await reference()
const db = client.db('series'),
  local = MongoDB.memory({ ttlMonitorIntervalMS: 0 })
const server = await startServer({ db: local, database: 'series' })
const driver = new MongoClient(server.uri)
const wire = driver.db('series')
const ts = { timeField: 'at', metaField: 'sensor' }
const time = Date.UTC(2025, 0, 1)
const raw = { promoteValues: false, bsonRegExp: true }
const convert = (v) =>
  read(serialize(v), { promoteLongs: false, preserveDoubles: 'integral', bsonRegExp: true })
const external = (v) => deserialize(localBytes(v), raw)
let groups = 0,
  measurements = 0,
  identical = 0,
  columns = 0,
  sourceBytes = 0,
  localSize = 0,
  refSize = 0
const variations = new Map()
function checkValues(got, expected, label) {
  assert.equal(got.length, expected.length, label)
  for (const [i, row] of got.entries()) {
    const wanted = expected[i]
    assert.deepEqual(Object.keys(row).sort(), Object.keys(wanted).sort(), label + ' keys at ' + i)
    for (const k of Object.keys(wanted)) {
      const a = localBytes({ v: row[k] }),
        b = serialize({ v: wanted[k] })
      if (!b.equals(a))
        throw Error(
          label +
            ' field ' +
            k +
            ' row ' +
            i +
            ' expected ' +
            b.toString('hex').slice(0, 140) +
            ' got ' +
            Buffer.from(a).toString('hex').slice(0, 140),
        )
    }
  }
}
async function compare(label, rows, individual = false) {
  const name = 'r' + groups++
  const c = await db.createCollection(name, { timeseries: ts })
  const l = await local.createCollection(name, { timeseries: ts })
  const input = rows.map((fields, i) => ({
    _id: i,
    at: new Date(time + i * 1000),
    sensor: 'station',
    ...fields,
  }))
  if (individual)
    for (const row of input) {
      await c.insertOne(row)
      await l.insertOne(convert(row))
    }
  else {
    await c.insertMany(input)
    await l.insertMany(input.map(convert))
  }
  const namespace = 'system.buckets.' + name
  const originals = await db.collection(namespace).find({}, raw).toArray()
  const produced = await local.collection(namespace).find().toArray()
  const ordered = (rows) => rows.sort((a, b) => Number(a._id) - Number(b._id))
  const expected = ordered(await c.find({}, raw).toArray())
  checkValues(
    ordered(originals.flatMap((b) => [...unpack(convert(b), ts)])),
    expected,
    label + ' reference to local',
  )
  checkValues(
    ordered(produced.flatMap((b) => [...unpack(b, ts)])),
    expected,
    label + ' local round trip',
  )
  const decoded = await db
    .aggregate(
      [
        { $documents: produced.map((b) => ({ $literal: external(b) })) },
        { $_internalUnpackBucket: { ...ts, bucketMaxSpanSeconds: 3600 } },
      ],
      raw,
    )
    .toArray()
  checkValues(ordered(decoded.map(convert)), expected, label + ' local to reference')
  const stage = { $_internalUnpackBucket: { ...ts, bucketMaxSpanSeconds: 3600 } }
  const imported = await wire
    .aggregate([{ $documents: originals.map((b) => ({ $literal: b })) }, stage], raw)
    .toArray()
  checkValues(ordered(imported.map(convert)), expected, label + ' reference to driver')
  const visible = await wire.collection(namespace).find({}, raw).toArray()
  for (const [i, doc] of visible.entries())
    assert.deepEqual(localBytes(convert(doc)), localBytes(produced[i]), label + ' wire bucket')
  measurements += expected.length
  sourceBytes += input.reduce((n, row) => n + serialize(row).length, 0)
  assert.equal(originals.length, produced.length, label + ' bucket count')
  for (const [i, b] of originals.entries()) {
    const bucket = produced[i]
    assert.equal(bucket.control.version, Number(b.control.version), label + ' version')
    assert.equal(bucket.control.count, Number(b.control.count), label + ' count')
    for (const [k, bin] of Object.entries(b.data)) {
      const other = bucket.data[k]
      assert.equal(other.sub_type, 7)
      columns++
      localSize += other.buffer.length
      refSize += bin.buffer.length
      if (bin.buffer.equals(other.buffer)) identical++
      else {
        variations.set(k, (variations.get(k) ?? 0) + 1)
        if (process.env.COLUMN_DETAILS)
          console.log(
            'Different bytes',
            label,
            k,
            bin.buffer.toString('hex').slice(0, 500),
            Buffer.from(other.buffer).toString('hex').slice(0, 500),
          )
      }
    }
  }
  await l.drop()
}
const make = (n, f) => Array.from({ length: n }, (_, i) => f(i))
try {
  for (const n of [
    1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 12, 14, 15, 16, 20, 21, 29, 30, 31, 59, 60, 61, 120, 121, 122,
    240, 250, 500, 1000,
  ])
    await compare(
      'length ' + n,
      make(n, (i) => ({ n: i * 3, same: 42, flag: i % 2 === 1 })),
    )
  await compare(
    'out of order',
    [30, 80, 40, 70, 150].map((n) => ({ at: new Date(time + n), value: n })),
    true,
  )
  await compare(
    'optional',
    make(400, (i) => ({
      ...(i % 4 ? { temp: i - 200 } : {}),
      ...(i === 329 ? { alarm: true } : {}),
      ...(i % 7 === 3 ? { tag: 'v' + i } : {}),
      status: i % 2 === 1,
      offset: Long.fromNumber(i * 1024),
      none: null,
    })),
  )
  await compare(
    'nested',
    make(140, (i) => ({
      reading: {
        ...(i % 3 ? { a: i } : {}),
        samples: [i, i + 1, ...(i % 5 ? [i + 2] : [])],
        b: { air: i * 2, water: i * 7 },
      },
      array: [{ item: i, code: 'item' + i }, i],
      ...(i % 4 ? { optional: { value: i } } : {}),
    })),
  )
  await compare(
    'sparse objects',
    [{ a: 1 }, { b: 2 }, { b: 3, a: 5 }, {}, undefined, { a: 1, b: 6 }, { b: 5 }, undefined].map(
      (v) => (v ? { v } : {}),
    ),
  )
  await compare(
    'empty containers',
    [{ x: [], y: 1 }, { x: [], y: 2 }, { y: 5 }, undefined, { x: [1], y: 6 }, { x: [] }, {}].map(
      (v) => (v ? { v } : {}),
    ),
  )
  await compare(
    'types',
    make(70, (i) => ({
      id: new ObjectId('66cc77dd1122334455' + (0xffff + i).toString(16).padStart(6, '0')),
      stamp: new Timestamp({ t: 1700000000 + (i % 3), i }),
      large: Long.fromBigInt(2n ** 61n + BigInt(i)),
      money: Decimal128.fromString(i + '.95'),
      code: new Code('let x=' + i),
      word: 'héllo🍵' + i,
      blob: new Binary(Buffer.from([1, 2, i]), 128),
      uuid: new Binary(Buffer.alloc(16, i), 4),
      high: new MaxKey(),
      low: new MinKey(),
      rx: new BSONRegExp(i % 2 ? 'one' : 'two', 'i'),
      float: new Double(i / 10),
      random: new Double(Math.sin(i) * 800),
      varying: [Long.fromNumber(i), i, new Double(i + 1), Decimal128.fromString(String(i))][i % 4],
    })),
  )
  await compare(
    'double transitions',
    [
      0,
      1,
      -0,
      0,
      NaN,
      Infinity,
      -Infinity,
      NaN,
      1.5,
      1e-5,
      1e9,
      Math.PI,
      1 / 3,
      2,
      1.25,
      0.01,
      3.14159,
    ].map((x) => ({ x: new Double(x) })),
  )
  await compare(
    'strings',
    [
      '',
      'a',
      'a\0',
      'a\0z',
      '\0z',
      '💡',
      '💡💡',
      '💡💡💡💡',
      '💡💡💡💡💡',
      'z',
      'z',
      'x'.repeat(20),
      'x'.repeat(20),
    ].map((x) => ({ x })),
  )
  await compare(
    'integer boundaries',
    make(200, (i) => ({
      v: Long.fromBigInt(BigInt.asIntN(64, (1n << BigInt(i % 64)) * (i % 3 === 0 ? -1n : 1n))),
      w: new Binary(Buffer.from([i % 3, 2, 3, ...(i % 4 ? [0] : [])]), i % 3 ? 0 : 128),
    })),
  )
  await compare(
    'long runs',
    make(1000, (i) => ({
      steady: 1,
      step: Long.fromNumber(-i),
      ...(i === 0 || i > 980 ? { sparse: i } : {}),
    })),
  )
  assert.equal(identical, columns, 'Different column bytes')
  const config = { ...ts, bucketMaxSpanSeconds: 3600 }
  const legacy = {
    control: { version: 1 },
    data: {
      at: { 2: new Date(time), 3: new Date(time + 1) },
      n: { 2: 4, 3: 6 },
      other: { 3: true },
    },
    meta: 'a',
    k: 9,
  }
  let unpackCases = 0
  async function checkStage(spec, bucket = legacy) {
    const stages = [{ $documents: [{ $literal: bucket }] }, { $_internalUnpackBucket: spec }]
    const result = await Promise.all(
      [db, local, wire].map(async (api) => {
        try {
          return await api.aggregate(api === local ? convert({ stages }).stages : stages).toArray()
        } catch (error) {
          if (!error.code) throw error
          return error.code
        }
      }),
    )
    for (const got of result.slice(1))
      assert.deepEqual(got, result[0], JSON.stringify({ spec, bucket }))
    unpackCases++
  }
  for (const spec of [
    1,
    null,
    'x',
    [],
    {},
    { timeField: 3 },
    ts,
    { timeField: 'at', bucketMaxSpanSeconds: 3600 },
    config,
  ])
    await checkStage(spec)
  for (const extra of [
    { timeField: 'a.b' },
    { metaField: 'x.y' },
    { metaField: null },
    { bucketMaxSpanSeconds: 0 },
    { bucketMaxSpanSeconds: 1.5 },
    { bucketMaxSpanSeconds: '1' },
    ...[
      'unrecognized',
      'exclude',
      'include',
      'includeMinTimeAsMetadata',
      'includeMaxTimeAsMetadata',
      'assumeNoMixedSchemaData',
      'usesExtendedRange',
      'fixedBuckets',
      'computedMetaProjFields',
      'eventFilter',
      'wholeBucketFilter',
      'sbeCompatible',
    ].map((k) => ({ [k]: 1 })),
    { include: ['sensor', 'n'] },
    { include: [] },
    { exclude: ['n', 'at'] },
    { include: ['n.x'] },
    { include: [1] },
    { include: [], exclude: [] },
    { computedMetaProjFields: [1] },
    { computedMetaProjFields: ['n.x'] },
    { computedMetaProjFields: ['n', 'k'] },
    { eventFilter: { n: 4 } },
    { eventFilter: { n: 4 }, include: ['at'] },
    { eventFilter: { n: 4 }, wholeBucketFilter: { meta: 'a' } },
    { eventFilter: { n: 4 }, wholeBucketFilter: { meta: 'b' } },
  ])
    await checkStage({ ...config, ...extra })
  for (const bucket of [
    {},
    { data: {} },
    { data: { at: { 0: new Date(time) } } },
    { control: { version: 1 } },
    { control: { version: 1 }, data: { n: { 0: 1 } } },
    { ...legacy, control: { version: 0 } },
    { ...legacy, control: {} },
    { ...legacy, control: { version: 2 } },
    { ...legacy, data: { at: {} } },
  ])
    await checkStage(config, bucket)
  console.log({
    unpackCases,
    groups,
    measurements,
    columns,
    identical,
    variations: Object.fromEntries(variations),
    sourceBytes,
    refSize,
    localSize,
  })
} finally {
  await driver.close()
  await server.close()
  await local.close()
  await close()
}
