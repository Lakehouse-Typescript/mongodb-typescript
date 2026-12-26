import assert from 'node:assert/strict'
import { MongoClient, BSON } from 'mongodb'
import { MongoDB, serialize, deserialize } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'

const stats = { wire: 0, embedded: 0, errors: 0, differences: 0 }
const dbName = 'sales'
function check(actual, expected, kind, command) {
  stats[kind]++
  try {
    assert.deepEqual(actual, expected)
  } catch (e) {
    if (++stats.differences <= 18)
      console.error(
        kind,
        JSON.stringify(command),
        JSON.stringify(expected).slice(0, 150),
        JSON.stringify(actual).slice(0, 150),
      )
  }
}
const ranges = [
  [{}, {}],
  [{ x: 0 }, { x: 42 }],
  [{ x: 1 }, { x: 5 }],
  [{ x: 3 }, { x: 3 }],
  [{ x: 9 }, { x: 2 }],
  [{ x: 99 }, { x: 120 }],
  [{ g: 1 }, { g: 5 }],
  [
    { g: 2, x: 10 },
    { g: 4, x: 18 },
  ],
  [{ a: 2 }, { a: 8 }],
  [
    { a: 5, z: 15 },
    { a: 12, z: 20 },
  ],
  [{ neg: 30 }, { neg: 12 }],
  [{ 'n.value': 2 }, { 'n.value': 7 }],
  [{ tags: 5 }, { tags: 40 }],
  [{ x: 3 }, { g: 10 }],
  [
    { x: 2, n: 1 },
    { x: 6, n: 2 },
  ],
  [{ missing: 0 }, { missing: 1 }],
  [{ _id: 2 }, { _id: 7 }],
  [{ h: BSON.Long.MIN_VALUE }, { h: BSON.Long.ZERO }],
  [{ x: new BSON.MinKey() }, { x: new BSON.MaxKey() }],
  [{ mixed: null }, { mixed: 'zz' }],
]
const patterns = [
  { x: 1 },
  { g: 1 },
  { g: 1, x: 1 },
  { a: 1 },
  { a: 1, z: -1 },
  { neg: -1 },
  { 'n.value': 1 },
  { tags: 1 },
  { _id: 1 },
  { h: 'hashed' },
  { mixed: 1 },
]
async function seed(db) {
  const c = db.collection('items')
  await c.insertMany(
    Array.from({ length: 42 }, (_, x) => ({
      _id: x,
      x,
      g: Math.floor(x / 7),
      a: x % 13,
      z: x,
      neg: x,
      n: { value: x },
      tags: [x, x + 42],
      h: x,
      mixed: [null, 'A', 'B', -1, 2, 3, new Date(100)][x % 7],
      pad: 'a'.repeat(x * 3),
    })),
  )
  for (const key of patterns)
    if (!(['_id', 'g', 'a'].includes(Object.keys(key)[0]) && Object.keys(key).length === 1))
      await c.createIndex(key)
  for (const [name, opt] of [
    ['hidden', { hidden: true }],
    ['sparse', { sparse: true }],
    ['partial', { partialFilterExpression: { x: { $gte: 12 } } }],
    ['collated', { collation: { locale: 'en', strength: 1 } }],
  ])
    await c.createIndex({ [name]: 1 }, opt)
  const big = db.collection('large')
  await big.insertMany(
    Array.from({ length: 30 }, (_, x) => ({
      _id: x,
      x,
      neg: x,
      g: Math.floor(x / 5),
      tags: [x, x + 30],
      pad: '*'.repeat(52000),
    })),
  )
  for (const key of [{ x: 1 }, { neg: -1 }, { g: 1, x: 1 }, { tags: 1 }]) await big.createIndex(key)
  await db.createCollection('empty')
  await db.createCollection('view', { viewOn: 'items', pipeline: [{ $match: { x: 1 } }] })
  const ts = await db.createCollection('events', {
    timeseries: { timeField: 'ts', metaField: 'sensor' },
  })
  await ts.insertMany(
    Array.from({ length: 8 }, (_, i) => ({ _id: i, sensor: Math.floor(i / 2), ts: new Date(0) })),
  )
  const dotted = db.collection('dept.detail')
  await dotted.insertMany([
    { _id: 1, user: 'Ada' },
    { _id: 2, user: 'Ben' },
  ])
}
async function suite(replicaSet) {
  const ref = await reference({ replicaSet })
  const server = await startServer({ transactions: replicaSet })
  const client = new MongoClient(server.uri, { serverSelectionTimeoutMS: 4000 })
  const local = MongoDB.memory({ databaseName: dbName })
  async function run(db, cmd) {
    const op = Object.keys(cmd)[0]
    try {
      let result
      if (db === local) {
        const name = cmd[op].slice(dbName.length + 1)
        const opts = deserialize(BSON.serialize(cmd), { promoteLongs: false })
        delete opts[op]
        result = await db.collection(name)[op](opts)
      } else {
        const { ok, $clusterTime, operationTime, ...fields } = await db.command(cmd, {
          promoteValues: false,
        })
        assert.equal(ok._bsontype, 'Double')
        if (!fields.splitKeys)
          for (const k of ['millis', 'size', 'numObjects']) {
            assert.equal(fields[k]._bsontype, 'Long', k)
            fields[k] = Number(fields[k])
          }
        result = fields
      }
      if (result.splitKeys)
        return Buffer.from(db === local ? serialize(result) : BSON.serialize(result)).toString(
          'hex',
        )
      assert(Number.isInteger(result.millis) && result.millis >= 0)
      delete result.millis
      return result
    } catch (e) {
      if (e instanceof assert.AssertionError) throw e
      if (e.code == null) {
        if (
          ![
            'no key pattern found in splitVector',
            'either provide both min and max or leave both empty',
          ].includes(e.message)
        )
          throw e
        return { errmsg: e.message }
      }
      return { code: Number(e.code), codeName: e.codeName }
    }
  }
  async function both(command, wireOnly = false, database = 'admin') {
    const expected = await run(ref.client.db(database), command)
    if (expected.code || expected.errmsg) stats.errors++
    check(await run(client.db(database), command), expected, 'wire', command)
    if (!wireOnly && !replicaSet)
      check(
        await run(local, command),
        expected.code ? { code: expected.code, codeName: undefined } : expected,
        'embedded',
        command,
      )
  }
  const size = (options = {}, name = 'items', wireOnly = false) =>
    both({ dataSize: 'sales.' + name, ...options }, wireOnly)
  const split = (options, name = 'items', wireOnly = false) =>
    both({ splitVector: 'sales.' + name, ...options }, wireOnly)
  try {
    await Promise.all([
      seed(ref.client.db(dbName)),
      seed(client.db(dbName)),
      ...(!replicaSet ? [seed(local)] : []),
    ])
    for (const name of [
      'items',
      'empty',
      'missing',
      'view',
      'events',
      'system.buckets.events',
      'dept.detail',
    ]) {
      for (const options of [
        {},
        { estimate: true },
        { maxSize: 20 },
        { maxObjects: 1 },
        { min: { _id: 1 }, max: { _id: 6 } },
        { min: { x: 1 } },
        { min: {}, max: { x: 2 } },
      ])
        await size(options, name)
      for (const opts of [{}, { force: true }, { maxChunkSize: 1 }])
        if (name !== 'system.buckets.events' || !opts.force)
          await split({ keyPattern: { _id: 1 }, ...opts }, name)
    }
    await size({ min: { meta: 1 }, max: { meta: 3 } }, 'system.buckets.events')
    await split({ keyPattern: { meta: 1 }, force: true }, 'system.buckets.events')
    if (!replicaSet) {
      // Repeated leading keys with a distinct suffix exercise the rank skip
      // across an entire prefix, including after index entries move or disappear.
      const skew = [ref.client.db(dbName), client.db(dbName), local].map((db) =>
        db.collection('skew'),
      )
      const rows = Array.from({ length: 253 }, (_, i) => ({
        _id: i,
        group: i < 120 ? 0 : (i * 37) % 17,
        seq: i,
        values: [i % 11, (i * 7) % 29, 100 + i],
        pad: 'k'.repeat(5500 + (i % 19)),
      }))
      await Promise.all(
        skew.map(async (c) => {
          await c.insertMany(rows)
          await c.createIndex({ group: 1, seq: -1 })
          await c.createIndex({ values: 1 })
        }),
      )
      for (const stage of ['initial', 'updated']) {
        if (stage === 'updated')
          await Promise.all(
            skew.map(async (c) => {
              await c.updateMany({ _id: { $lt: 47 } }, { $set: { group: 8 } })
              await c.deleteMany({ _id: { $gte: 214 } })
            }),
          )
        for (const [keyPattern, min, max] of [
          [{ group: 1 }, { group: 0 }, { group: 17 }],
          [{ group: 1 }, { group: 2 }, { group: 14 }],
          [
            { group: 1, seq: -1 },
            { group: 0, seq: 102 },
            { group: 10, seq: 11 },
          ],
          [{ values: 1 }, { values: 3 }, { values: 142 }],
          [{ values: 1 }, { values: 9 }, { values: 230 }],
        ]) {
          const range = { keyPattern, min, max }
          for (const estimate of [false, true]) await size({ ...range, estimate }, 'skew')
          for (const options of [
            { force: true },
            { maxChunkSize: 1 },
            { maxChunkSize: 1, maxChunkObjects: 3 },
            { maxChunkSize: 1, maxChunkObjects: 7, maxSplitPoints: 5 },
          ])
            await split({ ...range, ...options }, 'skew')
        }
      }
      for (const [min, max] of ranges) {
        const pattern = patterns.find((p) => Object.keys(p)[0] === Object.keys(min)[0]) ?? { x: 1 }
        for (const keyPattern of [undefined, {}, pattern])
          for (const estimate of [false, true])
            for (const limits of [
              {},
              { maxSize: 330 },
              { maxObjects: 2 },
              { maxObjects: 0 },
              { maxSize: -1 },
            ]) {
              await size({ min, max, ...(keyPattern && { keyPattern }), estimate, ...limits })
            }
        await split({ min, max, keyPattern: pattern, force: true })
      }
      for (const k of ['hidden', 'sparse', 'partial', 'collated', 'absent']) {
        await size({ min: { [k]: 0 }, max: { [k]: 100 } })
        await split({ keyPattern: { [k]: 1 }, force: true })
      }
      for (const opt of [
        {},
        { maxObjects: 0 },
        { maxObjects: 1.8 },
        { maxObjects: BSON.Decimal128.fromString('1.8') },
        { maxObjects: -1 },
        { maxSize: 0 },
        { maxSize: -1 },
        { maxSize: 600 },
        { maxSize: 1, maxObjects: 1 },
      ])
        for (const estimate of [true, false]) await size({ ...opt, estimate })
      for (const keyPattern of [
        { _id: 1 },
        { g: 1 },
        { x: 1 },
        { g: 1, x: 1 },
        { neg: -1 },
        { tags: 1 },
      ]) {
        for (const opt of [
          { force: true },
          { maxChunkSize: 1 },
          { maxChunkSize: 2 },
          { maxChunkSizeBytes: 1048576 },
          { maxChunkSize: 1, maxChunkObjects: 2 },
          { maxChunkSize: 1, maxChunkObjects: 1, maxSplitPoints: 2 },
          { maxChunkSize: 1, maxSplitPoints: -1 },
          { force: true, maxChunkObjects: 1 },
          { maxChunkSizeBytes: 1048577, maxSplitPoints: 0 },
        ])
          await split({ keyPattern, ...opt }, 'large')
      }
    }
    for (const keyPattern of patterns)
      for (const opt of [{ force: true }, { maxChunkSize: 1 }, {}])
        await split({ keyPattern, ...opt })
    for (const options of [
      { maxChunkSize: 0 },
      { maxChunkSize: 1025 },
      { maxChunkSizeBytes: 1000 },
      { maxChunkObjects: 0 },
      { maxChunkObjects: -1 },
      { maxChunkSize: 1.5 },
      { force: 'false' },
      { unknown: true },
      { min: 3, max: 2 },
      { maxSplitPoints: -1 },
    ])
      await split({ keyPattern: { x: 1 }, force: true, ...options })
    for (const options of [
      {},
      { keyPattern: 1 },
      { keyPattern: {} },
      { keyPattern: { x: 1 }, min: { x: 1 } },
    ])
      await split(options, 'items', true)
    for (const name of [
      1,
      null,
      '',
      'sales.',
      'items',
      '.items',
      'sales..items',
      'bad name.items',
      'sales.items',
    ]) {
      await both({ dataSize: name }, true)
      await both({ splitVector: name, keyPattern: { x: 1 }, force: true }, true)
    }
    for (const k of ['keyPattern', 'min', 'max', 'estimate', 'maxSize', 'maxObjects'])
      for (const v of [null, 0, 1, true, [], 'bad']) await size({ [k]: v }, 'items', true)
    for (const opts of [
      { writeConcern: { w: 1 } },
      { readConcern: { level: 'majority' } },
      { apiVersion: '1', apiStrict: true },
      { unknown: true },
      { maxTimeMS: -1 },
    ])
      await size(opts, 'items', true)
    for (const opts of [
      { writeConcern: { w: 1 } },
      { readConcern: { level: 'majority' } },
      { apiVersion: '1', apiStrict: true },
      { unknown: true },
      { maxTimeMS: -1 },
      { maxTimeMS: null },
    ])
      await split({ keyPattern: { x: 1 }, force: true, ...opts }, 'items', true)
    for (const maxTimeMS of [
      true,
      '60',
      -1.2,
      123.4,
      NaN,
      Infinity,
      2147483648,
      ...['NaN', '-0.5', '-0.6', '500.5', '2147483647.2', '2147483647.6'].map((t) =>
        BSON.Decimal128.fromString(t),
      ),
    ]) {
      await size({ maxTimeMS })
      await split({ keyPattern: { x: 1 }, force: true, maxTimeMS })
    }
    for (const options of [
      { apiStrict: true },
      { apiVersion: '2' },
      { apiVersion: '1', apiStrict: false },
    ]) {
      await size(options, 'items', true)
      await split({ keyPattern: { x: 1 }, force: true, ...options }, 'items', true)
    }
    await both({ datasize: 'sales.items', estimate: 1 }, true, 'sales')
    await both({ dataSize: 'sales.items', min: { x: 0 }, max: { x: 2 } }, false, 'other')
  } finally {
    await client.close()
    await server.close()
    await local.close()
    await ref.close()
  }
}
await suite(false)
await suite(true)
console.log(stats)
assert.equal(stats.differences, 0)
