import assert from 'node:assert/strict'
import { setTimeout as sleep } from 'node:timers/promises'
import { isDeepStrictEqual } from 'node:util'
import { MongoClient, Long as DriverLong } from 'mongodb'
import { EmbeddedClient, Long } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'

const { uri, close } = await reference({ replicaSet: true })
const client = new MongoClient(uri, {
  retryWrites: false,
  directConnection: true,
  promoteLongs: false,
})
const embedded = new EmbeddedClient({ ttlMonitorIntervalMS: 0 })
const server = await startServer({ transactions: true, ttlMonitorIntervalMS: 0 })
const driver = new MongoClient(server.uri, { promoteLongs: false, retryWrites: false })
const name = 'measure'
const ts = { timeField: 't', metaField: 'm' }
const simple = { timeField: 't' }
const minutes = { ...ts, granularity: 'minutes' }
const custom = (n) => ({ ...ts, bucketRoundingSeconds: n, bucketMaxSpanSeconds: n })
const time = new Date('2035-01-01T01:02:03.789Z')
const docs = [1, 2, 3].map((n) => ({
  _id: n,
  n,
  t: new Date(+time + n * 1000),
  m: { site: n === 3 ? 'b' : 'a' },
}))
const connections = [client, embedded, driver].map((conn) => {
  const db = conn.db('ref'),
    c = db.collection(name),
    local = conn === embedded
  return {
    db,
    c,
    local,
    conn,
    create: (opts) =>
      local ? db.createCollection(name, opts) : db.command({ create: name, ...opts }),
    mod: (opts) =>
      local ? db.modifyCollection(name, opts) : db.command({ collMod: name, ...opts }),
  }
})
const sorted = (items) => items.sort((a, b) => a.name.localeCompare(b.name))
function canonical(x) {
  return JSON.parse(
    JSON.stringify(x, (_, v) => (v instanceof Long || v?._bsontype === 'Long' ? Number(v) : v)),
  )
}
async function state({ db, c }, read) {
  const info = (await db.listCollections().toArray()).find((x) => x.name === name)
  if (!info) return null
  const indexes = sorted(
    (await c.listIndexes().toArray()).map(({ v, ...fields }) => {
      if (fields.name === '_id_') delete fields.unique
      return fields
    }),
  )
  const values = read ? await c.find().sort({ n: 1 }).toArray() : undefined
  return { type: info.type, options: info.options, indexes, values }
}
let passed = 0,
  failed = 0,
  errors = 0
async function compare(label, run, { reset = false, read = true, detail = false } = {}) {
  const results = await Promise.all(
    connections.map(async (ctx) => {
      if (reset)
        await ctx.db.dropCollection(name).catch((e) => {
          if (e.code !== 26) throw e
        })
      let code = 0,
        result
      try {
        const value = await run(ctx)
        if (detail) result = value
      } catch (e) {
        code = e.code ?? e.writeErrors?.[0]?.code
        if (code === undefined) throw e
      }
      return canonical({ code, result, state: await state(ctx, read) })
    }),
  )
  if (results[0].code) errors++
  if (results.slice(1).every((v) => isDeepStrictEqual(results[0], v))) passed++
  else {
    failed++
    console.error('Mismatch', JSON.stringify(label))
    for (const r of results) console.error(JSON.stringify(r).slice(0, 1300))
  }
}
const create = (opts) =>
  compare(['create', opts], ({ create }) => create(opts), { reset: true, read: false })
const alter = (opts) => compare(['collMod', opts], ({ mod }) => mod(opts))
const out = (timeseries) => ({ $out: { db: 'ref', coll: name, timeseries } })
try {
  await client.db('admin').command({ setParameter: 1, ttlMonitorEnabled: false })
  for (const timeseries of [
    true,
    3,
    't',
    null,
    {},
    [],
    { timeField: null },
    { timeField: 1 },
    { timeField: '' },
    { timeField: 't.t' },
    { timeField: '$t' },
    { timeField: '_id' },
    simple,
    ts,
    { timeField: '', metaField: 'm' },
    { timeField: '$t', metaField: 'm' },
    ...['m.m', 't', '_id', '$m', '', null, 5].map((metaField) => ({ ...ts, metaField })),
    ...[null, 2, 'minute', 'seconds', 'minutes', 'hours', 'days'].map((granularity) => ({
      ...ts,
      granularity,
    })),
    { ...ts, other: 1 },
    { ...ts, bucketRoundingSeconds: 10 },
    { ...ts, bucketMaxSpanSeconds: 10 },
    ...[0, 1, 30, 31536000, 31536001, -1, 1.5, '1'].map(custom),
    { ...custom(60), bucketMaxSpanSeconds: 30 },
    { ...custom(60), granularity: 'seconds' },
    { ...minutes, bucketMaxSpanSeconds: 86400 },
    { ...minutes, bucketMaxSpanSeconds: 60 },
  ])
    await create({ timeseries })
  for (const extra of [
    { validator: {} },
    { validationLevel: 'off' },
    { validationAction: 'warn' },
    { changeStreamPreAndPostImages: { enabled: true } },
    { capped: false },
    { viewOn: 'other' },
    ...[0, 1, 1.5, -1, 2147483647, 'off'].map((expireAfterSeconds) => ({ expireAfterSeconds })),
  ])
    await create({ timeseries: ts, ...extra })
  await create({ timeseries: ts })
  for (const timeseries of [
    { timeField: 'z' },
    { metaField: 'z' },
    {},
    { bucketMaxSpanSeconds: 4000 },
    { bucketRoundingSeconds: 5, bucketMaxSpanSeconds: 5 },
    ...['minutes', 'seconds', 'minutes', 'hours'].map((granularity) => ({ granularity })),
  ])
    await alter({ timeseries })
  for (const options of [
    { validator: {} },
    { expireAfterSeconds: 10 },
    { expireAfterSeconds: 'off' },
  ])
    await alter(options)
  for (const timeseries of [ts, simple]) {
    await create({ timeseries })
    for (const [key, options = {}] of [
      [{ _id: 1 }],
      [{ t: 1 }, { unique: true }],
      [{ n: 1 }, { sparse: true }],
      [{ t: 1 }, { expireAfterSeconds: 10 }],
      [{ t: 1 }, { expireAfterSeconds: 10, partialFilterExpression: { n: 1 } }],
      [{ n: 1 }, { expireAfterSeconds: 10, partialFilterExpression: { m: 'a' } }],
      [{ t: 1, m: 1 }, { expireAfterSeconds: 10 }],
      [{ t: -1 }, { expireAfterSeconds: 10, partialFilterExpression: { m: 'a' } }],
      [{ n: 1 }],
    ])
      await compare(['index', key, options], ({ c }) => c.createIndex(key, options), {
        detail: true,
      })
    await compare('insert', ({ c }) => c.insertMany(structuredClone(docs)))
    let n = 4
    for (const fields of [
      {},
      { t: null },
      { t: 2 },
      { t: [time] },
      { t: time, m: [1, 2] },
      { t: time },
      { t: new Date(-10000) },
      { t: new Date('2101-01-01') },
      { t: time, n: [] },
      { t: time, _id: [] },
      { t: time, _id: 1, m: { site: 'a' } },
    ]) {
      const row = { _id: n, n: n++, ...fields }
      await compare(['insertOne', row], ({ c }) =>
        c.insertOne(structuredClone(row), { bypassDocumentValidation: true }),
      )
    }
    const set = { $set: { 'm.site': 'c' } }
    for (const [method, ...args] of [
      ['updateOne', {}, set],
      ['replaceOne', {}, docs[0]],
      ['updateMany', { 'm.site': 'a' }, set],
      ['updateMany', { n: 1 }, set],
      ['updateMany', {}, { $inc: { n: 1 } }],
      ['updateMany', {}, set, { upsert: true }],
      ['updateMany', {}, [set]],
      ['findOneAndUpdate', {}, set],
      ['findOneAndDelete', { n: 1 }],
      ['deleteOne', { n: 2 }],
      ['deleteMany', { n: { $gte: 6 } }],
      ['countDocuments', {}],
      ['rename', 'renamed'],
    ])
      await compare(method, ({ c }) => c[method](...structuredClone(args)), { detail: true })
  }
  for (const spec of [false, null, ts, simple, minutes])
    for (const stage of [
      { $out: name },
      out(ts),
      out(simple),
      out(minutes),
      { $merge: name },
      { $merge: { into: name, on: '_id' } },
    ]) {
      await compare(
        ['output', spec, stage],
        async ({ db, c, create }) => {
          if (spec !== false) {
            await create(spec ? { timeseries: spec } : {})
            await c.createIndex({ n: 1 })
            await c.insertOne({ _id: 0, n: 0, t: time })
          }
          await db.aggregate([{ $documents: structuredClone(docs) }, stage]).toArray()
        },
        { reset: true },
      )
    }
  for (const spec of [true, {}, 3, null, { ...ts, granularity: 'days' }, custom(30)])
    await compare(
      ['out', spec],
      ({ db }) => db.aggregate([{ $documents: docs }, out(spec)]).toArray(),
      { reset: true },
    )
  for (const spec of [
    { ...ts, metaField: 't' },
    { ...ts, metaField: '_id' },
    { ...ts, metaField: 'a.b' },
    { timeField: 't.t' },
    { ...ts, timeField: 't.t' },
  ]) {
    for (const rows of [docs, []])
      await compare(
        ['output fields', spec, rows.length],
        ({ db }) => db.aggregate([{ $documents: rows }, out(spec)]).toArray(),
        { reset: true, read: rows.length > 0 },
      )
  }
  for (const timeseries of [ts, simple, custom(60), minutes, { ...ts, granularity: 'hours' }]) {
    await create({ timeseries })
    await compare(
      ['control', timeseries],
      async ({ db, c }) => {
        await c.insertMany([
          ...docs,
          { _id: 4, n: 4, t: new Date(+time + 60000), m: { site: 'a' } },
        ])
        return db
          .collection('system.buckets.' + name)
          .find(
            {},
            {
              projection: {
                _id: 0,
                meta: 1,
                'control.min': 1,
                'control.max': 1,
                'control.count': 1,
              },
            },
          )
          .sort({ 'control.min.n': 1 })
          .toArray()
      },
      { detail: true },
    )
  }
  await create({ timeseries: ts })
  await compare(
    '1000 measurement limit',
    async ({ db, c }) => {
      await c.insertMany(Array.from({ length: 1001 }, (_, n) => ({ _id: n, t: time, n, m: 'a' })))
      return db
        .collection('system.buckets.' + name)
        .find({}, { projection: { _id: 0, 'control.count': 1 } })
        .sort({ 'control.count': 1 })
        .toArray()
    },
    { detail: true, read: false },
  )
  for (const batch of [true, false])
    for (const times of [
      [10, 100, 20],
      [100, 10, 90],
      [10, 130, 70, 30],
      [10, 180, 20, 70, 171],
    ]) {
      await create({ timeseries: custom(60) })
      await compare(
        ['late', batch, times],
        async ({ db, c }) => {
          const rows = times.map((n, i) => ({
            _id: i,
            n,
            t: new Date(Date.UTC(2030, 0, 1) + 1000 * n),
            m: 'a',
          }))
          if (batch) await c.insertMany(rows)
          else for (const row of rows) await c.insertOne(row)
          return [
            (await c.find().toArray()).map((x) => x.n),
            (
              await db
                .collection('system.buckets.' + name)
                .find()
                .toArray()
            ).map((x) => [x.control.min.n, x.control.max.n, x.control.count]),
          ]
        },
        { detail: true },
      )
    }
  for (const values of [
    [{ a: 1 }, { b: 2 }],
    [{ a: 1 }, { a: 'x' }],
    [
      [1, 2],
      ['a', 'b'],
    ],
    [
      [2, 5],
      [3, 1, 5],
    ],
    [null, 1],
    [1, 'a', 2],
    [1, 2.5],
  ]) {
    await create({ timeseries: ts })
    await compare(
      ['schema', values],
      async ({ db, c }) => {
        await c.insertMany(values.map((value, n) => ({ _id: n, n, t: time, value })))
        return (
          await db
            .collection('system.buckets.' + name)
            .find()
            .toArray()
        ).map((b) => [b.control.min.value, b.control.max.value, b.control.count])
      },
      { detail: true },
    )
  }
  for (const ordered of [true, false]) {
    await create({ timeseries: ts })
    await compare(['partial batch', ordered], ({ c }) =>
      c.insertMany([docs[0], { _id: 9, n: 9 }, docs[1], { _id: 4, n: 4, t: null }, docs[2]], {
        ordered,
      }),
    )
  }
  await create({ timeseries: ts })
  await compare('seed transactions', ({ c }) => c.insertMany(structuredClone(docs)))
  for (const operation of ['read', 'insert', 'update', 'delete', 'create']) {
    await compare(
      ['transaction', operation],
      async ({ db, conn, local }) => {
        const run = async (database, session) => {
          const c = database.collection(name)
          const options = session ? { session } : {}
          switch (operation) {
            case 'insert':
              await c.insertOne({ _id: 4, t: time, n: 4 }, options)
              break
            case 'update':
              await c.updateMany({}, { $set: { m: 'z' } }, options)
              break
            case 'delete':
              await c.deleteOne({ n: 1 }, options)
              break
            case 'read':
              return c.find({}, options).sort({ n: 1 }).toArray()
            case 'create':
              await database.createCollection('extra', { timeseries: ts, ...options })
              break
          }
        }
        if (local) return db.transaction((tx) => run(tx))
        const session = conn.startSession()
        try {
          session.startTransaction()
          const value = await run(db, session)
          await session.commitTransaction()
          return value
        } finally {
          await session.endSession()
        }
      },
      { detail: true },
    )
  }
  for (const fields of [{ remove: true }, { update: { $set: { m: 'a' } } }]) {
    const results = await Promise.all(
      [client, driver].map(async (conn) => {
        const session = conn.startSession()
        try {
          await conn.db('ref').command(
            {
              findAndModify: name,
              ...fields,
              query: {},
              txnNumber: DriverLong.fromNumber(fields.remove ? 100 : 101),
            },
            { session },
          )
          return 0
        } catch (e) {
          if (!e.code) throw e
          return e.code
        } finally {
          await session.endSession()
        }
      }),
    )
    assert.equal(results[0], results[1])
    assert.ok(results[0] > 0)
    passed++
    errors++
  }
  // Leave a wide margin around both deadlines so scheduling cannot affect the survivors.
  await create({ timeseries: custom(60), expireAfterSeconds: 86400 })
  const clock = Date.now()
  await compare('partial retention', async ({ c }) => {
    await c.createIndex(
      { t: 1 },
      { partialFilterExpression: { m: 'short' }, expireAfterSeconds: 5 },
    )
    await c.insertMany(
      [
        ['short', 600],
        ['short', 601],
        ['long', 600],
        ['long', 604800],
        ['short', -3600],
      ].map(([m, age], n) => ({ _id: n, n, m, t: new Date(clock - 1000 * age) })),
    )
  })
  await compare(
    'TTL survivors',
    async ({ db, c, local, conn }) => {
      if (local) await db.runTTLPass()
      else {
        const admin = conn.db('admin')
        await admin.command({ setParameter: 1, ttlMonitorSleepSecs: 1 })
        await admin.command({ setParameter: 1, ttlMonitorEnabled: true })
        const until = Date.now() + 20000
        while ((await c.countDocuments()) > 2) {
          assert(Date.now() < until, 'Timed out waiting for time-series TTL')
          await sleep(100)
        }
      }
      const left = (await c.find().sort({ n: 1 }).toArray()).map((row) => row.n)
      assert.deepEqual(left, [2, 4])
      return db.collection('system.buckets.' + name).countDocuments()
    },
    { detail: true },
  )
  console.log({ passed, failed, errors })
  assert.equal(failed, 0)
} finally {
  await client.close()
  await driver.close()
  await server.close()
  await embedded.close()
  await close()
}
