import assert from 'node:assert/strict'
import { setTimeout as sleep } from 'node:timers/promises'
import { MongoClient, Decimal128 as DriverDecimal, Long as DriverLong } from 'mongodb'
import { MongoDB, Decimal128, Long } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'

const oracle = await reference({ replicaSet: true })
const server = await startServer({ database: 'ttl', ttlMonitorIntervalMS: 0 })
const driver = new MongoClient(server.uri)
const local = MongoDB.memory({ databaseName: 'ttl', ttlMonitorIntervalMS: 0 })
const databases = [oracle.client.db('ttl'), local, driver.db()]
const admin = oracle.client.db('admin')
const streams = []
let passed = 0,
  failed = 0
const number = (v) => (v === undefined ? undefined : Number(v))
async function compare(label, task) {
  const answers = await Promise.all(
    databases.map(async (db, i) => {
      try {
        return await task(db, i === 1, i)
      } catch (e) {
        if (typeof e.code !== 'number') throw e
        return { error: e.code }
      }
    }),
  )
  try {
    assert.deepEqual(answers[1], answers[0])
    assert.deepEqual(answers[2], answers[0])
    passed++
  } catch (e) {
    failed++
    console.error(label, JSON.stringify(answers).slice(0, 700))
  }
}
async function modify(db, embedded, name, index) {
  const result = embedded
    ? await db.modifyCollection(name, { index })
    : await db.command({ collMod: name, index })
  return [
    number(result.expireAfterSeconds_old),
    number(result.expireAfterSeconds_new),
    result.hidden_old,
    result.hidden_new,
  ]
}
async function inventory(c) {
  return (await c.indexes()).map((x) => [
    x.name,
    x.key,
    number(x.expireAfterSeconds),
    x.hidden,
    x.sparse,
    x.partialFilterExpression,
  ])
}
try {
  await admin.command({ setParameter: 1, ttlMonitorEnabled: false })
  const values = [
    0,
    1,
    2147483647,
    2147483648,
    1.8,
    -1,
    -0.2,
    null,
    'off',
    '1',
    true,
    NaN,
    Infinity,
    -Infinity,
    2147483647.99,
    (embedded) => (embedded ? Long : DriverLong).fromNumber(22),
    ...['1.5', '2.5', '2.5000000000000000000000001', '3.14'].map(
      (str) => (embedded) => (embedded ? Decimal128 : DriverDecimal).fromString(str),
    ),
  ]
  for (const [i, value] of values.entries()) {
    await compare('create ' + i, async (db, embedded) => {
      const c = db.collection('specs')
      const expireAfterSeconds = typeof value === 'function' ? value(embedded) : value
      await c.createIndex({ ['field' + i]: 1 }, { expireAfterSeconds })
      return number((await c.indexes()).at(-1).expireAfterSeconds)
    })
  }
  for (const [i, key] of [
    { _id: 1 },
    { _id: -1 },
    { '$**': 1 },
    { 'x.$**': 1 },
    { x: 1, y: -1 },
    { 'metadata.at': -1 },
    { name: 1 },
  ].entries()) {
    await compare('key ' + i, async (db) =>
      db.collection('keys').createIndex(key, { expireAfterSeconds: 1 }),
    )
  }
  for (const db of databases) {
    const c = db.collection('conversions')
    await c.createIndex({ at: 1 }, { name: 'at' })
    await c.createIndex({ x: 1, y: -1 }, { name: 'xy' })
  }
  for (const [i, value] of values.entries()) {
    await compare('modify ' + i, async (db, embedded) => {
      const expireAfterSeconds = typeof value === 'function' ? value(embedded) : value
      return modify(db, embedded, 'conversions', { name: 'at', expireAfterSeconds })
    })
  }
  for (const index of [
    { name: '_id_', expireAfterSeconds: 10 },
    { name: 'at', foo: true, expireAfterSeconds: 0 },
    { name: 'at', hidden: 1, expireAfterSeconds: 1 },
    { name: 'at', hidden: null, expireAfterSeconds: 0 },
    { name: 'at', hidden: false, expireAfterSeconds: null },
    { name: 3, expireAfterSeconds: 0 },
    { keyPattern: 'at', expireAfterSeconds: 0 },
    { name: 'xy', expireAfterSeconds: 1 },
    { name: 'unknown', expireAfterSeconds: 0 },
    { name: 'at', hidden: true, expireAfterSeconds: 1 },
    { name: 'at', hidden: true, expireAfterSeconds: 1 },
    { keyPattern: { at: 1 }, expireAfterSeconds: 0, hidden: false },
    { name: 'at', keyPattern: { at: 1 }, expireAfterSeconds: 1 },
    { name: 'at' },
  ]) {
    await compare('modify ' + JSON.stringify(index), async (db, embedded) =>
      modify(db, embedded, 'conversions', index),
    )
  }
  for (const opts of [
    { name: 'at', expireAfterSeconds: 0 },
    { name: 'at' },
    { name: 'at', expireAfterSeconds: 1 },
    { name: 'other', expireAfterSeconds: 0 },
    { name: 'other', expireAfterSeconds: 20 },
  ]) {
    await compare('conflict ' + JSON.stringify(opts), async (db) =>
      db.collection('conversions').createIndex({ at: 1 }, opts),
    )
  }
  for (const name of ['specs', 'keys', 'conversions']) {
    await compare('inventory ' + name, (db) => inventory(db.collection(name)))
  }
  await compare('expanded index events', async (db, embedded) => {
    const c = await db.createCollection('expanded')
    const stream = c.watch([], {
      showExpandedEvents: true,
      ...(embedded ? {} : { maxAwaitTimeMS: 100 }),
    })
    try {
      assert.equal(await stream.tryNext(), null)
      await c.createIndex({ expires: -1 }, { name: 'at', expireAfterSeconds: 30 })
      await modify(db, embedded, 'expanded', {
        keyPattern: { expires: -1 },
        expireAfterSeconds: 20,
        hidden: true,
      })
      await c.dropIndex('at')
      const events = []
      for (const op of ['createIndexes', 'modify', 'dropIndexes']) {
        let event
        for (let tries = 0; tries < 10 && !event; tries++) event = await stream.tryNext()
        assert.equal(event?.operationType, op)
        const spec = event.operationDescription.index ?? event.operationDescription.indexes[0]
        const before = event.stateBeforeChange?.indexOptions
        events.push([
          op,
          spec.name,
          number(spec.expireAfterSeconds),
          spec.hidden,
          number(before?.expireAfterSeconds),
          before?.hidden,
        ])
      }
      return events
    } finally {
      await stream.close()
    }
  })
  const old = new Date(1000),
    future = new Date(Date.now() + 86400000)
  const source = [
    old,
    future,
    [old, future],
    [future, old],
    [old, old],
    [],
    [null, old],
    [[old]],
    null,
    {},
    0,
    '1970-01-01',
    { date: old },
    true,
    undefined,
  ]
  const cases = [
    ['simple', { at: 1 }, { expireAfterSeconds: 0 }],
    ['descending', { at: -1 }, { expireAfterSeconds: 1, sparse: true }],
    [
      'partial',
      { at: 1 },
      { expireAfterSeconds: 30, partialFilterExpression: { enabled: true }, hidden: true },
    ],
    ['path', { 'entries.at': -1 }, { expireAfterSeconds: 60 }],
    ['position', { 'entries.0.at': 1 }, { expireAfterSeconds: 10 }],
    ['multiple', { at: -1 }, { expireAfterSeconds: 1 }],
    ['changed', { at: 1 }, {}],
    ['dropped', { at: 1 }, { expireAfterSeconds: 0 }],
  ]
  for (const db of databases) {
    const stream = db.watch([{ $match: { operationType: 'delete' } }], {
      fullDocumentBeforeChange: 'required',
      ...(db === local ? {} : { maxAwaitTimeMS: 100 }),
    })
    streams.push(stream)
    assert.equal(await stream.tryNext(), null)
    for (const [name, key, settings] of cases) {
      const c = await db.createCollection(name, { changeStreamPreAndPostImages: { enabled: true } })
      await c.createIndex(key, { name: 'deadline', ...settings })
      if (name === 'multiple') await c.createIndex({ other: 1 }, { expireAfterSeconds: 0 })
      await c.insertMany(
        source.map((at, _id) => ({
          _id,
          enabled: _id % 2 === 0,
          ...(at === undefined ? {} : { at }),
          entries: [{ at: at ?? future }, { at: _id === 1 ? old : future }],
          other: _id === 5 ? old : future,
        })),
      )
      if (name === 'changed')
        await modify(db, db === local, name, { name: 'deadline', expireAfterSeconds: 10 })
      if (name === 'dropped') await c.dropIndex('deadline')
    }
  }
  const initial = Number((await admin.command({ serverStatus: 1 })).metrics.ttl.passes)
  await admin.command({ setParameter: 1, ttlMonitorSleepSecs: 1 })
  await admin.command({ setParameter: 1, ttlMonitorEnabled: true })
  await Promise.all([local.runTTLPass(), server.db.runTTLPass()])
  const deadline = Date.now() + 20000
  while (Number((await admin.command({ serverStatus: 1 })).metrics.ttl.passes) <= initial) {
    assert(Date.now() < deadline, 'Timed out waiting for the MongoDB TTL monitor')
    await sleep(100)
  }
  let removed = 0
  for (const [name] of cases) {
    await compare('remaining ' + name, async (db) =>
      (await db.collection(name).find().sort({ _id: 1 }).toArray()).map((x) => x._id),
    )
    await compare('keys ' + name, async (db, embedded) => {
      const res = embedded
        ? await db.collection(name).validate()
        : await db.command({ validate: name, full: true })
      return [
        res.valid,
        Object.fromEntries(Object.entries(res.keysPerIndex).map(([k, v]) => [k, Number(v)])),
      ]
    })
    removed += source.length - (await databases[0].collection(name).countDocuments())
  }
  assert(removed > 0 && removed < source.length * cases.length)
  await compare('delete events and preimages', async (db, embedded, i) => {
    const events = []
    for (let tries = 0; tries < removed + 10 && events.length < removed; tries++) {
      const event = await streams[i].tryNext()
      if (!event) continue
      assert.equal(event.documentKey._id, event.fullDocumentBeforeChange._id)
      events.push([event.ns.coll, event.documentKey._id, event.fullDocumentBeforeChange.enabled])
    }
    assert.equal(events.length, removed)
    assert.equal(await streams[i].tryNext(), null)
    return events.sort()
  })
  assert.equal(local.ttlStats.deletedDocuments, removed)
  assert.equal(
    Number((await driver.db('admin').command({ serverStatus: 1 })).metrics.ttl.deletedDocuments),
    removed,
  )
  console.log({ passed, failed, removed })
  if (failed) process.exitCode = 1
} finally {
  await Promise.allSettled(streams.map((s) => s.close()))
  await driver.close()
  await server.close()
  await local.close()
  await oracle.close()
}
