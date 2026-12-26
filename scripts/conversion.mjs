import assert from 'node:assert/strict'
import { MongoClient } from 'mongodb'
import { MongoDB } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'

const referenceDB = await reference({ replicaSet: true })
const local = MongoDB.memory({ databaseName: 'conversion', ttlMonitorIntervalMS: 0 })
const server = await startServer({
  database: 'conversion',
  ttlMonitorIntervalMS: 0,
  transactions: true,
})
const client = new MongoClient(server.uri)
const dbs = [referenceDB.client.db('conversion'), local, client.db()]
let passed = 0,
  failed = 0
async function compare(label, task) {
  const answers = await Promise.all(
    dbs.map(async (db, i) => {
      try {
        return await task(db, i === 1)
      } catch (e) {
        if (typeof e.code !== 'number') throw e
        const result = { error: e.code }
        if (e.code === 359) {
          result.codeName = e.codeName
          result.violations = e.violations
        }
        return result
      }
    }),
  )
  try {
    assert.deepEqual(answers[1], answers[0])
    assert.deepEqual(answers[2], answers[0])
    passed++
  } catch (e) {
    if (++failed <= 14) console.error(label, JSON.stringify(answers).slice(0, 600))
  }
}
async function modify(db, name, index, extra = {}) {
  const cmd = { index, ...extra }
  const reply =
    db === local
      ? await db.modifyCollection(name, cmd)
      : await db.command({ collMod: name, ...cmd })
  const { ok, operationTime, $clusterTime, ...fields } = reply
  return fields
}
async function inventory(db, name) {
  return (await db.collection(name).indexes()).map(
    ({ key, name, unique, hidden, prepareUnique, expireAfterSeconds }) => ({
      key,
      name,
      unique,
      hidden,
      prepareUnique,
      expireAfterSeconds: expireAfterSeconds === undefined ? undefined : Number(expireAfterSeconds),
    }),
  )
}
const prepare = { name: 'candidate', prepareUnique: true }
const convert = { name: 'candidate', unique: true }
const rollback = { name: 'candidate', prepareUnique: false }
const trial = { dryRun: true }
const cases = [
  ['simple', { x: 1 }, {}, ['b', 'a', ['a', 'b', 'b'], 'a', null, undefined]],
  ['reverse', { x: -1 }, {}, ['B', 'A', 'B', 'A', 3, 4, 3, 4]],
  [
    'case',
    { x: 1 },
    { collation: { locale: 'en', strength: 2 } },
    ['ABC', 'abc', 'AbC', 'ábc', 'ábC', 'X', 'x'],
  ],
  ['missing', { x: 1 }, { sparse: true }, [null, undefined, undefined, null, [], []]],
  [
    'partial',
    { x: 1 },
    { hidden: true, partialFilterExpression: { active: true } },
    [1, 1, 1, 1, 2, 2, 2, 2],
  ],
  [
    'compound',
    { 'x.p': 1, 'x.q': -1 },
    {},
    [
      [
        { p: 1, q: 2 },
        { p: 2, q: 1 },
      ],
      [{ p: 1, q: 1 }],
      [
        { p: 2, q: 1 },
        { p: 2, q: 1 },
      ],
      [{ p: 1, q: 2 }],
    ],
  ],
  [
    'mixed',
    { x: 1 },
    {},
    [1, '1', 1, null, null, true, true, { a: 1 }, { a: 1 }, [1, 1], new Date(1), new Date(1)],
  ],
]
try {
  for (const [name, key, opts, values] of cases) {
    const docs = values.map((x, i) => ({
      _id: 100 - i,
      active: i % 2 === 0,
      ...(x === undefined ? {} : { x }),
    }))
    for (const db of dbs) {
      const c = db.collection(name)
      await c.insertMany(structuredClone(docs))
      await c.createIndex(key, { name: 'candidate', ...opts })
    }
    for (const [index, options] of [
      [convert],
      [convert, trial],
      [rollback],
      [prepare],
      [prepare],
      [convert, trial],
      [convert],
      [{ ...convert, hidden: true, expireAfterSeconds: 60 }],
      [{ keyPattern: key, unique: true }, trial],
    ]) {
      await compare(name + ' ' + JSON.stringify({ index, options }), (db) =>
        modify(db, name, index, options),
      )
    }
    await compare(name + ' prepared', (db) => inventory(db, name))
    await compare(
      name + ' update unrelated',
      async (db) =>
        (await db.collection(name).updateMany({}, { $set: { note: 'kept' } })).modifiedCount,
    )
    await compare(
      name + ' duplicate',
      async (db) =>
        (await db.collection(name).insertOne({ ...structuredClone(docs[0]), _id: 500 })).insertedId,
    )
    await compare(name + ' conflicts after updates', (db) => modify(db, name, convert, trial))
    await compare(name + ' cancel', (db) => modify(db, name, rollback))
    await compare(
      name + ' after cancel',
      async (db) =>
        (await db.collection(name).insertOne({ ...structuredClone(docs[0]), _id: 501 })).insertedId,
    )
    await compare(name + ' prepare again', (db) => modify(db, name, prepare))
    await compare(
      name + ' repair',
      async (db) => (await db.collection(name).deleteMany({ _id: { $ne: 100 } })).deletedCount,
    )
    await compare(name + ' dry run clean', (db) => modify(db, name, convert, trial))
    await compare(name + ' clean prepared', (db) => inventory(db, name))
    await compare(name + ' convert', (db) => modify(db, name, convert))
    await compare(name + ' converted', (db) => inventory(db, name))
    await compare(
      name + ' duplicate rejected',
      async (db) =>
        (await db.collection(name).insertOne({ ...structuredClone(docs[0]), _id: 502 })).insertedId,
    )
    for (const index of [prepare, rollback, convert, { name: 'candidate', unique: false }]) {
      await compare(name + ' already unique ' + JSON.stringify(index), (db) =>
        modify(db, name, index),
      )
    }
  }
  const name = 'options'
  for (const db of dbs) {
    await db.collection(name).createIndex({ x: 1 }, { name: 'candidate' })
  }
  for (const [index, extra] of [
    [prepare, trial],
    [{ ...prepare, hidden: false }],
    [{ ...prepare, expireAfterSeconds: 1 }],
    [prepare, { validator: {} }],
    [{ ...prepare, unique: true }],
    [{ ...prepare, prepareUnique: 'yes' }],
    [{ ...convert, unique: 'yes' }],
    [convert, { dryRun: 'yes' }],
    [{ name: '_id_', prepareUnique: true }],
    [{ name: '_id_', unique: true }],
    [{ name: '_id_', prepareUnique: false }],
    [{ name: 'missing', unique: true }],
    [{ name: 'missing', prepareUnique: true }],
    [{ ...prepare, prepareUnique: 1 }],
    [convert, { ...trial, validator: {} }],
    [{ ...convert, prepareUnique: true }, trial],
    [{ ...convert, hidden: false }, trial],
    [{ ...convert, unique: false }, trial],
    [{ ...convert, prepareUnique: false }],
    [{ ...convert, hidden: true, expireAfterSeconds: 10 }],
    [convert, trial],
    [convert],
    [rollback],
  ]) {
    await compare('options ' + JSON.stringify({ index, extra }), (db) =>
      modify(db, name, index, extra),
    )
  }
  await compare('final options', (db) => inventory(db, name))
  for (const [i, opts] of [
    { prepareUnique: true },
    { prepareUnique: false },
    { prepareUnique: true, unique: true },
    { prepareUnique: true, unique: false },
    { prepareUnique: 1 },
    { prepareUnique: 'yes' },
    { prepareUnique: null },
    { prepareUnique: true, sparse: true },
  ].entries()) {
    const name = 'create' + i
    for (const db of dbs)
      await db.collection(name).insertMany([
        { _id: 1, x: 1 },
        { _id: 2, x: 1 },
      ])
    await compare(name + ' create', async (db, embedded) => {
      const spec = { key: { x: 1 }, name: 'candidate', ...opts }
      if (embedded) await db.collection(name).createIndexes([spec])
      else await db.command({ createIndexes: name, indexes: [spec] })
      return true
    })
    await compare(name + ' inventory', (db) => inventory(db, name))
    await compare(
      name + ' duplicate',
      async (db) => (await db.collection(name).insertOne({ _id: 3, x: 1 })).insertedId,
    )
  }
  for (const db of dbs) {
    const c = db.collection('partialWrite')
    await c.insertMany([
      { _id: 1, x: 'a' },
      { _id: 2, x: 'b' },
      { _id: 3, x: 'c' },
    ])
    await c.createIndex({ x: 1 }, { name: 'candidate' })
    await modify(db, 'partialWrite', prepare)
  }
  await compare('multi update error', async (db) =>
    db.collection('partialWrite').updateMany({}, { $set: { x: 'z' } }),
  )
  await compare('multi update documents', (db) =>
    db.collection('partialWrite').find().sort({ _id: 1 }).toArray(),
  )
  await compare('transaction rollback', async (db, embedded) => {
    const name = 'transaction'
    const c = db.collection(name)
    await c.insertMany([
      { _id: 1, x: 'a' },
      { _id: 2, x: 'b' },
    ])
    await c.createIndex({ x: 1 }, { name: 'candidate' })
    await modify(db, name, prepare)
    const updates = { $set: { x: 'z' } }
    const update = embedded
      ? db.transaction((tx) => tx.collection(name).updateMany({}, updates))
      : db.client.withSession((session) =>
          session.withTransaction(() => c.updateMany({}, updates, { session })),
        )
    await assert.rejects(update, { code: 11000 })
    return c.find().sort({ _id: 1 }).toArray()
  })
  await compare('expanded events', async (db, embedded) => {
    const c = await db.createCollection('expanded')
    await c.createIndex({ x: 1 }, { name: 'candidate' })
    const stream = c.watch([], {
      showExpandedEvents: true,
      ...(embedded ? {} : { maxAwaitTimeMS: 100 }),
    })
    try {
      assert.equal(await stream.tryNext(), null)
      for (const [index, extra] of [
        [prepare],
        [rollback],
        [prepare],
        [convert, trial],
        [convert],
        [convert],
      ])
        await modify(db, 'expanded', index, extra)
      const events = []
      for (let i = 0; i < 10 && events.length < 5; i++) {
        const event = await stream.tryNext()
        if (event)
          events.push([
            event.operationType,
            event.operationDescription,
            event.stateBeforeChange?.indexOptions,
          ])
      }
      assert.equal(events.length, 5)
      assert.equal(await stream.tryNext(), null)
      return events
    } finally {
      await stream.close()
    }
  })
  // A large identifier can push a single group over MongoDB's reporting limit.
  // Run each database separately to bound memory during the comparison.
  const samples = []
  for (const db of dbs) {
    const c = db.collection('large')
    for (const letter of ['a', 'b', 'c'])
      await c.insertOne({ _id: letter.repeat(3 * 1024 * 1024), x: 1 })
    await c.createIndex({ x: 1 }, { name: 'candidate' })
    await modify(db, 'large', prepare)
    await assert.rejects(modify(db, 'large', convert, trial), (e) => {
      assert.equal(e.code, 359)
      if (db === local) assert.equal(e.truncated, true)
      const sample = e.violations.map(({ ids }) => ids.map((id) => [id[0], id.length]))
      samples.push(sample)
      return true
    })
    await c.drop()
  }
  assert.deepEqual(samples[0], [
    [
      ['a', 3 * 1024 * 1024],
      ['b', 3 * 1024 * 1024],
    ],
  ])
  assert.deepEqual(samples[1], samples[0])
  assert.deepEqual(samples[2], samples[0])
  passed++
  console.log({ passed, failed })
  if (failed) process.exitCode = 1
} finally {
  await client.close()
  await server.close()
  await local.close()
  await referenceDB.close()
}
