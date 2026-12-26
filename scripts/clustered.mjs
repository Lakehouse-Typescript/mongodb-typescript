import assert from 'node:assert/strict'
import { MongoClient, BSON, Long } from 'mongodb'
import { reference } from './reference.mjs'
import { MongoDB, deserialize } from '../dist/index.js'
import { startServer } from '../dist/server.js'

const oracle = await reference()
const local = MongoDB.memory({ databaseName: 'shop', ttlMonitorIntervalMS: 0 })
const server = await startServer({ database: 'shop', ttlMonitorIntervalMS: 0 })
const driver = new MongoClient(server.uri, { promoteLongs: false })
const dbs = [oracle.client.db('shop'), local, driver.db()]
let passed = 0,
  failed = 0,
  differences = 0
const embedded = (v) =>
  deserialize(BSON.serialize({ v }), { promoteLongs: false, preserveDoubles: 'integral' }).v
async function compare(label, fn, reverseCheck) {
  const results = await Promise.all(
    dbs.map(async (db, i) => {
      try {
        return await fn(db, i === 1)
      } catch (e) {
        if (!Number.isInteger(e.code)) throw e
        return { error: e.code }
      }
    }),
  )
  try {
    assert.deepEqual(results[1], results[2])
    if (reverseCheck) {
      // Check both directions independently. The 8.0 clustered executor can
      // swap inclusion flags when it traverses exclusive bounds in reverse.
      const [predicate, referenceRows, examined, referenceExamined] = reverseCheck
      const wanted = await dbs[0].collection('read').find(predicate).sort({ _id: 1 }).toArray()
      const ids = wanted.map((d) => d._id).reverse()
      assert.deepEqual(results[1], [ids, 'CLUSTERED_IXSCAN', 'backward', 0, examined])
      if (!results[0][0].every((id, i) => ids[i] === id) || results[0][0].length !== ids.length) {
        assert.deepEqual(results[0], [
          referenceRows,
          'CLUSTERED_IXSCAN',
          'backward',
          0,
          referenceExamined,
        ])
        console.log(
          'Descending predicate difference',
          JSON.stringify(predicate),
          'reference',
          referenceRows,
          'embedded and driver',
          ids,
        )
        differences++
        return
      }
    }
    assert.deepEqual(results[1], results[0])
    passed++
  } catch {
    failed++
    if (failed <= 15) console.error(label, ...results.map((r) => JSON.stringify(r)?.slice(0, 235)))
  }
}
function catalog(row) {
  const { options: o, idIndex } = row
  return [
    o.clusteredIndex,
    o.expireAfterSeconds == null ? null : Number(o.expireAfterSeconds),
    !!idIndex,
  ]
}
function list(indexes) {
  return indexes.map(({ key, name, unique, clustered, expireAfterSeconds }) => [
    key,
    name,
    unique,
    clustered,
    expireAfterSeconds == null ? null : Number(expireAfterSeconds),
  ])
}
const key = { _id: 1 },
  ci = { key, unique: true },
  opt = { clusteredIndex: ci }
try {
  await oracle.client.db('admin').command({ setParameter: 1, ttlMonitorEnabled: false })
  let n = 0
  for (const arg of [
    true,
    false,
    1,
    'bad',
    null,
    {},
    { key },
    { unique: true },
    { key, unique: false },
    { key, unique: 1 },
    { key: { _id: -1 }, unique: true },
    { key: { x: 1 }, unique: true },
    { key: { x: 1, y: 1 }, unique: true },
    { key: {}, unique: true },
    { key: { _id: 'hashed' }, unique: true },
    { key: { _id: 2 }, unique: true },
    { ...ci, v: 1 },
    { ...ci, v: 3 },
    { ...ci, name: '' },
    { ...ci, name: '*' },
    { ...ci, sparse: true },
    { ...ci, expireAfterSeconds: 5 },
    { ...ci, collation: { locale: 'en' } },
    ci,
    ...[
      { idIndex: { key, name: '_id_' } },
      { autoIndexId: true },
      { autoIndexId: false },
      { viewOn: 'view' },
      { capped: true },
      { capped: true, size: 300 },
      { capped: true, size: 300, expireAfterSeconds: 1 },
      { capped: true, max: 12, expireAfterSeconds: 12 },
      { capped: true, expireAfterSeconds: 10 },
      { expireAfterSeconds: 0 },
      { expireAfterSeconds: 'off' },
      { expireAfterSeconds: -1 },
      { expireAfterSeconds: 1.5 },
      { expireAfterSeconds: 1e12 },
      { collation: { locale: 'en', strength: 2 } },
      { timeseries: { timeField: 't' } },
    ].map((o) => ({ ...opt, ...o })),
  ]) {
    const name = 'c' + n++
    const options = arg?.clusteredIndex ? arg : { clusteredIndex: arg }
    await compare('create ' + n, async (db, local) => {
      if (local) await db.createCollection(name, options)
      else await db.command({ create: name, ...options })
      return catalog(await db.listCollections({ name }).next())
    })
  }
  const name = 'read'
  await compare('indexes', async (db) => {
    const c = await db.createCollection(name, { clusteredIndex: { ...ci, name: 'pk' } })
    await c.insertMany([5, 1, 2, 4, 3].map((_id) => ({ _id, v: 0 })))
    return list(await c.indexes())
  })
  const filters = [
    {},
    { _id: 3 },
    { _id: 44 },
    { _id: { $eq: 3 } },
    { _id: { $gte: 2, $lt: 4 } },
    { _id: { $gt: 2 } },
    { _id: { $lt: 3 } },
    { _id: { $lte: 3 } },
    { _id: { $in: [1, 3] } },
    { _id: 2, v: 0 },
    { v: 0 },
  ]
  const settings = [
    {},
    { sort: { _id: -1 } },
    { sort: { _id: 1 } },
    { hint: { _id: 1 } },
    { hint: 'pk' },
    { hint: '_id_' },
    { hint: { $natural: 1 } },
    { hint: 'pk', returnKey: true },
    { hint: { _id: 1 }, min: { _id: 2 }, max: { _id: 4 } },
  ]
  const reverseCases = new Map([
    [JSON.stringify({ _id: { $gte: 2, $lt: 4 } }), [[4, 3], 3, 3]],
    [JSON.stringify({ _id: { $gt: 2 } }), [[5, 4, 3, 2], 4, 5]],
    [JSON.stringify({ _id: { $lt: 3 } }), [[3, 2, 1], 2, 3]],
  ])
  for (const filter of filters)
    for (const options of settings) {
      const check = options.sort?._id === -1 && reverseCases.get(JSON.stringify(filter))
      await compare(
        JSON.stringify({ filter, options }),
        async (db, local) => {
          const c = db.collection(name)
          const cursor = () => c.find(filter, options)
          const rows = await cursor().toArray()
          const p = await cursor().explain('executionStats')
          let stage = local ? p : p.queryPlanner.winningPlan
          while (stage.inputStage) stage = stage.inputStage
          const s = local ? p : p.executionStats
          return [
            rows.map((r) => r._id ?? r),
            stage.stage,
            stage.direction,
            Number(s.totalKeysExamined),
            Number(s.totalDocsExamined),
          ]
        },
        check && [filter, ...check],
      )
    }
  await compare('secondary index ties', async (db) => {
    const c = db.collection(name)
    await c.createIndex({ v: 1 })
    return (await c.find({ v: 0 }).hint({ v: 1 }).toArray()).map((r) => r._id)
  })
  for (const action of [
    { index: { name: 'pk', hidden: true } },
    { index: { keyPattern: key, expireAfterSeconds: 5 } },
    { expireAfterSeconds: 8 },
    { expireAfterSeconds: 'off' },
    { clusteredIndex: ci },
  ]) {
    await compare(JSON.stringify(action), async (db, local) => {
      if (local) await db.modifyCollection(name, action)
      else await db.command({ collMod: name, ...action })
      return list(await db.collection(name).indexes())
    })
  }
  for (const k of ['_id_', 'pk', key]) {
    await compare('drop ' + JSON.stringify(k), async (db, local) => {
      if (local) await db.collection(name).dropIndex(k)
      else await db.command({ dropIndexes: name, index: k })
      return list(await db.collection(name).indexes())
    })
  }
  const values = [
    null,
    new BSON.MinKey(),
    new BSON.MaxKey(),
    0.1,
    0.25,
    0.5,
    0.9,
    1.5,
    2.875,
    128.25,
    5000.25,
    1e20,
    1e-50,
    1e-100,
    1e-200,
    Number.MIN_VALUE,
    Number.MAX_VALUE,
    -Infinity,
    NaN,
    Long.MIN_VALUE,
    new Date(0),
    { i: [2, 1], x: 0 },
    { l: 0, n: null, b: false, u: {}, t: 1, s: '', q: new Date(0), v: new BSON.MinKey() },
    ...['0.2', '0.3', '2.7', '12.3', '128.1', '1.33', '1.234567890123456789'].map((x) =>
      BSON.Decimal128.fromString(x),
    ),
  ]
  values.push(
    true,
    false,
    -10,
    -255,
    486,
    Long.MAX_VALUE,
    new Date(-1),
    '',
    'hello',
    'é\0🍏',
    new BSON.Binary(Buffer.alloc(300, 3)),
    new BSON.ObjectId('0123456789abcdef01234567'),
    new BSON.Timestamp({ t: 42, i: 12 }),
    ...[
      '1E-6176',
      '1E+6000',
      '1.25E-300',
      '3.25E-320',
      '-1.01E-320',
      '9007199254740993.1',
      '-2.79999999999999999999999',
      '3.4028234663852886E+38',
    ].map((x) => BSON.Decimal128.fromString(x)),
  )
  // Exercise the boundaries between tiny, fractional, integral and very
  // large decimal keys. Each value has its own significant coefficient.
  const exponents = [
    -320, -315, -312, -309, -308, -307, -300, -30, -10, -5, 0, 1, 2, 14, 15, 16, 17, 18, 19, 20, 21,
    300, 305, 400, 5500, -5555,
  ]
  let state = 132
  function rng() {
    return (state = (Math.imul(state, 1664525) + 1013904223) >>> 0)
  }
  for (let i = 0; i < 800; i++) {
    const suffix = ('' + rng() + rng() + rng() + rng()).slice(0, rng() % 30)
    const value =
      (i % 3 === 0 ? '-' : '') + '4.' + (i + 100) + suffix + 'e' + exponents[i % exponents.length]
    values.push(BSON.Decimal128.fromString(value))
  }
  const keys = await Promise.all(
    dbs.map(async (db, i) => {
      const c = await db.createCollection('ids', opt)
      const docs = values.map((_id, i) => ({ _id, i }))
      if (i === 1) await c.insertMany(embedded(docs))
      else {
        const written = await db.command({ insert: 'ids', documents: docs })
        assert.equal(written.n, docs.length, JSON.stringify(written.writeErrors?.[0]))
      }
      return (await c.find({}, { showRecordId: true }).toArray()).map((r) => [
        r.i,
        Buffer.from(r.$recordId.value()).toString('hex'),
      ])
    }),
  )
  assert.equal(keys[0].length, values.length)
  for (const [i, entry] of keys[0].entries()) {
    if ([keys[1][i], keys[2][i]].every((v) => JSON.stringify(v) === JSON.stringify(entry))) passed++
    else {
      failed++
      if (failed <= 15)
        console.error('record id', i, String(values[entry[0]]), entry, keys[1][i], keys[2][i])
    }
  }
  console.log(
    passed,
    'exact matches across both APIs,',
    differences,
    'documented reverse scan differences,',
    failed,
    'unexpected differences',
  )
  assert.equal(failed, 0)
} finally {
  await driver.close()
  await server.close()
  await local.close()
  await oracle.close()
}
