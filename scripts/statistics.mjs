import assert from 'node:assert/strict'
import { MongoClient, Long as DriverLong, Decimal128 as DriverDecimal } from 'mongodb'
import { MongoDB, Long, Decimal128 } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'

const name = 'usage'
const oracle = await reference()
const local = MongoDB.memory({ databaseName: name })
const server = await startServer({ database: name })
const client = new MongoClient(server.uri)
const targets = [oracle.client.db(name), local, client.db()]
let checked = 0,
  failed = 0,
  errors = 0
const plain = (value) =>
  value instanceof Long || value instanceof DriverLong
    ? Number(value)
    : Array.isArray(value)
      ? value.map(plain)
      : value && typeof value === 'object'
        ? Object.fromEntries(Object.entries(value).map(([k, v]) => [k, plain(v)]))
        : value

async function compare(label, fn) {
  const results = []
  for (const db of targets) {
    try {
      results.push(plain(await fn(db, db.collection('items'))))
    } catch (e) {
      if (typeof e.code !== 'number') throw e
      results.push({ error: e.code })
    }
  }
  if (results[0]?.error) errors++
  for (const [i, result] of results.slice(1).entries()) {
    try {
      assert.deepEqual(result, results[0])
    } catch (e) {
      if (failed++ < 8) console.error(label, i ? 'wire' : 'embedded', e.message.slice(0, 600))
    }
  }
  checked++
}

const usage = async (c) =>
  (await c.aggregate([{ $indexStats: {} }, { $sort: { name: 1 } }]).toArray()).map(
    ({ name, key, spec, host, accesses }) => {
      assert.equal(typeof host, 'string')
      assert(accesses.since instanceof Date)
      return { name, key, spec, ops: accesses.ops }
    },
  )
const coll = async (c, options) => c.aggregate([{ $collStats: options }]).next()
const dbStats = async (db, opts) => {
  const r = db === local ? await db.stats(opts) : await db.command({ dbStats: 1, ...opts })
  const {
    db: database,
    collections,
    views,
    objects,
    dataSize,
    indexes,
    avgObjSize,
    scaleFactor,
  } = r
  return {
    database,
    collections,
    views,
    objects,
    dataSize,
    indexes,
    avgObjSize,
    scaleFactor,
    free: ['freeStorageSize', 'indexFreeStorageSize', 'totalFreeStorageSize'].filter((k) =>
      Object.hasOwn(r, k),
    ),
  }
}
function storage(r) {
  const {
    size,
    count,
    avgObjSize,
    numOrphanDocs,
    capped,
    max,
    maxSize,
    nindexes,
    indexBuilds,
    indexSizes,
    scaleFactor,
  } = r
  return {
    size,
    count,
    avgObjSize,
    numOrphanDocs,
    capped,
    max,
    maxSize,
    nindexes,
    indexBuilds,
    keys: Object.keys(indexSizes).sort(),
    scaleFactor,
  }
}
try {
  await compare('empty db', (db) => dbStats(db, { freeStorage: true }))
  for (const db of targets) {
    const c = db.collection('items')
    await c.insertMany([
      { _id: 1, x: 1, y: 1 },
      { _id: 2, x: 2, y: 3 },
    ])
    await c.createIndex({ x: 1 })
    await c.createIndex({ y: -1 }, { unique: true })
  }
  const ops = {
    initial: () => {},
    id: (c) => c.findOne({ _id: 1 }),
    missing: (c) => c.findOne({ _id: 89 }),
    scan: (c) => c.find().toArray(),
    emptyScan: (c) => c.find({ z: 1 }).limit(1).toArray(),
    miss: (c) => c.find({ x: 9 }).toArray(),
    sort: (c) => c.find().sort({ x: 1 }).toArray(),
    explain: (c) => c.find({ x: 1 }).explain('executionStats'),
    count: (c) => c.countDocuments({ x: 1 }),
    all: (c) => c.countDocuments(),
    distinct: (c) => c.distinct('x'),
    or: (c) => c.find({ $or: [{ x: 1 }, { y: 2 }] }).toArray(),
    update: (c) => c.updateOne({ x: 1 }, { $inc: { n: 1 } }),
    replace: (c) => c.replaceOne({ _id: 2 }, { x: 2, y: 3 }),
    delete: (c) => c.deleteOne({ x: 9 }),
    findModify: (c) => c.findOneAndUpdate({ _id: 2 }, { $inc: { n: 1 } }),
    aggregate: (c) => c.aggregate([{ $match: { x: 2 } }, { $project: { x: 1, _id: 0 } }]).toArray(),
    hint: (c) => c.find().hint('y_-1').limit(1).toArray(),
    hide: (_, db) =>
      db === local
        ? db.modifyCollection('items', { index: { name: 'x_1', hidden: true } })
        : db.command({ collMod: 'items', index: { name: 'x_1', hidden: true } }),
    show: (_, db) =>
      db === local
        ? db.modifyCollection('items', { index: { name: 'x_1', hidden: false } })
        : db.command({ collMod: 'items', index: { name: 'x_1', hidden: false } }),
    rebuild: async (c) => {
      await c.findOne({ x: 2 })
      await c.dropIndex('x_1')
      await c.createIndex({ x: 1 })
    },
  }
  for (const [label, op] of Object.entries(ops)) {
    for (const db of targets) await op(db.collection('items'), db)
    await compare(label, async (_, c) => [
      await usage(c),
      (await coll(c, { queryExecStats: {} })).queryExecStats,
    ])
    await compare(['latency counts', label], async (_, c) => {
      const r = await coll(c, { latencyStats: { histograms: true } })
      return Object.fromEntries(
        Object.entries(r.latencyStats).map(([name, data]) => [name, data.ops]),
      )
    })
  }
  for (const db of targets) {
    await db.createCollection('alias', { viewOn: 'items', pipeline: [] })
    await db.createCollection('filtered', { viewOn: 'items', pipeline: [{ $match: { x: 1 } }] })
    const log = await db.createCollection('log', { capped: true, size: 4096, max: 5 })
    await log.insertMany([
      { _id: 2, s: 'ç' },
      { _id: 3, s: 'x' },
    ])
  }
  for (const scale of [1, 1.5, 3, 512, 0, -1, 'yes', Infinity, -Infinity, NaN, 1e28]) {
    await compare(['database', scale], (db) => dbStats(db, { scale, freeStorage: true }))
    for (const n of ['items', 'log', 'absent', 'alias']) {
      await compare(['command', n, scale], async (db) =>
        storage(
          db === local
            ? await db.collection(n).stats({ scale })
            : await db.command({ collStats: n, scale }),
        ),
      )
      await compare(['stage', n, scale], async (db) => {
        const r = await coll(db.collection(n), { count: {}, storageStats: { scale } })
        return { ns: r.ns, count: r.count, storage: storage(r.storageStats) }
      })
    }
  }
  for (const n of ['items', 'absent', 'alias', 'filtered']) {
    await compare(n, (db) => usage(db.collection(n)))
    for (const opt of [
      {},
      { count: {} },
      { queryExecStats: {} },
      { latencyStats: { histograms: true } },
    ]) {
      await compare([n, opt], async (db) => {
        const r = await coll(db.collection(n), opt)
        assert(r.localTime instanceof Date)
        assert.equal(typeof r.host, 'string')
        const categories = Object.entries(r.latencyStats ?? {}).map(([k, v]) => {
          assert.equal(
            v.histogram.reduce((n, b) => n + Number(b.count), 0),
            Number(v.ops),
          )
          return [k, Object.keys(v).sort()]
        })
        return { ns: r.ns, count: r.count, query: r.queryExecStats, categories }
      })
    }
  }
  for (const operator of ['$indexStats', '$collStats']) {
    const stage = { [operator]: {} }
    for (const arg of [true, [], null, 1, { x: 1 }])
      await compare([operator, arg], (_, c) => c.aggregate([{ [operator]: arg }]).toArray())
    await compare([operator, 'collectionless'], (db) => db.aggregate([stage]).toArray())
    for (const pipe of [
      [{ $match: {} }, stage],
      [{ $facet: { f: [stage] } }],
      [{ $unionWith: { coll: 'items', pipeline: [stage] } }, { $count: 'n' }],
      [
        { $lookup: { from: 'items', pipeline: [stage], as: 'k' } },
        { $project: { n: { $size: '$k' } } },
      ],
    ])
      await compare(pipe, (_, c) => c.aggregate(pipe).toArray())
  }
  for (const opt of [
    { count: { x: 1 } },
    { queryExecStats: { x: 1 } },
    { count: true },
    { storageStats: true },
    { latencyStats: { histograms: 1 } },
    { latencyStats: { x: 1 } },
    { storageStats: { numericOnly: 1 } },
    { storageStats: { waitForLock: 'yes' } },
  ])
    await compare(opt, (_, c) => coll(c, opt))
  for (const db of targets) {
    const series = await db.createCollection('temperatures', {
      timeseries: { timeField: 'time', metaField: 'sensor' },
    })
    await series.insertMany([1, 2, 3].map((n) => ({ sensor: 1, time: new Date(1000 * n), n })))
  }
  for (const n of ['temperatures', 'system.buckets.temperatures']) {
    await compare(n, async (db) => {
      const r = await coll(db.collection(n), { count: {}, storageStats: {} })
      return {
        ns: r.ns,
        count: r.count,
        buckets: r.storageStats.timeseries.bucketCount,
        keys: (await usage(db.collection(n))).map((i) => i.key),
      }
    })
  }
  for (const value of [
    '0.6',
    '1.7',
    '2.5',
    'NaN',
    'Infinity',
    '-Infinity',
    '8000000000000000010',
  ]) {
    await compare(['decimal scale', value], async (db, c) => {
      const scale = (db === local ? Decimal128 : DriverDecimal).fromString(value)
      return [
        (await coll(c, { storageStats: { scale } })).storageStats.scaleFactor,
        (await dbStats(db, { scale })).scaleFactor,
      ]
    })
  }
  for (const db of targets) {
    await db.createCollection('inventory', {
      viewOn: 'items',
      pipeline: [{ $collStats: { count: {} } }, { $project: { ns: 1, count: 1 } }],
    })
    await db.createCollection('usageView', {
      viewOn: 'items',
      pipeline: [{ $indexStats: {} }, { $project: { name: 1, key: 1 } }, { $sort: { name: 1 } }],
    })
  }
  for (const name of ['inventory', 'usageView']) {
    await compare(['view', name], (db) => db.collection(name).find().toArray())
    await compare(['view count', name], (db) => db.collection(name).countDocuments())
    await compare(['view join', name], (_, c) =>
      c
        .aggregate([{ $limit: 1 }, { $lookup: { from: name, pipeline: [], as: 'result' } }])
        .toArray(),
    )
  }
  console.log({ checked, errors, failed })
  assert.equal(failed, 0)
} finally {
  await client.close()
  await server.close()
  await local.close()
  await oracle.close()
}
