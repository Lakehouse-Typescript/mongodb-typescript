import assert from 'node:assert/strict'
import { BSON, MongoClient } from 'mongodb'
import { MongoDB, deserialize, serialize } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'

const oracle = await reference()
const server = await startServer()
const client = new MongoClient(server.uri)
const memory = MongoDB.memory()
const dbs = [oracle.client.db('equal'), memory, client.db()]
const adapt = (db, x) =>
  db === memory
    ? deserialize(BSON.serialize({ x }), {
        promoteLongs: false,
        bsonRegExp: true,
        preserveDoubles: 'integral',
      }).x
    : x
const all = (fn) => Promise.all(dbs.map(fn))
const insert = (name, rows) => all((db) => db.collection(name).insertMany(adapt(db, rows)))
const index = (field, opts = {}, name = 'nodes') =>
  all((db) => db.collection(name).createIndex(field, opts))
const base = { from: 'nodes', localField: 's', foreignField: 'k', as: 'hits' }
let checked = 0,
  failed = 0
const strategies = {}
function summary(db, result) {
  const local = db === memory
  const cursor = local ? result : (result.stages?.[0].$cursor ?? result)
  const query = local ? result : cursor.queryPlanner.winningPlan.queryPlan
  const e = local ? result : cursor.executionStats
  if (query?.stage === 'EOF')
    return { strategy: 'EOF', n: e.nReturned, docs: e.totalDocsExamined, keys: e.totalKeysExamined }
  if (query?.stage === 'EQ_LOOKUP') {
    const { stage, localField, foreignField, asField, strategy, indexName, indexKeyPattern } = query
    return {
      stage,
      localField,
      foreignField,
      asField,
      strategy,
      indexName,
      indexKeyPattern,
      foreign: query.foreignCollection.split('.').slice(1).join('.'),
      docs: e.totalDocsExamined,
      keys: e.totalKeysExamined,
      n: local ? (result.joinReturned ?? e.nReturned) : e.nReturned,
    }
  }
  const detail = local ? result.lookupStats[0] : result.stages[1]
  return {
    strategy: 'classic',
    docs: Number(detail.totalDocsExamined),
    keys: Number(detail.totalKeysExamined),
    indexes: detail.indexesUsed,
    scans: Number(detail.collectionScans),
    n: Number(detail.unwound ?? detail.nReturned),
  }
}
async function check(spec = {}, options = {}, before = [], after = [], source = 'starts') {
  const pipeline = [...before, { $lookup: { ...base, ...spec } }, ...after]
  const results = await all(async (db) => {
    const c = db.collection(source)
    const cursor = () =>
      c.aggregate(adapt(db, pipeline), { ...options, bsonRegExp: true, promoteLongs: false })
    const plan = summary(db, await cursor().explain('executionStats'))
    const rows = await cursor().toArray()
    // Indexed probes can visit the distinct local keys in any order.
    // Compare complete BSON documents, preserving duplicate counts and outer order.
    for (const row of rows)
      for (const name of ['hits', 'again'])
        if (Array.isArray(row[name])) row[name].sort((a, b) => a._id - b._id)
    const bytes = rows.map((r) =>
      Buffer.from(db === memory ? serialize(r) : BSON.serialize(r)).toString('hex'),
    )
    return { plan, bytes }
  })
  checked++
  const name = results[0].plan.strategy
  strategies[name] = (strategies[name] ?? 0) + 1
  try {
    for (const observed of results.slice(1)) {
      assert.deepEqual(observed.plan, results[0].plan)
      assert.deepEqual(observed.bytes, results[0].bytes)
    }
  } catch (e) {
    if (++failed <= 8)
      console.error(
        BSON.EJSON.stringify({ pipeline, options, source }),
        results.map((r) => r.plan),
        e.message.slice(0, 350),
      )
  }
}
try {
  const values = [
    null,
    undefined,
    [],
    [null],
    [1],
    1,
    [[1]],
    [[1, 2]],
    [1, 2],
    2,
    [[]],
    {},
    [{ m: 1 }, {}],
    [{ m: null }],
    { m: 1 },
    [{ m: 2 }, { m: 1 }],
    ['a', 'ax'],
    /^a/,
    'a',
  ]
  await insert(
    'starts',
    values.map((s, _id) => ({ _id, ...(s !== undefined && { s }) })),
  )
  await insert(
    'nodes',
    values.map((k, _id) => ({ _id, ...(k !== undefined && { k }) })),
  )
  for (const foreignField of ['k', 'k.m', 'k.0']) {
    for (const indexed of [false, true]) {
      if (indexed) await index({ [foreignField]: 1 })
      for (const localField of ['s', 's.m', 's.0']) {
        for (const classic of [false, true])
          await check({ localField, foreignField, ...(classic && { pipeline: [] }) })
      }
    }
  }
  await check({ from: 'absent' })
  await check({}, {}, [], [], 'missingOuter')
  await all((db) => db.createCollection('emptyOuter'))
  await check({}, {}, [], [], 'emptyOuter')
  await check({ foreignField: 'absent' }, {}, [], [], 'emptyOuter')
  await check({ foreignField: '_id' })
  await check({ foreignField: 'missing' }, { allowDiskUse: false })
  await check({}, {}, [{ $match: { s: 'impossible' } }])
  await check({}, {}, [{ $match: { _id: 5 } }])
  await check({}, {}, [], [{ $lookup: { ...base, as: 'again' } }])
  for (const after of [
    [{ $match: { s: 1 } }],
    [{ $match: { _id: 5 } }],
    [{ $match: { s: 1, 'hits.k': 2 } }],
    [{ $match: { $and: [{ s: 1 }, { 'hits.k': 2 }] } }],
    [{ $match: { $or: [{ s: 1 }, { s: 2 }] } }],
    [{ $match: { $expr: { $gt: ['$s', 1] } } }],
    [{ $match: { $expr: { $gte: [{ $size: '$hits' }, 2] } } }],
    [{ $skip: 3 }],
    [{ $limit: 4 }],
    [{ $skip: 3 }, { $limit: 4 }],
    [{ $sort: { _id: -1 } }, { $limit: 3 }],
    [{ $project: { hits: 1 } }],
  ])
    await check({}, {}, [], after)
  const locale = { collation: { locale: 'en', strength: 2 } }
  await insert('names', [
    { _id: 1, k: 'A' },
    { _id: 2, k: 'a' },
    { _id: 3, k: 'AX' },
    { _id: 4, k: 'other' },
  ])
  const names = { from: 'names' }
  await index({ k: 1 }, { sparse: true, name: 'sparse' }, 'names')
  await index({ k: -1 }, { partialFilterExpression: { k: 'A' }, name: 'part' }, 'names')
  await index({ k: 1, extra: 1 }, { hidden: true }, 'names')
  await index({ other: 1, k: 1 }, {}, 'names')
  await check(names)
  await check(names, { allowDiskUse: false })
  await index({ k: 1, extra: -1 }, {}, 'names')
  await check(names)
  await check(names, locale)
  await index({ k: 1 }, { name: 'english', ...locale }, 'names')
  await check(names, locale)
  await index({ k: 1 }, { name: 'simple' }, 'names')
  await check(names)
  await index({ k: -1 }, { name: 'reverse' }, 'names')
  await check(names)
  const numbers = [
    1.2,
    1.9,
    1.01,
    2,
    2.1,
    0,
    -1.2,
    null,
    100,
    123456789,
    BSON.Long.MAX_VALUE,
    BSON.Decimal128.fromString('9223372036854775807'),
  ]
  await insert(
    'quantities',
    numbers.map((k, _id) => ({ _id, k })),
  )
  await insert(
    'orders',
    numbers.map((s, _id) => ({ _id, s })),
  )
  const quantities = { from: 'quantities' }
  for (const def of [{ k: 'hashed' }, { k: 1 }]) {
    await index(def, {}, 'quantities')
    for (const opts of [{}, { allowDiskUse: false }]) {
      await check(quantities, opts, [], [], 'orders')
      await check(quantities, opts, [{ $match: { s: { $gt: 1 } } }], [], 'orders')
    }
  }
  for (const spec of [
    { pipeline: [] },
    { pipeline: [{ $project: { _id: 1 } }] },
    { pipeline: [{ $limit: 1 }] },
  ])
    await check({ ...quantities, ...spec }, {}, [], [], 'orders')
  for (const unwind of [
    '$hits',
    { path: '$hits', includeArrayIndex: 'slot', preserveNullAndEmptyArrays: true },
  ])
    await check(quantities, {}, [], [{ $unwind: unwind }], 'orders')
  await insert(
    'big',
    Array.from({ length: 10000 }, (_, i) => ({ _id: i, k: i })),
  )
  for (const n of [10000, 10001]) {
    if (n > 10000) await insert('big', [{ _id: n, k: n }])
    await check({ from: 'big' }, {}, [{ $limit: 3 }], [], 'orders')
  }
  console.log({ checked, strategies, failed })
  assert.equal(failed, 0)
} finally {
  await Promise.all([client.close(), memory.close(), server.close(), oracle.close()])
}
