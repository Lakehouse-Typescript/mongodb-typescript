import assert from 'node:assert/strict'
import { BSON, MongoClient } from 'mongodb'
import { deserialize, MongoDB } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'

const oracle = await reference()
const server = await startServer()
const client = new MongoClient(server.uri)
const memory = MongoDB.memory()
const dbs = [oracle.client.db('bounds'), memory, client.db()]
const adapt = (db, value) =>
  db === memory
    ? deserialize(BSON.serialize(value), {
        promoteLongs: false,
        preserveDoubles: 'integral',
        bsonRegExp: true,
      })
    : value
let cases = 0,
  joins = 0,
  failed = 0,
  scans = 0
function compare(context, results) {
  const [expected, ...actual] = results
  for (const [i, value] of actual.entries()) {
    try {
      assert.deepEqual(value, expected)
    } catch (e) {
      if (++failed <= 18)
        console.log(i ? 'wire' : 'embedded', JSON.stringify(context), e.message.slice(-420))
    }
  }
}
async function setup(name, rows, key, options = {}) {
  for (const db of dbs) {
    const coll = db.collection(name)
    await coll.insertMany(adapt(db, { rows }).rows)
    if (key) await coll.createIndex(key, options)
  }
}
function metrics(plan) {
  const stats = plan.executionStats ?? plan
  let node = plan.queryPlanner?.winningPlan ?? plan
  node = node.queryPlan ?? node
  while (node.inputStage) node = node.inputStage
  return {
    stage: node.stage,
    name: node.indexName,
    bounds: node.indexBounds,
    docs: stats.totalDocsExamined,
    keys: stats.totalKeysExamined,
    returned: stats.nReturned,
  }
}
async function check(name, filter, options = {}, others = false) {
  const results = await Promise.all(
    dbs.map(async (db) => {
      const coll = db.collection(name)
      const { q, settings } = adapt(db, { q: filter, settings: options })
      const find = () => coll.find(q, settings)
      const p = metrics(await find().explain('executionStats'))
      const ids = (await find().toArray()).map((d) => d._id)
      const result = { ids, p }
      if (others) {
        const { sort, limit, ...opts } = settings
        result.count = await coll.countDocuments(q, opts)
        const pipeline = [
          { $match: q },
          ...(sort ? [{ $sort: sort }] : []),
          ...(limit ? [{ $limit: limit }] : []),
        ]
        result.aggregate = (await coll.aggregate(pipeline, opts).toArray()).map((d) => d._id)
        if (db === memory) {
          const stage = await coll.explainDelete(q, { ...opts, multi: true })
          result.write = [stage.nWouldDelete, stage.totalDocsExamined, stage.totalKeysExamined]
        } else {
          const explain = { delete: name, deletes: [{ q, limit: 0 }], ...opts }
          const { executionStats: s } = await db.command({ explain, verbosity: 'executionStats' })
          result.write = [s.executionStages.nWouldDelete, s.totalDocsExamined, s.totalKeysExamined]
        }
      }
      return result
    }),
  )
  compare({ name, filter, options }, results)
  cases++
  if (results[0].p.stage === 'IXSCAN') scans++
}
async function join(spec, outer = 'orders') {
  const result = await Promise.all(
    dbs.map(async (db) => {
      const pipeline = [{ $lookup: { as: 'hits', ...spec } }]
      const read = () => db.collection(outer).aggregate(pipeline, { promoteLongs: false })
      const out = await read().toArray()
      const explain = await read().explain('executionStats')
      const stats = db === memory ? explain.lookupStats[0] : explain.stages.find((v) => v.$lookup)
      const { totalDocsExamined, totalKeysExamined, collectionScans, indexesUsed, nReturned } =
        stats
      if (db !== memory)
        for (const v of [totalDocsExamined, totalKeysExamined, collectionScans, nReturned])
          assert(v instanceof BSON.Long)
      return {
        hits: out.map((d) => d.hits.map((v) => [v._id, v.cut])),
        totalDocsExamined: Number(totalDocsExamined),
        totalKeysExamined: Number(totalKeysExamined),
        collectionScans: Number(collectionScans),
        indexesUsed,
        nReturned: Number(nReturned),
      }
    }),
  )
  compare(spec, result)
  joins++
}
try {
  const values = [
    new BSON.MinKey(),
    undefined,
    null,
    NaN,
    -Infinity,
    -3,
    0,
    1,
    2,
    3,
    BSON.Decimal128.fromString('3.125'),
    BSON.Long.fromString('9999999999999999'),
    Infinity,
    '',
    'a',
    'z',
    {},
    { a: 1 },
    new BSON.Binary(Buffer.from('abc')),
    new BSON.ObjectId('00000000000000000000000a'),
    false,
    true,
    new Date(10),
    new BSON.Timestamp({ t: 123, i: 12 }),
    new BSON.MaxKey(),
  ]
  const rows = values.map((k, _id) => ({
    _id,
    ...(k !== undefined && { k }),
    g: _id % 2,
    qty: _id,
  }))
  for (const [name, key, base] of [
    ['up', { k: 1 }, {}],
    ['down', { k: -1 }, {}],
    ['compound', { g: 1, k: -1 }, { g: 1 }],
  ]) {
    await setup(name, rows, key)
    for (const [i, v] of values.entries()) {
      if (v === undefined) continue
      for (const op of ['$eq', '$gt', '$lt', '$gte', '$lte']) {
        const value = { $literal: v }
        const pair = i % 2 ? ['$k', value] : [value, '$k']
        await check(name, { ...base, $expr: { [op]: pair } }, {}, i % 5 === 0)
      }
    }
    for (const expr of [
      { $gt: ['$$ROOT.k', 0] },
      { $gte: ['$$CURRENT.k', '$$cut'] },
      { $lt: ['$k', { $add: ['$$cut', 1] }] },
      { $and: [{ $gt: ['$k', 0] }, { $lte: ['$k', 'b'] }] },
      { $and: [{ $gt: ['$k', 2] }, { $lte: ['$k', 2] }] },
      { $and: [{ $gte: ['$k', 2] }, { $lte: ['$k', 2] }] },
      { $and: [{ $lte: ['$k', 1] }, { $gt: ['$k', 2] }] },
      { $and: [{ $lt: ['$k', null] }, { $gte: ['$k', new BSON.MinKey()] }] },
      { $or: [{ $lt: ['$k', -1] }, { $gt: ['$k', 2] }] },
      { $or: [{ $lt: ['$k', 3] }, { $gte: ['$k', 2] }] },
      { $or: [{ $eq: ['$k', 3] }, { $eq: ['$k', 1] }] },
      { $lt: ['$k', '$$missing'] },
      { $gte: ['$k', '$qty'] },
      { $lt: ['$k', []] },
    ])
      await check(name, { ...base, $expr: expr }, { let: { cut: 1, missing: '$$REMOVE' } }, true)
    for (const sort of [{ k: 1 }, { k: -1 }])
      await check(name, { ...base, $expr: { $gte: ['$k', 0] } }, { sort, limit: 4 }, true)
  }
  await setup(
    'multi',
    [
      { _id: 1, k: [1, 2] },
      { _id: 2, k: [3] },
      { _id: 3, k: 1 },
    ],
    { k: 1 },
  )
  await setup('sparse', rows, { k: 1 }, { sparse: true })
  for (const name of ['multi', 'sparse'])
    for (const op of ['$gt', '$eq', '$lt', '$gte', '$lte'])
      await check(name, { $expr: { [op]: ['$k', 1] } }, {}, true)

  const keys = [2, 1, 6, 3, 5, 4, 7, 8]
  const stock = keys.map((k) => ({ _id: k, k, g: k % 2 }))
  await setup('orders', [
    { _id: 1, i: 3, g: 1 },
    { _id: 2, i: 2, g: 0 },
    { _id: 3, i: 4, g: 1 },
  ])
  await setup('stock', stock, { k: 1 })
  await setup('sku', stock, { g: 1, k: -1 })
  await setup('unindexed', stock)
  for (const from of ['stock', 'sku', 'unindexed']) {
    const fields = from === 'sku' ? { localField: 'g', foreignField: 'g' } : {}
    for (const expr of [
      { $gte: ['$k', '$$n'] },
      { $lt: ['$$n', '$k'] },
      { $eq: ['$k', '$$n'] },
      { $and: [{ $gte: ['$k', '$$n'] }, { $lte: ['$k', 5] }] },
      { $lte: ['$k', 2] },
    ])
      for (const tail of [
        [],
        [{ $sort: { k: -1 } }, { $limit: 2 }],
        [{ $sort: { k: 1 } }, { $skip: 1 }, { $limit: 1 }],
      ])
        await join({
          from,
          ...fields,
          let: { n: '$i' },
          pipeline: [{ $match: { $expr: expr } }, ...tail],
        })
  }
  const match = { $match: { $expr: { $gte: ['$k', 2] } } }
  const dependent = { $match: { $expr: { $gt: ['$k', '$$n'] } } }
  const project = { $project: { cut: '$$n', k: 1 } }
  const sort = { $sort: { k: -1 } }
  const limit = { $limit: 2 }
  for (const tail of [
    [project],
    [sort, limit, project],
    [dependent, project],
    [sort, dependent, project],
    [sort, project, limit],
    [limit, project],
    [project, { $match: { cut: 3 } }],
    [project, limit],
    [project, { $limit: 7 }],
    [project, { $limit: 8 }],
    [project, { $skip: 2 }, { $limit: 3 }],
  ])
    await join({ from: 'stock', let: { n: '$i' }, pipeline: [match, ...tail] })
  assert.equal(failed, 0)
  console.log({ cases, scans, joins, failed })
} finally {
  await client.close()
  await server.close()
  await memory.close()
  await oracle.close()
}
