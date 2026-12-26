import assert from 'node:assert/strict'
import { BSON, MongoClient } from 'mongodb'
import { MongoDB, serialize } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'

const oracle = await reference()
const server = await startServer()
const client = new MongoClient(server.uri, { promoteLongs: false })
const memory = MongoDB.memory()
const all = (fn) => Promise.all([oracle.client.db('foreign_views'), memory, client.db()].map(fn))

const views = [
  ['plain', []],
  ['filtered', [{ $match: { active: 1 } }]],
  ['projected', [{ $project: { k: 1, n: 1, next: 1 } }], 'filtered'],
  ['alias', [{ $set: { alias: '$k' } }]],
  ['ranked', [{ $sort: { n: -1 } }, { $limit: 10 }]],
  ['tagged', [{ $project: { _id: 0, k: 1, n: 1 } }]],
  ['computed', [{ $set: { val: { $divide: [1, '$k'] } } }]],
  ['lost', [], 'missing'],
]

const transformations = [
  ['descending', [{ $sort: { n: -1 } }], 'filtered'],
  ['cast', [{ $project: { _id: 1, n: 1, alias: '$k', next: 1 } }]],
  ['ren', [{ $project: { _id: 1, n: 1, other: '$alias', next: 1 } }], 'cast'],
  ['unw', [{ $set: { tags: ['$n', '$k'] } }, { $unwind: '$tags' }]],
  ['grouped', [{ $group: { _id: '$k', n: { $max: '$n' } } }]],
  ['reduced', [{ $skip: 1 }, { $limit: 9 }], 'filtered'],
]
const counts = async (x) => [
  ...(await x.aggregate([{ $indexStats: {} }]).toArray())
    .sort((a, b) => a.name.localeCompare(b.name))
    .map((i) => Number(i.accesses.ops)),
  Number(
    (await x.aggregate([{ $collStats: { queryExecStats: {} } }]).next()).queryExecStats
      .collectionScans.total,
  ),
]
const cases = (from, field = from === 'alias' ? 'alias' : 'k') => {
  const eq = { from, localField: 'key', foreignField: field, as: 'hits' }
  const corr = {
    from,
    let: { y: '$key' },
    pipeline: [{ $match: { $expr: { $eq: ['$' + field, '$$y'] } } }],
    as: 'hits',
  }
  const graph = {
    from,
    startWith: '$key',
    as: 'hits',
    connectToField: field,
    connectFromField: 'next',
    maxDepth: 1,
  }
  return [
    eq,
    { ...eq, pipeline: [{ $sort: { n: -1 } }, { $limit: 1 }] },
    corr,
    { ...corr, pipeline: [{ $match: { n: { $gte: 3 } } }, ...corr.pipeline] },
    { from, pipeline: [{ $sort: { n: -1 } }, { $limit: 1 }], as: 'hits' },
    graph,
  ].map((v) => (v.connectToField ? { $graphLookup: v } : { $lookup: v }))
}

let checked = 0,
  failed = 0,
  graphs = 0,
  rows = 0,
  reads = 0,
  plans = 0,
  errors = 0
const delta = (later, earlier) => later.map((n, i) => n - earlier[i])
function details(stage) {
  return [
    Number(stage.nReturned),
    Number(stage.totalDocsExamined),
    Number(stage.totalKeysExamined),
    Number(stage.collectionScans),
    stage.indexesUsed,
  ]
}
async function run(name, step, source = 'outer') {
  const graph = !!step.$graphLookup
  const inspect = async (db) => {
    const x = db.collection('source')
    const aggregate = () => db.collection(source).aggregate([step], { promoteLongs: false })
    const before = await counts(x)
    const embedded = db === memory
    const stats = (plan) =>
      embedded
        ? (graph ? plan.graphStats : plan.lookupStats)?.[0]
        : plan.stages?.find((s) => (graph ? s.$graphLookup : s.$lookup))
    const result = {}
    try {
      const planner = stats(await aggregate().explain('queryPlanner'))
      assert(planner)
      if (!embedded) assert(!('nReturned' in planner))
      assert.deepEqual(await counts(x), before)
      const usage = stats(await aggregate().explain('executionStats'))
      const mid = await counts(x)
      result.explain = delta(mid, before)
      assert(usage)
      if (graph) {
        if (embedded) {
          assert.equal(usage.collectionScans, result.explain.at(-1))
          assert.deepEqual(
            usage.indexesUsed,
            ['_id_', 'k_1_n_-1'].filter((k, i) => result.explain[i] > 0),
          )
        }
        result.plan = [Number(usage.nReturned)]
      } else result.plan = details(usage)
      const docs = await aggregate().toArray()
      result.access = delta(await counts(x), mid)
      result.rows = docs.map((row) => {
        // A recursive walk and an unordered group can return the same set in different orders.
        const hits = row.hits.map((hit) => {
          // An unwind gives two documents the same graph identity. On a cache
          // hit the reference server can retain either one, varying by process.
          if (graph && name === 'unw' && row._id === 3) {
            assert(hit.tags === hit.k || hit.tags === hit.n)
            hit = { ...hit, tags: hit.n }
          }
          return Buffer.from(embedded ? serialize(hit) : BSON.serialize(hit)).toString('hex')
        })
        if (graph || name === 'grouped') hits.sort()
        return [row._id, hits]
      })
    } catch (e) {
      if (typeof e.code !== 'number') throw e
      result.error = e.code
    }
    return result
  }
  checked++
  try {
    const [expected, local, wire] = await all(inspect)
    assert.deepEqual(local, expected)
    assert.deepEqual(wire, expected)
    if (expected.error) errors++
    if (expected.plan) plans += 2
    if (graph) graphs++
    rows += expected.rows?.length ?? 0
    reads += expected.access?.reduce((a, b) => a + b, 0) ?? 0
  } catch (e) {
    failed++
    if (failed <= 15) console.log(checked, source, JSON.stringify(step), e.message.slice(0, 640))
  }
}
try {
  await all(async (a) => {
    const x = a.collection('source')
    const z = a.collection('outer')
    await z.insertMany([
      { _id: 1, key: 2 },
      { _id: 2, key: 4 },
      { _id: 3, key: 2 },
    ])
    await a.createCollection('starts', { viewOn: 'outer', pipeline: [{ $match: { key: 2 } }] })
    await x.insertMany(
      Array.from({ length: 24 }, (_, i) => ({
        _id: i,
        k: i % 8,
        n: i,
        next: (i % 8) + 1,
        active: i < 16 ? 1 : 0,
      })),
    )
    await x.createIndex({ k: 1, n: -1 })

    await a.collection('arrays').insertMany([
      { _id: 10, key: [2, 4, 4] },
      { _id: 11, key: [1, 2] },
      { _id: 12, key: [0, 7, 4] },
      { _id: 13, key: [] },
      { _id: 14, key: null },
    ])
    for (const [id, pipeline, viewOn = 'source'] of [...views, ...transformations])
      await a.createCollection(id, { viewOn, pipeline })
  })
  for (const source of ['outer', 'arrays', 'starts'])
    for (const [name] of views) for (const step of cases(name)) await run(name, step, source)
  for (const step of cases('grouped', '_id')) await run('grouped', step, 'arrays')
  for (const name of [
    'filtered',
    'alias',
    'tagged',
    'plain',
    ...transformations.map((s) => s[0]),
  ]) {
    const field = { alias: 'alias', cast: 'alias', ren: 'other', grouped: '_id' }[name] ?? 'k'
    const [{ $lookup: eq }, , { $lookup: corr }, , , { $graphLookup: g }] = cases(name, field)
    const m = corr.pipeline[0],
      sort = { $sort: { n: -1 } },
      lim = { $limit: 1 },
      p = { $project: { n: 1, _id: 0 } },
      fixed = { $match: { n: { $gte: 2 } } }
    const opts = [
      { ...eq, pipeline: [p] },
      { ...eq, pipeline: [lim] },
      { ...eq, pipeline: [fixed, sort, lim, p] },
      { ...corr, pipeline: [m, sort, lim, p] },
      { ...corr, pipeline: [m, { $count: 'n' }] },
      {
        ...corr,
        pipeline: [{ $match: { $expr: { $and: [m.$match.$expr, { $gte: ['$n', 2] }] } } }],
      },
      { ...corr, pipeline: [{ $match: { $expr: { $eq: [{ $add: ['$' + field, 0] }, '$$y'] } } }] },
      { ...corr, pipeline: [{ $set: { label: { $literal: '$k' } } }, m] },
      { ...corr, pipeline: [fixed, { $set: { out: '$$y' } }] },
      { ...g, restrictSearchWithMatch: { n: { $gte: 3 } } },
      { ...corr, pipeline: [{ $match: { [field]: 2 } }, sort, lim] },
      { ...eq, pipeline: [{ $skip: 1 }, lim] },
      { ...corr, pipeline: [] },
    ]
    for (const v of opts) await run(name, v.connectToField ? { $graphLookup: v } : { $lookup: v })
  }
} finally {
  await client.close()
  await server.close()
  await memory.close()
  await oracle.close()
}
console.log({ checked, failed, rows, graphs, plans, errors, reads })
if (failed) process.exitCode = 1
