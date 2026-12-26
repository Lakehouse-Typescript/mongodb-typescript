import assert from 'node:assert/strict'
import { BSON, MongoClient } from 'mongodb'
import { MongoDB, deserialize, serialize } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'

const oracle = await reference()
const server = await startServer()
const client = new MongoClient(server.uri, { promoteLongs: false })
const memory = MongoDB.memory()
const dbs = [oracle.client.db('traversal'), memory, client.db()]
const all = (fn) => Promise.all(dbs.map(fn))
const adapt = (db, x) =>
  db === memory
    ? deserialize(BSON.serialize({ x }), {
        promoteLongs: false,
        bsonRegExp: true,
        preserveDoubles: 'integral',
      }).x
    : x
const insert = (name, rows) => all((db) => db.collection(name).insertMany(adapt(db, rows)))
const index = (pattern, options = {}, name = 'nodes') =>
  all((db) => db.collection(name).createIndex(pattern, options))
const base = {
  from: 'nodes',
  startWith: '$start',
  connectFromField: 'next',
  connectToField: 'k',
  depthField: 'depth',
  as: 'hits',
}
let checked = 0,
  failed = 0,
  searches = 0,
  rows = 0
async function counts(c) {
  const indexes = await c.aggregate([{ $indexStats: {} }]).toArray()
  const {
    queryExecStats: { collectionScans },
  } = await c.aggregate([{ $collStats: { queryExecStats: {} } }]).next()
  return Object.fromEntries([
    ...indexes.map((i) => [i.name, Number(i.accesses.ops)]),
    ['scans', Number(collectionScans.total)],
    ['nonTailable', Number(collectionScans.nonTailable)],
  ])
}
function delta(before, after) {
  return Object.fromEntries(Object.entries(after).map(([k, v]) => [k, v - before[k]]))
}
function wire(result, planner) {
  const cursor = result.stages[0].$cursor
  const stage = result.stages.find((s) => s.$graphLookup)
  assert.equal('executionStats' in cursor, !planner)
  assert.equal('nReturned' in stage, !planner)
  assert.equal('executionTimeMillisEstimate' in stage, !planner)
  if (!planner) {
    assert(BSON.Long.isLong(stage.nReturned))
    assert(BSON.Long.isLong(stage.executionTimeMillisEstimate))
  }
  return {
    version: result.explainVersion,
    input: cursor.queryPlanner.winningPlan.stage,
    counts: planner
      ? undefined
      : [
          cursor.executionStats.nReturned,
          cursor.executionStats.totalDocsExamined,
          cursor.executionStats.totalKeysExamined,
          Number(stage.nReturned),
        ],
    graph: BSON.EJSON.serialize(stage.$graphLookup, { relaxed: false }),
    stages: result.stages.map((s) => Object.keys(s)[0]),
  }
}
async function compare(spec = {}, tail = [], before = [], options = {}, source = 'starts') {
  const pipeline = [...before, { $graphLookup: { ...base, ...spec } }, ...tail]
  const results = await all(async (db) => {
    const foreign = db.collection(spec.from ?? 'nodes')
    const cursor = () =>
      db
        .collection(source)
        .aggregate(adapt(db, pipeline), { ...options, promoteLongs: false, bsonRegExp: true })
    const a = await counts(foreign)
    const plan = await cursor().explain('queryPlanner')
    const b = await counts(foreign)
    const execution = await cursor().explain('executionStats')
    const c = await counts(foreign)
    const docs = await cursor().toArray()
    const d = await counts(foreign)
    const stats = delta(b, c)
    const usage = delta(c, d)
    assert.deepEqual(b, a)
    if (db === memory) {
      const g = execution.graphStats[0]
      assert.deepEqual(
        g.indexesUsed,
        Object.keys(stats)
          .filter((k) => k !== 'scans' && k !== 'nonTailable' && stats[k] > 0)
          .sort(),
      )
      assert.equal(g.collectionScans, stats.scans)
      searches += g.searches
    }
    // Graph arrays have no prescribed order. Compare all rows and BSON depth
    // types, and check page sizes independently when an unwind cuts a walk short.
    const unwinding = tail.some((step) => step.$unwind)
    const page = unwinding && tail.some((step) => step.$limit)
    for (const doc of docs) if (Array.isArray(doc.hits)) doc.hits.sort((x, y) => x._id - y._id)
    const content = page
      ? docs.map((row) => row._id)
      : docs.map((row) =>
          Buffer.from(db === memory ? serialize(row) : BSON.serialize(row)).toString('hex'),
        )
    if (unwinding && !page) content.sort()
    return {
      usage,
      stats,
      content,
      ...(db !== memory && { plan: wire(plan, true), execution: wire(execution, false) }),
    }
  })
  checked++
  rows += results[0].content.length
  try {
    const { plan, execution, ...expected } = results[0]
    assert.deepEqual(results[1], expected)
    assert.deepEqual(results[2], results[0])
  } catch (e) {
    if (++failed <= 10)
      console.error(
        'Mismatch',
        checked,
        BSON.EJSON.stringify({ pipeline, options }).slice(0, 330),
        e.message.slice(0, 620),
      )
  }
}
try {
  await insert(
    'starts',
    [1, 2, 99, 99, [2, 3]].map((start, _id) => ({ _id, start })),
  )
  await insert('nodes', [
    { _id: 1, k: 1, next: [2, 3] },
    { _id: 2, k: 2, next: [1, 4] },
    { _id: 3, k: 3, next: [4] },
    { _id: 4, k: 4, next: [5] },
  ])
  for (const indexed of [false, true]) {
    if (indexed) await index({ k: 1 }, { name: 'byKey' })
    for (const spec of [
      {},
      { connectToField: '_id' },
      { maxDepth: 0 },
      { maxDepth: 1 },
      { maxDepth: 2 },
      { startWith: '$missing' },
      { startWith: [] },
      { startWith: null },
      { startWith: [null, 1] },
      { startWith: [1, 2, 3, 4] },
      { startWith: 99 },
      { startWith: { $literal: [1, 2] } },
      { startWith: { $ifNull: ['$start', 2] } },
      { startWith: '$$ROOT.start' },
      { startWith: '$$CURRENT.start' },
      { startWith: { $cond: { if: '$start', then: 1, else: 0 } } },
    ])
      await compare(spec)
    for (const tail of [
      [{ $skip: 1 }, { $limit: 1 }],
      [{ $limit: 2 }],
      [{ $sort: { _id: -1 } }, { $limit: 1 }],
      [{ $match: { start: 1 } }],
      [{ $unwind: '$hits' }],
      [{ $unwind: { path: '$hits', preserveNullAndEmptyArrays: true } }],
      [{ $unwind: '$hits' }, { $limit: 1 }],
      [
        { $unwind: { path: '$hits', includeArrayIndex: 'pos', preserveNullAndEmptyArrays: true } },
        { $skip: 1 },
        { $limit: 2 },
      ],
      [{ $project: { hits: 1 } }],
      [{ $project: { _id: 0, hits: 1 } }],
      [{ $project: { hits: 0 } }],
    ])
      await compare({}, tail)
    await compare({}, [], [{ $match: { _id: 0 } }])
    await compare({ startWith: '$$seed' }, [], [], { let: { seed: 2 } })
  }
  await index({ flag: 1, k: 1 }, { name: 'byFlag' })
  for (const restrictSearchWithMatch of [
    {},
    { flag: true },
    { k: 1 },
    { _id: 1 },
    { _id: { $gt: 0 } },
    { k: { $gt: 0 } },
    { flag: { $exists: false } },
    { k: { $ne: 2 } },
    { k: { $in: [1, 2] } },
  ])
    await compare({ restrictSearchWithMatch })
  for (const startWith of [
    null,
    [null, 1],
    'x',
    /^a/,
    [1, /^a/],
    [[1, 2]],
    [1, [1, 2]],
    [],
    '$missing',
  ])
    await compare({ startWith })
  for (const startWith of [1, 'x', null, [1, 'x'], [1, 2, 3]])
    await compare({ startWith }, [], [], { collation: { locale: 'en', strength: 2 } })
  await all((db) => db.collection('nodes').dropIndex('byKey'))
  for (const restrictSearchWithMatch of [{}, { flag: true }, { flag: { $ne: false } }])
    await compare({ restrictSearchWithMatch })
  const vertices = Array.from({ length: 96 }, (_, i) => ({
    _id: i,
    k: [i, i + 100],
    next: [(i + 1) % 96, (i + 13) % 96, i + 100],
    active: i % 4 !== 2,
  }))
  await insert('mesh', vertices)
  await index({ k: -1 }, {}, 'mesh')
  for (const startWith of [1, [1, 2, 3], { $literal: [0, 1, 101, 102, 102, 300] }])
    for (const maxDepth of [0, 1, 3, 6]) await compare({ from: 'mesh', startWith, maxDepth })
  await index({ active: 1, k: 1 }, {}, 'mesh')
  for (const maxDepth of [0, 2, 4, 8])
    await compare({ from: 'mesh', maxDepth, restrictSearchWithMatch: { active: true } })
  console.log({ checked, failed, rows, searches })
  assert.equal(failed, 0)
} finally {
  await Promise.all([client.close(), memory.close(), server.close(), oracle.close()])
}
