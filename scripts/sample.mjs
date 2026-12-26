import assert from 'node:assert/strict'
import { BSON, MongoClient, Long, Decimal128 } from 'mongodb'
import { MongoDB, deserialize } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'
const oracle = await reference(),
  server = await startServer(),
  client = new MongoClient(server.uri, { promoteLongs: false }),
  memory = MongoDB.memory()
const all = (fn) => Promise.all([oracle.client.db('samples'), memory, client.db()].map(fn))
const sample = (size) => ({ $sample: { size } }),
  score = { $meta: 'randVal' },
  project = { $project: { k: 1, score } },
  match = { $match: { k: 2 } },
  limit = { $limit: 2 },
  skip = { $skip: 2 }
const local = (v) =>
  deserialize(BSON.serialize({ v }), { promoteLongs: false, preserveDoubles: 'integral' }).v
let checked = 0,
  failed = 0,
  rows = 0,
  errors = 0,
  plans = 0,
  fast = 0
let total = 0
function inspect(e, planner) {
  const [{ $cursor: c, nReturned }, ...steps] = e.stages
  assert.equal(e.explainVersion, '1')
  assert.equal(!c.executionStats, planner)
  const path = []
  for (let node = c.queryPlanner.winningPlan; node; node = node.inputStage)
    path.push([node.stage, node.indexName, node.transformBy])
  const random = path[0][0] === 'MULTI_ITERATOR'
  const counts = steps.map((s) => {
    const op = Object.keys(s)[0]
    if (op === '$sample' || op === '$sampleFromRandomCursor') assert(Long.isLong(s[op].size))
    if (!planner) assert(Long.isLong(s.nReturned))
    return [op, s[op]?.size?.toString(), planner ? null : Number(s.nReturned)]
  })
  if (planner) return { path, counts }
  const stats = c.executionStats
  if (random) {
    // MongoDB can draw a previously visited record and request another.
    assert(Number(nReturned) >= counts[0][2])
    assert(stats.nReturned >= Number(nReturned))
    assert.equal(stats.executionStages.advanced, stats.nReturned)
  }
  return {
    path,
    counts,
    work: [
      stats.totalDocsExamined,
      stats.totalKeysExamined,
      ...(random ? [] : [stats.nReturned, Number(nReturned)]),
    ],
  }
}
async function check(stages, source = 'events', opts = {}) {
  const run = async (db) => {
    const embedded = db === memory
    const q = () =>
      db.collection(source).aggregate(embedded ? local(stages) : stages, { ...opts, batchSize: 7 })
    const result = {}
    try {
      const planner = await q().explain('queryPlanner')
      if (!embedded) result.planner = inspect(planner, true)
      const explain = await q().explain('executionStats')
      if (!embedded) result.execution = inspect(explain, false)
      const docs = await q().toArray()
      const seen = new Set()
      let previous = 1
      for (const doc of docs) {
        if ('_id' in doc && doc._id !== null) {
          assert(Number.isInteger(doc._id) && doc._id >= 0 && doc._id < total)
          assert(!seen.has(doc._id))
          seen.add(doc._id)
          if ('k' in doc) assert.equal(doc.k, doc._id % 5)
          if ('v' in doc) assert.equal(doc.v, 'row ' + doc._id)
        }
        if ('score' in doc) {
          const value = Number(doc.score)
          assert(value >= 0 && value <= previous)
          if ('same' in doc) assert.equal(value, Number(doc.same))
          previous = value
        }
        if ('k' in doc && (stages.includes(match) || source === 'filtered')) assert.equal(doc.k, 2)
      }
      if (embedded) {
        assert.equal(explain.nReturned, docs.length)
        const sample = explain.sample
        assert(sample)
        result.fast = sample.randomCursor
        result.examined = [explain.totalDocsExamined, explain.totalKeysExamined ?? 0]
      } else {
        result.fast = result.execution.path[0][0] === 'MULTI_ITERATOR'
        result.examined = result.execution.work.slice(0, 2)
      }
      result.length = docs.length
      result.fields = Object.keys(docs[0] ?? {}).sort()
      if (docs[0]?.n !== undefined) result.count = Number(docs[0].n)
    } catch (e) {
      if (typeof e.code !== 'number') throw e
      result.error = e.code
    }
    return result
  }
  checked++
  try {
    const [expected, embedded, remote] = await all(run)
    const { planner, execution, ...basic } = expected
    assert.deepEqual(embedded, basic)
    assert.deepEqual(remote, expected)
    if (expected.error) errors++
    if (expected.fast) fast++
    if (execution) plans += 2
    rows += expected.length ?? 0
  } catch (e) {
    failed++
    if (failed <= 18)
      console.log(checked, total, source, JSON.stringify(stages), e.message.slice(0, 560))
  }
}
try {
  for (const n of [0, 1, 19, 99, 100, 101, 119, 120, 121, 200, 201, 1000]) {
    if (!n) await all((db) => db.createCollection('events'))
    else
      await all((db) =>
        db.collection('events').insertMany(
          Array.from({ length: n - total }, (_, i) => ({
            _id: i + total,
            k: (i + total) % 5,
            v: 'row ' + (i + total),
          })),
        ),
      )
    total = n
    for (const size of new Set([0, 1, Math.floor(n / 20), Math.floor(n / 20) + 1, n, n + 1])) {
      await check([sample(size)])
      await check([sample(size), project])
      await check([sample(size), skip, limit])
      await check([sample(size), { $count: 'n' }])
    }
  }
  await all(async (db) => {
    await db.collection('events').createIndex({ k: 1 })
    await db.createCollection('plain', { viewOn: 'events' })
    await db.createCollection('filtered', { viewOn: 'plain', pipeline: [match] })
    await db.createCollection('random', { viewOn: 'events', pipeline: [sample(9)] })
  })
  for (const size of [0, 2, 50, 51, 1200]) {
    for (const prefix of [
      [],
      [match],
      [{ $match: {} }],
      [{ $limit: 51 }],
      [{ $skip: 3 }],
      [{ $sort: { _id: -1 } }],
      [{ $project: { k: 1 } }],
      [{ $set: { value: 1 } }],
      [{ $unset: 'v' }],
      [{ $replaceWith: '$$ROOT' }],
    ])
      for (const tail of [[], [project], [limit]]) await check([...prefix, sample(size), ...tail])
    for (const tail of [
      [{ $project: { _id: 0, k: 1 } }],
      [{ $count: 'n' }],
      [{ $group: { _id: null, n: { $sum: 1 } } }],
      [{ $set: { score } }, { $set: { same: score } }],
      [{ $unwind: '$k' }, project],
      [{ $sort: { r: score } }, project],
      [sample(3), project],
      [{ $redact: '$$KEEP' }, project],
    ])
      await check([match, sample(size), ...tail])
    for (const name of ['missing', 'plain', 'filtered', 'random']) {
      await check([sample(size)], name)
      await check([sample(size), project], name)
    }
    for (const hint of ['k_1', 'unknown', { $natural: -1 }])
      await check([sample(size)], 'events', { hint })
  }
  for (const size of [
    null,
    false,
    '2',
    {},
    [],
    NaN,
    Infinity,
    -Infinity,
    -0.5,
    -1.1,
    0.01,
    1.9,
    Long.MAX_VALUE,
    Long.MIN_VALUE,
    ...['2.5', '3.5', '-1.5', '0.1', '1.49', 'NaN', 'Infinity'].map((v) =>
      Decimal128.fromString(v),
    ),
  ])
    await check([sample(size)])
  for (const arg of [null, 1, [], {}, true, { count: 1 }, { size: 1, extra: true }])
    await check([{ $sample: arg }])
} finally {
  await memory.close()
  await client.close()
  await server.close()
  await oracle.close()
}
console.log({ checked, failed, rows, errors, plans, fast })
if (failed) process.exitCode = 1
