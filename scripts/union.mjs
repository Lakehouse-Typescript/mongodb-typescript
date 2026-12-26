import assert from 'node:assert/strict'
import { BSON, MongoClient } from 'mongodb'
import { MongoDB, serialize } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'

const oracle = await reference()
const server = await startServer()
const client = new MongoClient(server.uri, { promoteLongs: false })
const memory = MongoDB.memory()
const all = (fn) => Promise.all([oracle.client.db('unions'), memory, client.db()].map(fn))
const u = { $unionWith: 'archive' }
const union = (...pipeline) => ({ $unionWith: { coll: 'archive', pipeline } })
const filter = (k) => ({ $match: { k } })
const sort = { $sort: { n: -1 } }
const limit = ($limit) => ({ $limit })
const skip = ($skip) => ({ $skip })
const project = { $project: { k: 1, n: 1, _id: 0 } }
const divide = { $set: { q: { $divide: [1, '$v'] } } }
let checked = 0,
  failed = 0,
  rows = 0,
  plans = 0,
  errors = 0
function path(node) {
  const chain = []
  for (let part = node; part; part = part.inputStage) {
    const { stage, indexName, limitAmount, skipAmount, sortPattern, transformBy } = part
    chain.push([
      stage,
      indexName,
      limitAmount == null ? undefined : Number(limitAmount),
      skipAmount == null ? undefined : Number(skipAmount),
      sortPattern,
      transformBy,
    ])
  }
  return chain
}
function stages(input, planner) {
  return input.map((s) => {
    const op = Object.keys(s)[0]
    const metrics = s.nReturned === undefined ? undefined : Number(s.nReturned)
    if (metrics !== undefined) {
      assert(!planner)
      assert(BSON.Long.isLong(s.nReturned))
      assert(BSON.Long.isLong(s.executionTimeMillisEstimate))
    }
    if (s.$cursor) {
      const { queryPlanner, executionStats: e } = s.$cursor
      assert.equal(!!e, !planner)
      const winning = queryPlanner.winningPlan
      return [
        op,
        metrics,
        path(winning.queryPlan ?? winning),
        e && [Number(e.nReturned), Number(e.totalDocsExamined), Number(e.totalKeysExamined)],
      ]
    }
    if (s.$unionWith)
      return [op, metrics, s.$unionWith.coll, stages(s.$unionWith.pipeline, planner)]
    return [op, metrics, BSON.EJSON.serialize(s[op])]
  })
}
async function counters(db) {
  const c = db.collection('archive')
  const indexes = await c.aggregate([{ $indexStats: {} }]).toArray()
  const stats = await c.aggregate([{ $collStats: { queryExecStats: {} } }]).next()
  return Object.fromEntries([
    ...indexes.map((i) => [i.name, Number(i.accesses.ops)]),
    ['scans', Number(stats.queryExecStats.collectionScans.total)],
  ])
}
async function compare(pipeline, options = {}, mode = 'plan') {
  checked++
  const run = async (db) => {
    const cursor = () => db.collection('current').aggregate(pipeline, { batchSize: 3, ...options })
    const output = {}
    try {
      const before = await counters(db)
      const docs = await db
        .collection('current')
        .aggregate(pipeline, { batchSize: 3, promoteValues: false, ...options })
        .toArray()
      const after = await counters(db)
      output.rows = docs.map((doc) =>
        Buffer.from(db === memory ? serialize(doc) : BSON.serialize(doc)).toString('hex'),
      )
      if (mode !== 'rows')
        output.access = Object.fromEntries(
          Object.keys(before).map((k) => [k, after[k] - before[k]]),
        )
    } catch (e) {
      if (!e.code) throw e
      output.error = Number(e.code)
    }
    if (mode === 'plan' && db !== memory)
      for (const v of ['queryPlanner', 'executionStats']) {
        try {
          const res = await cursor().explain(v)
          output[v] = [res.explainVersion, stages(res.stages, v === 'queryPlanner')]
        } catch (e) {
          if (typeof e.code !== 'number') throw e
          output[v] = e.code
        }
      }
    return output
  }
  try {
    const [expected, embedded, driver] = await all(run)
    const { queryPlanner, executionStats, ...reads } = expected
    assert.deepEqual(embedded, reads)
    assert.deepEqual(driver, expected)
    if (queryPlanner && executionStats) plans += 2
    rows += reads.rows?.length ?? 0
    if (reads.error) errors++
  } catch (e) {
    failed++
    if (failed <= 18) console.log(checked, JSON.stringify(pipeline), e.message.slice(0, 660))
  }
}
try {
  await all(async (db) => {
    for (const [name, offset] of [
      ['current', 0],
      ['archive', 100],
    ]) {
      const c = db.collection(name)
      await c.insertMany(
        Array.from({ length: 24 }, (_, n) => ({
          _id: n + offset,
          k: n % 4,
          n,
          v: n === 5 ? 0 : 1,
        })),
      )
      await c.createIndex({ k: 1, n: -1 })
    }
    await db.createCollection('selected', { viewOn: 'archive', pipeline: [filter(2)] })
  })
  for (const k of [0, 1, 3, 5]) {
    const m = filter(k)
    for (const steps of [
      [union(m)],
      [union(m, { $count: 'total' })],
      [union(m, sort)],
      [union(m, sort, limit(2))],
      [union(m, sort, skip(2), limit(3))],
      [union(m, sort, skip(1), limit(3), project)],
      [union(m, project)],
      [union(m, { $sort: { n: 1 } }, limit(1))],
      [u, m],
      [u, m, project],
      [u, project, m],
      [u, u, m],
      [union(m), m],
      [union(u, m)],
      [union(u), m],
      [m, sort, limit(2), u],
      [u, m, { $count: 'size' }],
      [u, m, { $sort: { _id: 1 } }, skip(2), limit(4)],
      [union(m), skip(23), limit(3)],
      [union(m), limit(24)],
      [u, m, limit(1)],
      [u, m, limit(7)],
    ])
      await compare(steps)
  }
  for (const steps of [
    [u],
    [u, limit(1)],
    [u, limit(24)],
    [u, skip(22), limit(5)],
    [u, u, limit(3)],
    [u, skip(27), limit(4)],
    [u, { $sort: { _id: -1 } }, limit(3)],
    [u, project],
    [u, divide, filter(2)],
    [union(divide), limit(1)],
    [union(divide), limit(26)],
    [union(divide), limit(31)],
    [union({ $match: { _id: 105 } })],
    [union({ $match: { _id: 125 } })],
    [{ $unionWith: 'missing' }],
    [{ $unionWith: 'selected' }],
    [union({ $bogus: 1 }), limit(1)],
    [union({ $set: { x: '$$undefined' } }), limit(1)],
    [union({ $merge: 'bad' }), limit(2)],
    [union({ $limit: 0 }), limit(2)],
    [union({ $match: { k: { $invalid: 2 } } }), limit(2)],
  ])
    await compare(steps)
  const inline = ($documents, ...tail) => ({ $unionWith: { pipeline: [{ $documents }, ...tail] } })
  for (const steps of [
    [inline([])],
    [inline([{ k: 1 }, { k: 2 }])],
    [inline([{}, {}]), limit(25)],
    [inline([{ k: 1 }, { k: 2 }], filter(1))],
    [inline({ $literal: [{ k: '$x' }] })],
    [inline('$$items')],
    [inline([{ k: 1 }]), limit(2)],
    [u, filter(1), skip(2), limit(3), { $count: 'n' }],
    [u, filter(1), skip(7), limit(3), { $count: 'n' }],
    [{ $count: 'count' }, union(filter(1))],
    [union({ $match: { $expr: { $gt: [{ $divide: [1, '$v'] }, 0] } } })],
  ])
    await compare(steps, { let: { items: [{ x: 1 }, { x: 2 }] } })
  for (let page = 1; page <= 54; page++) {
    const steps = [union(filter(page % 4), sort, skip(page % 3), limit(4)), u, skip(page), limit(3)]
    await compare(steps, {}, 'access')
  }
  for (const steps of [
    [u, { $set: { k: 1 } }, filter(1)],
    [u, { $unset: 'k' }, filter(2)],
    [u, { $project: { k: '$v' } }, filter(1)],
    [u, { $set: { a: '$$extra' } }, { $match: { a: 4 } }],
    [union({ $match: { $expr: { $eq: ['$k', '$$extra'] } } })],
    [union(limit(2)), filter(1)],
    [u, { $group: { _id: '$k', total: { $sum: 1 } } }, { $sort: { _id: 1 } }],
    [u, { $sort: { _id: -1 } }, limit(7)],
    [{ $unionWith: { pipeline: [{ $documents: [{ _id: 'inline', k: 1 }] }] } }, filter(1)],
    [{ $facet: { branch: [union(filter(1), sort, limit(2)), skip(23)] } }],
  ])
    await compare(steps, { let: { extra: 4 } }, 'rows')
  for (const stage of [
    { $set: { group: '$k' } },
    { $set: { group: '$k', k: 0 } },
    { $project: { group: '$k', n: 1 } },
    { $set: { group: '$$CURRENT.k' } },
    { $set: { group: { $add: ['$k', 0] } } },
  ])
    await compare([u, stage, { $match: { group: 1 } }])
  await compare([u, skip(0), filter(1)])
  // Repeatable combinations of transforms, branch-local bounds and outer
  // pages catch access-path changes that alter the rows seen by a limit.
  let seed = 15991
  function random(max) {
    seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0
    return seed % max
  }
  function choices() {
    const list = [
      filter(random(5)),
      { $set: { group: '$k' } },
      { $project: { k: 1, n: 1 } },
      { $sort: { _id: random(2) ? 1 : -1 } },
      { $unset: 'v' },
      limit(1 + random(12)),
      skip(random(8)),
      { $match: { n: { $gte: random(15) } } },
      { $sort: { n: -1, _id: 1 } },
      { $match: { group: 1 } },
    ]
    return list[random(list.length)]
  }
  const part = () => Array.from({ length: random(5) }, choices)
  for (let i = 0; i < 370; i++) {
    const pipeline = [
      ...part(),
      union(...part()),
      ...part(),
      ...(i % 3 ? [u] : []),
      ...part(),
      ...(i % 4 ? [] : [{ $count: 'size' }]),
    ]
    await compare(pipeline, {}, 'rows')
  }
} finally {
  await client.close()
  await server.close()
  await memory.close()
  await oracle.close()
}
console.log({ checked, failed, rows, plans, errors })
if (failed) process.exitCode = 1
