import assert from 'node:assert/strict'
import { mkdtemp, rm } from 'node:fs/promises'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
import { test } from 'node:test'
import { MongoClient } from 'mongodb'
import { MongoDB, Long } from '../dist/index.js'
import { startServer } from '../dist/server.js'

const query = { p: 1, q: 1 }
async function fixture(db = MongoDB.memory()) {
  const c = db.collection('source')
  await c.insertMany(
    Array.from({ length: 300 }, (_, i) => ({ _id: i, p: i % 3, q: i % 15, r: i % 2, s: i })),
  )
  await c.createIndex({ p: 1 })
  await c.createIndex({ q: 1 })
  return c
}
async function warm(c) {
  for (let i = 0; i < 2; i++) assert.equal((await c.find(query).toArray()).length, 20)
}
const inspect = (c, filter = query, options = {}) =>
  c.find(filter, options).explain('allPlansExecution')
const entries = (c) => c.planCacheStats().toArray()

test('trial scans, cached bounds, and statistics use the current snapshot', async () => {
  const c = await fixture()
  const plan = await inspect(c)
  assert.equal(plan.planCacheShapeHash, 'EBD2BADB')
  assert.equal(plan.queryHash, plan.planCacheShapeHash)
  assert.equal(plan.planCacheKey, '623A1017')
  assert.equal(plan.isCached, false)
  assert.deepEqual(
    plan.rejectedPlans.map((p) => p.inputStage.stage),
    ['IXSCAN', 'AND_SORTED'],
  )
  assert.deepEqual(
    plan.trialStats.map((s) => [s.totalKeysExamined, s.totalDocsExamined, s.nReturned]),
    [
      [20, 20, 20],
      [21, 21, 5],
      [21, 4, 4],
    ],
  )
  await c.find(query).hint('p_1').toArray()
  await c.find({ p: 2 }).toArray()
  assert.deepEqual(await entries(c), [])
  await c.find(query).toArray()
  const [first] = await entries(c)
  assert.equal(first.version, '1')
  assert.equal(first.works, 21)
  assert.equal(first.isActive, false)
  assert.equal(first.worksType, 'works')
  assert.equal(first.cachedPlan.inputStage.indexName, 'q_1')
  assert.deepEqual(first.cachedPlan.filter, { p: { $eq: 1 } })
  assert.ok(first.estimatedSizeBytes instanceof Long && first.estimatedSizeBytes.toBigInt() > 0n)
  assert.ok(first.solutionHash instanceof Long)
  assert.ok(first.timeOfCreation instanceof Date)
  assert.equal(first.candidatePlanScores.length, 3)
  assert.deepEqual(first.creationExecStats, plan.trialStats)
  first.cachedPlan.inputStage.indexName = 'changed'
  first.createdFromQuery.query.p = 42
  assert.equal((await entries(c))[0].createdFromQuery.query.p, 1)
  assert.equal((await inspect(c)).isCached, false)
  assert.equal((await entries(c))[0].isActive, false)
  const other = { q: 2, p: { $eq: 2 } }
  assert.equal((await c.find(other).toArray()).length, 20)
  assert.equal((await inspect(c, { $and: [{ q: 1 }, { p: 1 }] })).isCached, true)
  const active = await c
    .aggregate([
      { $planCacheStats: {} },
      { $match: { isActive: true } },
      { $project: { _id: 0, index: '$cachedPlan.inputStage.indexName' } },
    ])
    .toArray()
  assert.deepEqual(active, [{ index: 'q_1' }])
  await c.insertOne({ _id: 302, p: 0, q: 0 })
  assert.deepEqual(
    (await c.find({ p: 0, q: 0 }).toArray()).map((d) => d._id),
    [...Array.from({ length: 20 }, (_, i) => 15 * i), 302],
  )
  assert.equal((await entries(c)).length, 1)
  await c.planCacheClear({ query: { q: 3, p: 0 } })
  assert.deepEqual(await entries(c), [])
})

test('filter scope includes sort, projection and collation, and takes precedence over hints', async () => {
  const c = await fixture()
  await warm(c)
  const spec = {
    query,
    sort: { r: 1 },
    projection: { p: 1 },
    collation: { locale: 'en', strength: 2 },
    indexes: [{ p: 1 }, 'p_1', 'p_1', { p: 1 }],
  }
  await c.planCacheSetFilter(spec)
  const filters = await c.planCacheListFilters()
  assert.deepEqual(filters[0].indexes, [{ p: 1 }, 'p_1'])
  filters[0].indexes.length = 0
  const { sort, projection, collation } = spec
  const options = { sort, projection, collation, hint: 'q_1' }
  const f = await inspect(c, { q: 2, p: 2 }, options)
  assert.equal(f.indexFilterSet, true)
  assert.equal(f.indexName, 'p_1')
  for (const k of ['sort', 'projection', 'collation']) {
    const other = { ...options }
    delete other[k]
    assert.equal((await inspect(c, query, other)).indexFilterSet, false)
  }
  assert.equal((await entries(c))[0].isActive, true)
  await c.planCacheSetFilter({ query, indexes: ['absent'] })
  assert.deepEqual(await entries(c), [])
  assert.equal((await inspect(c, query, { hint: 'q_1' })).stage, 'COLLSCAN')
  assert.equal((await c.find(query).hint('absent').toArray()).length, 20)
  await c.planCacheClear()
  assert.equal((await c.planCacheListFilters()).length, 2)
  await c.planCacheClearFilters({ query: { q: 2, p: 1 } })
  assert.equal((await inspect(c)).indexFilterSet, false)
  assert.equal((await c.planCacheListFilters()).length, 1)
  await c.planCacheClearFilters()
  assert.deepEqual(await c.planCacheListFilters(), [])
})

test('a stale winner is retried and the new plan is promoted after its work threshold grows', async () => {
  const c = await fixture()
  await warm(c)
  await c.insertMany(Array.from({ length: 400 }, (_, i) => ({ _id: 500 + i, p: 2, q: 1 })))
  for (const works of [42, 84, 168, 101]) {
    assert.equal((await c.find(query).toArray()).length, 20)
    const [entry] = await entries(c)
    assert.equal(entry.works, works)
    assert.equal(entry.isActive, works === 101)
    assert.equal(entry.cachedPlan.inputStage.indexName, 'p_1')
  }
})

test('catalog changes invalidate plans and preserve filters on the same collection', async () => {
  const db = MongoDB.memory()
  const c = await fixture(db)
  await c.planCacheSetFilter({ query, indexes: ['p_1', 'q_1'] })
  await warm(c)
  const moved = await c.rename('moved')
  assert.equal((await entries(moved))[0].isActive, true)
  assert.equal((await moved.planCacheListFilters()).length, 1)
  await moved.insertOne({ _id: 400, p: [1], q: 3 })
  assert.deepEqual(await entries(moved), [])
  await warm(moved)
  await moved.createIndex({ r: 1 })
  assert.deepEqual(await entries(moved), [])
  await warm(moved)
  await moved.dropIndex('q_1')
  assert.deepEqual(await entries(moved), [])
  assert.equal((await moved.planCacheListFilters()).length, 1)
  await moved.drop()
  const replacement = await fixture(db)
  assert.deepEqual(await replacement.planCacheListFilters(), [])
})

test('sparse and partial indexes partition the same shape by index eligibility', async () => {
  const c = await fixture()
  await c.dropIndex('p_1')
  await c.dropIndex('q_1')
  await c.createIndex({ p: 1 }, { sparse: true })
  await c.createIndex({ q: 1 }, { partialFilterExpression: { q: { $gt: 0 } } })
  await warm(c)
  await c.insertOne({ _id: 301, q: -1 })
  for (const [p, q, key, stage] of [
    [1, 1, '82D94ACC', 'IXSCAN'],
    [1, -1, '668B6E37', 'IXSCAN'],
    [null, 1, '9825DEFC', 'IXSCAN'],
    [null, -1, '4C7A69B9', 'COLLSCAN'],
  ]) {
    const plan = await inspect(c, { p, q })
    assert.equal(plan.planCacheKey, key)
    assert.equal(plan.planCacheShapeHash, 'EBD2BADB')
    assert.equal(plan.stage, stage)
  }
  assert.deepEqual(await c.find({ p: null, q: -1 }).toArray(), [{ _id: 301, q: -1 }])
})

test('reopening preserves the data and starts with fresh filters and cache entries', async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'mdb-plans-')),
    path = join(dir, 'db')
  t.after(() => rm(dir, { force: true, recursive: true }))
  const db = await MongoDB.open(path)
  const c = await fixture(db)
  await c.planCacheSetFilter({ query, indexes: ['p_1', 'q_1'] })
  await warm(c)
  await db.close()
  const next = await MongoDB.open(path)
  try {
    const d = next.collection('source')
    assert.deepEqual(await entries(d), [])
    assert.deepEqual(await d.planCacheListFilters(), [])
    await warm(d)
    assert.equal((await entries(d))[0].isActive, true)
  } finally {
    await next.close()
  }
})

test('driver commands share the embedded cache, report candidate work and validate input', async (t) => {
  const server = await startServer()
  const client = new MongoClient(server.uri)
  t.after(async () => {
    await client.close()
    await server.close()
  })
  const db = client.db(),
    c = await fixture(db),
    local = server.db.collection('source')
  await warm(c)
  const e = await inspect(c)
  assert.equal(e.queryPlanner.winningPlan.isCached, true)
  assert.equal(e.queryPlanner.winningPlan.inputStage.indexName, 'q_1')
  assert.deepEqual(e.queryPlanner.winningPlan.filter, { p: { $eq: 1 } })
  assert.equal(e.executionStats.allPlansExecution.length, 3)
  assert.equal(e.executionStats.allPlansExecution[2].executionStages.inputStage.stage, 'AND_SORTED')
  assert.equal(e.executionStats.trialStats, undefined)
  assert.equal((await entries(local))[0].isActive, true)
  await db.command({ planCacheSetFilter: 'source', query, indexes: ['p_1'] })
  assert.deepEqual(await entries(local), [])
  assert.equal((await inspect(local)).indexName, 'p_1')
  await local.planCacheClearFilters()
  assert.deepEqual((await db.command({ planCacheListFilters: 'source' })).filters, [])
  for (const [cmd, code] of [
    [{ planCacheSetFilter: 'source', query, indexes: [] }, 2],
    [{ planCacheSetFilter: 'source', query, sort: { r: 3 }, indexes: ['p_1'] }, 15975],
    [{ planCacheClear: 'source', sort: { r: 1 } }, 2],
    [{ aggregate: 'absent', pipeline: [{ $planCacheStats: {} }], cursor: {} }, 50933],
    [{ aggregate: 'source', pipeline: [{ $planCacheStats: { allHosts: 1 } }], cursor: {} }, 13111],
    [
      { aggregate: 'source', pipeline: [{ $planCacheStats: { allHosts: true } }], cursor: {} },
      4503200,
    ],
    [
      { aggregate: 'source', pipeline: [{ $match: {} }, { $planCacheStats: {} }], cursor: {} },
      40602,
    ],
  ])
    await assert.rejects(db.command(cmd), { code })
})
