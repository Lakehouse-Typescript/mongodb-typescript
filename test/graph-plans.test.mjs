import { test } from 'node:test'
import assert from 'node:assert/strict'
import { MongoClient, Long as WireLong } from 'mongodb'
import { Long, MongoDB } from '../dist/index.js'
import { startServer } from '../dist/server.js'

const spec = {
  from: 'nodes',
  startWith: '$seed',
  connectFromField: 'next',
  connectToField: 'key',
  as: 'hits',
  depthField: 'depth',
}
const stage = { $graphLookup: spec }
const fixture = async (t, seeds = [1, 1]) => {
  const db = MongoDB.memory()
  t.after(() => db.close())
  const roots = db.collection('roots'),
    nodes = db.collection('nodes')
  await roots.insertMany(seeds.map((seed, _id) => ({ _id, seed, other: 42 })))
  await nodes.insertMany([
    { _id: 'a', key: 1, next: [2, 3, 2], active: true },
    { _id: 'b', key: 2, next: 4, active: false },
    { _id: 'c', key: 3, next: 4, active: true },
    { _id: 'd', key: 4, next: 1, active: true },
    { _id: 'e', key: 5, active: true },
  ])
  return { db, roots, nodes }
}
const usage = async (roots, steps = [stage]) =>
  (await roots.aggregate(steps).explain('executionStats')).graphStats[0]
const access = async (nodes, name) =>
  Number((await nodes.aggregate([{ $indexStats: {} }, { $match: { name } }]).next()).accesses.ops)

test('one indexed read per uncached depth and one visit per document in a cycle', async (t) => {
  const { nodes, roots } = await fixture(t)
  const unindexed = await usage(roots)
  assert.equal(unindexed.searches, 3)
  assert.equal(unindexed.collectionScans, 3)
  assert.equal(unindexed.totalDocsExamined, 15)
  await nodes.createIndex({ key: 1 })
  const indexed = await usage(roots)
  assert.deepEqual(indexed.indexesUsed, ['key_1'])
  assert.equal(indexed.searches, 3)
  assert.equal(indexed.cacheHits, 6)
  assert.equal(indexed.totalDocsExamined, 4)
  assert.equal(indexed.collectionScans, 0)
  assert.equal(await access(nodes, 'key_1'), 3)
  const rows = await roots.aggregate([stage]).toArray()
  for (const row of rows) {
    assert.deepEqual(Object.fromEntries(row.hits.map((v) => [v._id, Number(v.depth)])), {
      a: 0,
      b: 1,
      c: 1,
      d: 2,
    })
    assert(row.hits.every((v) => v.depth instanceof Long))
  }
  assert.equal(await access(nodes, 'key_1'), 6)
})
test('repeat misses are queried again and empty seeds do no foreign work', async (t) => {
  const { roots, nodes } = await fixture(t, [99, 99, [], null])
  await nodes.createIndex({ key: 1 })
  await nodes.insertOne({ _id: 'missing' })
  const p = await usage(roots)
  assert.equal(p.searches, 3)
  assert.equal(p.cacheHits, 0)
  assert.equal(p.totalDocsExamined, 1)
  assert.deepEqual(
    (await roots.aggregate([stage]).toArray()).map((r) => r.hits),
    [[], [], [], []],
  )
  assert.equal(
    (await usage(roots, [{ $graphLookup: { ...spec, startWith: '$missing' } }])).searches,
    0,
  )
})
test('a restriction and a multikey connection share compound bounds', async (t) => {
  const { nodes, roots } = await fixture(t, [1])
  await nodes.updateOne({ _id: 'c' }, { $set: { key: [3, 3, 33] } })
  await nodes.createIndex({ key: 1 })
  await nodes.createIndex({ active: 1, key: -1 })
  const restricted = [{ $graphLookup: { ...spec, restrictSearchWithMatch: { active: true } } }]
  const p = await usage(roots, restricted)
  assert.deepEqual(p.indexesUsed, ['active_1_key_-1'])
  assert.equal(p.collectionScans, 0)
  assert.equal(p.totalDocsExamined, 3)
  assert.deepEqual((await roots.aggregate(restricted).next()).hits.map((d) => d._id).sort(), [
    'a',
    'c',
    'd',
  ])
})
test('graph pagination and integrated unwind stop before evaluating unused seeds', async (t) => {
  const { roots, nodes } = await fixture(t, [1, 0])
  await nodes.createIndex({ key: 1 })
  const graph = { $graphLookup: { ...spec, startWith: { $divide: [1, '$seed'] } } }
  await assert.rejects(roots.aggregate([graph]).toArray(), { code: 2 })
  assert.equal((await roots.aggregate([graph, { $limit: 1 }]).toArray()).length, 1)
  const page = [
    graph,
    { $unwind: { path: '$hits', includeArrayIndex: 'pos' } },
    { $skip: 1 },
    { $limit: 2 },
  ]
  const rows = await roots.aggregate(page).toArray()
  assert.deepEqual(
    rows.map((r) => [r._id, Number(r.pos)]),
    [
      [0, 1],
      [0, 2],
    ],
  )
  const p = await usage(roots, page)
  assert.equal(p.unwound, 3)
  assert.equal(p.searches, 3)
  assert.equal(p.cacheHits, 1)
})
test('graph input projection keeps seed dependencies and preserves exclusion-only output', async (t) => {
  const { roots, nodes } = await fixture(t, [1, 2])
  await nodes.createIndex({ key: 'hashed' })
  const result = await roots.aggregate([stage, { $project: { _id: 0 } }]).next()
  assert.equal(result.other, 42)
  assert.equal(result.hits.length, 4)
  assert.equal(result._id, undefined)
  const pipeline = [stage, { $project: { _id: 0, hits: 1 } }]
  const p = await roots.aggregate(pipeline).explain('executionStats')
  assert.deepEqual(p.graphProjection, { seed: 1, _id: 0 })
  assert.deepEqual(p.graphStats[0].indexesUsed, ['key_hashed'])
  assert.deepEqual(Object.keys(await roots.aggregate(pipeline).next()), ['hits'])
  const scoped = [
    { $graphLookup: { ...spec, startWith: '$$ROOT.seed' } },
    { $project: { _id: 0, hits: 1 } },
  ]
  assert.equal((await roots.aggregate(scoped).next()).hits.length, 4)
})
test('large $in and $nin lists preserve regex, missing fields, numeric and collated equality', async (t) => {
  const { nodes } = await fixture(t)
  await nodes.insertMany([{ _id: 'x', key: 'text' }, { _id: 'y', key: 'DATA' }, { _id: 'z' }])
  const values = [...Array.from({ length: 28 }, (_, i) => i + 100), /^te/, 'data', Long.ONE, null]
  const options = { collation: { locale: 'en', strength: 2 } }
  for (const [op, want] of [
    ['$in', ['a', 'x', 'y', 'z']],
    ['$nin', ['b', 'c', 'd', 'e']],
  ]) {
    const found = await nodes.find({ key: { [op]: values } }, options).toArray()
    assert.deepEqual(found.map((d) => d._id).sort(), want)
  }
})
test('driver explain exposes graph cardinality and skips foreign execution for queryPlanner', async (t) => {
  const server = await startServer()
  const client = new MongoClient(server.uri, { promoteLongs: false })
  t.after(async () => {
    await client.close()
    await server.close()
  })
  const db = client.db(),
    roots = db.collection('roots'),
    nodes = db.collection('nodes')
  await roots.insertMany([
    { _id: 1, seed: 1 },
    { _id: 2, seed: 2 },
  ])
  await nodes.insertMany([
    { _id: 1, key: 1, next: 2 },
    { _id: 2, key: 2 },
  ])
  await nodes.createIndex({ key: 1 })
  const p = [
    { $graphLookup: { ...spec, maxDepth: 1, startWith: { $ifNull: ['$seed', 1] } } },
    { $unwind: { path: '$hits', preserveNullAndEmptyArrays: true, includeArrayIndex: 'i' } },
  ]
  const planner = await roots.aggregate(p).explain('queryPlanner')
  assert.equal(await access(nodes, 'key_1'), 0)
  assert.equal(planner.stages.length, 2)
  assert(!('nReturned' in planner.stages[1]))
  assert.deepEqual(planner.stages[1].$graphLookup.startWith, { $ifNull: ['$seed', { $const: 1 }] })
  const result = await roots.aggregate(p).explain('executionStats')
  assert.equal(await access(nodes, 'key_1'), 2)
  const [outer, graph] = result.stages
  assert.equal(outer.$cursor.executionStats.nReturned, 2)
  assert(!('graphStats' in outer.$cursor.executionStats))
  assert.deepEqual(graph.$graphLookup.unwinding, {
    preserveNullAndEmptyArrays: true,
    includeArrayIndex: 'i',
  })
  assert(WireLong.isLong(graph.$graphLookup.maxDepth))
  assert(WireLong.isLong(graph.nReturned))
  assert.equal(Number(graph.nReturned), 3)
})
test('start expressions are validated on empty inputs and bound in nested lookup pipelines', async (t) => {
  const { db, roots, nodes } = await fixture(t, [1])
  for (const [startWith, code] of [
    ['$$unknown', 17276],
    [{ $unknown: 1 }, 168],
  ]) {
    await assert.rejects(
      db
        .collection('missing')
        .aggregate([{ $graphLookup: { ...spec, startWith } }])
        .toArray(),
      { code },
    )
  }
  await nodes.createIndex({ key: 1 })
  const row = await roots
    .aggregate([
      {
        $lookup: {
          from: 'roots',
          let: { root: '$seed' },
          pipeline: [{ $graphLookup: { ...spec, startWith: '$$root' } }],
          as: 'out',
        },
      },
    ])
    .next()
  assert.equal(row.out[0].hits.length, 4)
  assert.equal(await access(nodes, 'key_1'), 3)
})
