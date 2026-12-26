import { test } from 'node:test'
import assert from 'node:assert/strict'
import { MongoClient } from 'mongodb'
import { MongoDB, Long } from '../dist/index.js'
import { startServer } from '../dist/server.js'

const graph = {
  from: 'nodes',
  startWith: '$start',
  connectFromField: 'links',
  connectToField: '_id',
  as: 'hits',
  depthField: 'd',
}
function database(t) {
  const db = MongoDB.memory()
  t.after(() => db.close())
  return db
}
function walk(db, starts, spec = {}, opts = {}) {
  return db
    .aggregate(
      [
        { $documents: starts.map((start) => (start === undefined ? {} : { start })) },
        { $graphLookup: { ...graph, ...spec } },
        { $project: { hits: { $sortArray: { input: '$hits', sortBy: { d: 1, _id: 1 } } } } },
      ],
      opts,
    )
    .toArray()
}
const ids = (rows) => rows.map((row) => row.hits.map((h) => h._id))
test('cycles, diamonds and repeated seeds preserve minimum depth per document', async (t) => {
  const db = database(t)
  await db
    .collection('nodes')
    .insertMany([
      { _id: 1, links: [2, 2, 3] },
      { _id: 2, links: [1, 4] },
      { _id: 3, links: [3, 4, 5] },
      { _id: 4, links: 5 },
      { _id: 5 },
    ])
  const results = await walk(db, [1, [1, 4, 1], [], 42])
  assert.deepEqual(ids(results), [[1, 2, 3, 4, 5], [1, 4, 2, 3, 5], [], []])
  for (const row of results) for (const h of row.hits) assert.ok(h.d instanceof Long)
  assert.deepEqual(
    results.map((row) => row.hits.map((h) => Number(h.d))),
    [[0, 1, 1, 2, 2], [0, 0, 1, 1, 1], [], []],
  )
  assert.deepEqual(ids(await walk(db, [1], { maxDepth: 0 })), [[1]])
  assert.deepEqual(ids(await walk(db, [1], { maxDepth: 1 })), [[1, 2, 3]])
  assert.deepEqual(ids(await walk(db, [1], { restrictSearchWithMatch: { _id: { $ne: 3 } } })), [
    [1, 2, 4, 5],
  ])
  results[0].hits[0].links.length = 0
  assert.deepEqual(results[1].hits[0].links, [2, 2, 3])
  assert.deepEqual(await db.collection('nodes').findOne({ _id: 1 }), { _id: 1, links: [2, 2, 3] })
})
test('nested array edges, numeric positions and null cache entries', async (t) => {
  const db = database(t)
  await db
    .collection('nodes')
    .insertMany([
      { _id: 1, links: [{ id: [2, 3] }, { id: 4 }, {}] },
      { _id: 2 },
      { _id: 3 },
      { _id: 4 },
      { _id: 5, links: [{ id: null }] },
    ])
  assert.deepEqual(ids(await walk(db, [1], { connectFromField: 'links.id' })), [[1, 2, 3, 4]])
  assert.deepEqual(ids(await walk(db, [1], { connectFromField: 'links.0.id' })), [[1, 2, 3]])
  assert.deepEqual(
    ids(await walk(db, [undefined, null, null], { connectToField: 'links.id', maxDepth: 0 })),
    [[], [1, 5], [5]],
  )
})
test('collated connections keep binary identities and deduplicate cached documents by collation', async (t) => {
  const db = database(t)
  const nodes = db.collection('nodes')
  await nodes.insertMany([
    { _id: 'ABC', links: 'abc' },
    { _id: 'abc', links: 'ABC' },
  ])
  const opts = { collation: { locale: 'en', strength: 1 } }
  const rows = await walk(db, ['abc', 'abc', /^A/], {}, opts)
  assert.deepEqual(
    rows.map((r) => r.hits.length),
    [2, 1, 1],
  )
  await nodes.updateOne({ _id: 'abc' }, { $set: { other: true } })
  assert.deepEqual(
    (await walk(db, ['abc', 'abc', /^A/], {}, opts)).map((r) => r.hits.length),
    [2, 2, 2],
  )
})
test('depth writes replace scalar parents before expansion and preserve stored rows', async (t) => {
  const db = database(t)
  const nodes = db.collection('nodes')
  await nodes.insertMany([
    { _id: 0, links: 2 },
    { _id: 1, links: 3 },
    { _id: 2, links: 2 },
  ])
  const result = await db
    .aggregate(
      [
        { $documents: [{ path: 4 }] },
        {
          $graphLookup: {
            ...graph,
            startWith: '$$seed',
            as: 'path.hits',
            depthField: 'links.d',
            connectFromField: 'links.d',
          },
        },
        {
          $project: { ordered: { $sortArray: { input: '$path.hits', sortBy: { 'links.d': 1 } } } },
        },
      ],
      { let: { seed: 2 } },
    )
    .next()
  assert.deepEqual(
    result.ordered.map((h) => [h._id, Number(h.links.d)]),
    [
      [2, 0],
      [0, 1],
      [1, 2],
    ],
  )
  assert.equal((await nodes.findOne({ _id: 2 })).links, 2)
})
test('graph restrictions, stage validation and views without ids report server codes', async (t) => {
  const db = database(t)
  for (const [options, code] of [
    [{ maxDepth: 1.5 }, 40102],
    [{ maxDepth: '3' }, 40100],
    [{ maxDepth: -1 }, 40101],
    [{ as: '' }, 40105],
    [{ bad: true }, 40104],
    [{ connectFromField: 'x..y' }, 15998],
    [{ depthField: '$d' }, 16410],
    [{ restrictSearchWithMatch: [] }, 40185],
  ]) {
    await assert.rejects(walk(db, [], options), { code })
  }
  await db.collection('nodes').insertOne({ _id: 1, k: 1 })
  await db.createCollection('noid', { viewOn: 'nodes', pipeline: [{ $project: { _id: 0, k: 1 } }] })
  await assert.rejects(walk(db, [1], { from: 'noid', connectToField: 'k' }), { code: 40271 })
  assert.deepEqual(ids(await walk(db, [2], { from: 'noid', connectToField: 'k' })), [[]])
})
test('$sortArray compares entire arrays and positional sort fields without mutating input', async (t) => {
  const db = database(t)
  const input = [{ a: [3, 0] }, { a: [1, 9] }, { a: [2, 4] }, {}]
  const result = await db
    .aggregate([
      { $documents: [{ input }] },
      {
        $set: {
          whole: { $sortArray: { input: '$input', sortBy: { a: 1 } } },
          second: { $sortArray: { input: '$input', sortBy: { 'a.1': 1 } } },
          numbers: { $sortArray: { input: [3, 1, 7, 2], sortBy: -1 } },
          missing: { $sortArray: { input: '$missing', sortBy: 1 } },
        },
      },
    ])
    .next()
  assert.deepEqual(result.input, input)
  assert.deepEqual(result.whole, [input[3], input[1], input[2], input[0]])
  assert.deepEqual(result.second, [input[3], input[0], input[2], input[1]])
  assert.deepEqual(result.numbers, [7, 3, 2, 1])
  assert.equal(result.missing, null)
  for (const [arg, code] of [
    [1, 2942500],
    [{}, 2942502],
    [{ input: [] }, 2942503],
    [{ input: 2, sortBy: 1 }, 2942504],
    [{ input: [], sortBy: {} }, 2942505],
    [{ input: [], sortBy: 3 }, 2942506],
    [{ input: [], sortBy: null }, 2942507],
  ])
    await assert.rejects(
      db.aggregate([{ $documents: [{}] }, { $project: { a: { $sortArray: arg } } }]).toArray(),
      { code },
    )
})
test('driver views, $unwind, batched reads and transactions use the same graph', async (t) => {
  const server = await startServer()
  const client = new MongoClient(server.uri)
  t.after(async () => {
    await client.close()
    await server.close()
  })
  const db = client.db()
  await db.collection('nodes').insertMany([
    { _id: 1, links: 2 },
    { _id: 2, links: 3 },
  ])
  await db.collection('roots').insertMany([
    { _id: 1, start: 1 },
    { _id: 2, start: 2 },
  ])
  const view = await db.createCollection('reachable', {
    viewOn: 'roots',
    pipeline: [{ $graphLookup: graph }, { $unwind: '$hits' }, { $sort: { _id: 1, 'hits.d': 1 } }],
  })
  const rows = await view.find().batchSize(1).toArray()
  assert.deepEqual(
    rows.map((r) => [r._id, r.hits._id, r.hits.d]),
    [
      [1, 1, 0],
      [1, 2, 1],
      [2, 2, 0],
    ],
  )
  await server.db.transaction(async (tx) => {
    await tx.collection('nodes').insertOne({ _id: 3 })
    assert.deepEqual(ids(await walk(tx, [1])), [[1, 2, 3]])
  })
  assert.equal((await view.find().toArray()).length, 5)
})

test('empty graph views still check recursive dependencies', async (t) => {
  const db = database(t)
  await assert.rejects(
    db.createCollection('loop', {
      viewOn: 'empty',
      pipeline: [{ $graphLookup: { ...graph, from: 'loop' } }],
    }),
    { code: 166 },
  )
})
