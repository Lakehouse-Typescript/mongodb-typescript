import assert from 'node:assert/strict'
import { test } from 'node:test'
import { MongoClient, Long } from 'mongodb'
import { MongoDB } from '../dist/index.js'
import { startServer } from '../dist/server.js'

const branch = (...pipeline) => ({ $unionWith: { coll: 'archive', pipeline } })
const match = { $match: { group: 1 } }
const project = { $project: { group: 1, rank: 1, _id: 0 } }
const limit = ($limit) => ({ $limit })
const skip = ($skip) => ({ $skip })
const access = async (c) =>
  Number(
    (await c.aggregate([{ $indexStats: {} }, { $match: { name: 'group_1_rank_-1' } }]).next())
      .accesses.ops,
  )
async function fixture(t) {
  const db = MongoDB.memory()
  t.after(() => db.close())
  const active = db.collection('active'),
    archive = db.collection('archive')
  for (const [c, start] of [
    [active, 0],
    [archive, 100],
  ]) {
    await c.insertMany(
      Array.from({ length: 12 }, (_, i) => ({
        _id: i + start,
        group: i % 3,
        rank: i,
        denominator: i === 3 ? 0 : 1,
      })),
    )
    await c.createIndex({ group: 1, rank: -1 })
  }
  const read = (...steps) => active.aggregate(steps).toArray()
  const explain = (...steps) => active.aggregate(steps).explain('executionStats')
  return { db, active, archive, read, explain }
}

test('both inputs use the compound index for a filter after a union', async (t) => {
  const { read, explain } = await fixture(t)
  const steps = [branch(), match, project]
  const expected = [10, 7, 4, 1].map((rank) => ({ group: 1, rank }))
  assert.deepEqual(await read(...steps), expected.concat(expected))
  const plan = await explain(...steps)
  const other = plan.unionStats.stages[0].plan
  for (const scan of [plan, other]) {
    assert.equal(scan.indexName, 'group_1_rank_-1')
    assert.equal(scan.totalDocsExamined, 0)
    assert.equal(scan.totalKeysExamined, 4)
    assert.equal(scan.covered, true)
  }
  assert.equal(plan.unionStats.nReturned, 4)
  assert.equal(plan.nReturned, 8)
  assert.deepEqual(steps, [branch(), match, project])
})
test('branch sort, offset and limit preserve the page before the outer filter', async (t) => {
  const { read, explain } = await fixture(t)
  const page = branch(match, { $sort: { rank: -1 } }, skip(1), limit(2), project)
  const result = await read(limit(1), page)
  assert.deepEqual(result.slice(1), [
    { group: 1, rank: 7 },
    { group: 1, rank: 4 },
  ])
  const input = (await explain(limit(1), page)).unionStats.stages[0].plan
  assert.equal(input.totalKeysExamined, 3)
  assert.equal(input.totalDocsExamined, 0)
  assert.equal(input.nReturned, 2)
  assert.deepEqual(
    (await read(branch(limit(2)), match)).map((r) => r._id),
    [10, 7, 4, 1, 101],
  )
})
test('full pages leave later inputs unopened and still validate every stage', async (t) => {
  const { read, archive, explain } = await fixture(t)
  const bad = { $set: { ratio: { $divide: [1, '$denominator'] } } }
  assert.equal((await read(branch(match), branch(bad), limit(12))).length, 12)
  assert.equal(await access(archive), 0)
  const page = await read(branch(bad), skip(11), limit(3))
  assert.deepEqual(
    page.map((r) => r._id),
    [11, 100, 101],
  )
  await assert.rejects(read(branch(bad), limit(16)), { code: 2 })
  await assert.rejects(explain(branch(bad), limit(14)), { code: 2 })
  await assert.rejects(read(branch({ $unknown: 1 }), limit(1)), { code: 40324 })
  await assert.rejects(read(branch({ $set: { x: '$$missing' } }), limit(1)), { code: 17276 })
  await assert.rejects(read(branch({ $out: 'archive' }), limit(1)), { code: 31441 })
  await assert.rejects(read(branch(limit(0)), limit(1)), { code: 15958 })
})
test('a count can use the leading interval without fetching its documents', async (t) => {
  const { read, explain } = await fixture(t)
  const count = { $count: 'total' }
  assert.deepEqual(await read(branch(), match, count), [{ total: 8 }])
  assert.deepEqual(await read(branch(), match, skip(5), limit(2), count), [{ total: 2 }])
  assert.deepEqual(await read(branch(), match, skip(8), count), [])
  const p = await explain(branch(), match, count)
  assert.equal(p.stage, 'COUNT_SCAN')
  assert.equal(p.totalDocsExamined, 0)
  assert.equal(p.totalKeysExamined, 5)
  assert.deepEqual(
    p.unionStats.stages.map((s) => s.nReturned),
    [8, 1],
  )
  assert.equal(p.unionStats.stages[0].plan.totalDocsExamined, 4)
})
test('nested unions preserve field dependencies, branch limits and command variables', async (t) => {
  const { active, read } = await fixture(t)
  const nested = branch(match, limit(1), branch(match, limit(2)))
  assert.deepEqual(
    (await read(limit(1), nested)).map((r) => r._id),
    [0, 110, 110, 107],
  )
  const items = await active
    .aggregate([branch(), { $set: { group: '$$g', at: '$$NOW' } }, match], { let: { g: 1 } })
    .toArray()
  assert.equal(items.length, 24)
  assert(items.every((row) => row.group === 1 && +row.at === +items[0].at))
  assert.deepEqual(await read(branch(), { $unset: 'group' }, match), [])
  assert.deepEqual(
    (await read(branch(), { $sort: { _id: -1 } }, limit(3))).map((r) => r._id),
    [111, 110, 109],
  )
})
test('union branches resolve view filters and preserve collation and multikey semantics', async (t) => {
  const { db, active, archive, read } = await fixture(t)
  await db.createCollection('filtered', { viewOn: 'archive', pipeline: [match] })
  await db.createCollection('top', { viewOn: 'filtered', pipeline: [limit(2)] })
  assert.deepEqual(
    (await read(limit(1), { $unionWith: 'top' })).map((r) => r._id),
    [0, 110, 107],
  )
  assert.equal(await access(archive), 1)
  await archive.insertOne({ _id: 200, tags: ['Blue', 'BLUE'] })
  const collation = { locale: 'en', strength: 2 }
  await archive.createIndex({ tags: 1 }, { collation })
  const steps = [limit(1), branch({ $match: { tags: 'blue' } })]
  const plan = await active.aggregate(steps, { collation }).explain('executionStats')
  assert.equal(plan.unionStats.stages[0].plan.indexName, 'tags_1')
  assert.deepEqual(
    (await active.aggregate(steps, { collation }).toArray()).map((r) => r._id),
    [0, 200],
  )
  assert.equal((await read(...steps)).length, 1)
})
test('driver explains nested branches and defers a pushed match until getMore', async (t) => {
  const server = await startServer(),
    client = new MongoClient(server.uri, { promoteLongs: false })
  t.after(async () => {
    await client.close()
    await server.close()
  })
  const current = client.db().collection('active'),
    archive = client.db().collection('archive')
  await current.insertOne({ _id: 1, group: 1 })
  await archive.createIndex({ group: 1 })
  const stream = current.aggregate([branch(), match], { batchSize: 1 })
  assert.equal((await stream.next())._id, 1)
  await archive.insertMany([
    { _id: 2, group: 0 },
    { _id: 3, group: 1 },
  ])
  assert.deepEqual(
    (await stream.toArray()).map((r) => r._id),
    [3],
  )
  const cursor = () => current.aggregate([branch(branch()), match])
  for (const verbosity of ['queryPlanner', 'executionStats', 'allPlansExecution']) {
    const { stages } = await cursor().explain(verbosity)
    const outer = stages[1],
      inner = outer.$unionWith.pipeline[1]
    for (const stage of [outer, inner]) {
      const input = stage.$unionWith.pipeline[0].$cursor
      assert.equal(input.queryPlanner.winningPlan.inputStage.indexName, 'group_1')
      if (verbosity === 'queryPlanner') {
        assert(!('nReturned' in stage))
        assert(!('executionStats' in input))
      } else {
        assert(Long.isLong(stage.nReturned))
        assert.equal(input.executionStats.totalKeysExamined, 1)
      }
    }
  }
})

test('direct aliases can use the input index while computed fields stay in place', async (t) => {
  const { read, explain } = await fixture(t)
  const alias = { $set: { team: '$group', group: 0 } }
  const query = [branch(), skip(0), alias, { $match: { team: 1 } }, limit(5)]
  const rows = await read(...query)
  assert.deepEqual(
    rows.map((r) => r._id),
    [10, 7, 4, 1, 110],
  )
  assert(rows.every((row) => row.group === 0 && row.team === 1))
  const plan = await explain(...query)
  assert.equal(plan.indexName, 'group_1_rank_-1')
  assert.equal(plan.unionStats.stages.at(1).plan.indexName, 'group_1_rank_-1')
  const computed = [branch(), { $set: { team: { $add: ['$group', 1] } } }, { $match: { team: 1 } }]
  assert.deepEqual(
    (await read(...computed)).map((r) => r._id),
    [0, 3, 6, 9, 100, 103, 106, 109],
  )
  assert.equal((await explain(...computed)).stage, 'COLLSCAN')
  assert.deepEqual(
    await read(branch(), { $set: { team: '$group' } }, { $match: { team: 1, group: 2 } }),
    [],
  )
})
