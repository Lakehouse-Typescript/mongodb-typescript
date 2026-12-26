import assert from 'node:assert/strict'
import { MongoDB } from '../dist/index.js'

const db = MongoDB.memory()
try {
  const size = 50000,
    groups = 250
  const current = db.collection('current'),
    archive = db.collection('archive')
  for (const [c, offset] of [
    [current, 0],
    [archive, size],
  ]) {
    for (let start = 0; start < size; start += 2500) {
      await c.insertMany(
        Array.from({ length: 2500 }, (_, i) => {
          const rank = start + i
          return { _id: offset + rank, group: rank % groups, rank }
        }),
      )
    }
  }
  const steps = [
    { $unionWith: 'archive' },
    { $match: { group: 17 } },
    { $project: { _id: 0, group: 1, rank: 1 } },
  ]
  const plan = () => current.aggregate(steps).explain('executionStats')
  const reads = (p) => [p, p.unionStats.stages[0].plan]
  const count = (p, k) => reads(p).reduce((sum, scan) => sum + scan[k], 0)
  const full = await plan()
  assert.equal(count(full, 'totalDocsExamined'), size * 2)
  const before = await current.aggregate(steps).toArray()
  for (const c of [current, archive]) await c.createIndex({ group: 1, rank: -1 })
  const covered = await plan()
  assert(reads(covered).every((scan) => scan.indexName === 'group_1_rank_-1' && scan.covered))
  assert.equal(count(covered, 'totalDocsExamined'), 0)
  assert.equal(count(covered, 'totalKeysExamined'), (size * 2) / groups)
  const expected = Array.from({ length: size / groups }, (_, i) => ({
    group: 17,
    rank: 17 + i * groups,
  }))
  assert.deepEqual(before, expected.concat(expected))
  expected.reverse()
  const combined = expected.concat(expected)
  assert.deepEqual(await current.aggregate(steps).toArray(), combined)
  let pages = 0
  for (const skip of [0, 1, 177, 199, 200, 201, 390, 399, 400, 401])
    for (const limit of [1, 3, 30, 220, 401]) {
      const query = [...steps, { $skip: skip }, { $limit: limit }]
      const result = await current.aggregate(query).toArray()
      assert.deepEqual(result, combined.slice(skip, skip + limit))
      pages++
    }
  const prefix = await current.aggregate([...steps, { $limit: 1 }]).explain('executionStats')
  assert.equal(prefix.unionStats.stages[0].plan, undefined)
  console.log({
    records: 2 * size,
    matched: combined.length,
    pages,
    fullReads: count(full, 'totalDocsExamined'),
    indexedReads: count(covered, 'totalDocsExamined'),
    keys: count(covered, 'totalKeysExamined'),
  })
} finally {
  await db.close()
}
