import assert from 'node:assert/strict'
import { MongoDB } from '../dist/index.js'
const db = MongoDB.memory()
try {
  const size = 50000,
    width = 8192,
    repetitions = 12
  const nodes = db.collection('nodes')
  const roots = db.collection('roots')
  const fan = Array.from({ length: width }, (_, i) => i + 1)
  await nodes.insertMany(
    Array.from({ length: size }, (_, i) => ({
      _id: i,
      k: i,
      next: i === 0 ? [...fan, ...fan] : 0,
    })),
  )
  await roots.insertMany(Array.from({ length: repetitions }, (_, i) => ({ _id: i, seed: 0 })))
  const stages = [
    {
      $graphLookup: {
        from: 'nodes',
        startWith: '$seed',
        connectToField: 'k',
        connectFromField: 'next',
        depthField: 'depth',
        as: 'seen',
      },
    },
    {
      $project: {
        count: { $size: '$seen' },
        max: { $max: '$seen.depth' },
        sum: { $sum: '$seen.k' },
      },
    },
  ]
  const scan = await roots.aggregate(stages).explain('executionStats')
  assert.equal(scan.graphStats[0].totalDocsExamined, 2 * size)
  assert.equal(scan.graphStats[0].collectionScans, 2)
  await nodes.createIndex({ k: 1 })
  const plan = await roots.aggregate(stages).explain('executionStats')
  const s = plan.graphStats[0]
  assert.deepEqual(s.indexesUsed, ['k_1'])
  assert.equal(s.searches, 2)
  assert.equal(s.cacheHits, (repetitions - 1) * (width + 1) + repetitions)
  assert.equal(s.totalDocsExamined, width + 1)
  assert.equal(s.collectionScans, 0)
  const rows = await roots.aggregate(stages).toArray()
  assert.equal(rows.length, repetitions)
  for (const row of rows) {
    assert.equal(row.count, width + 1)
    assert.equal(Number(row.max), 1)
    assert.equal(Number(row.sum), (width * (width + 1)) / 2)
  }
  console.log({
    size,
    width,
    repetitions,
    unindexedReads: scan.graphStats[0].totalDocsExamined,
    ...s,
  })
} finally {
  await db.close()
}
