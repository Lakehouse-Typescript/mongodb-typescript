import assert from 'node:assert/strict'
import { MongoDB } from '../dist/index.js'

const db = MongoDB.memory()
try {
  let seed = 784571
  const random = () => (seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0)
  const docs = Array.from({ length: 100000 }, (_, _id) => ({
    _id,
    team: random() % 53,
    score: (random() >>> 8) % 1000,
    points: random() % 100000,
  }))
  const sortBy = { score: -1, points: 1, _id: 1 }
  const aggregate = (stage) => db.aggregate([{ $documents: docs }, stage]).toArray()
  const groups = await aggregate({
    $group: {
      _id: '$team',
      count: { $count: {} },
      sum: { $sum: '$points' },
      first: { $firstN: { n: 5, input: '$_id' } },
      last: { $lastN: { n: 5, input: '$_id' } },
      best: { $topN: { n: 7, sortBy, output: '$_id' } },
      lowest: { $bottomN: { n: 7, sortBy, output: '$_id' } },
    },
  })
  const ids = (rows) => rows.map((row) => row._id)
  assert.deepEqual(
    ids(groups).sort((a, b) => a - b),
    Array.from({ length: 53 }, (_, i) => i),
  )
  for (const g of groups) {
    const rows = docs.filter((x) => x.team === g._id)
    assert.equal(g.count, rows.length)
    assert.equal(
      g.sum,
      rows.reduce((sum, row) => sum + row.points, 0),
    )
    assert.deepEqual(g.first, ids(rows.slice(0, 5)))
    assert.deepEqual(g.last, ids(rows.slice(-5)))
    rows.sort((a, b) => b.score - a.score || a.points - b.points || a._id - b._id)
    assert.deepEqual(g.best, ids(rows.slice(0, 7)))
    assert.deepEqual(g.lowest, ids(rows.slice(-7)))
  }
  const buckets = await aggregate({
    $bucketAuto: {
      groupBy: '$score',
      buckets: 49,
      output: { min: { $min: '$score' }, max: { $max: '$score' }, count: { $count: {} } },
    },
  })
  const scores = docs.map((d) => d.score).sort((a, b) => a - b)
  let offset = 0
  assert.ok(buckets.length > 1 && buckets.length <= 49)
  for (const b of buckets) {
    assert.ok(b.count > 0)
    assert.equal(b._id.min, scores[offset])
    assert.equal(b.min, scores[offset])
    offset += b.count
    assert.equal(b.max, scores[offset - 1])
    assert.equal(b._id.max, scores[offset] ?? scores.at(-1))
    if (offset < scores.length) assert.ok(b.max < b._id.max)
  }
  assert.equal(offset, scores.length)
  console.log(
    docs.length,
    'documents,',
    groups.length,
    'groups and',
    buckets.length,
    'buckets matched independent checks',
  )
} finally {
  await db.close()
}
