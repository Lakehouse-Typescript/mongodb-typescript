import assert from 'node:assert/strict'
import { MongoDB } from '../dist/index.js'
import { TreeMap } from '../dist/storage/tree.js'
const db = MongoDB.memory()
const at = TreeMap.prototype.at,
  range = TreeMap.prototype.range
const size = 100000
let visits = 0,
  scans = 0
try {
  const c = db.collection('events')
  for (let start = 0; start < size; start += 2500)
    await c.insertMany(
      Array.from({ length: 2500 }, (_, i) => ({ _id: start + i, bucket: (start + i) % 20 })),
    )
  TreeMap.prototype.at = function (i) {
    if (this.size === size) visits++
    return at.call(this, i)
  }
  TreeMap.prototype.range = function (...args) {
    if (this.size === size) scans++
    return range.apply(this, args)
  }
  const sample = (n) => ({ $sample: { size: n } })
  const draw = (n, ...tail) => c.aggregate([sample(n), ...tail])
  const sizes = [1, 2, 5, 31, 32, 33, 95, 96, 97, 1000, 5000]
  for (const n of sizes) {
    visits = 0
    const docs = await draw(n).toArray()
    assert.equal(docs.length, n)
    assert.equal(new Set(docs.map((d) => d._id)).size, n)
    assert(visits >= n && visits <= 2 * n + 32)
    assert.equal(scans, 0)
  }
  visits = 0
  const limited = await draw(5000, { $skip: 3 }, { $limit: 2 }).toArray()
  assert.equal(limited.length, 2)
  assert.equal(visits, 32)
  assert.equal(scans, 0)
  const bounded = visits
  const slow = await draw(5001, { $limit: 2 }).explain('executionStats')
  assert.equal(slow.totalDocsExamined, size)
  assert.equal(slow.nReturned, 2)
  assert(scans > 0)
  await c.createIndex({ bucket: 1 })
  const query = () => c.aggregate([{ $match: { bucket: 8 } }, sample(500), { $count: 'total' }])
  const plan = await query().explain('executionStats')
  assert.equal(plan.stage, 'COUNT_SCAN')
  assert.equal(plan.totalDocsExamined, 0)
  assert.equal((await query().next()).total, 500)
  console.log({
    size,
    draws: sizes.length,
    boundedRanks: bounded,
    scanDocs: slow.totalDocsExamined,
    indexedCountDocs: plan.totalDocsExamined,
  })
} finally {
  TreeMap.prototype.at = at
  TreeMap.prototype.range = range
  await db.close()
}
