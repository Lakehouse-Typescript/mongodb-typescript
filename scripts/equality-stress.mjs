import assert from 'node:assert/strict'
import { MongoDB } from '../dist/index.js'
const db = MongoDB.memory()
try {
  const orders = db.collection('orders'),
    stock = db.collection('stock')
  const size = 50000,
    count = 5000
  await stock.insertMany(
    Array.from({ length: size }, (_, i) => ({ _id: i, k: [i, (i + 1) % size], rank: i % 7 })),
  )
  await stock.createIndex({ k: 1, rank: -1 })
  await orders.insertMany(
    Array.from({ length: count }, (_, i) => {
      const x = (i * 733) % size
      return { _id: i, want: [x, x, (x + 1) % size] }
    }),
  )
  const pipeline = [
    { $lookup: { from: 'stock', localField: 'want', foreignField: 'k', as: 'matches' } },
  ]
  const p = await orders.aggregate(pipeline).explain('executionStats')
  assert.equal(p.strategy, 'IndexedLoopJoin')
  assert.equal(p.indexName, 'k_1_rank_-1')
  assert.equal(p.totalDocsExamined - p.inputStage.totalDocsExamined, count * 3)
  assert.equal(p.totalKeysExamined, count * 4)
  const rows = await orders.aggregate(pipeline).toArray()
  assert.equal(rows.length, count)
  for (const row of rows) {
    const [x] = row.want
    assert.deepEqual(
      new Set(row.matches.map((r) => r._id)),
      new Set([(x + size - 1) % size, x, (x + 1) % size]),
    )
    assert.equal(row.matches.length, 3)
  }
  console.log({
    orders: count,
    inventory: size,
    index: p.indexName,
    foreignKeys: p.totalKeysExamined,
    foreignDocuments: p.totalDocsExamined - p.inputStage.totalDocsExamined,
  })
} finally {
  await db.close()
}
