import assert from 'node:assert/strict'
import { MongoDB } from '../dist/index.js'

const db = MongoDB.memory()
try {
  const data = db.collection('inventory'),
    orders = db.collection('orders')
  const size = 100000,
    customers = 1000,
    cycle = 2000
  for (let base = 0; base < size; base += 2500) {
    await data.insertMany(
      Array.from({ length: 2500 }, (_, offset) => {
        const n = base + offset
        return { _id: n, sku: n % customers, stock: n, next: (n + 1) % cycle }
      }),
    )
  }
  await data.createIndex({ sku: 1, stock: -1 })
  await orders.insertMany(Array.from({ length: customers }, (_, sku) => ({ _id: sku, sku })))
  await db.createCollection('available', {
    viewOn: 'inventory',
    pipeline: [{ $match: { stock: { $gte: 10000 } } }],
  })
  await db.createCollection('levels', {
    viewOn: 'available',
    pipeline: [{ $project: { _id: 0, sku: 1, stock: 1 } }],
  })
  const join = () =>
    orders.aggregate([
      {
        $lookup: {
          from: 'levels',
          localField: 'sku',
          foreignField: 'sku',
          as: 'levels',
          pipeline: [{ $limit: 3 }],
        },
      },
    ])
  const lookup = (await join().explain('executionStats')).lookupStats[0]
  assert.deepEqual(lookup.indexesUsed, ['sku_1_stock_-1'])
  assert.equal(lookup.collectionScans, 0)
  assert.equal(lookup.totalDocsExamined, 0)
  assert.equal(lookup.totalKeysExamined, customers * 3)
  const rows = await join().toArray()
  assert.equal(rows.length, customers)
  for (const { sku, levels } of rows)
    assert.deepEqual(
      levels,
      [1, 2, 3].map((i) => ({ sku, stock: size - i * customers + sku })),
    )
  await db.createCollection('nodes', {
    viewOn: 'inventory',
    pipeline: [{ $project: { id: '$_id', next: 1 } }],
  })
  const roots = db.collection('roots')
  await roots.insertMany([{ start: 0 }, { start: cycle / 2 }])
  const walk = () =>
    roots.aggregate([
      {
        $graphLookup: {
          from: 'nodes',
          startWith: '$start',
          connectToField: 'id',
          connectFromField: 'next',
          depthField: 'depth',
          as: 'nodes',
        },
      },
    ])
  const graph = (await walk().explain('executionStats')).graphStats[0]
  assert.deepEqual(graph.indexesUsed, ['_id_'])
  assert.equal(graph.collectionScans, 0)
  assert.equal(graph.searches, cycle)
  assert.equal(graph.totalKeysExamined, cycle)
  for (const { start, nodes } of await walk().toArray()) {
    assert.equal(nodes.length, cycle)
    assert.equal(new Set(nodes.map((v) => v._id)).size, cycle)
    for (const { _id, id, next, depth } of nodes) {
      assert.equal(_id, id)
      assert.equal(next, (id + 1) % cycle)
      assert.equal(Number(depth), (id - start + cycle) % cycle)
    }
  }
  console.log({
    size,
    customers,
    keys: lookup.totalKeysExamined,
    documents: lookup.totalDocsExamined,
    cycle,
    searches: graph.searches,
    cacheHits: graph.cacheHits,
  })
} finally {
  await db.close()
}
