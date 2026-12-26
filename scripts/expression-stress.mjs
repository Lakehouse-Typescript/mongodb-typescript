import assert from 'node:assert/strict'
import { MongoDB, MinKey, MaxKey, Decimal128, Long } from '../dist/index.js'

const db = MongoDB.memory()
let seed = 0x7f05ac1
function pick(values) {
  seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0
  return values[Math.floor((seed / 2 ** 32) * values.length)]
}
const values = [
  new MinKey(),
  null,
  NaN,
  -Infinity,
  -1,
  0,
  1,
  1.5,
  2,
  Decimal128.fromString('2.01'),
  Long.fromString('9007199254740993'),
  Infinity,
  '',
  'a',
  'A',
  'b',
  'z',
  {},
  { a: 1 },
  false,
  true,
  new Date(321),
  new MaxKey(),
]
const operators = ['$eq', '$gt', '$lt', '$gte', '$lte']
function comparison() {
  const op = pick(operators)
  const variable = pick(['$k', '$$ROOT.k', '$$CURRENT.k'])
  const value = pick([{ $literal: pick(values) }, '$$cut', { $add: [0, 1] }, '$v'])
  return {
    [op]: pick([
      [variable, value],
      [value, variable],
    ]),
  }
}
function expression(depth) {
  return depth && pick([true, true, false])
    ? { [pick(['$or', '$and'])]: [expression(depth - 1), expression(depth - 1)] }
    : comparison()
}
const sortedIds = async (cur) => (await cur.toArray()).map((row) => row._id).sort((a, b) => a - b)
let checked = 0
try {
  const rows = Array.from({ length: 100 }, (_, i) => ({
    _id: i,
    g: i % 2,
    v: i % 7,
    ...(i % 11 ? { k: pick(values) } : {}),
  }))
  for (const [index, key] of [{ k: 1 }, { k: -1 }, { g: 1, k: 1 }, { g: -1, k: -1 }].entries()) {
    const x = db.collection('mixed' + index)
    await x.insertMany(rows)
    await x.createIndex(key)
    for (let i = 0; i < 500; i++) {
      const expr = expression(3)
      const query = { ...(key.g ? { g: i % 2 } : {}), $expr: expr }
      const options = { let: { cut: pick(values) } }
      const expected = await sortedIds(x.find(query, options).hint({ $natural: 1 }))
      const actual = await sortedIds(x.find(query, options).batchSize(3))
      assert.deepEqual(actual, expected, JSON.stringify([key, query, options]))
      assert.equal(await x.count(query, options), expected.length)
      assert.equal(
        (await x.explainDelete(query, { ...options, multi: true })).nWouldDelete,
        expected.length,
      )
      checked++
    }
  }
  const stock = db.collection('inventory')
  const count = 50000
  for (let i = 0; i < count; i += 2500)
    await stock.insertMany(
      Array.from({ length: 2500 }, (_, j) => ({
        _id: i + j,
        g: (i + j) % 100,
        units: Math.floor((i + j) / 100),
      })),
    )
  await stock.createIndex({ g: 1, units: -1 })
  const orders = db.collection('orders')
  const inputs = Array.from({ length: 2000 }, (_, i) => ({
    _id: i,
    g: i % 100,
    needed: (i * 71) % 495,
  }))
  await orders.insertMany(inputs)
  const pipeline = [
    {
      $lookup: {
        from: 'inventory',
        as: 'choices',
        localField: 'g',
        foreignField: 'g',
        let: { min: '$needed' },
        pipeline: [
          { $match: { $expr: { $gte: ['$units', '$$min'] } } },
          { $sort: { units: 1 } },
          { $limit: 3 },
        ],
      },
    },
  ]
  const [stats] = (await orders.aggregate(pipeline).explain('executionStats')).lookupStats
  assert.equal(stats.totalKeysExamined, inputs.length * 3)
  assert.equal(stats.totalDocsExamined, inputs.length * 3)
  assert.equal(stats.collectionScans, 0)
  const result = await orders.aggregate(pipeline).toArray()
  assert.equal(result.length, inputs.length)
  for (const row of result)
    assert.deepEqual(
      row.choices.map((d) => d._id),
      [0, 1, 2].map((n) => (row.needed + n) * 100 + row.g),
    )
  console.log({ checked, foreignRows: count, orders: result.length, ...stats })
} finally {
  await db.close()
}
