import assert from 'node:assert/strict'
import { MongoClient, BSON, Long, Double, Decimal128 } from 'mongodb'
import { MongoDB, serialize, deserialize } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'

const oracle = await reference()
const server = await startServer({ database: 'coverage' })
const driver = new MongoClient(server.uri)
const local = MongoDB.memory()
const databases = [oracle.client.db('coverage'), local, driver.db()]
let name,
  passed = 0,
  covered = 0,
  checkedRows = 0,
  failed = 0
const diffs = new Map()
const projected = { _id: 0, x: 1, y: 1 }
const px = { _id: 0, x: 1 }
const py = { _id: 0, y: 1 }
async function setup(label, docs, keys, options = {}) {
  name = label
  const input = docs.map((row, _id) => ({ _id, ...row }))
  for (const db of databases) {
    const c = db.collection(name)
    const copy =
      db === local
        ? deserialize(BSON.serialize({ input }), {
            promoteLongs: false,
            preserveDoubles: 'integral',
          }).input
        : input
    await c.insertMany(copy)
    await c.createIndex(keys, { name: 'k', ...options })
  }
}
async function check(filter, projection, options = { hint: 'k' }, aggregate = false) {
  const results = await Promise.all(
    databases.map(async (db) => {
      const c = db.collection(name)
      const { sort, skip, limit, ...settings } = options
      const stages = [
        { $match: filter },
        ...(sort ? [{ $sort: sort }] : []),
        ...(skip ? [{ $skip: skip }] : []),
        ...(limit ? [{ $limit: limit }] : []),
        { $project: projection },
      ]
      const read = (extra = {}) =>
        aggregate
          ? c.aggregate(stages, { ...settings, ...extra })
          : c.find(filter, { projection, ...options, ...extra })
      const exp = await read().explain('executionStats')
      const stats = exp.executionStats ?? exp
      const plan = exp.queryPlanner?.winningPlan ?? exp
      const stagesUsed = []
      for (let p = plan; p; p = p.inputStage ?? p.queryPlan) stagesUsed.push(p.stage)
      const projectionStage =
        db === local ? plan.projectionStage : stagesUsed.find((s) => s?.startsWith('PROJECTION_'))
      const covered =
        db === local
          ? !!plan.covered
          : stagesUsed.includes('IXSCAN') &&
            !stagesUsed.includes('FETCH') &&
            stats.totalDocsExamined === 0
      const rows = await read({ promoteValues: false }).toArray()
      const bytes = Buffer.from(db === local ? serialize({ rows }) : BSON.serialize({ rows }))
      return {
        bytes,
        rows: rows.length,
        covered,
        projectionStage,
        keys: stats.totalKeysExamined,
        documents: stats.totalDocsExamined,
        n: stats.nReturned,
      }
    }),
  )
  const label = JSON.stringify([name, filter, projection, options, aggregate])
  const [ref, ...actual] = results
  for (const [index, value] of actual.entries()) {
    const difference = Object.keys(ref).filter((k) =>
      k === 'bytes' ? !ref.bytes.equals(value.bytes) : ref[k] !== value[k],
    )
    if (!difference.length) continue
    failed++
    diffs.set(name, (diffs.get(name) ?? 0) + 1)
    if (failed <= 10 || process.env.COVER_DETAILS) {
      const format = (r) => [r.rows, r.covered, r.projectionStage, r.keys, r.documents, r.n]
      console.log(
        'DIFF',
        index,
        label,
        difference.join(','),
        JSON.stringify([format(ref), format(value)]),
      )
      if (difference.includes('bytes'))
        console.log(
          'ROWS',
          ...[ref, value].map((r) =>
            BSON.EJSON.stringify(BSON.deserialize(r.bytes, { promoteValues: false }).rows, {
              relaxed: false,
            }).slice(0, 350),
          ),
        )
    }
    return
  }
  passed++
  if (ref.covered) covered++
  checkedRows += ref.rows
}
try {
  const docs = [
    { x: 1, y: 2, z: 10 },
    { x: 2, y: 3, z: 7 },
    { x: 3, z: 1 },
    { x: 4, y: null },
    { x: 5, y: '5' },
    { y: 8 },
    { x: null, y: 9 },
  ]
  await setup('scalar', docs, { x: 1, y: 1 })
  for (const f of [
    {},
    { x: 1 },
    { x: { $gt: 0 } },
    { x: { $lt: 4 } },
    { x: { $gte: 2, $lte: 4 } },
    { x: null },
    { x: { $in: [null, 1] } },
    { x: { $in: [1, 2] } },
    { x: { $ne: 1 } },
    { x: { $ne: null } },
    { x: { $nin: [1, 2] } },
    { x: { $exists: true } },
    { x: { $type: 'number' } },
    { x: { $mod: [2, 0] } },
    { x: { $gte: 1 }, y: { $gt: 1 } },
    { x: { $gte: 1 }, y: { $exists: false } },
    { x: { $gt: 1 }, y: null },
    { x: { $gt: 2 }, z: 1 },
    { x: { $gt: 1 }, $expr: { $gt: ['$y', 1] } },
    { y: 3 },
    { x: { $type: 'null' } },
    { x: { $lte: null } },
  ]) {
    for (const p of [px, py, projected, { x: 1 }, { _id: 1 }, { z: 1, _id: 0 }]) await check(f, p)
    for (const agg of [false, true]) await check(f, projected, {}, agg)
  }
  for (const p of [
    px,
    py,
    projected,
    { _id: 0 },
    { _id: 0, k: '$x' },
    { _id: 0, x: 1, k: { $add: ['$x', 1] } },
    { _id: 0, k: { $ifNull: ['$y', -1] } },
    { _id: 0, k: { $type: '$y' } },
    { _id: 0, k: '$$ROOT' },
    { _id: 0, k: { $literal: '$z' } },
  ])
    await check({ x: { $gt: 0 } }, p)
  for (const sort of [{ y: 1 }, { y: -1 }, { x: 1 }, { x: -1 }, { z: 1 }, { _id: 1 }])
    await check({ x: { $gt: 1 } }, px, { hint: 'k', sort })
  await setup('id', docs, { y: 1, x: 1, _id: 1 })
  for (const p of [{ x: 1, y: 1 }, { _id: 1 }, { x: 1 }, projected]) await check({}, p)
  await setup(
    'nested',
    [{ a: { x: 1, y: 2 }, b: 3 }, { a: { x: 4 }, b: 4 }, { a: null }, {}, { a: 1 }],
    { 'a.x': 1, 'a.y': 1, b: 1 },
  )
  for (const p of [
    { 'a.x': 1, _id: 0 },
    { a: { x: 1, y: 1 }, _id: 0 },
    { a: 1, _id: 0 },
    { b: 1, _id: 0 },
  ])
    await check({}, p)
  const rows = [
    { x: 1, t: ['b', 'a'], k: 'D' },
    { x: 2, t: ['c', 'c'], k: 'a' },
    { x: 3, t: [], k: 'c' },
    { x: 4, t: ['b', 'd'], k: 'a' },
    { x: 5, t: 'b', k: 'o' },
    { x: 6, t: [['b', 'c']], k: 's' },
  ]
  await setup('arrays', rows, { t: 1, x: 1, k: 1 })
  for (const f of [
    {},
    { t: 'b' },
    { t: { $in: ['a', 'b'] } },
    { t: { $gt: 'a' } },
    { t: { $gt: 'a', $lt: 'c' } },
    { t: { $elemMatch: { $eq: 'b' } } },
    { t: { $ne: 'b' } },
    { t: { $regex: 'b' } },
    { t: null },
    { t: 'b', x: { $gte: 1 } },
    { t: 'b', k: 'D' },
    { x: 1 },
  ]) {
    for (const p of [px, { t: 1, _id: 0 }, { k: 1, x: 1, _id: 0 }]) await check(f, p)
  }
  await setup('suffix', rows, { x: 1, k: 1, t: 1 })
  for (const f of [
    {},
    { x: { $gte: 1 }, t: 'b' },
    { x: { $gt: 1 }, k: 'a' },
    { x: { $gt: 1 }, t: { $gt: 'c' } },
  ])
    await check(f, px)
  await setup(
    'siblings',
    [
      {
        a: [
          { x: 1, y: 2 },
          { x: 2, y: 3 },
        ],
        b: 'one',
      },
      { a: [{ x: 2, y: 2 }], b: 'two' },
      { a: [{ x: 1 }, { y: 2 }], b: 'three' },
    ],
    { 'a.x': 1, 'a.y': 1, b: 1 },
  )
  for (const f of [
    { 'a.x': 1 },
    { 'a.x': 1, 'a.y': 2 },
    { 'a.x': { $gt: 0 } },
    { a: { $elemMatch: { x: 1, y: 2 } } },
  ])
    await check(f, { b: 1, _id: 0 })
  const collation = { locale: 'en', strength: 2 }
  await setup('collated', rows, { k: 1, x: 1 }, { collation })
  for (const p of [px, { _id: 0, k: 1 }, { _id: 0, k: 1, x: 1 }])
    await check({ k: 'a' }, p, { hint: 'k', collation })
  await setup('partial', rows, { x: 1, k: 1 }, { partialFilterExpression: { x: { $gt: 1 } } })
  for (const f of [{}, { x: { $gt: 2 } }, { x: 1 }, { k: 'a' }]) await check(f, px)
  await setup(
    'numbers',
    [
      { x: 1, y: 2 },
      { x: Long.ONE, y: 2 },
      { x: new Double(1), y: 2 },
      { x: Decimal128.fromString('1.00'), y: 2 },
    ],
    { x: 1, y: 1 },
  )
  for (const f of [{ x: 1 }, { x: 1, y: 2 }, { x: { $gte: 1 } }, { x: { $type: 'long' } }])
    await check(f, projected)
  const sample = Array.from({ length: 100 }, (_, i) => ({ tenant: i % 3, n: i }))
  await setup('ordered', sample, { tenant: 1, n: -1 })
  for (const tenant of [0, 1, 2])
    for (const dir of [-1, 1])
      for (const skip of [0, 2, 30, 33])
        for (const aggregate of [true, false]) {
          await check({ tenant }, { n: 1 }, { sort: { n: dir }, skip, limit: 4 }, aggregate)
          await check({ tenant }, { n: 1, _id: 0 }, { sort: { n: dir }, skip, limit: 4 }, aggregate)
        }
  console.log({ passed, failed, covered, checkedRows, diffs })
  assert.equal(failed, 0)
} finally {
  await driver.close()
  await server.close()
  await local.close()
  await oracle.close()
}
