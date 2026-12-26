import assert from 'node:assert/strict'
import { MongoClient, BSON } from 'mongodb'
import { MongoDB, serialize } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'

const oracle = await reference()
const server = await startServer({ database: 'merge_test' })
const client = new MongoClient(server.uri)
const local = MongoDB.memory()
const databases = [oracle.client.db('merge_test'), local, client.db()]
const rows = Array.from({ length: 96 }, (_, i) => ({
  _id: i,
  a: i % 4,
  b: i % 5,
  s: Math.floor(i / 4) % 6,
  z: i % 3,
  tag: ['m' + (i % 3), 'm' + (i % 2)],
  payload: 'row' + i,
}))
const f = { a: { $in: [3, 1, 0] } },
  sort = { s: 1, _id: 1 },
  back = { s: -1, _id: -1 },
  nx = { a: 1, s: 1, _id: 1 },
  ny = { b: 1, s: -1, _id: -1 }
let collection,
  comparisons = 0,
  failed = 0,
  returned = 0
async function setup(name, keys, data = rows, options = {}) {
  collection = name
  for (const db of databases) {
    const c = db.collection(name)
    await c.insertMany(data)
    for (const [i, key] of keys.entries()) await c.createIndex(key, { name: 'k' + i, ...options })
  }
}
async function check(filter, options = {}, aggregate = false) {
  const values = await Promise.all(
    databases.map(async (db) => {
      const c = db.collection(collection)
      const { sort: order = sort, skip, limit, projection, ...extra } = options
      const pipeline = [
        { $match: filter },
        { $sort: order },
        ...(skip ? [{ $skip: skip }] : []),
        ...(limit ? [{ $limit: limit }] : []),
        ...(projection ? [{ $project: projection }] : []),
      ]
      const read = () =>
        aggregate ? c.aggregate(pipeline, extra) : c.find(filter, { sort, ...options })
      const exp = await read().explain('executionStats')
      const stats = exp.executionStats ?? exp
      const root = exp.queryPlanner?.winningPlan ?? exp
      const path = []
      let node = root
      while (node) {
        path.push(node.stage)
        if (!node.inputStage) break
        node = node.inputStage
      }
      let exec = stats.executionStages ?? stats
      const counts = []
      while (exec.inputStage) {
        counts.push([exec.stage, exec.nReturned, exec.docsExamined])
        exec = exec.inputStage
      }
      counts.push([exec.stage, exec.nReturned, exec.docsExamined])
      const scans = (['SORT_MERGE', 'OR'].includes(exec.stage) ? exec.inputStages : []).map(
        (input) => {
          const child = input.inputStage ?? input
          return [
            child.indexName,
            child.direction,
            input.nReturned,
            child.keysExamined ?? child.totalKeysExamined,
          ]
        },
      )
      const result = await read().toArray()
      return {
        path,
        scans,
        counts,
        keys: stats.totalKeysExamined,
        docs: stats.totalDocsExamined,
        n: stats.nReturned,
        duplicates: exec.dupsDropped ?? 0,
        tested: exec.dupsTested ?? 0,
        exceeded: !!(exp.queryPlanner ?? stats).maxScansToExplodeReached,
        bytes: Buffer.from(db === local ? serialize({ result }) : BSON.serialize({ result })),
        ids: result.map((d) => d._id),
      }
    }),
  )
  const [ref, ...actual] = values
  returned += ref.n
  for (const [i, v] of actual.entries()) {
    comparisons++
    try {
      assert(v.bytes.equals(ref.bytes))
      for (const k of ['keys', 'docs', 'n', 'duplicates', 'tested', 'exceeded', 'scans'])
        assert.deepEqual(v[k], ref[k])
      if (i === 1 && (ref.path.includes('SORT_MERGE') || ref.exceeded)) {
        assert.deepEqual(v.path, ref.path)
        assert.deepEqual(v.counts, ref.counts)
      }
    } catch {
      failed++
      if (failed < 12 || process.env.MERGE_DETAILS) {
        const compact = (r) => [
          r.path.join('/'),
          r.counts,
          r.keys,
          r.docs,
          r.n,
          r.duplicates,
          r.tested,
          r.exceeded,
          r.scans.slice(0, 6),
          r.ids.slice(0, 10),
        ]
        console.log(
          JSON.stringify([collection, aggregate, i, filter, options]).slice(0, 160),
          JSON.stringify(compact(ref)),
          JSON.stringify(compact(v)),
        )
      }
    }
  }
}
const page = { skip: 4, limit: 5 }
const pages = [
  {},
  { limit: 1 },
  page,
  { limit: 6, sort: back },
  { limit: 9, sort: { s: 1 } },
  { limit: 4, projection: { s: 1 } },
  { ...page, projection: { s: 1 } },
  { skip: 120, limit: 3 },
]
try {
  await setup('basic', [nx, ny])
  for (const filter of [
    f,
    { $or: [{ a: 1 }, { b: 2 }] },
    { $or: [f, { b: { $in: [1, 4] } }] },
    {
      $or: [
        { a: 1, z: 1 },
        { b: 2, z: 0 },
      ],
    },
    { ...f, z: 2 },
    { ...f, s: { $gte: 2, $lt: 5 } },
    { $or: [{ a: 3 }, { a: 1 }, { a: 0 }, { a: 1 }] },
    { a: { $in: [-2, 0, 0, 1, 4, 20] } },
    { z: 0, $or: [{ a: 1 }, { b: 4 }] },
  ]) {
    for (const opts of pages) await check(filter, opts)
    for (const opts of [page, { ...page, projection: { s: 1 } }, { limit: 4, sort: back }])
      await check(filter, opts, true)
  }
  for (const filter of [
    { $or: [{ b: 2 }, { a: 1 }] },
    { $or: [{ a: 1 }, { a: 1 }, { b: 2 }] },
    { $or: [{ a: { $in: [0, 1] } }, { a: { $in: [1, 3] } }] },
    { $or: [{ a: { $in: [0, 1] } }, { a: 3 }] },
    { $or: [{ a: 1, z: 0 }, { b: 2 }] },
    { $or: [{ a: 1 }, { b: 2, z: 1 }] },
    { $or: [{ ...f, z: 1 }, { b: 2 }] },
    { $and: [{ $or: [{ a: 1 }, { b: 2 }] }, { z: 1 }] },
    {
      $or: [
        { a: 1, s: { $gte: 1 } },
        { a: 1, s: { $lte: 3 } },
      ],
    },
    { $or: [{ a: 1 }, { a: 3 }, { b: 2 }, { b: 4 }] },
    { $or: [{ a: 1 }, { $or: [{ a: 3 }, { b: 2 }] }] },
    { a: { $in: [null, 1, 3] } },
    { ...f, $expr: { $eq: ['$z', 0] } },
  ])
    for (const opts of [{}, page, { limit: 2, projection: { s: 1 } }, { limit: 6, sort: back }])
      await check(filter, opts)
  for (const length of [2, 5, 199, 200, 201, 202, 1024, 1025]) {
    const filter = { a: { $in: Array.from({ length }, (_, i) => i) } }
    await check(filter, { hint: 'k0', limit: 4 })
    await check(filter, { hint: 'k0', ...page, sort: back })
    await check(filter, { hint: 'k0', ...page, projection: { s: 1 } })
    await check(filter, { hint: 'k0', ...page, projection: { s: 1 }, sort: back }, true)
  }
  await check(f, { ...page, hint: 'k0', sort: { s: 1, _id: -1 } })
  const points = (n) => ({ $in: Array.from({ length: n }, (_, i) => i) })
  for (const [a, b] of [
    [100, 100],
    [100, 101],
    [201, 2],
    [201, 210],
  ]) {
    for (const extra of [{}, { z: 1 }]) {
      const filter = { $or: [{ a: points(a), ...extra }, { b: points(b) }] }
      for (const opts of [page, { ...page, sort: back }, { ...page, projection: { s: 1 } }])
        await check(filter, opts)
    }
  }
  await setup('compound', [{ a: 1, b: -1, s: -1, _id: 1 }])
  for (const a of [1, { $in: [1, 0] }])
    for (const b of [2, { $in: [1, 4, 0] }])
      for (const order of [
        { s: -1, _id: 1 },
        { s: 1, _id: -1 },
      ])
        for (const opts of [{}, page, { ...page, projection: { s: 1 } }])
          await check({ a, b }, { sort: order, ...opts })
  await setup('arrayPrefix', [{ tag: 1, s: 1, _id: 1 }])
  for (const $in of [
    ['m0', 'm1'],
    ['m0', 'm2', 'm1'],
    ['m1', 'm2'],
  ])
    for (const opts of pages) await check({ tag: { $in } }, opts)
  const ties = Array.from({ length: 40 }, (_, i) => ({ _id: i, a: i % 5, s: 0 }))
  for (const dir of [1, -1]) {
    await setup(dir === 1 ? 'ascending' : 'descending', [{ ...nx, a: dir }], ties)
    for (const n of [2, 3, 4, 5])
      for (const order of [{ s: 1 }, { s: -1 }, sort, back])
        await check(
          { a: { $in: Array.from({ length: n }, (_, i) => i) } },
          { sort: order, limit: 10 },
        )
  }
  await setup('competing', [{ s: 1, _id: 1 }, nx])
  for (const opts of pages) await check(f, opts)
  const collation = { locale: 'en', strength: 2 }
  await setup(
    'collated',
    [nx],
    rows.map((d) => ({
      ...d,
      a: ['ABC', 'def', 'ghi', 'jkl'][d.a],
      s: ['Tea', 'coffee', 'TEA', 'Juice', 'milk', 'soda'][d.s],
    })),
    { collation },
  )
  for (const opts of [{}, page, { limit: 5, sort: back }])
    await check({ a: { $in: ['abc', 'ABC', 'DEF', 'GHI'] } }, { ...opts, collation })
  console.log({ comparisons, failed, returned })
  assert.equal(failed, 0)
} finally {
  await client.close()
  await server.close()
  await local.close()
  await oracle.close()
}
