import assert from 'node:assert/strict'
import { MongoClient } from 'mongodb'
import { MongoDB } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'

const oracle = await reference()
const server = await startServer({ database: 'counts_test' })
const client = new MongoClient(server.uri)
const local = MongoDB.memory()
const dbs = [oracle.client.db('counts_test'), local, client.db()]
let name,
  checked = 0,
  failed = 0,
  errors = 0,
  scans = 0
const base = Array.from({ length: 120 }, (_, i) => ({
  _id: i,
  g: i % 4,
  x: Math.floor(i / 4) % 5,
  n: i % 3,
  t: 'row' + i,
  tags: [i % 4, (i + 1) % 4],
}))
async function setup(label, indexes, docs = base, options = {}) {
  name = label
  for (const db of dbs) {
    const c = db.collection(label)
    await c.insertMany(docs.map((row, _id) => ({ _id, ...row })))
    for (const [i, key] of indexes.entries())
      await c.createIndex(key, { name: 'k' + i, ...options })
  }
}
async function read(db, mode, query, opts) {
  const c = db.collection(name)
  const { skip, limit, ...settings } = opts
  const pipeline = [
    { $match: query },
    ...(skip === undefined ? [] : [{ $skip: skip }]),
    ...(limit === undefined ? [] : [{ $limit: limit }]),
    mode === 'group' ? { $group: { _id: 1, n: { $sum: 1 } } } : { $count: 'n' },
  ]
  const legacy = mode === 'legacy'
  const command = legacy
    ? { count: name, query, ...opts }
    : { aggregate: name, pipeline, cursor: {}, ...settings }
  try {
    const n = legacy
      ? db === local
        ? await c.count(query, opts)
        : (await db.command(command)).n
      : mode === 'group'
        ? await c.countDocuments(query, opts)
        : ((await c.aggregate(pipeline, settings).next())?.n ?? 0)
    const e =
      db === local
        ? legacy
          ? await c.explainCount(query, opts)
          : await c.aggregate(pipeline, settings).explain('executionStats')
        : await db.command({ explain: command, verbosity: 'executionStats' })
    const cursor = e.stages?.[0]?.$cursor ?? e
    const stats = cursor.executionStats ?? cursor
    const winner = cursor.queryPlanner?.winningPlan
    let node = winner?.queryPlan ?? winner ?? e
    while (node.inputStage) node = node.inputStage
    const exec = stats.executionStages ?? stats
    const stage = node.stage
    return {
      n: Number(n),
      stage,
      ...(!['IDHACK', 'COLLSCAN', 'OR', 'EOF', 'RECORD_STORE_FAST_COUNT'].includes(stage) && {
        index: node.indexName,
      }),
      keys: Number(stats.totalKeysExamined),
      docs: Number(stats.totalDocsExamined),
      returned: Number(stats.nReturned),
      ...(legacy && { counted: Number(exec.nCounted), skipped: Number(exec.nSkipped) }),
    }
  } catch (e) {
    if (!Number.isInteger(e.code)) throw e
    return { code: e.code }
  }
}
async function verify(query, opts = {}, modes = ['legacy', 'group', 'count']) {
  for (const mode of modes) {
    const [expected, a, b] = await Promise.all(dbs.map((db) => read(db, mode, query, opts)))
    checked++
    if (expected.code) errors++
    if (expected.stage === 'COUNT_SCAN') scans++
    try {
      assert.deepEqual(a, expected)
      assert.deepEqual(b, expected)
    } catch {
      failed++
      if (failed <= 8 || process.env.COUNT_DETAILS)
        console.log(JSON.stringify([name, mode, query, opts, expected, a, b]))
    }
  }
}
try {
  name = 'missing'
  await verify({})
  await verify({ x: 1 }, { hint: 'bad' })
  await setup('basic', [{ x: 1 }, { g: 1, n: -1 }, { tags: 1 }])
  for (const query of [
    {},
    { x: 1 },
    { x: 99 },
    { x: { $gt: 1 } },
    { x: { $gte: 1, $lt: 4 } },
    { x: { $in: [1, 3] } },
    { x: { $in: [] } },
    { x: { $ne: 1 } },
    { x: { $not: { $eq: 1 } } },
    { tags: { $ne: null } },
    { tags: { $not: { $eq: 1 } } },
    { x: { $nin: [1, 2] } },
    { x: { $mod: [2, 0] } },
    { x: { $type: 'int' } },
    { x: { $type: 'number' } },
    { x: { $exists: true } },
    { x: { $exists: false } },
    { x: null },
    { g: 0, n: 1 },
    { g: 2, n: { $gt: 1 } },
    { tags: 1 },
    { tags: { $in: [0, 1] } },
    { tags: { $gte: 2 } },
    { tags: { $gt: 1, $lt: 3 } },
    { tags: { $elemMatch: { $gt: 1, $lt: 3 } } },
    { _id: 1 },
    { _id: 500 },
    { x: 2, t: 'row8' },
    { t: 'row8' },
    { $or: [{ g: 1 }, { x: 1 }] },
    { $or: [{ x: 1 }, { x: 3 }] },
  ]) {
    for (const opts of [{}, { skip: 2, limit: 4 }, { skip: 200 }, { limit: 3 }])
      await verify(query, opts)
  }
  for (const hint of [
    '_id_',
    'k0',
    'k1',
    'k2',
    { x: 1 },
    { $natural: 1 },
    { $natural: -1 },
    'bad',
    {},
  ])
    await verify({}, { hint })
  for (const limit of [0, -1, -4, 1.5, 24, 25, 200]) await verify({ x: 1 }, { limit })
  for (const skip of [-2, 1.5, 0, 1, 24, 60]) await verify({ x: 1 }, { skip })
  for (const opts of [
    { limit: null },
    { limit: true },
    { limit: '2' },
    { skip: [] },
    { skip: '3' },
    { hint: 2 },
    { hint: null },
  ])
    await verify({}, opts, ['legacy'])
  for (const query of [null, [], 2, true]) await verify(query)
  for (const [i, key] of [{ x: -1 }, { g: 1, x: -1, n: 1 }, { x: 1, n: 1 }].entries()) {
    await setup('compound' + i, [key])
    const a = Object.keys(key)[0],
      b = Object.keys(key)[1]
    for (const clause of [
      1,
      { $in: [1, 3] },
      { $gte: 1 },
      { $gt: 1, $lt: 3 },
      { $gte: 5, $lt: 2 },
      { $ne: 1 },
      { $mod: [2, 0] },
      { $type: 'number' },
      null,
    ]) {
      const query = { [a]: clause }
      await verify(query)
      if (b) await verify({ [a]: 1, [b]: clause })
    }
  }
  const mixed = [
    {},
    { x: null },
    { x: [] },
    { x: [null, 1] },
    { x: [1, 1, 2] },
    { x: 3 },
    { x: 'a' },
    { x: [2, 3] },
    { x: false },
    { x: { n: 2 } },
  ]
  await setup('mixed', [{ x: 1 }], mixed)
  for (const clause of [
    null,
    1,
    { $eq: null },
    { $in: [null, 1] },
    { $gt: 0 },
    { $gte: 2 },
    { $type: 'number' },
    { $exists: false },
    { $exists: true },
    { $elemMatch: { $gte: 1, $lte: 3 } },
  ])
    await verify({ x: clause })
  await setup('sparse', [{ x: 1 }], mixed, { sparse: true })
  for (const query of [{}, { x: null }, { x: 1 }, { x: { $gt: 1 } }]) await verify(query)
  await verify({}, { hint: 'k0' })
  await setup('partial', [{ x: 1 }], base, { partialFilterExpression: { x: { $gt: 1 } } })
  for (const query of [{}, { x: 0 }, { x: 3 }, { x: { $gte: 3 } }]) await verify(query)
  const collation = { locale: 'en', strength: 2 }
  await setup('words', [{ x: 1 }], [{ x: 'a' }, { x: 'A' }, { x: 'b' }], { collation })
  await verify({ x: 'a' }, { collation })
  await verify({ x: 'a' })
  await stress()
  console.log({ checked, failed, scans, errors })
  assert.equal(failed, 0)
} finally {
  await client.close()
  await server.close()
  await local.close()
  await oracle.close()
}

async function stress() {
  let checked = 0,
    failed = 0
  const values = [
    null,
    0,
    2,
    3,
    -2,
    'a',
    'A',
    'xyz',
    true,
    false,
    { a: 2 },
    undefined,
    new Date(100),
    new Date(0),
  ]
  const clauses = [
    null,
    1,
    2,
    { $eq: null },
    { $in: [null, 1] },
    { $in: [2, 3] },
    { $ne: null },
    { $nin: [null, 1] },
    { $nin: [1, 2] },
    { $ne: 1 },
    { $gt: 0 },
    { $gte: 1, $lte: 3 },
    { $gt: 0, $lte: 'z' },
    { $gt: 1, $lt: 0 },
    { $gte: null },
    { $lt: 3 },
    { $exists: true },
    { $exists: false },
    { $mod: [2, 0] },
    { $type: 'number' },
    { $type: 'string' },
    { $type: 'int' },
    { $type: 'array' },
    { $type: 'null' },
    { a: 2 },
    { $not: { $eq: 2 } },
    { $not: { $gt: 0 } },
    /^a/,
    { $in: [/^a/, 1] },
    { $elemMatch: { $gt: 0, $lt: 3 } },
    { $all: [2, 3] },
    [],
    [1],
    { $gt: 'A' },
    { $ne: 'a' },
    'a',
    { $gte: new Date(1) },
  ]
  for (let mode = 0; mode < 5; mode++) {
    const c = local.collection('stress' + mode)
    const a = mode === 3 ? 'z.x' : mode === 4 ? 'z.0.x' : 'x'
    const docs = Array.from({ length: 70 }, (_, i) => {
      const x = values[i % values.length]
      const row = { _id: i, y: i % 5, g: i % 3 }
      if (mode < 2) {
        if (x !== undefined) row.x = x
      }
      if (mode === 2 && x !== undefined)
        row.x = [[], [x], [x, 2], [x, null], [x, [1, 2]], x][Math.floor(i / values.length) % 6]
      if (mode >= 3)
        row.z = [[{ x }, { x: 2 }], [], [{ x }, {}], [{ x }], [{ x }, 1]][
          Math.floor(i / values.length)
        ]
      return row
    })
    await c.insertMany(docs)
    const opts = mode === 1 ? { collation: { locale: 'en', strength: 2 } } : {}
    await c.createIndex({ [a]: mode % 2 ? 1 : -1, y: 1, g: -1 }, opts)
    await c.createIndex({ g: 1 })
    const reference = dbs[0].collection('stress' + mode)
    if (mode === 4) {
      await reference.insertMany(docs, { ignoreUndefined: true })
      await reference.createIndex({ [a]: -1, y: 1, g: -1 })
      await reference.createIndex({ g: 1 })
    }
    for (const [i, clause] of clauses.entries()) {
      for (const v of [
        0,
        1,
        { $gte: 2 },
        { $lte: 1 },
        { $in: [1, 2] },
        { $ne: 2 },
        { $mod: [2, 0] },
        { $exists: true },
      ]) {
        for (const filter of [
          { [a]: clause, y: v },
          { [a]: clause, g: v },
          { $or: [{ [a]: clause }, { g: v }] },
          { $and: [{ [a]: clause }, { [a]: v }] },
        ]) {
          const natural = { ...opts, hint: { $natural: 1 } }
          const full = (await c.find(filter, natural).toArray()).length
          const page = { ...opts, skip: i % 5, limit: 4 }
          let expected = full,
            paged = Math.min(4, Math.max(0, full - page.skip))
          if (
            mode === 4 &&
            (clause === null ||
              clause?.$eq === null ||
              clause?.$gte === null ||
              clause?.$in?.includes(null))
          ) {
            // Pagination can change the winning index. Compare each operation
            // with a fresh reference plan and check the full scan separately.
            await c.planCacheClear()
            await dbs[0].command({ planCacheClear: reference.collectionName })
            assert.equal(await c.count(filter, natural), full)
            assert.equal(await c.countDocuments(filter, { ...page, ...natural }), paged)
            expected = (await dbs[0].command({ count: reference.collectionName, query: filter })).n
            paged = await reference.countDocuments(filter, page)
          }
          const n = await c.count(filter, opts)
          const m = await c.countDocuments(filter, page)
          if (n !== expected || m !== paged) {
            if (failed++ < 14)
              console.log('mismatch', mode, JSON.stringify(filter), n, expected, m, paged)
          }
          checked++
        }
      }
    }
  }
  console.log(
    checked,
    'indexed and paginated counts compared with full scans and reference plans,',
    failed,
    'differences',
  )
  assert.equal(failed, 0)
}
