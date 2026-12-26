import assert from 'node:assert/strict'
import { MongoClient } from 'mongodb'
import { MongoDB } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'

const oracle = await reference()
const server = await startServer({ database: 'wildcard_test' })
const client = new MongoClient(server.uri)
const local = MongoDB.memory()
const dbs = [oracle.client.db('wildcard_test'), local, client.db()]
let checked = 0,
  failed = 0,
  errors = 0,
  scans = 0
function verify(label, expected, a, b) {
  checked++
  if (expected.code) errors++
  if (expected.stage === 'IXSCAN') scans++
  try {
    assert.deepEqual(a, expected)
    assert.deepEqual(b, expected)
  } catch {
    if (++failed <= 6 || process.env.WILDCARD_DETAILS)
      console.log(JSON.stringify([label, expected, a, b]))
  }
}
async function run(label, op) {
  const rows = await Promise.all(
    dbs.map(async (db) => {
      try {
        return await op(db)
      } catch (e) {
        if (!Number.isInteger(e.code)) throw e
        return { code: e.code }
      }
    }),
  )
  verify(label, ...rows)
}
const docs = [
  { x: 1 },
  { x: 2 },
  { x: null },
  {},
  { x: [] },
  { x: [1, 2, 1] },
  { x: [1, { a: 2 }] },
  { x: {} },
  { x: { a: 1, b: 2 } },
  { x: [{ a: 1 }, { a: 2 }] },
  {
    x: [
      [1, 2],
      [2, 3],
    ],
  },
  { x: 'str' },
].map((doc, i) => ({ _id: i, ...doc, g: i % 2, n: i + 30 }))
const scalar = [
  { x: 1 },
  { x: 2 },
  { x: null },
  {},
  { x: { a: 1, b: 2 } },
  { x: { a: 2, b: 1 } },
  { x: {} },
  { x: 'q' },
  { x: 'xyz' },
  { x: 1 },
].map((d, i) => ({ _id: i, ...d, g: i % 2, n: i + 30 }))
async function setup(name, key, options = {}, input = docs) {
  await run([name, 'create'], async (db) => {
    const c = db.collection(name)
    if (input.length) await c.insertMany(input.map((d, i) => ({ _id: i, ...d })))
    await c.createIndex(key, { name: 'wc', ...options })
    const result = db === local ? await c.validate() : await db.command({ validate: name })
    const info = (await c.indexes()).find((i) => i.name === 'wc')
    return {
      key: info.key,
      projection: info.wildcardProjection,
      valid: result.valid,
      keys: Number(result.keysPerIndex.wc),
    }
  })
}
async function query(name, filter, options = {}) {
  await run([name, filter, options], async (db) => {
    const c = db.collection(name)
    const e = await c.find(filter, options).explain('executionStats')
    let p = e.queryPlanner?.winningPlan ?? e
    p = p.queryPlan ?? p
    while (p.inputStage) p = p.inputStage
    const st = e.executionStats ?? e
    const rows = await c.find(filter, options).toArray()
    const { hint, collation } = options
    const settings = { ...(hint && { hint }), ...(collation && { collation }) }
    const count = await c.countDocuments(filter, settings)
    const legacy = await c.count(filter, settings)
    return {
      rows,
      stage: p.stage,
      key: p.keyPattern,
      multi: p.multiKeyPaths,
      bounds: p.indexBounds,
      direction: p.direction,
      keys: Number(st.totalKeysExamined),
      docs: Number(st.totalDocsExamined),
      n: Number(count),
      legacy: Number(legacy),
    }
  })
}
async function testQueries() {
  const filters = [
    {},
    { g: 1 },
    { x: 1 },
    { x: 2 },
    { x: null },
    { x: { $in: [1, null] } },
    { x: { $in: [1, 2] } },
    { x: { $gt: 1 } },
    { x: { $ne: 1 } },
    { x: { $ne: null } },
    { x: { $exists: true } },
    { x: { $exists: false } },
    { x: { $type: 'number' } },
    { x: { $type: 'array' } },
    { x: { $type: 'object' } },
    { x: { $type: 'null' } },
    { x: { $elemMatch: { $gte: 1, $lt: 3 } } },
    { x: [] },
    { x: [1, 2] },
    { x: { $in: [1, []] } },
    { x: {} },
    { x: { a: 1, b: 2 } },
    { 'x.a': 1 },
    { 'x.a': { $exists: true } },
    { 'x.0': 1 },
    { 'x.0.a': 1 },
    { 'x.0.0': 1 },
    { x: { $elemMatch: { a: 1 } } },
    { x: 1, g: 1 },
    { g: { $gte: 0 }, x: 1 },
    { g: { $lt: 1 }, x: 2 },
    { g: 0, 'x.a': 1 },
    { n: 31 },
    { other: 2 },
    { $or: [{ x: 1 }, { 'x.a': 2 }] },
  ]
  for (const [i, [key, o]] of [
    [{ '$**': 1 }],
    [{ 'x.$**': -1 }],
    [{ g: 1, 'x.$**': 1, n: -1 }],
    [{ '$**': 1 }, { wildcardProjection: { x: 1 } }],
    [{ g: 1, '$**': 1 }, { wildcardProjection: { g: 0 } }],
  ].entries()) {
    const name = 'arrays' + i
    await setup(name, key, o)
    for (const f of filters) {
      await query(name, f)
      await query(name, f, { hint: 'wc' })
    }
  }
  for (const [i, [key, o]] of [
    [{ '$**': 1 }],
    [{ 'x.$**': 1 }],
    [{ g: 1, 'x.$**': 1 }],
    [{ '$**': -1 }, { wildcardProjection: { x: 1 } }],
  ].entries()) {
    const name = 'scalar' + i
    await setup(name, key, o, scalar)
    for (const f of [
      { x: 1 },
      { x: null },
      { x: { $ne: null } },
      { x: { $exists: true } },
      { x: { $gte: 1 } },
      { 'x.a': 1 },
      { x: { $type: 'object' } },
      { x: { $type: 'string' } },
      { x: { $regex: '^x' } },
      { x: { $in: [1, 2] } },
      { x: { $gt: 0, $lt: 2 } },
      { x: { $mod: [2, 1] } },
      { g: 0 },
      { g: 0, x: null },
      { g: 0, x: 1 },
      { g: 0, 'x.a': 1 },
      { g: null },
      { x: { $in: [{}] } },
      { x: { $type: 'null' } },
    ]) {
      for (const opts of [{}, { projection: { _id: 0, x: 1 } }, { sort: { x: -1 } }])
        await query(name, f, opts)
    }
  }
}
async function testCreation() {
  const base = { '$**': 1 }
  const cases = [
    { unique: true },
    { unique: false },
    { sparse: true },
    { sparse: false },
    { hidden: true },
    { expireAfterSeconds: 60 },
    { partialFilterExpression: { x: 1 } },
    { collation: { locale: 'en', strength: 2 } },
    { wildcardProjection: {} },
    { wildcardProjection: null },
    { wildcardProjection: 2 },
    { wildcardProjection: { x: 1, g: 0 } },
    { wildcardProjection: { x: 1, _id: 1 } },
    { wildcardProjection: { _id: 0 } },
    { wildcardProjection: { _id: 1 } },
    { wildcardProjection: { x: 1, 'x.y': 1 } },
    { wildcardProjection: { x: { a: 1 } } },
    { wildcardProjection: { x: '$g' } },
    { wildcardProjection: { x: 2 } },
    { wildcardProjection: { 'x.$**': 1 } },
    { wildcardProjection: { 'x.': 1 } },
  ].map((o) => [base, o])
  for (const key of [
    { 'x.$**': 1 },
    { '$**': 1, g: 1 },
    { g: 1, '$**': 1 },
    { g: 1, 'x.$**': 1 },
    { x: 1, 'x.$**': 1 },
    { 'x.a': 1, 'x.$**': 1 },
    { 'x.$**': 1, 'g.$**': 1 },
    { '$**': 'hashed' },
    { 'x.$**': 'hashed' },
    { 'x.$**': 1, g: 'hashed' },
    { '$**.x': 1 },
    { 'x.$**.y': 1 },
    { 'x.$foo': 1 },
    { $foo: 1 },
    { 'x.$**': 1, '$**': 1 },
    { 'x.$**': -1 },
    { x: 1 },
  ])
    for (const options of [{}, { wildcardProjection: { x: 1 } }, { wildcardProjection: { g: 0 } }])
      cases.push([key, options])
  for (const [i, [key, options]] of cases.entries())
    await setup('config' + i, key, options, [{ x: 1, g: 1 }])
  for (const [i, d] of [
    { g: [1], x: 1 },
    { x: [1], g: 1 },
    { x: 1 },
    {},
    { g: 1 },
    { g: null },
    { x: {} },
    { x: null },
    { g: [], x: [] },
    { g: 1, x: [] },
    { x: [{}, {}] },
    { x: { d: [], y: 2 } },
    { x: [{ d: 1 }, { d: 2 }] },
  ].entries())
    await setup('fields' + i, { g: 1, 'x.$**': 1 }, {}, [d])
}
async function stress() {
  const input = docs.concat(
    [
      { x: [[], [1], [{ a: 1 }]] },
      { x: [[{ a: 1 }]] },
      { x: { 'a.b': 2 } },
      { x: { a: [] } },
      { x: { a: [1, 2], tags: [null, 'x'] } },
      { x: { a: { b: 1 } } },
      { x: [{ a: [1, { b: 2 }] }, { a: null }] },
      { x: [{ a: [] }, {}, { a: [1] }] },
      { x: { a: 1 } },
      { x: { a: null } },
      { x: [{ a: { b: 1 } }, { b: null }] },
      { x: { 0: { a: 1 } } },
      { x: [{ 0: { a: 1 } }] },
      { x: [{ 0: [1, 2] }, 2] },
      { x: [1, [1, 2], 3] },
      { x: [[1, 2], [2]] },
      { x: [[]] },
      { x: [{ k: 0 }] },
      { x: ['xy', 'z'] },
      { x: [null] },
      { x: { tags: ['x', 'X'] } },
      { g: 1 },
      {},
      { x: 'xyz' },
    ].map((d, i) => ({ _id: i + docs.length, ...(i % 3 && { g: i % 2 }), ...d })),
  )
  const filters = [
    { x: { $elemMatch: { a: 1 } } },
    { x: { $elemMatch: { a: { $gte: 1, $lte: 2 } } } },
    { x: { $elemMatch: { $eq: 1 } } },
    { x: { $elemMatch: { $in: [1, 2] } } },
    { x: { $elemMatch: { $exists: true } } },
    { $or: [{ x: 1 }, { 'x.a': 2 }] },
    { $or: [{ x: 1 }, { x: null }] },
    { $and: [{ x: { $gt: 1 } }, { x: { $lt: 2 } }] },
  ]
  for (const field of [
    'x',
    'x.a',
    'x.0',
    'x.0.a',
    'x.1',
    'x.0.0',
    'x.0.1',
    'x.0.0.a',
    'x.tags',
    'x.a.b',
    'x.a.0',
    'x.0.a.0',
    'g',
    'absent',
  ]) {
    for (const value of [
      1,
      2,
      null,
      [],
      {},
      [1],
      { a: 1 },
      /^x/,
      { $in: [1, 2] },
      { $in: [1, []] },
      { $in: [null, 2] },
      { $in: [{}] },
      { $nin: [1, 2] },
      { $exists: true },
      { $exists: false },
      { $ne: null },
      { $ne: 1 },
      { $type: 'null' },
      { $type: 'number' },
      { $type: 'object' },
      { $type: 'array' },
      { $type: ['object', 'int'] },
      { $gt: 0 },
      { $lt: 2 },
      { $gte: 1, $lte: 2 },
      { $mod: [2, 1] },
      { $eq: [] },
      { $eq: {} },
      { $elemMatch: { $gte: 1 } },
      { $size: 1 },
    ])
      filters.push({ [field]: value })
  }
  let checked = 0,
    failed = 0
  for (const [i, [key, options]] of [
    [{ '$**': 1 }],
    [{ 'x.$**': -1 }],
    [{ '$**': 1 }, { wildcardProjection: { 'x.a': 0 } }],
    [{ '$**': 1 }, { wildcardProjection: { 'x.a': 1 } }],
    [{ 'x.a.$**': 1 }],
    [{ g: 1, 'x.$**': 1 }],
    [{ g: 1, '$**': -1 }, { wildcardProjection: { g: 0, 'x.a': 0 } }],
  ].entries()) {
    const c = local.collection('stress' + i)
    await c.insertMany(input)
    await c.createIndex(key, options)
    for (const f of filters) {
      for (const prefix of i >= 5 ? [{ g: 0 }, { g: { $gte: 0 } }, { g: { $in: [0, 1] } }] : [{}]) {
        const filter = { ...prefix, ...f }
        const ids = async (cursor) =>
          (await cursor.toArray()).map((d) => d._id).sort((a, b) => a - b)
        const natural = await ids(c.find(filter).hint({ $natural: 1 }))
        const indexed = await ids(c.find(filter))
        const count = await c.countDocuments(filter)
        const legacy = await c.count(filter)
        checked++
        if (natural.join() != indexed.join() || natural.length !== count || count !== legacy) {
          if (++failed <= 100 || process.env.WILDCARD_DETAILS)
            console.log(JSON.stringify(['stress', i, filter, natural, indexed, count, legacy]))
        }
      }
    }
  }
  console.log({ checked, failed })
  assert.equal(failed, 0)
}
async function pages() {
  let checked = 0
  const rows = Array.from({ length: 90 }, (_, i) => ({
    _id: i,
    g: i,
    tenant: i % 2,
    rank: i % 5,
    x: { a: i, b: i % 7 === 0 ? [] : [i % 3, i % 5], c: i, z: i },
  }))
  for (const g of [-1, 1])
    for (const values of [-1, 1]) {
      const c = local.collection('pages_' + g + '_' + values)
      const key = { tenant: 1, g, 'x.$**': values, rank: -1 }
      await c.insertMany(rows)
      await c.createIndex(key)
      for (const range of [
        { $gte: 0 },
        { $lt: 90 },
        { $gt: 43 },
        { $lte: 54 },
        { $gte: 13, $lt: 71 },
        { $gt: 20, $lte: 72 },
        { $gte: 23, $lte: 23 },
        { $gt: 101 },
      ])
        for (const filter of [
          { 'x.a': 20 },
          { 'x.b': 1 },
          { 'x.b': [] },
          { 'x.b': { $in: [0, 2] } },
          { 'x.b': { $gt: 0, $lt: 3 } },
          { 'x.c': { $gte: 21 } },
          { 'x.b': 1, rank: 1 },
        ])
          for (const tenant of [0, { $in: [0, 1] }]) {
            const f = { tenant, g: range, ...filter }
            const full = await c.find(f).hint({ $natural: 1 }).sort({ g: 1 }).toArray()
            assert.equal(await c.countDocuments(f, { hint: key }), full.length, JSON.stringify(f))
            for (const order of [1, -1]) {
              const expected = order === 1 ? full : full.slice().reverse()
              for (const [skip, limit] of [
                [0, 0],
                [2, 4],
              ]) {
                const page = c.find(f).hint(key).sort({ g: order }).skip(skip).limit(limit)
                assert.deepEqual(
                  (await page.toArray()).map((d) => d._id),
                  expected.slice(skip, limit ? skip + limit : undefined).map((d) => d._id),
                  JSON.stringify({ key, f, order, skip, limit }),
                )
                checked++
              }
            }
          }
    }
  console.log(checked, 'compound wildcard pages matched full scans')
}
try {
  await testQueries()
  await testCreation()
  console.log({ checked, failed, errors, scans })
  assert.equal(failed, 0)
  await stress()
  await pages()
} finally {
  await client.close()
  await server.close()
  await local.close()
  await oracle.close()
}
