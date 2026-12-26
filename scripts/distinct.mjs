import assert from 'node:assert/strict'
import { BSON, MongoClient, Decimal128, Long, Double } from 'mongodb'
import { MongoDB, serialize, deserialize } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'

const oracle = await reference()
const server = await startServer({ database: 'distinct_test' })
const client = new MongoClient(server.uri)
const local = MongoDB.memory()
const dbs = [oracle.client.db('distinct_test'), local, client.db()]
const base = Array.from({ length: 120 }, (_, i) => ({
  _id: i,
  g: i % 4,
  x: Math.floor(i / 4) % 5,
  n: i % 3,
  t: 'row' + i,
}))
let name,
  checked = 0,
  failed = 0,
  scans = 0,
  errors = 0
async function setup(label, index, docs = base, settings = {}) {
  name = label
  const input = docs.map((row, _id) => ({ _id, ...row }))
  for (const db of dbs) {
    const c = db.collection(name)
    await c.insertMany(
      db === local
        ? deserialize(BSON.serialize({ input }), {
            promoteLongs: false,
            preserveDoubles: 'integral',
          }).input
        : input,
    )
    if (Array.isArray(index)) {
      for (const [i, spec] of index.entries())
        await c.createIndex(spec, { name: 'k' + i, ...settings })
    } else if (index) await c.createIndex(index, { name: 'k', ...settings })
  }
}
async function read(db, key, query, options) {
  try {
    const c = db.collection(name)
    const command = { distinct: name, key, query, ...options }
    const values =
      db === local
        ? await c.distinct(key, query, options)
        : (await db.command(command, { promoteValues: false })).values
    const exp =
      db === local
        ? await c.explainDistinct(key, query, options)
        : await db.command({ explain: command, verbosity: 'executionStats' })
    const stats = exp.executionStats ?? exp
    const path = []
    let node = exp.queryPlanner?.winningPlan ?? exp
    while (node) {
      path.push(node.stage)
      if (!node.inputStage) break
      node = node.inputStage
    }
    const bytes = Buffer.from(db === local ? serialize({ values }) : BSON.serialize({ values }))
    return {
      bytes,
      values,
      undefineds: values.map((x, i) => (x === undefined ? i : -1)).filter((i) => i >= 0),
      path,
      projection: exp.queryPlanner?.winningPlan.transformBy,
      definition:
        node.stage === 'DISTINCT_SCAN'
          ? [
              node.keyPattern,
              node.isMultiKey,
              node.isUnique,
              node.isSparse,
              node.isPartial,
              node.indexVersion,
              node.direction,
            ]
          : undefined,
      stage: node.stage,
      index: node.indexName,
      keys: stats.totalKeysExamined ?? 0,
      docs: stats.totalDocsExamined,
      n: stats.nReturned,
    }
  } catch (e) {
    if (e.code == null) throw e
    return { error: Number(e.code) }
  }
}
async function check(key, query = {}, options = {}) {
  const [ref, ...actual] = await Promise.all(dbs.map((db) => read(db, key, query, options)))
  if (ref.stage === 'DISTINCT_SCAN') scans++
  if (ref.error) errors++
  for (const [i, v] of actual.entries()) {
    checked++
    try {
      if (ref.error || v.error) assert.deepEqual(v, ref)
      else {
        assert(ref.bytes.equals(v.bytes))
        for (const k of ['undefineds', 'stage', 'index', 'keys', 'docs', 'n', 'definition'])
          assert.deepEqual(v[k], ref[k])
        if (i === 1) {
          assert.deepEqual(v.path, ref.path)
          assert.deepEqual(v.projection, ref.projection)
        }
      }
    } catch {
      failed++
      const compact = (r) =>
        r.error ?? [
          r.path.join('>'),
          r.index,
          r.definition,
          r.projection,
          r.keys,
          r.docs,
          r.n,
          r.undefineds,
          r.values.slice(0, 8),
        ]
      if (failed < 15 || process.env.DISTINCT_DETAILS)
        console.log(JSON.stringify([name, i, key, query, options, compact(ref), compact(v)]))
    }
  }
}
try {
  for (const [i, spec] of [
    null,
    { x: 1 },
    { x: -1, n: 1 },
    { g: 1, x: -1 },
    { g: 1, x: -1, n: 1 },
    { g: 1, n: 1, x: -1 },
    { x: 1, g: 1 },
    { g: 1 },
  ].entries()) {
    await setup('base' + i, spec)
    for (const f of [
      {},
      { x: 2 },
      { x: { $in: [1, 3] } },
      { x: { $gt: 1 } },
      { x: { $ne: 2 } },
      { g: 1 },
      { g: { $in: [0, 2] } },
      { g: { $gte: 2 } },
      { g: 1, x: { $gt: 1 } },
      { g: 1, n: 1 },
      { g: 1, x: 3, n: 1 },
      { x: 2, n: 0 },
      { n: 1 },
      { t: 'row3' },
      { x: { $in: [0, 1, 2] } },
      { x: { $in: [-2, -1, 1, 2, 3, 7] } },
      { x: { $gt: 9 } },
      { x: { $lt: -3 } },
      { x: { $lte: 3 } },
      { x: { $nin: [3, 2] } },
      { x: { $mod: [2, 0] } },
      { x: { $type: 'number' } },
      { x: { $exists: false } },
      { x: { $exists: true } },
      { x: { $ne: null } },
      { x: { $in: [] } },
      { x: { $in: [null, 1] } },
      { x: { $not: { $eq: 1 } } },
      { $or: [{ x: 1 }, { x: 3 }] },
      { g: 1, x: { $in: [1, 2] } },
      { g: { $in: [1, 2] } },
      { g: { $gt: 0 }, x: { $gt: 1 } },
      { x: { $gte: 0 }, g: 3 },
    ])
      await check('x', f)
    await check('_id')
    await check('x', {}, { hint: { $natural: 1 } })
    if (spec)
      for (const query of [{}, { g: 1 }, { x: 1 }, { n: 1 }]) await check('x', query, { hint: 'k' })
  }
  const sets = {
    missing: [{ x: 3 }, {}, {}, { x: 4 }, { x: 4 }],
    empty: [{}, { x: [] }, { x: [1, 2] }, { x: [2, 3] }, { x: [3, 4] }],
    arrays: [{ x: [1, 2] }, { x: [2, 3] }, { x: [3, 4] }, { x: [1, 2, 3, 4] }, { x: 1 }],
    nested: [{ x: [1, 2] }, { x: [[3, 4], 5] }, { x: [[]] }, { x: [[6]] }, { x: [[1, 2]] }],
    dotted: [
      { x: [{ a: 1 }, { a: 2 }] },
      { x: [{ a: 2 }, { a: 3 }] },
      { x: [{ a: [3, 4] }, { a: 5 }] },
      { x: [{ b: 6 }] },
      {},
    ],
    scalar: [{ x: { a: 1 } }, { x: { a: 2 } }, { x: { a: 3 } }, { x: { b: 2 } }, { x: { a: 1 } }],
    numeric: [
      Long.ONE,
      1,
      new Double(1),
      Decimal128.fromString('1.0'),
      Long.fromNumber(2),
      new Double(3),
      4,
    ].map((x) => ({ x })),
  }
  for (const [label, docs] of Object.entries(sets)) {
    const path = ['scalar', 'dotted'].includes(label) ? 'x.a' : 'x'
    for (const [i, index] of [null, { [path]: 1 }, { g: 1, [path]: 1 }].entries()) {
      await setup(
        label + i,
        index,
        docs.map((d, g) => ({ ...d, g: g % 2 })),
      )
      for (const q of [
        {},
        { g: 0 },
        { [path]: 2 },
        { [path]: { $gt: 1 } },
        { [path]: { $in: [1, 3] } },
        { [path]: null },
        { [path]: { $exists: true } },
      ])
        await check(path, q)
    }
  }
  await setup('paths', null, [
    { x: [[{ a: 1 }], [{ a: 2 }]] },
    { x: [{ a: [1, 2] }, { a: [2, 3] }] },
    {
      x: [
        [1, 2],
        [3, 4],
      ],
    },
    { x: [{ 0: 'zero', a: 4 }] },
    { x: [{ a: [[1], [2]] }] },
  ])
  for (const key of [
    'x',
    'x.a',
    'x.0',
    'x.0.a',
    'x.a.0',
    'x.1',
    'x.0.0',
    '',
    null,
    5,
    '$x',
    'a.',
    'a..b',
    'a.$',
    'a.\0b',
  ])
    await check(key)
  for (const query of [1, [], null]) await check('x', query)
  for (const hint of ['missing', 1, { x: 1 }]) await check('x', {}, { hint })
  for (const [i, settings] of [
    { sparse: true },
    { partialFilterExpression: { x: { $gte: 1 } } },
    { hidden: true },
  ].entries()) {
    await setup(
      'special' + i,
      { x: 1 },
      [{}, { x: 0 }, { x: 1 }, { x: 1 }, { x: 2 }, { x: 3 }],
      settings,
    )
    for (const query of [{}, { x: 1 }, { x: { $gte: 2 } }, { x: { $exists: true } }, { x: null }])
      await check('x', query)
    await check('x', {}, { hint: 'k' })
  }
  const collation = { locale: 'en', strength: 2 }
  for (const [i, index] of [{ x: 1 }, { g: 1, x: 1 }].entries()) {
    await setup(
      'collated' + i,
      index,
      ['A', 'a', 'B', 'b', 'B', 'a', 'Ab'].map((x, i) => ({ x, g: i % 2 })),
      { collation },
    )
    for (const q of [{}, { x: 'A' }, { x: { $gt: 'a' } }, { g: 1 }, { g: { $gte: 0 } }])
      await check('x', q, { collation })
    await check('x')
  }
  for (const [i, index] of [
    [
      { x: 1, g: 1 },
      { g: 1, x: 1 },
    ],
    [
      { g: 1, x: 1 },
      { x: 1, g: 1 },
    ],
    [{ x: 1, g: 1 }, { x: 1 }],
    [
      { g: 1, n: 1, x: 1 },
      { g: 1, x: 1 },
    ],
  ].entries()) {
    await setup('competing' + i, index)
    for (const f of [
      {},
      { x: 1, g: 1 },
      { x: { $gt: 1 }, g: 2 },
      { x: 1, g: { $gt: 1 } },
      { x: 1 },
      { g: 1 },
    ])
      await check('x', f)
  }
  for (const [i, index] of [
    { x: 1, g: 1 },
    { g: 1, x: 1 },
    { g: 1, n: -1, x: 1 },
  ].entries()) {
    await setup('compound' + i, index)
    for (const query of [
      { g: { $in: [1, 2] }, x: 2 },
      { g: { $in: [0, 2] }, x: { $in: [1, 3] } },
      { g: { $lte: 1 }, x: { $gt: 1 } },
      { x: { $gte: 0 }, g: { $in: [1, 2] } },
      { x: { $in: [0, 2] }, g: { $in: [1, 3] } },
      { x: { $gt: 1 }, g: 1 },
      { x: { $gt: 1, $lt: 3 }, g: 3 },
      { x: { $ne: 2 }, g: 3 },
    ])
      await check('x', query)
  }
  await setup('position', { 'x.0': 1 }, [
    { x: [1, 2] },
    { x: [1, 3] },
    { x: [2, 3] },
    { x: [5, 6] },
    {},
  ])
  for (const f of [{}, { 'x.0': 1 }, { 'x.0': { $gte: 1 } }]) await check('x.0', f)
  for (const key of ['x.0.', 'a.0.$bad', 'a.$.b', 'a.$', 'a.1.$b', 'x.0..a']) await check(key)
  await setup('idfield', { '_id.v': 1 }, [
    { _id: { v: 1, p: 2 } },
    { _id: { v: 2 } },
    { _id: {} },
    { _id: 4 },
  ])
  for (const [k, q] of [
    ['_id.v', {}],
    ['_id.v', { '_id.v': 1 }],
    ['_id', {}],
    ['_id', { _id: 4 }],
    ['_id', { _id: { $gt: 0 } }],
  ])
    await check(k, q)
  for (const direction of [1, -1]) {
    await setup(
      'strings' + direction,
      { x: direction },
      ['', '0', 'a', 'ab', 'ba', 'bb', 'c', 'd', null, true, 3].map((x) => ({ x })),
    )
    for (const x of [
      /^a/,
      /^a.*/,
      /^b/i,
      /c/,
      /^zz/,
      { $regex: '^b' },
      { $type: 2 },
      { $type: 'string' },
      { $type: 'number' },
      { $type: 1 },
      { $type: 'null' },
      { $type: 10 },
    ])
      await check('x', { x })
    await check('x', {}, { hint: {} })
  }
  // Exercise both the incremental value limit and the final wire reply
  // boundary. Keep these large fixtures in the opt-in reference suite.
  const cap = 16 * 1024 * 1024 - 4096
  for (const [difference, code] of [
    [8, 17217],
    [46, 31299],
    [47, 0],
  ]) {
    const label = 'large' + difference
    for (const db of dbs) {
      const c = db.collection(label)
      await c.insertOne({ _id: 1, x: 'x'.repeat(cap - difference) })
      if (code) await assert.rejects(c.distinct('x'), { code })
      else assert.equal((await c.distinct('x'))[0].length, cap - difference)
      await c.drop()
    }
  }
  name = 'missingCollection'
  await check('x')
  await check('x', {}, { hint: 'missing' })
  // Mix value types, range directions and non-adjacent index constraints.
  const db = local
  const cases = [
    0,
    1,
    2,
    4,
    { $in: [-1, 1, 3] },
    { $in: [0, 2, 4, 6] },
    { $in: [1, 2, 'a'] },
    { $gt: 1 },
    { $lt: 2 },
    { $gt: 0, $lt: 4 },
    { $gte: 1, $lte: 2 },
    { $lt: 'b' },
    { $gte: 'a' },
    { $ne: 2 },
    { $ne: null },
    { $nin: [0, 1, 'a'] },
    { $not: { $eq: 1 } },
    { $type: 'number' },
    /^a/,
  ]
  const atoms = [0, 1, 2, 3, 4, 'a', 'ab', 'b', 'c', true, false, null]
  let count = 0
  for (const [i, spec] of [
    { g: 1, x: 1, n: -1 },
    { g: -1, x: 1, n: 1 },
    { g: -1, x: -1, n: 1 },
    { x: -1, g: 1, n: -1 },
    { x: 1, n: -1, g: 1 },
    { n: 1, g: -1, x: 1 },
  ].entries()) {
    const c = db.collection('mixedScan' + i)
    await c.insertMany(
      Array.from({ length: 110 }, (_, id) => ({
        _id: id,
        g: atoms[id % 12],
        x: atoms[Math.floor(id / 6) % 12],
        n: id % 5,
      })),
    )
    await c.createIndex(spec)
    const fields = Object.keys(spec)
    for (const [a, u] of cases.entries())
      for (const [b, v] of cases.entries()) {
        for (const f of [
          { [fields[0]]: u, [fields[2]]: v },
          { [fields[0]]: u, [fields[1]]: v, [fields[2]]: cases[(a + b) % cases.length] },
        ]) {
          const field = fields[(a + 2 * b) % 3]
          const actual = await c.distinct(field, f)
          const expected = await c.distinct(field, f, { hint: { $natural: 1 } })
          assert.deepEqual(actual, expected, JSON.stringify([spec, field, f, actual, expected]))
          count++
        }
      }
  }
  console.log(count, 'distinct results matched full scans')

  console.log({ checked, failed, scans, errors })
  assert.equal(failed, 0)
} finally {
  await client.close()
  await server.close()
  await local.close()
  await oracle.close()
}
