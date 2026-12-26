import assert from 'node:assert/strict'
import { MongoDB, Long, Double, BSONRegExp, MinKey, MaxKey, Decimal128 } from '../dist/index.js'

const db = MongoDB.memory()
const clustered = process.argv.includes('--clustered')
// MongoDB's numeric index keys follow only the specified array position.
// Compute the extra key constraint from the fixture itself, independently
// of the engine's path traversal, key generation, and query planner.
function expectedIds(rows, ids, key, sparse, filter) {
  const path = Object.keys(key).find((k) => /^a\.\d/.test(k))
  if (!path || sparse || !Object.hasOwn(filter, Object.keys(key)[0])) return ids
  const clause = filter[path]
  if (
    clause !== null &&
    clause?.$eq !== null &&
    clause?.$gte !== null &&
    clause?.$lte !== null &&
    !clause?.$in?.includes(null)
  )
    return ids
  const [, slot, field] = path.split('.')
  return ids.filter((id) => {
    const { a } = rows[id]
    if (!Array.isArray(a)) return true
    const selected = field ? a[slot]?.[field] : a[slot]
    const keys = field && Array.isArray(selected) ? selected : [selected]
    return keys.some((value) => value == null || clause?.$in?.includes(value))
  })
}

async function indexedCollection(name) {
  if (!clustered) return db.collection(name)
  return db.createCollection(name, {
    clusteredIndex: { key: { _id: 1 }, unique: true, name: 'pk' },
  })
}
try {
  const docs = [
    {},
    ...[
      null,
      [],
      {},
      1,
      [1],
      [[1]],
      [[[1]]],
      [null],
      { x: 1 },
      { x: [], y: 2 },
      { x: [1, 2], y: 3 },
      [{}, 1],
      [{ x: 1 }, { x: 2, y: 1 }],
      [
        { x: 1, y: 3 },
        { x: 2, y: 1 },
      ],
      [
        { x: null, y: 2 },
        { x: 3, y: [1, 2] },
      ],
      [
        { x: [], y: 1 },
        { x: 2, y: [3] },
      ],
      [
        { x: [1, 2], y: 3 },
        { x: 3, y: null },
      ],
      [{ x: [[1, 2]] }],
      [{ x: [{ v: 1 }, { v: 2 }] }, { x: [{ v: 3 }] }],
      [[{ x: 1, y: 2 }]],
      [{ x: null }],
      { x: [[]] },
    ].map((a) => ({ a })),
  ].map((d, _id) => ({ _id, ...d }))
  const conditions = [
    0,
    1,
    2,
    3,
    null,
    { $eq: null },
    { $exists: true },
    { $ne: null },
    { $gt: 1 },
    { $lt: 2 },
    { $lte: null },
    { $gte: null },
    { $lt: 3, $gte: 2 },
    { $gt: 2, $lt: 2 },
    { $in: [1, 2] },
    { $in: [null, 3] },
    { $eq: null, $exists: true },
    { $elemMatch: { $eq: 1 } },
    { $elemMatch: { $elemMatch: { $eq: 1 } } },
  ]
  const queries = []
  for (const x of conditions) {
    for (const y of conditions.slice(0, 9))
      queries.push(
        { a: { $elemMatch: { x, y } } },
        { 'a.x': x, 'a.y': y },
        { $and: [{ a: { $elemMatch: { x } } }, { a: { $elemMatch: { y } } }] },
      )
    for (const p of ['a', 'a.x', 'a.y', 'a.x.v', 'a.0.x', 'a.0', 'a.1.x']) queries.push({ [p]: x })
  }
  const scan = db.collection('scan')
  await scan.insertMany(docs)
  const read = async (c, f) => (await c.find(f).toArray()).map((r) => r._id).sort((a, b) => a - b)
  const expected = await Promise.all(queries.map((f) => read(scan, f)))
  let total = 0
  for (const [i, spec] of [
    { a: 1 },
    { 'a.x': 1 },
    { 'a.x': -1, 'a.y': 1 },
    { 'a.x.v': 1 },
    { 'a.0': 1 },
    { 'a.0.x': 1 },
    { 'a.1.x': 1 },
  ].entries()) {
    for (const sparse of [false, true]) {
      const c = await indexedCollection('k' + i + sparse)
      await c.insertMany(docs)
      await c.createIndex(spec, { sparse })
      for (const [j, filter] of queries.entries()) {
        assert.deepEqual(
          await read(c, filter),
          expectedIds(docs, expected[j], spec, sparse, filter),
          JSON.stringify({ spec, sparse, filter }),
        )
        total++
      }
    }
  }
  const points = [
    ...conditions,
    '2',
    /abc/,
    { $type: 'number' },
    { $type: 'int' },
    { $gt: null },
    { $gte: 0, $lt: 3 },
  ]
  const partials = [
    0,
    1,
    null,
    { $gte: 1 },
    { $lt: 2 },
    { $in: [null, 1] },
    { $exists: true },
    { $type: 'int' },
    { $gt: 0, $lte: 2 },
    { $type: 'number' },
  ]
  for (const [i, required] of partials.entries()) {
    const c = await indexedCollection('partial' + i)
    await c.insertMany(docs.map((d) => ({ ...d, k: 1 })))
    await c.createIndex({ k: 1 }, { partialFilterExpression: { 'a.x': required } })
    await c.createIndex({ 'a.y': 1 })
    for (const clause of points) {
      const part = { k: 1, 'a.x': clause }
      for (const extra of [null, 1, 2, { $gte: 2 }, { $in: [null, 1] }]) {
        for (const f of [
          ...(extra === null ? [part] : []),
          { $or: [part, { 'a.y': extra }] },
          { $and: [{ k: 1 }, { $or: [{ 'a.x': clause }, { 'a.y': extra }] }] },
        ]) {
          const natural = (await c.find(f).hint({ $natural: 1 }).toArray()).map((d) => d._id)
          assert.deepEqual(await read(c, f), natural, JSON.stringify({ required, f }))
          total++
        }
      }
    }
  }
  const atoms = [
    null,
    1,
    2,
    3,
    4,
    'a',
    'b',
    '7',
    'cat',
    'ab',
    -2,
    0,
    new Double(1),
    Long.ONE,
    Decimal128.fromString('3'),
    new Date(0),
    true,
    {},
    new BSONRegExp('a'),
    new MinKey(),
    new MaxKey(),
  ]
  const all = [
    ...atoms,
    [],
    [1, 2],
    [1, null],
    [[1]],
    ['cat', 'b'],
    [{ x: 2 }, {}],
    [{ x: 1 }, { x: 3 }],
    [{ x: null }],
    [{ x: [] }],
    [{ x: 2 }, 3],
    [[{ x: 2 }]],
    { x: 2 },
    { x: 'cat' },
    [1, 3, [2]],
    [null],
    [[2], [null]],
    ['5', [-2]],
  ]
  const mixed = [{}, ...all.map((a) => ({ a }))].map((d, _id) => ({
    _id,
    b: _id % 3,
    d: _id % 5,
    ...d,
  }))
  const predicates = [
    { $exists: true },
    { $exists: false },
    { $mod: [2, 0] },
    { $regex: 'a' },
    /b/,
    { $ne: null },
    { $nin: [1, null] },
    { $nin: [2, 'a'] },
    { $nin: [null, 'cat', 3, 1] },
    { $not: { $in: [null, 1] } },
    { $type: 'array' },
    { $type: 'number' },
    { $type: 'double' },
    { $type: 'null' },
    { $type: 'string' },
    { $type: 'int' },
    { $type: 10 },
    { $type: 2 },
    { $type: ['string', 'int'] },
    { $gt: 1, $lt: 4 },
    { $in: [null, 1] },
    { $in: [0, 1, 3, 'b'] },
    { $gte: 1, $lte: 4 },
    { $gt: new MinKey() },
    { $lt: new MaxKey() },
    ...atoms.flatMap((v) => [{ $gt: v }, { $lt: v }, { $gte: v }, { $lte: v }, { $ne: v }, v]),
  ]
  for (const path of ['a', 'a.x', 'a.0', 'a.0.x']) {
    for (const dir of [1, -1])
      for (const sparse of [true, false])
        for (const prefix of [true, false]) {
          const c = await indexedCollection('mixed' + total)
          await c.insertMany(mixed)
          const key = prefix ? { b: -dir, [path]: dir, d: 1 } : { [path]: dir, b: -dir, d: 1 }
          await c.createIndex(key, { name: 'idx', sparse })
          for (const v of predicates)
            for (const more of [
              {},
              { b: { $in: [1, 0] }, d: { $gte: 2 } },
              { b: 1 },
              { b: { $gt: 0 }, d: 3 },
            ]) {
              const f = { [path]: v, ...more }
              const get = async (hint) =>
                (await c.find(f, { hint }).toArray()).map((r) => r._id).sort((a, b) => a - b)
              const actual = await get(),
                expected = await get({ $natural: 1 })
              total++
              assert.deepEqual(
                actual,
                expectedIds(mixed, expected, key, sparse, f),
                JSON.stringify({ key, sparse, f }),
              )
            }
        }
  }

  // Compare ordered unions with an independent document sort and a unique
  // tie-breaker. The two compound indexes traverse opposite directions.
  for (const array of [false, true]) {
    const c = await indexedCollection('ordered' + array)
    await c.insertMany(
      Array.from({ length: 91 }, (_, i) => ({
        _id: i,
        ...(i % 10 ? { a: array ? [i % 3, (i + 1) % 5] : i % 4 } : {}),
        b: i % 7,
        s: [null, -1, 2, 'beta', 'alpha', 0, { x: 2 }, true][i % 8],
        z: i % 3,
      })),
    )
    await c.createIndex({ a: 1, s: -1, _id: 1 })
    await c.createIndex({ b: -1, s: 1, _id: -1 })
    const options = [
      1,
      { $in: [1, 0, 2] },
      { $in: [null, 2, 3] },
      { $in: [0, 1, 2, 5] },
      { $in: [7, 8] },
      { $in: [1, 2], $gt: 1 },
    ]
    for (const a of options)
      for (const b of options) {
        for (const f of [
          { a },
          { a, s: { $ne: 2 } },
          { a, z: 1 },
          { $or: [{ b }, { a }] },
          {
            $or: [
              { a, z: 2 },
              { b, z: 1 },
            ],
          },
          { $or: [{ a, z: 0 }, { b }] },
          { $or: [{ a }, { a: { $in: [0, 1, 2] } }] },
          { $and: [{ $or: [{ a }, { b }] }, { z: 2 }] },
          { $or: [{ a }, { $or: [{ b }, { a: 0, z: 1 }] }] },
          { $and: [{ $or: [{ a }, { b }] }, { $or: [{ a: 2 }, { b: 1 }] }] },
        ])
          for (const dir of [1, -1])
            for (const page of [{}, { skip: 5, limit: 4 }]) {
              const opts = { sort: { s: dir, _id: -dir }, ...page }
              const expected = await c.find(f, { ...opts, hint: { $natural: 1 } }).toArray()
              const actual = await c.find(f, opts).toArray()
              assert.deepEqual(
                actual.map((d) => d._id),
                expected.map((d) => d._id),
                JSON.stringify({ array, f, opts }),
              )
              total++
            }
      }
  }

  console.log(total, 'query results matched full scans with positional key constraints')
} finally {
  await db.close()
}
