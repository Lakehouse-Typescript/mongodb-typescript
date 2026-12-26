import assert from 'node:assert/strict'
import { MongoClient, Binary, Decimal128, Long, ObjectId } from 'mongodb'
import { serialize, EJSON, deserialize as decode } from 'bson'
import { deserialize, MongoDB, serialize as encodeLocal } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'

const oracle = await reference()
const embedded = MongoDB.memory({ databaseName: 'budgets' })
const server = await startServer({ db: embedded, database: 'budgets' })
const local = new MongoClient(server.uri, { serverSelectionTimeoutMS: 3000 })
const admins = [oracle.client, local].map((c) => c.db('admin'))
const ref = oracle.client.db('budgets'),
  wire = local.db('budgets')
const push = 'internalQueryMaxPushBytes',
  add = 'internalQueryMaxAddToSetBytes',
  top = 'internalQueryTopNAccumulatorBytes',
  facet = 'internalQueryFacetMaxOutputDocSizeBytes',
  range = 'internalQueryMaxRangeBytes',
  map = 'internalQueryMaxMapReduceExpressionBytes',
  join = 'internalLookupStageIntermediateDocumentMaxSizeBytes'
const group = (op, arg) => ({ $group: { _id: null, a: { [op]: arg } } })
const asLocal = (value) =>
  deserialize(serialize({ value }), { promoteLongs: false, preserveDoubles: 'integral' }).value
let checked = 0,
  failed = 0,
  errors = 0
async function command(db, q) {
  try {
    return await db.command(q)
  } catch (e) {
    if (!e.code) throw e
    return { code: e.code, codeName: e.codeName }
  }
}
async function compare(cmd) {
  const [expected, actual] = await Promise.all(admins.map((db) => command(db, cmd)))
  assert.deepEqual(actual, expected, JSON.stringify(cmd))
  checked++
}
async function set(name, n) {
  await Promise.all(admins.map((db) => db.command({ setParameter: 1, [name]: n })))
}
async function check(name, n, stages, opts = {}, coll = 'items') {
  await set(name, n)
  async function run(db) {
    try {
      const rows = await db
        .collection(coll)
        .aggregate(db === embedded ? asLocal(stages) : stages, opts)
        .toArray()
      const output = EJSON.serialize(db === embedded ? decode(encodeLocal({ rows })).rows : rows, {
        relaxed: true,
      })
      // Sets are unordered. Recurse into branches and window outputs as well.
      function normalize(value) {
        if (!value || typeof value !== 'object') return
        if (
          stages.some(
            (s) =>
              s.$group?.a?.$addToSet ||
              s.$facet?.f?.[0]?.$group?.a?.$addToSet ||
              s.$setWindowFields?.output?.v?.$addToSet,
          )
        ) {
          for (const k of ['a', 'v']) if (Array.isArray(value[k])) value[k].sort()
        }
        for (const field of Object.values(value)) normalize(field)
      }
      normalize(output)
      return { rows: output }
    } catch (e) {
      if (!e.code) throw e
      return { code: e.code, ...(db !== embedded && { codeName: e.codeName }) }
    }
  }
  const [expected, api, driver] = await Promise.all([ref, embedded, wire].map(run))
  try {
    assert.deepEqual(driver, expected)
    assert.deepEqual(api, expected.code ? { code: expected.code } : expected)
  } catch {
    if (failed < 24)
      console.error(
        name,
        n,
        JSON.stringify(stages).slice(0, 115),
        ...[expected, api, driver].map((r) => JSON.stringify(r).slice(0, 165)),
      )
    failed++
  }
  if (expected.code) errors++
  checked++
}
async function boundary(name, min, stages, coll) {
  for (const n of [min - 1, min, min + 1])
    await check(name, n, stages, { allowDiskUse: n !== min + 1 }, coll)
  await set(name, 104857600)
}
async function insert(coll, rows) {
  await ref.collection(coll).insertMany(rows)
  await embedded.collection(coll).insertMany(rows.map(asLocal))
}
try {
  for (const name of [push, add, range, top, facet, map, join]) {
    await compare({ getParameter: 1, [name]: 1 })
    for (const value of [0, -1, '8', null, 2147483648, 104857600])
      await compare({ setParameter: 1, [name]: value })
  }
  const rows = Array.from({ length: 6 }, (_, i) => ({ _id: i, x: i }))
  await insert('items', rows)
  for (const [op, key] of [
    ['$push', push],
    ['$addToSet', add],
    ['$firstN', top],
    ['$lastN', top],
    ['$minN', top],
    ['$maxN', top],
    ['$topN', top],
    ['$bottomN', top],
    ['$top', top],
    ['$bottom', top],
  ]) {
    const ranked = op.includes('top') || op.includes('bottom')
    const a =
      key !== top
        ? '$x'
        : ranked
          ? { output: '$x', sortBy: { x: 1 }, ...(op.endsWith('N') && { n: 3 }) }
          : { input: '$x', n: 3 }
    for (const count of [1, 2, 3, 4, 6]) {
      const retained = key !== top ? count : Math.min(count, op.endsWith('N') ? 3 : 1)
      const base =
        key === push
          ? 72
          : key === add
            ? 96
            : ranked
              ? 496
              : op === '$firstN' || op === '$lastN'
                ? 152
                : 120
      const classic = base + retained * (ranked ? 64 : 16)
      await boundary(key, retained * (ranked ? 18 : 9) + 1, [{ $limit: count }, group(op, a)])
      await boundary(key, classic, [{ $limit: count }, { $facet: { f: [group(op, a)] } }])
      await boundary(key, classic, [
        { $limit: count },
        { $setWindowFields: { output: { v: { [op]: a } } } },
      ])
    }
  }
  const values = [
    1,
    null,
    true,
    new Date(0),
    new ObjectId(),
    Long.fromNumber(123),
    Decimal128.fromString('3.4'),
    '',
    'abc',
    '1234567',
    '12345678',
    '123456789012',
    '1234567890123',
    'é'.repeat(7),
    'x'.repeat(100),
    new Binary(Buffer.alloc(4)),
    new Binary(Buffer.alloc(40)),
    [],
    [1],
    [1, 2],
    ['x'.repeat(100)],
    {},
    { a: 1 },
    { a: 1, b: 2 },
    { a: 'x'.repeat(100) },
    { a: [1, 2] },
  ]
  const thresholds = [
    10, 10, 10, 10, 22, 10, 26, 10, 10, 10, 23, 27, 28, 29, 115, 19, 55, 15, 22, 29, 123, 15, 22,
    29, 123, 37,
  ]
  await insert(
    'types',
    values.map((x, i) => ({ _id: i, i, x })),
  )
  for (const [i, min] of thresholds.entries()) {
    for (const op of ['$push', '$addToSet', '$firstN']) {
      await boundary(
        op === '$push' ? push : op === '$addToSet' ? add : top,
        min,
        [{ $match: { i } }, group(op, op === '$firstN' ? { input: '$x', n: 1 } : '$x')],
        'types',
      )
    }
  }
  for (const [expr, min] of [
    [{ a: '$x' }, 92],
    [{ $literal: [] }, 34],
    [{ $literal: [1, 2] }, 52],
    [{ $literal: { a: 1, b: 2 } }, 102],
    ['$$ROOT', 31],
  ]) {
    await boundary(push, min, [{ $limit: 1 }, group('$push', expr)])
  }
  await boundary(add, 10, [group('$addToSet', 1)])
  await boundary(push, 88, [{ $match: { _id: 1 } }, group('$push', '$x')])
  await boundary(push, 19, [
    { $limit: 2 },
    { $bucket: { groupBy: '$x', boundaries: [0, 8], output: { a: { $push: '$x' } } } },
  ])
  await boundary(push, 176, [
    { $limit: 2 },
    { $bucketAuto: { groupBy: '$x', buckets: 1, output: { a: { $push: '$x' } } } },
  ])
  for (const [args, min] of [
    [[0, 0], 41],
    [[0, 10], 201],
    [[0, 10, 3], 89],
    [[5, 0], 25],
    [[5, 0, -2], 73],
  ]) {
    await boundary(range, min, [{ $project: { a: { $range: args } } }])
  }
  for (const [expr, min] of [
    [{ $map: { input: [1, 2, 3], in: '$$this' } }, 48],
    [{ $map: { input: [1, 2, 3], in: 'a'.repeat(100) } }, 420],
    [{ $reduce: { input: [1, 2, 3], initialValue: 0, in: { $add: ['$$value', '$$this'] } } }, 16],
    [
      {
        $reduce: {
          input: ['a'.repeat(100), 'b'.repeat(100)],
          initialValue: '',
          in: { $concat: ['$$value', '$$this'] },
        },
      },
      240,
    ],
  ]) {
    await boundary(map, min, [{ $project: { a: expr } }])
  }
  for (const [branches, min] of [
    [{ rows: [] }, 798],
    [{ a: [{ $limit: 1 }], b: [{ $limit: 2 }] }, 399],
    [{ a: [{ $count: 'n' }] }, 213],
    [{ a: [{ $project: { _id: 0, x: 1 } }] }, 744],
    [{ a: [{ $group: { _id: null, y: { $push: '$x' } } }] }, 381],
  ]) {
    await boundary(facet, min, [{ $facet: branches }])
  }
  await insert(
    'other',
    Array.from({ length: 3 }, (_, i) => ({ _id: i, x: 1, payload: 'x'.repeat(9 * 1024 * 1024) })),
  )
  for (const pipeline of [undefined, [], [{ $limit: 2 }], [{ $project: { x: 1 } }]]) {
    const stage = {
      $lookup: {
        from: 'other',
        localField: 'x',
        foreignField: 'x',
        as: 'out',
        ...(pipeline && { pipeline }),
      },
    }
    for (const unwind of [false, true])
      await check(join, 16793600, [
        { $match: { x: 1 } },
        stage,
        ...(unwind ? [{ $unwind: '$out' }] : []),
        { $project: { size: unwind ? 1 : { $size: '$out' } } },
      ])
  }
  console.log('Aggregation memory comparisons', { checked, errors, failed })
  assert.equal(failed, 0)
} finally {
  await local.close()
  await server.close()
  await embedded.close()
  await oracle.close()
}
