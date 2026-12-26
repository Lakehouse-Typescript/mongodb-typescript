import assert from 'node:assert/strict'
import { MongoClient } from 'mongodb'
import {
  Decimal128,
  Double,
  Long,
  ObjectId,
  EJSON,
  serialize as encode,
  deserialize as decode,
} from 'bson'
import { MongoDB, serialize, deserialize } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'

const { client, close } = await reference()
const embedded = MongoDB.memory()
const server = await startServer()
const driver = new MongoClient(server.uri, { promoteLongs: false, serverSelectionTimeoutMS: 10000 })
const dbs = [client.db('graph'), embedded, driver.db()]
const local = (value) =>
  deserialize(encode({ value }), { promoteLongs: false, preserveDoubles: 'integral' }).value
let passed = 0,
  failed = 0,
  errors = 0,
  rowsChecked = 0
async function fixture(name, rows) {
  await Promise.all(
    dbs.map((db) => db.collection(name).insertMany(db === embedded ? local(rows) : rows)),
  )
}
const graph = {
  from: 'nodes',
  startWith: '$start',
  connectToField: '_id',
  connectFromField: 'links',
  as: 'hits',
  depthField: 'd',
}
async function compare(pipeline, options = {}, source = 'starts') {
  const outcomes = await Promise.all(
    dbs.map(async (db) => {
      try {
        let rows = await db
          .collection(source)
          .aggregate(
            db === embedded ? local(pipeline) : pipeline,
            db === embedded ? local(options) : options,
          )
          .toArray()
        if (db === embedded) rows = decode(serialize({ rows }), { promoteLongs: false }).rows
        const output = EJSON.serialize(rows, { relaxed: false })
        // The order of a raw graph result is unspecified. Explicit $sortArray
        // output is checked in its returned order under a different field name.
        for (const row of output) {
          if (Array.isArray(row.hits))
            row.hits.sort((a, b) =>
              JSON.stringify(a._id).localeCompare(JSON.stringify(b._id), 'en', {
                sensitivity: 'variant',
              }),
            )
        }
        return output
      } catch (error) {
        if (!Number.isInteger(error.code)) throw error
        return { error: error.code }
      }
    }),
  )
  try {
    assert.deepEqual(outcomes[1], outcomes[0])
    assert.deepEqual(outcomes[2], outcomes[0])
    passed++
    if (outcomes[0].error) errors++
    else rowsChecked += outcomes[0].length
  } catch (e) {
    failed++
    if (failed <= 10)
      console.error(
        EJSON.stringify({ source, pipeline, options }).slice(0, 750),
        e.message.slice(0, 550),
      )
  }
}
const join = (spec, opts, source) => compare([{ $graphLookup: spec }], opts, source)
const sort = (arg, opts) =>
  compare([{ $limit: 1 }, { $project: { ordered: { $sortArray: arg } } }], opts)
try {
  const oid = new ObjectId('6456a155a4015a55c1a70001')
  const nodes = [
    { _id: 1, k: 'A', links: [2, 3, 2], active: true },
    { _id: 2, k: 'B', links: [4, 1], active: false },
    { _id: 3, k: ['a', 'b'], links: [4, 5], active: true },
    { _id: 4, k: 'a', links: 6, active: true },
    { _id: 5, k: null, links: 5 },
    { _id: 6, k: [null, 'B'], links: [] },
    { _id: 7, k: [1, 2], links: [null] },
    { _id: 8, k: [[1]], links: [[2, 3]] },
    { _id: 9, k: { id: 1 }, links: 1 },
    { _id: 10, k: /^A/, links: oid },
    { _id: 11, links: [{ id: [2, 3] }, { id: 4 }, {}] },
    { _id: 12, k: [], links: [{ id: 1 }, { id: null }] },
    { _id: 'ABC', k: 'foo', links: 'abc' },
    { _id: 'abc', k: 'FOO', links: 'ABC' },
    { _id: oid, k: oid, links: Long.fromNumber(2) },
    { _id: { z: 1 }, k: Decimal128.fromString('2.00'), links: 9 },
  ]
  await fixture('nodes', nodes)
  const starts = [
    1,
    2,
    3,
    4,
    5,
    6,
    7,
    8,
    9,
    10,
    11,
    12,
    'ABC',
    'a',
    'b',
    'foo',
    'other',
    oid,
    { z: 1 },
    null,
    [],
    [1, 4, 3],
    [[1]],
    [[2, 3]],
    /^A/,
    /^b/i,
    undefined,
  ]
  await fixture(
    'starts',
    starts.map((start, _id) => (start === undefined ? { _id } : { _id, start })),
  )
  await fixture('one', [{ _id: 0, start: 1 }])
  await Promise.all(
    dbs.map((db) =>
      db.createCollection('active', { viewOn: 'nodes', pipeline: [{ $match: { active: true } }] }),
    ),
  )
  await Promise.all(
    dbs.map((db) =>
      db.createCollection('noid', { viewOn: 'nodes', pipeline: [{ $project: { _id: 0, k: 1 } }] }),
    ),
  )
  for (const connectToField of ['_id', 'k', 'links.id', 'links.0', 'links.0.id']) {
    for (const connectFromField of [
      'links',
      'links.id',
      'links.0',
      'links.0.id',
      'k',
      '_id',
      'none',
    ]) {
      for (const opts of [{}, { collation: { locale: 'en', strength: 1 } }]) {
        for (const maxDepth of [0, 1, 3, Long.MAX_VALUE])
          await join({ ...graph, connectToField, connectFromField, maxDepth }, opts)
      }
    }
  }
  for (const restrictSearchWithMatch of [
    { active: true },
    { active: { $ne: false } },
    { k: { $exists: true } },
    { k: null },
    { $or: [{ _id: 3 }, { active: true }] },
    { $expr: { $gt: ['$_id', 2] } },
    { k: '$start' },
  ])
    await join({ ...graph, restrictSearchWithMatch })
  for (const depthField of ['links', 'meta.rank', 'k.score', 'links.rank', 'd', 'd.n']) {
    await join({ ...graph, depthField })
  }
  for (const startWith of [
    null,
    '$missing',
    '$$ROOT.start',
    '$$seed',
    { $literal: [1, 6] },
    { $ifNull: ['$start', 4] },
    { $cond: [{ $eq: ['$start', 1] }, [1, 4], 3] },
  ])
    await join({ ...graph, startWith }, { let: { seed: 3 } })
  await join({ ...graph, from: 'active' })
  await join({ ...graph, from: 'noid', connectToField: 'k' })
  await join({ ...graph, from: 'missing' })
  const { depthField, ...plain } = graph
  await join(plain)
  for (const as of ['path.data', 'start.output', 'hits', '_id']) {
    await compare([
      { $graphLookup: { ...graph, as } },
      {
        $project: {
          _id: 0,
          ordered: { $sortArray: { input: '$' + as, sortBy: { d: 1, _id: 1 } } },
        },
      },
    ])
  }
  for (const spec of [null, [], 1, 'abc', {}, { ...graph, unknown: 1 }])
    await join(spec, {}, 'empty')
  for (const field of Object.keys(graph)) {
    const spec = { ...graph }
    delete spec[field]
    await join(spec, {}, 'empty')
    for (const value of [1, {}, null, '', '$k', 'a.', 'a..b', 'a.$b', '.a'])
      await join({ ...graph, [field]: value }, {}, 'one')
  }
  for (const maxDepth of [
    -1,
    -0.1,
    1.2,
    NaN,
    Infinity,
    null,
    '1',
    {},
    new Double(2),
    Decimal128.fromString('1.0'),
    Long.MAX_VALUE,
  ])
    await join({ ...graph, maxDepth }, {}, 'one')
  for (const restrictSearchWithMatch of [
    null,
    4,
    [],
    { x: { $zzz: 5 } },
    { $nonsense: 3 },
    { $text: { $search: 'word' } },
  ])
    await join({ ...graph, restrictSearchWithMatch }, {}, 'empty')
  for (const startWith of ['$', '$x.', '$a.$x', '$$b', '$$', '$$ROOT.missing', { $foo: 'hi' }])
    await join({ ...graph, startWith }, {}, 'one')
  for (const arg of [
    null,
    [],
    {},
    { input: '$n' },
    { sortBy: 1 },
    { input: 1, sortBy: 1 },
    { input: [], sortBy: 1, x: 1 },
  ])
    await sort(arg)
  for (const sortBy of [
    2,
    {},
    [],
    null,
    true,
    { a: 0 },
    { a: 'x' },
    { 'a.': 1 },
    { '': 1 },
    { 'a..b': 1 },
    1,
    -1,
    { a: 1 },
    { a: -1, b: 1 },
    { 'a.b': 1 },
    { 'a.0.b': 1 },
    { $literal: 1 },
  ]) {
    for (const input of [
      null,
      '$missing',
      [],
      [2, 1, 5, 3],
      ['a', 'B', 'X', 'y'],
      [{ a: 4 }, { a: [3, 1] }, { a: [1, 2] }, { a: 2 }, 'abc', null, { a: null }, { a: [] }],
      [{ a: [{ b: 1 }] }, { a: [{ b: 2 }] }, { a: [{ b: 0 }] }, { a: [{ b: -1 }] }],
    ])
      await sort({ input, sortBy })
  }
  await sort(
    { input: ['a', 'B', 'X', 'y'], sortBy: 1 },
    { collation: { locale: 'en', strength: 1 } },
  )
  let seed = 23995
  const random = () => ((seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0) >>> 8) % 200
  await fixture(
    'network',
    Array.from({ length: 200 }, (_, i) => ({
      _id: i,
      links: [random(), random(), random()],
      zone: i % 5,
    })),
  )
  for (const maxDepth of [0, 1, 2, 3, 4, 5, 20])
    for (const restrictSearchWithMatch of [{}, { zone: { $ne: 3 } }, { zone: { $lt: 3 } }])
      await compare([
        { $limit: 6 },
        { $graphLookup: { ...graph, from: 'network', maxDepth, restrictSearchWithMatch } },
        { $project: { ordered: { $sortArray: { input: '$hits', sortBy: { d: 1, _id: 1 } } } } },
      ])
  console.log({ passed, failed, errors, rowsChecked })
  const count = 20000
  const chain = embedded.collection('chain')
  await chain.insertMany(
    Array.from({ length: count }, (_, i) => ({ _id: i, links: (i + 1) % count })),
  )
  const stats = await embedded
    .aggregate([
      { $documents: [{ start: 0 }] },
      { $graphLookup: { ...graph, from: 'chain' } },
      { $project: { size: { $size: '$hits' }, maxDepth: { $max: '$hits.d' } } },
    ])
    .next()
  assert.equal(stats.size, count)
  assert.equal(Number(stats.maxDepth), count - 1)
  console.log(count, 'nodes in one cycle reached exactly once')
  if (failed) process.exitCode = 1
} finally {
  await driver.close()
  await server.close()
  await embedded.close()
  await close()
}
