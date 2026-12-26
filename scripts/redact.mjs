import assert from 'node:assert/strict'
import { MongoClient } from 'mongodb'
import { MongoDB, Double } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'
const oracle = await reference({ replicaSet: true }),
  server = await startServer({ database: 'policies' })
const client = new MongoClient(server.uri),
  local = MongoDB.memory({ databaseName: 'policies' })
const dbs = [oracle.client.db('policies'), local, client.db()]
let checked = 0,
  failed = 0,
  rows = 0,
  errors = 0
function equal(a, b) {
  if (Array.isArray(a) !== Array.isArray(b)) return false
  if (a instanceof Double) a = Number(a)
  if (b instanceof Double) b = Number(b)
  if (typeof a === 'number' && typeof b === 'number') return Math.abs(a - b) < 1e-12
  if (!a || !b || typeof a !== 'object' || typeof b !== 'object') return a === b
  return (
    Object.keys(a).length === Object.keys(b).length &&
    Object.keys(a).every((k) => Object.hasOwn(b, k) && equal(a[k], b[k]))
  )
}
async function compare(label, run) {
  const results = []
  for (const db of dbs) {
    try {
      results.push(await run(db))
    } catch (error) {
      const code = error.writeErrors?.[0]?.code ?? error.code
      if (typeof code !== 'number') throw error
      results.push({ error: code })
    }
  }
  checked++
  const expected = results[0]
  if (expected?.error) errors++
  if (Array.isArray(expected)) rows += expected.length
  for (const [i, value] of results.slice(1).entries())
    if (!equal(expected, value)) {
      const idx =
        Array.isArray(value) && Array.isArray(expected)
          ? value.findIndex((x, i) => !equal(x, expected[i]))
          : -1
      if (failed++ < 85)
        console.error(
          JSON.stringify([
            i ? 'driver' : 'embedded',
            label,
            idx,
            idx < 0 ? expected : expected[idx],
            idx < 0 ? value : value[idx],
          ]).slice(0, 580),
        )
    }
}
const agg = (pipeline, options = {}, name = 'docs') =>
  compare([pipeline, options, name], (db) =>
    db
      .collection(name)
      .aggregate(pipeline, { batchSize: 2, ...options })
      .toArray(),
  )
const policy = { $cond: [{ $eq: ['$access', 'hidden'] }, '$$PRUNE', '$$DESCEND'] }
const redact = { $redact: policy }
const input = [
  {
    _id: 1,
    access: 'public',
    a: { access: 'hidden', x: 2 },
    b: { access: 'public', nested: { access: 'hidden' } },
    xs: [
      {},
      null,
      1,
      'a',
      false,
      [],
      [{ access: 'hidden' }],
      [{ access: 'public' }, { access: 'hidden' }],
    ],
  },
  { _id: 2, access: 'hidden', xs: [{ access: 'public' }] },
  {
    _id: 3,
    access: 'open',
    xs: [{ access: 'hidden' }, { access: 'HIDDEN' }, [{ access: 'open' }]],
  },
  { _id: 4, access: 'public', a: { b: { c: { d: { access: 'hidden' } } } } },
  { _id: 5, access: 'HIDDEN', empty: {}, xs: [] },
  { _id: 6, action: 'keep', xs: [{ action: 'prune' }] },
  { _id: 7, action: 'descend', xs: [{ action: 'prune' }, { action: 'keep' }] },
]
const timeFields = { a: { $type: '$$NOW' }, b: { $type: '$$CLUSTER_TIME' }, roles: '$$USER_ROLES' }
try {
  for (const db of dbs) {
    await db.collection('docs').insertMany(structuredClone(input))
    await db.createCollection('visible', {
      viewOn: 'docs',
      pipeline: [redact, { $set: { stamp: '$$CLUSTER_TIME', at: '$$NOW' } }],
    })
    await db.collection('docs').createIndex({ access: 'text' })
  }
  const comparisons = [
    '$access',
    '$$CURRENT.access',
    '$$ROOT.access',
    { $getField: 'access' },
    { $getField: { input: '$$ROOT', field: 'access' } },
  ]
  for (const field of comparisons)
    for (const action of ['$$KEEP', '$$DESCEND', '$$PRUNE'])
      for (const otherwise of ['$$KEEP', '$$DESCEND', '$$PRUNE']) {
        const stage = { $redact: { $cond: [{ $eq: [field, 'hidden'] }, action, otherwise] } }
        await agg([stage])
        await agg([stage], { collation: { locale: 'en', strength: 1 } })
      }
  for (const decision of [
    '$$KEEP',
    '$$PRUNE',
    '$$DESCEND',
    '$$missing',
    '$$ROOT',
    '$$CURRENT',
    '$bad',
    '$action',
    null,
    3,
    {},
    [],
    false,
    'keep',
    'prune',
    'descend',
    'KEEP',
    'Prune',
    'pRúne',
    { $literal: '$$KEEP' },
    { $concat: ['ke', 'ep'] },
    { $divide: [1, 0] },
    { $unknown: 1 },
    { $cond: [false, '$$no', '$$KEEP'] },
    { $cond: [{ $eq: ['$$KEEP', 'keep'] }, '$$DESCEND', '$$PRUNE'] },
    {
      $switch: {
        branches: [
          { case: { $eq: ['$access', 'hidden'] }, then: '$$PRUNE' },
          { case: { $eq: ['$access', 'open'] }, then: '$$KEEP' },
        ],
        default: '$$DESCEND',
      },
    },
  ]) {
    await agg([{ $redact: decision }], { collation: { locale: 'en', strength: 1 } })
    await agg([{ $match: { _id: 0 } }, { $redact: decision }])
  }
  await agg([{ $match: { _id: { $gte: 6 } } }, { $redact: '$action' }])
  await agg([redact, { $skip: 1 }, { $limit: 2 }, { $count: 'seen' }])
  await agg([redact, { $match: { 'a.x': { $exists: false } } }, { $sort: { _id: 1 } }])
  await agg([redact, { $project: { root: '$$ROOT', current: '$$CURRENT' } }], {
    let: { CURRENT: { access: 'hidden' } },
  })
  await agg([
    {
      $redact: {
        $let: {
          vars: { CURRENT: { n: 1 } },
          in: { $cond: [{ $eq: ['$n', 1] }, '$$KEEP', '$$PRUNE'] },
        },
      },
    },
  ])
  await agg([{ $facet: { clean: [redact], original: [], hidden: [{ $redact: '$$PRUNE' }] } }])
  await agg([
    { $limit: 2 },
    {
      $lookup: {
        from: 'docs',
        as: 'matches',
        let: { level: '$access' },
        pipeline: [
          { $redact: { $cond: [{ $eq: ['$access', '$$level'] }, '$$PRUNE', '$$DESCEND'] } },
          { $sort: { _id: 1 } },
        ],
      },
    },
  ])
  await agg([
    { $limit: 1 },
    { $unionWith: { coll: 'docs', pipeline: [redact] } },
    { $sort: { _id: 1 } },
  ])
  await agg([
    { $match: { $text: { $search: 'public' } } },
    redact,
    { $project: { score: { $meta: 'textScore' } } },
    { $sort: { _id: 1 } },
  ])
  const score = { $meta: 'textScore' }
  for (const prefix of [
    [],
    [{ $set: { s: score } }],
    [{ $sort: { rank: score } }],
    [{ $project: { s: score, a: 1 } }],
    [{ $set: { s: 1 } }],
  ])
    for (const decision of [
      '$$KEEP',
      policy,
      { $cond: [{ $gt: [score, 0] }, '$$KEEP', '$$PRUNE'] },
    ]) {
      await agg([
        { $match: { $text: { $search: 'public' } } },
        ...prefix,
        { $redact: decision },
        { $project: { s: 1, rank: score } },
        { $sort: { _id: 1 } },
      ])
    }
  await agg(
    [
      {
        $project: {
          same: { $and: [{ $eq: ['$stamp', '$$CLUSTER_TIME'] }, { $eq: ['$at', '$$NOW'] }] },
          xs: 1,
        },
      },
    ],
    {},
    'visible',
  )
  await agg([
    { $set: { start: '$$CLUSTER_TIME', now: '$$NOW' } },
    redact,
    {
      $project: {
        ...timeFields,
        consistent: { $and: [{ $eq: ['$start', '$$CLUSTER_TIME'] }, { $eq: ['$now', '$$NOW'] }] },
      },
    },
  ])
  for (const name of [
    'KEEP',
    'DESCEND',
    'PRUNE',
    'SEARCH_META',
    'USER_ROLES',
    'NOW',
    'CLUSTER_TIME',
    'REMOVE',
    'ROOT',
    'CURRENT',
    'missing',
  ]) {
    const field = '$$' + name
    await agg([redact, { $project: { v: { $type: field } } }])
    await compare(['find', name], (db) =>
      db
        .collection('docs')
        .find({}, { projection: { v: { $type: field } } })
        .toArray(),
    )
    await agg([{ $project: { type: { $type: '$$value' } } }], { let: { value: field } })
  }
  for (const name of [
    'CURRENT',
    'ROOT',
    'KEEP',
    'PRUNE',
    'REMOVE',
    'NOW',
    'CLUSTER_TIME',
    'JS_SCOPE',
    'IS_MR',
    'USER_ROLES',
    '_x',
    '',
    'x.y',
    '1',
    'ø',
    '中文',
    'constructor',
    'toString',
  ])
    await agg([{ $limit: 1 }], { let: { [name]: 2 } })
  for (const value of [
    '$access',
    '$$CURRENT.access',
    '$$ROOT.access',
    '$$missing',
    '$$REMOVE',
    { $literal: '$access' },
    { $const: { x: '$access' } },
    { $getField: 'access' },
    { $getField: { input: { access: 1 }, field: 'access' } },
    ...[
      null,
      42,
      'unknown',
      'geoNearDistance',
      'geoNearPoint',
      'textScore',
      'recordId',
      'indexKey',
      'sortKey',
      'searchScore',
      'searchHighlights',
      'searchScoreDetails',
      'timeseriesBucketMinTime',
      'timeseriesBucketMaxTime',
      'randVal',
      'vectorSearchScore',
      'searchSequenceToken',
      'score',
      'scoreDetails',
    ].map(($meta) => ({ $meta })),
    { $cond: [false, '$x', 1] },
    { $cond: [false, '$$NOW', 1] },
    { $let: { vars: { CURRENT: { a: 1 } }, in: '$a' } },
    { $map: { input: [11], as: 'CURRENT', in: '$$CURRENT' } },
    { $reduce: { input: [1, 2], initialValue: 0, in: { $add: ['$$value', '$$this'] } } },
  ]) {
    await agg([{ $project: { v: '$$value' } }], { let: { value } })
  }
  for (const bindings of [
    { CURRENT: { p: 1 }, v: '$p' },
    { v: '$$later', later: 3 },
    { a: 7, v: '$$a' },
    { é: 4, v: '$$é' },
  ])
    await agg([{ $project: { v: '$$v' } }], { let: bindings })
  for (const field of [
    '$$NOW',
    '$$CLUSTER_TIME',
    '$$USER_ROLES',
    '$$SEARCH_META',
    '$$ROOT',
    '$$CURRENT',
    '$$missing',
    '$access',
  ])
    await compare(['write', field], async (db) => {
      const c = db.collection('docs')
      await c.updateOne({ _id: 1 }, [{ $set: { kind: { $type: '$$v' } } }], { let: { v: field } })
      return c.findOne({ _id: 1 }, { projection: { kind: 1 } })
    })
  await compare('output', async (db) => {
    await db
      .collection('docs')
      .aggregate([redact, { $out: 'output' }])
      .toArray()
    return db.collection('output').find().sort({ _id: 1 }).toArray()
  })
  for (const [index, decision] of [
    policy,
    '$$KEEP',
    '$$DESCEND',
    '$$PRUNE',
    3,
    '$$missing',
  ].entries())
    await compare(['stream', decision], async (db) => {
      const c = db.collection('docs')
      const stages = [{ $redact: decision }, { $project: { fullDocument: 1, operationType: 1 } }]
      const stream =
        db === local
          ? c.watch(stages)
          : c.aggregate([{ $changeStream: {} }, ...stages], { maxAwaitTimeMS: 150 })
      try {
        await stream.tryNext()
        await c.insertOne({ _id: index + 20, x: { access: 'hidden' }, y: 9 })
        const event = await stream.tryNext()
        return event
          ? { operationType: event.operationType, fullDocument: event.fullDocument }
          : null
      } finally {
        await stream.close()
      }
    })
  console.log({ checked, errors, rows, failed })
  assert.equal(failed, 0)
} finally {
  await client.close()
  await server.close()
  await local.close()
  await oracle.close()
}
