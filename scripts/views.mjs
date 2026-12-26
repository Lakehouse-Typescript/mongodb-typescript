import assert from 'node:assert/strict'
import { BSON, MongoClient } from 'mongodb'
import { MongoDB, serialize } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'

const oracle = await reference()
const server = await startServer()
const client = new MongoClient(server.uri, { promoteLongs: false })
const memory = MongoDB.memory()
const all = (fn) => Promise.all([oracle.client.db('views'), memory, client.db()].map(fn))
const m = { $match: { k: 1 } },
  s = { $sort: { n: -1 } },
  p = { $project: { _id: 0, k: 1, n: 1 } },
  lim = { $limit: 3 },
  sk = { $skip: 1 }
const definitions = [
  ['plain', []],
  ['filtered', [m]],
  ['small', [m, s, lim]],
  ['alias', [{ $set: { alias: '$k' } }]],
  ['included', [p]],
  ['projected', [p], 'filtered'],
  ['calculated', [{ $set: { ratio: { $divide: [1, '$v'] } } }]],
  ['other', [m, { $project: { n: 1, k: 1 } }]],
  ['grouped', [{ $group: { _id: '$k', rows: { $sum: 1 } } }]],
  ['missing', [], 'none'],
  ['multi', [{ $unwind: '$arr' }]],
  ['nested', [{ $match: { n: { $gte: 5 } } }], 'projected'],
  ['renamed', [{ $project: { rank: '$n', team: '$k', _id: 0 } }], 'filtered'],
]
const fixture = Array.from({ length: 30 }, (_, n) => ({
  _id: n,
  k: n % 3,
  n,
  v: n === 3 ? 0 : 1,
  arr: [n, n + 1],
}))
const agg = (aggregate, ...pipeline) => ({ aggregate, pipeline, cursor: {} })
let checked = 0,
  plans = 0,
  rows = 0,
  errors = 0,
  failed = 0
function inspect(r, db, planner) {
  const c = r.stages?.[0].$cursor ?? r
  const { winningPlan: w, namespace, optimizedPipeline } = c.queryPlanner
  assert.equal(namespace, db.databaseName + '.' + (namespace.endsWith('.none') ? 'none' : 'source'))
  const path = []
  for (let node = w.queryPlan ?? w; node; node = node.inputStage) {
    const { stage, indexName, limitAmount, skipAmount, transformBy } = node
    path.push([
      stage,
      indexName,
      limitAmount == null ? undefined : Number(limitAmount),
      skipAmount == null ? undefined : Number(skipAmount),
      transformBy,
    ])
  }
  const e = c.executionStats
  assert.equal(!e, planner)
  return {
    version: r.explainVersion,
    source: namespace.split('.').pop(),
    optimizedPipeline,
    path,
    counts: e && [Number(e.nReturned), Number(e.totalDocsExamined), Number(e.totalKeysExamined)],
    stages: r.stages?.map((s) => [
      Object.keys(s)[0],
      s.nReturned === undefined ? undefined : Number(s.nReturned),
    ]),
  }
}
async function access(db) {
  const c = db.collection('source')
  const used = await c.aggregate([{ $indexStats: {} }]).toArray()
  const stats = await c.aggregate([{ $collStats: { queryExecStats: {} } }]).next()
  return Object.fromEntries([
    ...used.map((i) => [i.name, Number(i.accesses.ops)]),
    ['scans', Number(stats.queryExecStats.collectionScans.total)],
  ])
}
async function compare(cmd, mode = 'plan') {
  checked++
  const name = cmd.find ?? cmd.aggregate ?? cmd.count ?? cmd.distinct
  const run = async (db) => {
    const out = {}
    const c = db.collection(name)
    const raw = { batchSize: 4, promoteValues: false }
    const before = mode === 'plan' ? await access(db) : null
    try {
      if (cmd.count)
        out.count =
          db === memory ? await c.count(cmd.query, cmd) : Number((await db.command(cmd)).n)
      else if (cmd.distinct)
        out.values = (await c.distinct(cmd.key, cmd.query, cmd)).sort((a, b) => a - b)
      else {
        const result = await (
          cmd.find
            ? c.find(cmd.filter, { ...raw, ...cmd })
            : c.aggregate(cmd.pipeline, {
                ...raw,
                collation: cmd.collation,
                let: cmd.let,
                hint: cmd.hint,
              })
        ).toArray()
        out.rows = result.map((row) =>
          Buffer.from(db === memory ? serialize(row) : BSON.serialize(row)).toString('hex'),
        )
        if (name === 'grouped' && !cmd.sort) out.rows.sort()
      }
      if (before) {
        const after = await access(db)
        out.access = Object.fromEntries(Object.keys(before).map((k) => [k, after[k] - before[k]]))
      }
    } catch (e) {
      if (!e.code) throw e
      out.error = Number(e.code)
    }
    if (mode === 'plan' && db !== memory)
      for (const verbosity of ['queryPlanner', 'executionStats']) {
        try {
          out[verbosity] = inspect(
            await db.command({ explain: cmd, verbosity }),
            db,
            verbosity === 'queryPlanner',
          )
        } catch (e) {
          if (typeof e.code !== 'number') throw e
          out[verbosity] = e.code
        }
      }
    return out
  }
  try {
    const [expected, embedded, driver] = await all(run)
    const { queryPlanner, executionStats, ...read } = expected
    assert.deepEqual(embedded, read)
    assert.deepEqual(driver, expected)
    if (queryPlanner && executionStats) plans += 2
    if (read.error) errors++
    rows += read.rows?.length ?? 0
  } catch (e) {
    failed++
    if (failed <= 40) console.log(checked, JSON.stringify(cmd), e.message.slice(0, 1050))
  }
}
let batches = 0
async function changeBetweenBatches(db, find, action, aggregate) {
  const source = db.collection('source')
  const options = (await db.listCollections({ name: find }).next()).options
  const command = aggregate
    ? { aggregate: find, pipeline: [m], cursor: { batchSize: 1 } }
    : { find, filter: m.$match, batchSize: 1 }
  const first = (await db.command(command, { promoteLongs: false })).cursor
  assert.equal(first.ns, db.databaseName + '.' + find)
  try {
    if (action === 'insert') await source.insertOne({ _id: 999, k: 1, n: 27.5, arr: [2, 3] })
    else if (action === 'drop') await source.dropIndex('k_1_n_-1')
    else await db.command({ collMod: find, viewOn: 'source', pipeline: [{ $match: { k: -1 } }] })
    try {
      const next = (
        await db.command(
          { getMore: first.id, collection: find, batchSize: 100 },
          { promoteLongs: false },
        )
      ).cursor
      return [...first.firstBatch, ...next.nextBatch]
    } catch (e) {
      if (!e.code) throw e
      return e.code
    }
  } finally {
    if (action === 'insert') await source.deleteOne({ _id: 999 })
    else if (action === 'drop') await source.createIndex({ k: 1, n: -1 })
    else
      await db.command({ collMod: find, viewOn: options.viewOn, pipeline: options.pipeline ?? [] })
  }
}
try {
  await all(async (db) => {
    const base = db.collection('source')
    await base.insertMany(fixture)
    await base.createIndex({ k: 1, n: -1 })
    await base.createIndex({ n: 1 })
    for (const [name, pipeline, viewOn = 'source'] of definitions)
      await db.createCollection(name, { viewOn, pipeline })
  })
  for (const [find] of definitions) {
    const filter = find === 'alias' ? { alias: 1 } : find === 'renamed' ? { team: 1 } : { k: 1 }
    for (const cmd of [
      { find, filter },
      { find, filter, sort: { n: -1 }, skip: 1, limit: 2, projection: p.$project },
      agg(find, { $match: filter }, s, sk, lim, p),
      agg(find, { $match: filter }),
    ])
      await compare(cmd)
  }
  for (const keys of [
    [0, 2],
    [0, 1],
    [-1, 0, 2, 4],
    [1, 3],
    [0, 1, 2],
  ]) {
    await compare({ find: 'grouped', filter: { _id: { $in: keys } } })
    await compare(agg('grouped', { $match: { _id: { $in: keys } } }))
  }
  for (const find of ['filtered', 'plain', 'calculated', 'small', 'alias', 'projected', 'multi'])
    for (const q of [
      {},
      { filter: { _id: 7 } },
      { filter: { n: 4 } },
      { limit: 2 },
      { sort: { n: 1 }, skip: 2, limit: 3 },
      { projection: { _id: 0, n: 1 } },
      { filter: { k: 1 }, hint: 'n_1' },
      { skip: 1, limit: 2 },
      { filter: { k: 1 }, projection: { n: 1, _id: 0 } },
      { filter: { n: { $gte: 3 } }, limit: 2 },
      { filter: { k: 1 }, sort: { n: 1 }, limit: 4 },
    ])
      await compare({ find, ...q })
  for (const name of [
    'plain',
    'filtered',
    'small',
    'projected',
    'multi',
    'alias',
    'grouped',
    'missing',
  ]) {
    for (const key of ['k', 'arr', 'unknown'])
      await compare({ distinct: name, key, query: { k: 1 } })
    for (const cmd of [
      { count: name, query: { k: 1 }, skip: 1, limit: 2 },
      { count: name, query: { k: 1 } },
      { count: name },
      agg(name, { $count: 'total' }),
      agg(name, { $group: { _id: 1, n: { $sum: 1 } } }),
    ])
      await compare(cmd)
  }
  for (const q of [
    { hint: 'missing' },
    { projection: { 'arr.$': 1 }, filter: { arr: 1 } },
    { projection: { arr: { $slice: 1 } } },
    { projection: { arr: { $elemMatch: { $gt: 0 } } } },
    { projection: { rid: { $meta: 'recordId' } } },
    { projection: { a: { $literal: 1 } } },
    { sort: { $natural: -1 } },
    { hint: { $natural: -1 } },
    { collation: { locale: 'en' } },
    { returnKey: true },
    { showRecordId: true },
    { min: { k: 1 } },
    { filter: { $text: { $search: 'aaa' } } },
    { filter: { $expr: { $eq: ['$k', '$$x'] } }, let: { x: 1 } },
  ])
    await compare({ find: 'plain', ...q })
  for (const find of ['plain', 'filtered', 'small', 'projected', 'multi', 'renamed', 'nested'])
    for (const skip of [0, 1, 3, 7, 10, 20, 32])
      for (const limit of [1, 5, 14]) {
        const filter = find === 'renamed' ? { team: 1 } : { k: 1 }
        const sort = find === 'renamed' ? { rank: 1 } : { n: 1 }
        await compare({ find, filter, sort, skip, limit }, 'rows')
        await compare(
          agg(find, { $match: filter }, { $sort: sort }, { $skip: skip }, { $limit: limit }),
          'rows',
        )
      }
  for (const name of ['plain', 'filtered', 'small', 'alias'])
    for (const value of ['$n', '$v'])
      await compare(
        agg(name, { $group: { _id: '$k', total: { $sum: value } } }, { $sort: { _id: 1 } }),
        'rows',
      )
  for (const find of ['plain', 'filtered', 'projected', 'alias', 'multi', 'small'])
    for (const action of ['insert', 'drop', 'redefine'])
      for (const aggregate of [true, false]) {
        const [expected, driver] = await Promise.all(
          [oracle.client.db('views'), client.db()].map((db) =>
            changeBetweenBatches(db, find, action, aggregate),
          ),
        )
        assert.deepEqual(driver, expected)
        batches++
      }
} finally {
  await client.close()
  await server.close()
  await memory.close()
  await oracle.close()
}
console.log({ checked, failed, rows, plans, errors, batches })
if (failed) process.exitCode = 1
