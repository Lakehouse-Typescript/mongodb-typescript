import assert from 'node:assert/strict'
import { MongoClient } from 'mongodb'
import { EmbeddedClient } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'

const max = 'internalPipelineLengthLimit'
const fill = (n, stage = { $match: {} }) => Array(n).fill(stage)
const look = (pipeline) => ({ $lookup: { from: 'items', as: 'x', pipeline } })
const eq = (pipeline) => ({
  $lookup: { from: 'items', as: 'x', localField: '_id', foreignField: '_id', pipeline },
})
const union = (pipeline) => ({ $unionWith: { coll: 'items', pipeline } })
const facet = (pipeline) => ({ $facet: { a: pipeline } })
const wrap = (n, fn, pipeline = []) => {
  while (n-- > 0) pipeline = [fn(pipeline)]
  return pipeline
}
const results = { wire: 0, embedded: 0, errors: 0, differences: 0 }

async function suite(pipelineLengthLimit) {
  const cap = pipelineLengthLimit ?? 1000
  const oracle = await reference({ pipelineLengthLimit, replicaSet: true })
  const client = new EmbeddedClient({ pipelineLengthLimit })
  const server = await startServer({ client, transactions: true })
  const driver = new MongoClient(server.uri, { serverSelectionTimeoutMS: 4000 })
  const ref = oracle.client.db('sample'),
    local = driver.db('sample'),
    db = client.db('sample')
  async function run(conn, cmd) {
    const source =
      cmd.getParameter || cmd.setParameter || cmd.setQuerySettings || cmd.removeQuerySettings
        ? conn.client.db('admin')
        : conn
    try {
      const reply = await source.command(cmd)
      if (reply.writeErrors) return { error: reply.writeErrors[0].code }
      if (cmd.getParameter) return reply[max]
      if (cmd.pipeline?.[0]?.$changeStream) {
        await source.command({ killCursors: cmd.aggregate, cursors: [reply.cursor.id] })
        return 'stream'
      }
      if (reply.cursor) return reply.cursor.firstBatch
      if (cmd.count) return reply.n
      if (cmd.distinct) return reply.values
      return 'ok'
    } catch (e) {
      if (!e.code) throw e
      return { error: e.code, codeName: e.codeName }
    }
  }
  async function compare(label, cmd, read) {
    const [expected, actual] = await Promise.all([run(ref, cmd), run(local, cmd)])
    if (expected?.error) results.errors++
    results.wire++
    function check(a, b, kind) {
      try {
        assert.deepEqual(a, b)
      } catch (e) {
        results.differences++
        if (results.differences < 15)
          console.error(
            cap,
            label,
            kind,
            JSON.stringify(a).slice(0, 160),
            'expected',
            JSON.stringify(b).slice(0, 160),
          )
      }
    }
    check(actual, expected, 'wire')
    if (read) {
      let rows
      try {
        rows = await read()
      } catch (e) {
        if (!e.code) throw e
        rows = { error: e.code }
      }
      results.embedded++
      check(rows, expected.error ? { error: expected.error } : expected, 'embedded')
    }
  }
  const comparePipeline = (label, pipeline, coll = 'items') =>
    compare(label, { aggregate: coll, pipeline, cursor: {} }, () =>
      (coll === 1 ? db : db.collection(coll)).aggregate(pipeline).toArray(),
    )
  try {
    for (const d of [ref, db]) await d.collection('items').insertOne({ _id: 1, v: 1, k: 2 })
    await compare('get parameter', { getParameter: 1, [max]: 1 })
    await compare('startup only', { setParameter: 1, [max]: 5 })
    for (const n of [cap - 1, cap, cap + 1]) {
      const p = fill(n),
        u = fill(n, { $set: { v: 1 } })
      await comparePipeline('matches ' + n, p)
      await comparePipeline('count ' + n, [...fill(n - 1), { $count: 'n' }])
      await compare('explain ' + n, {
        explain: { aggregate: 'items', pipeline: p, cursor: {} },
        verbosity: 'queryPlanner',
      })
      for (const f of [look, eq, union, facet]) {
        await comparePipeline(f.name + n, [f(p)])
        await comparePipeline('empty ' + f.name + n, [{ $match: { _id: 3 } }, f(p)])
        await comparePipeline('expanded ' + f.name + n, [f([...fill(n - 1), { $count: 'n' }])])
      }
      await compare('update ' + n, { update: 'items', updates: [{ q: { _id: 1 }, u }] })
      await compare('modify ' + n, { findAndModify: 'items', query: { _id: 1 }, update: u })
      await compare('merge ' + n, {
        aggregate: 'items',
        cursor: {},
        pipeline: [{ $merge: { into: 'merged', whenMatched: u } }],
      })
      const v = 'v' + n
      await compare('view ' + n, { create: v, viewOn: 'items', pipeline: p })
      if (n <= cap) {
        await compare('empty find ' + n, { find: v }, () => db.collection(v).find().toArray())
        await compare('filter ' + n, { find: v, filter: { _id: 1 } }, () =>
          db.collection(v).find({ _id: 1 }).toArray(),
        )
        await comparePipeline('view aggregation ' + n, [{ $count: 'count' }], v)
        await compare('view count ' + n, { count: v })
        await compare('view distinct ' + n, { distinct: v, key: 'v' })
        await comparePipeline('lookup view ' + n, [
          { $lookup: { from: v, as: 'joined', pipeline: [{ $limit: 1 }] } },
        ])
        await comparePipeline('union view ' + n, [
          { $unionWith: { coll: v, pipeline: [{ $limit: 1 }] } },
        ])
      }
    }
    await compare('unknown before length', {
      aggregate: 'items',
      pipeline: [...fill(cap), { $notAnOperator: 1 }],
      cursor: {},
    })
    await compare('create expanded', {
      create: 'expanded',
      viewOn: 'items',
      pipeline: [...fill(cap - 1), { $count: 'n' }],
    })
    await compare('collMod raw', { collMod: 'v' + cap, pipeline: fill(cap + 1) })
    await compare('collMod expanded', {
      collMod: 'v' + cap,
      pipeline: [...fill(cap - 1), { $count: 'n' }],
    })
    if (!pipelineLengthLimit) return
    const settings = { queryFramework: 'classic' }
    for (const pipeline of [
      fill(cap),
      fill(cap + 1),
      [...fill(cap - 1), { $count: 'n' }],
      [look(fill(cap + 1))],
      wrap(21, look),
    ]) {
      const target = { aggregate: 'items', pipeline, $db: 'sample' }
      await compare('setQuerySettings', { setQuerySettings: target, settings }, async () => {
        await db.setQuerySettings(target, settings)
        return 'ok'
      })
      await compare('removeQuerySettings', { removeQuerySettings: target }, async () => {
        await db.removeQuerySettings(target)
        return 'ok'
      })
    }
    const window = (spec) => ({ $setWindowFields: { ...spec, output: { n: { $sum: '$v' } } } })
    const stages = [
      { $sortByCount: '$v' },
      { $bucket: { groupBy: '$v', boundaries: [0, 3] } },
      { $bucketAuto: { groupBy: '$v', buckets: 1 } },
      { $densify: { field: 'v', range: { step: 1, bounds: 'full' } } },
      window({}),
      window({ sortBy: {} }),
      window({ partitionBy: '$$ROOT._id' }),
      window({ partitionBy: '$$CURRENT._id' }),
      window({ sortBy: { k: 1 } }),
      window({ partitionBy: '$v' }),
      window({ partitionBy: { $add: ['$v', 1] } }),
      window({ partitionBy: { $add: [1, 2] } }),
      window({ partitionBy: '$$NOW' }),
      { $fill: { output: { z: { value: 3 } }, sortBy: { k: 1 } } },
      { $fill: { output: { v: { method: 'locf' } } } },
      { $fill: { output: { v: { method: 'locf' } }, sortBy: { k: 1 } } },
      {
        $fill: { partitionByFields: ['v'], sortBy: { k: 1 }, output: { z: { method: 'linear' } } },
      },
      {
        $fill: {
          partitionBy: { $add: ['$v', 1] },
          sortBy: { k: 1 },
          output: { z: { method: 'locf' }, a: { value: 2 } },
        },
      },
    ]
    for (const [i, s] of stages.entries())
      for (let n = cap - 5; n <= cap; n++)
        await comparePipeline('expanded ' + i + '/' + n, [...fill(n), s])
    for (let n = cap - 5; n <= cap; n++)
      await comparePipeline('documents ' + n, [{ $documents: [{ _id: 1 }] }, ...fill(n)], 1)
    for (const n of [19, 20, 21])
      for (const f of [look, union]) {
        // Keep depth tests independent of BSON document nesting in the output.
        for (const inner of [
          [],
          [facet([])],
          [eq([])],
          [{ $unionWith: 'items' }],
          [
            {
              $graphLookup: {
                from: 'items',
                as: 'nodes',
                startWith: 1,
                connectFromField: '_id',
                connectToField: '_id',
              },
            },
          ],
        ]) {
          await comparePipeline(
            'depth ' + n + '/' + f.name + '/' + Object.keys(inner[0] ?? {})[0],
            [{ $match: { _id: 3 } }, ...wrap(n, f, inner)],
          )
        }
      }
    for (const d of [ref, db]) {
      await d.createCollection('ts', { timeseries: { timeField: 'time' } })
      await d.createCollection('filterView', { viewOn: 'items', pipeline: [{ $match: {} }] })
    }
    for (const source of ['ts', 'filterView']) {
      for (const n of [cap - 2, cap - 1, cap]) {
        await comparePipeline('resolved ' + source + '/' + n, fill(n), source)
        for (const f of [look, eq, union]) {
          const stage = f(fill(n))
          if (stage.$lookup) stage.$lookup.from = source
          else stage.$unionWith.coll = source
          for (const initial of ['items', 'empty'])
            await comparePipeline(
              'foreign ' + [source, n, f.name, initial].join('/'),
              [stage],
              initial,
            )
          await compare('planned ' + [source, n, f.name].join('/'), {
            explain: { aggregate: 'items', pipeline: [stage], cursor: {} },
            verbosity: 'queryPlanner',
          })
        }
      }
    }
    for (const options of [
      {},
      { showExpandedEvents: true },
      { fullDocument: 'updateLookup' },
      { fullDocumentBeforeChange: 'whenAvailable' },
      { fullDocument: 'whenAvailable', fullDocumentBeforeChange: 'required' },
    ]) {
      for (let n = cap - 9; n <= cap; n++)
        await compare('stream ' + n + JSON.stringify(options), {
          aggregate: 'items',
          pipeline: [{ $changeStream: options }, ...fill(n)],
          cursor: { batchSize: 0 },
        })
    }
  } finally {
    await driver.close()
    await server.close()
    await client.close()
    await oracle.close()
  }
}
await suite(12)
await suite()
console.log('Pipeline length and depth comparisons', results)
assert.equal(results.differences, 0)
