import assert from 'node:assert/strict'
import { MongoClient } from 'mongodb'
import { MongoDB } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'

const oracle = await reference()
const embedded = MongoDB.memory()
const server = await startServer()
const client = new MongoClient(server.uri)
const databases = [oracle.client.db('sorts'), embedded, client.db()]
const each = (fn) => Promise.all(databases.map(fn))
let plans = 0
let cases = 0,
  rows = 0
async function check(label, fn) {
  const [expected, embedded, wire] = await each(fn)
  for (const [api, result] of [
    ['embedded', embedded],
    ['driver', wire],
  ]) {
    assert.deepEqual(
      result,
      expected,
      api +
        ' ' +
        JSON.stringify(label) +
        ' expected ' +
        JSON.stringify(expected).slice(0, 190) +
        ' got ' +
        JSON.stringify(result).slice(0, 190),
    )
  }
  cases++
  rows += Array.isArray(expected) ? expected.length : 1
}
const tree = (node) => [
  node.stage,
  node.nReturned,
  node.limitAmount,
  node.skipAmount,
  node.sortPattern,
  node.inputStage && tree(node.inputStage),
]
async function comparePlan(cursor) {
  const compare = async (d) =>
    tree((await cursor(d).explain('executionStats')).executionStats.executionStages)
  assert.deepEqual(await compare(databases[2]), await compare(databases[0]))
  plans++
}
const ids = async (cursor) => (await cursor.toArray()).map((r) => r._id)
const order = { k: 1 }
const sort = { $sort: order },
  limit = { $limit: 5 }
const nums = { num: { $documentNumber: {} } }
try {
  for (const n of [1, 4, 15, 16, 17, 24, 33, 64, 127, 257, 1024]) {
    const name = 'tie' + n
    const docs = Array.from({ length: n }, (_, i) => ({
      _id: i,
      k: 0,
      g: i % 3,
      v: (i * 13 + ((i * i) % 37)) % 7,
    }))
    const x = (d) => d.collection(name)
    await each((d) => x(d).insertMany(docs))
    for (const pattern of [order, { v: -1 }, { g: 1, v: 1 }]) {
      for (const bound of new Set([0, 1, 2, 4, 5, 7, 16, 17, n - 1, n, n + 1])) {
        for (const skip of [0, 2]) {
          const query = { sort: pattern, limit: bound, skip }
          await check([n, query], (d) => ids(x(d).find({}, query)))
          const steps = [
            { $sort: pattern },
            ...(skip ? [{ $skip: skip }] : []),
            ...(bound ? [{ $limit: bound }] : []),
          ]
          await check([n, steps], (d) => ids(x(d).aggregate(steps)))
        }
      }
    }
    if (n !== 24 && n !== 127) continue
    for (const filter of [{}, { g: 1 }]) {
      for (const opts of [
        {},
        { limit: 5 },
        { skip: 2, limit: 5 },
        { skip: 2, limit: 200 },
        { skip: 2 },
        { projection: { g: 1 }, skip: 2, limit: 5 },
      ]) {
        await comparePlan((d) => x(d).find(filter, { sort: order, ...opts }))
      }
    }
    for (const steps of [
      [sort, { $project: { g: 1 } }, limit],
      [sort, { $set: { z: '$v' } }, { $skip: 2 }, limit],
      [sort, { $unset: 'v' }, limit],
      [sort, { $replaceWith: '$$ROOT' }, limit],
      [sort, { $limit: 6 }, { $skip: 2 }, limit],
      [sort, { $skip: 2 }, { $skip: 2 }, limit],
      [sort, { $match: { g: 1 } }, limit],
      [sort, { $unwind: '$v' }, limit],
      [{ $sort: { _id: -1 } }, sort, limit],
      [{ $sort: { v: -1 } }, { $setWindowFields: { sortBy: order, output: nums } }, limit],
      [{ $set: { k: 1 } }, sort, limit],
      [{ $sort: { k: 1, _id: -1 } }, limit],
    ])
      await check([n, steps], (d) => ids(x(d).aggregate(steps)))
    const window = async (spec, options = {}) =>
      check([n, spec, options], (d) =>
        x(d)
          .aggregate([{ $setWindowFields: spec }], options)
          .toArray(),
      )
    for (const partitionBy of [null, '$g', { $mod: ['$_id', 3] }, { $literal: 1 }]) {
      await window({ partitionBy, output: { sum: { $sum: 1 } } })
      for (const sortBy of [order, { v: -1 }]) await window({ partitionBy, sortBy, output: nums })
    }
    await each((d) =>
      x(d)
        .aggregate([sort, limit, { $out: 'out' + n }])
        .toArray(),
    )
    await check(['out', n], (d) => ids(d.collection('out' + n).find()))
    const arr = (d) => d.collection('array' + n)
    await each((d) => arr(d).insertOne({ _id: 1, items: docs }))
    for (const sortBy of [order, { v: -1 }, { g: 1, v: 1 }]) {
      await check(['sortArray', n, sortBy], async (d) =>
        (
          await arr(d)
            .aggregate([{ $project: { a: { $sortArray: { input: '$items', sortBy } } } }])
            .next()
        ).a.map((r) => r._id),
      )
      await check(['push', n, sortBy], async (d) => {
        await arr(d).updateOne({}, { $push: { items: { $each: [], $sort: sortBy } } })
        return (await arr(d).findOne()).items.map((r) => r._id)
      })
    }
    await check(
      ['findAndModify', n],
      async (d) =>
        (await x(d).findOneAndUpdate({}, { $set: { modified: true } }, { sort: order }))._id,
    )
    for (const hint of [order, { g: 1, v: 1 }]) {
      await each((d) => x(d).createIndex(hint))
      for (const direction of [1, -1]) {
        const sort = Object.fromEntries(Object.keys(hint).map((k) => [k, direction]))
        await check(
          ['indexedWrite', n, hint, sort],
          async (d) =>
            (await x(d).findOneAndUpdate({}, { $inc: { visits: 1 } }, { hint, sort }))._id,
        )
        for (const limit of [5, n])
          await check([n, hint, sort, limit], (d) => ids(x(d).find({}, { hint, sort, limit })))
      }
      await window(
        hint.g
          ? { partitionBy: '$g', sortBy: { v: 1 }, output: nums }
          : { sortBy: order, output: nums },
        { hint },
      )
    }
    const ranked = [{ $sortByCount: '$g' }, { $sort: { count: -1, _id: 1 } }, { $limit: 2 }]
    await check([n, ranked], (d) => x(d).aggregate(ranked).toArray())
    const hint = { g: 1, v: 1 }
    for (const pattern of [{ v: -1 }, order]) {
      for (const filter of [{}, { g: { $gte: 1 } }, { g: 1 }]) {
        for (const projection of [[], [{ $project: { g: 1 } }]]) {
          const pipeline = [
            { $match: filter },
            { $sort: pattern },
            ...projection,
            { $skip: 2 },
            limit,
          ]
          const cursor = (d) => x(d).aggregate(pipeline, { hint })
          await check([n, hint, pipeline], (d) => ids(cursor(d)))
          await comparePlan(cursor)
        }
      }
    }
  }
  console.log(
    'Matched',
    cases,
    'ordered results and',
    rows,
    'rows through each API and',
    plans,
    'driver execution plans',
  )
} finally {
  await client.close()
  await server.close()
  await embedded.close()
  await oracle.close()
}
