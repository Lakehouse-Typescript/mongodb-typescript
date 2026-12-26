import assert from 'node:assert/strict'
import { BSON, MongoClient } from 'mongodb'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'

const oracle = await reference({ replicaSet: true })
const server = await startServer({ transactions: true })
const local = new MongoClient(server.uri)
const fixture = () => Array.from({ length: 4 }, (_, i) => ({ _id: i + 1, n: (i + 1) * 10 }))
const divide = { $divide: [1, { $subtract: ['$n', 30] }] }
const scenarios = [
  {},
  { sort: { $natural: -1 } },
  { sort: { _id: 1 } },
  { sort: { n: 1 } },
  { sort: { n: -1 } },
  { hint: 'n_1' },
  { sort: { n: 1 }, hint: { $natural: 1 } },
  { batchSize: 0 },
  { batchSize: 0, sort: { n: 1 } },
  { batchSize: 0, sort: { n: 1 }, hint: { $natural: 1 } },
  { limit: 3 },
  { limit: 2 },
  { skip: 1, limit: 3 },
  { singleBatch: true },
  { filter: { _id: 2 }, batchSize: 1 },
  { filter: { _id: { $eq: 2 } }, batchSize: 1 },
  { readConcern: { level: 'snapshot' } },
  { filter: { n: { $gt: 100 } }, batchSize: 0 },
  { hint: 'n_1', min: { n: 10 }, max: { n: 55 } },
  { hint: 'n_1', filter: { n: { $in: [10, 20, 25, 33, 40, 55] } } },
  { hint: 'n_1', projection: { _id: 0, n: 1 } },
  { hint: 'n_1', returnKey: true, sort: { n: -1 } },
  {
    hint: 'n_1',
    sort: { n: 1 },
    projection: { _id: 1, sort: { $meta: 'sortKey' }, key: { $meta: 'indexKey' } },
  },
  { hint: 'n_1', filter: { n: { $lt: 60 } }, skip: 1, batchSize: 1 },
]
const boundaries = [
  { batchSize: 0 },
  { batchSize: 4 },
  { batchSize: 0, singleBatch: true },
  { limit: 4 },
  { limit: 4, sort: { t: 1, _id: 1 } },
  { limit: 1, sort: { n: 1 }, hint: { $natural: 1 }, batchSize: 1 },
  { batchSize: 1, filter: { _id: 1 } },
  { batchSize: 1, filter: { _id: 1 }, hint: '_id_' },
  { batchSize: 1, filter: { _id: 1 }, showRecordId: true },
  { batchSize: 1, filter: { _id: 1 }, returnKey: true },
  { batchSize: 1, filter: { _id: 1 }, sort: { _id: 1 } },
  { batchSize: 1, filter: { _id: 1, n: 10 } },
  { batchSize: 0, filter: { n: { $in: [] } } },
  { batchSize: 0, filter: { _id: 999 } },
  { batchSize: 0, filter: { $and: [{ n: { $in: [] } }] } },
  { batchSize: 0, filter: { z: { $in: [] } } },
  { batchSize: 0, projection: { v: { $divide: [1, 0] } } },
  { batchSize: 1, filter: { $expr: divide } },
  { batchSize: 1, projection: { v: divide } },
  { batchSize: 0, skip: 1, limit: 2 },
  { limit: null },
  { skip: null },
  { skip: -1 },
  { limit: -1 },
  { batchSize: -1 },
  { skip: 1.9 },
  { skip: -0.4 },
  { limit: 2.3 },
  { batchSize: 0.8 },
  { batchSize: Infinity },
  { batchSize: NaN },
  { skip: 'x' },
  { filter: null },
  { projection: 2 },
  { singleBatch: null },
  { batchSize: 'x' },
  { sort: {} },
]
const getMoreOptions = [
  { batchSize: 0 },
  { batchSize: 0.8 },
  { batchSize: null },
  { batchSize: -1 },
  { batchSize: '1' },
  { maxTimeMS: 1 },
  { maxTimeMS: '1' },
  { collection: 'wrong' },
  { extra: 1 },
  { getMore: 1 },
  { collection: 1 },
  { batchSize: 1.9 },
]
let cases = 0,
  batches = 0,
  plans = 0
const error = (e) => {
  if (!Number.isInteger(e.code)) throw e
  return { code: e.code, codeName: e.codeName }
}
async function run(client) {
  const db = client.db('batches'),
    c = db.collection('data')
  const session = client.startSession()
  const raw = async (cmd, s = session) =>
    (await db.command(cmd, { session: s, promoteLongs: false })).cursor
  const open = (opts) =>
    raw({
      find: 'data',
      batchSize: 2,
      ...opts,
      ...(opts.readConcern && { readConcern: { ...opts.readConcern } }),
    })
  const more = (id, options = {}, s = session) =>
    raw({ getMore: id, collection: 'data', ...options }, s)
  const reset = async (rows = fixture()) => {
    await c.drop()
    await c.insertMany(rows)
    await c.createIndex({ n: 1 })
  }
  const result = []
  async function collect(opts, change) {
    const pages = []
    let cursor
    try {
      cursor = await open(opts)
      pages.push(cursor.firstBatch)
      if (change) await change()
      while (!cursor.id.isZero()) {
        assert(pages.length < 16, 'scan failed to advance')
        cursor = await more(cursor.id, { batchSize: opts.batchSize || 2 })
        pages.push(cursor.nextBatch)
      }
    } catch (e) {
      pages.push(error(e))
      if (cursor && !cursor.id.isZero()) {
        try {
          pages.push((await more(cursor.id)).nextBatch)
        } catch (retry) {
          pages.push(error(retry))
        }
      }
    }
    result.push({ opts, pages })
  }
  try {
    const points = { a: { $in: [1, 2] } }
    const either = { $or: [{ a: 1 }, { b: 1 }] }
    const ordered = { filter: points, sort: { s: 1 } }
    const union = { filter: either, sort: { s: 1 } }
    await c.createIndex({ a: 1, s: 1 })
    await c.createIndex({ b: 1, s: 1 })
    const twoBranches = async () => {
      await c.deleteMany({})
      await c.insertMany(
        Array.from({ length: 6 }, (_, i) => ({
          _id: i + 1,
          a: (i % 2) + 1,
          b: i % 2,
          s: (i + 1) * 10,
          z: 0,
        })),
      )
    }
    for (const opts of [
      ordered,
      { ...ordered, hint: 'a_1_s_1' },
      { ...ordered, projection: { s: 1, _id: 0 } },
      { ...ordered, sort: { s: -1 } },
      { ...ordered, skip: 1 },
      { ...ordered, batchSize: 2 },
      { ...ordered, batchSize: 0 },
      { ...ordered, limit: 3 },
      { ...ordered, readConcern: { level: 'snapshot' } },
      union,
      { ...union, projection: { s: 1, _id: 0 } },
      { ...union, returnKey: true },
      {
        ...union,
        filter: {
          $or: [
            { a: 1, z: 0 },
            { b: 1, z: 0 },
          ],
        },
      },
      { ...union, filter: { $or: [{ a: 1, z: 0 }, { b: 1 }] } },
      { ...union, filter: { $or: [{ a: 1 }, { b: 1, z: 0 }] } },
      { filter: either },
      { filter: { $or: [{ b: 1 }, { a: 1 }] } },
      { filter: either, skip: 1, limit: 3 },
      { filter: either, readConcern: { level: 'snapshot' } },
    ]) {
      const head = opts.sort?.s === -1 ? 5 : opts.skip || opts.batchSize === 2 ? 3 : 2
      for (const change of [
        () => c.updateOne({ _id: head }, { $set: { s: 45, z: 1 } }),
        () => c.deleteOne({ _id: head }),
        () => c.updateOne({ _id: head }, { $set: { z: 1 } }),
        () =>
          c.insertMany([
            { _id: 7, a: 1, b: 0, s: 15, z: 0 },
            { _id: 8, a: 2, b: 1, s: 17, z: 0 },
            { _id: 9, a: 2, b: 1, s: 53, z: 0 },
          ]),
      ]) {
        await twoBranches()
        await collect({ batchSize: 1, ...opts }, change)
      }
    }
    await twoBranches()
    await c.updateOne({ _id: 1 }, { $set: { b: 1, z: 1 } })
    function executionTree(node) {
      const { stage, indexName, nReturned, keysExamined, docsExamined, dupsDropped, dupsTested } =
        node
      return {
        stage,
        indexName,
        nReturned,
        keysExamined,
        docsExamined,
        dupsDropped,
        dupsTested,
        children: (node.inputStages ?? (node.inputStage ? [node.inputStage] : [])).map(
          executionTree,
        ),
      }
    }
    for (const opts of [
      { filter: either },
      { filter: either, skip: 1, limit: 1 },
      { filter: either, limit: 1 },
      { filter: either, projection: { a: 1 } },
      { filter: either, returnKey: true },
      { filter: { $or: [{ b: 1 }, { a: 1 }] } },
      { filter: { z: 0, ...either } },
      { filter: { z: 0, ...either }, skip: 1, limit: 1 },
      { filter: { $or: [{ a: 1, z: 0 }, { b: 1 }] } },
      {
        filter: {
          $or: [
            { a: 1, z: 0 },
            { b: 1, z: 0 },
          ],
        },
      },
      { filter: either, sort: { z: 1, _id: 1 } },
      { filter: either, sort: { z: -1, _id: 1 }, skip: 1, limit: 1 },
      ordered,
      union,
      { ...union, projection: { s: 1, _id: 0 } },
      { ...union, skip: 2, limit: 2 },
    ]) {
      const { executionStats } = await db.command(
        { explain: { find: 'data', ...opts }, verbosity: 'executionStats' },
        { session },
      )
      result.push({ opts, tree: executionTree(executionStats.executionStages) })
      await collect({ batchSize: 1, ...opts })
    }
    for (const opts of scenarios) {
      await reset()
      await collect(opts, async () => {
        await c.updateOne({ _id: 1 }, { $set: { n: 51 } })
        await c.updateOne({ _id: 3 }, { $set: { n: 33 } })
        await c.deleteOne({ _id: 4 })
        await c.insertMany([
          { _id: 5, n: 5 },
          { _id: 6, n: 25 },
          { _id: 7, n: 55 },
        ])
      })
    }
    for (const opts of [
      { hint: 'n_1' },
      { hint: 'n_1', sort: { n: -1 } },
      { hint: 'n_1', filter: { n: 1 } },
    ]) {
      await reset(fixture().map(({ _id }) => ({ _id, n: 1 })))
      await collect(opts, async () => {
        await c.deleteMany({ _id: { $in: [2, 3] } })
        await c.insertOne({ _id: 5, n: 1 })
      })
    }
    for (const opts of [
      {},
      { hint: 'n_1' },
      { hint: 'n_1', sort: { n: -1 } },
      { batchSize: 0 },
      { batchSize: 0, sort: { n: 1 }, hint: { $natural: 1 } },
      { batchSize: 0, hint: 'n_1' },
    ]) {
      await reset()
      session.startTransaction({ readConcern: { level: 'snapshot' } })
      try {
        await collect({ batchSize: 1, ...opts }, async () => {
          await c.updateOne({ _id: 1 }, { $set: { n: 55 } }, { session })
          await c.updateOne({ _id: 2 }, { $set: { n: 42 } }, { session })
          await c.deleteOne({ _id: 3 }, { session })
          await c.insertOne({ _id: 5, n: 50 }, { session })
          await c.insertOne({ _id: 6, n: 60 })
        })
      } finally {
        if (session.inTransaction()) await session.abortTransaction()
      }
    }
    for (const direction of [1, -1]) {
      await reset([
        { _id: 1, n: [1, 3, 7] },
        { _id: 2, n: [2, 4, 6] },
        { _id: 3, n: [5, 8] },
      ])
      await collect({ hint: 'n_1', sort: { n: direction }, batchSize: 1 }, () =>
        c.insertOne({ _id: 4, n: [1, 3, 9] }),
      )
    }
    await reset()
    for (const opts of boundaries) await collect(opts)
    for (const opts of [...getMoreOptions, { otherSession: true }]) {
      const { id } = await open({ batchSize: 1 })
      const pages = []
      try {
        const page = opts.otherSession
          ? await client.withSession((s) => more(id, {}, s))
          : await more(id, opts)
        pages.push(page.nextBatch)
        if (!page.id.isZero()) pages.push((await more(id)).nextBatch)
      } catch (e) {
        pages.push(error(e))
        try {
          pages.push((await more(id)).nextBatch)
        } catch (retry) {
          pages.push(error(retry))
        }
      }
      result.push({ opts, pages })
    }
    await c.drop()
    await collect({ batchSize: 0 })
    await db.createCollection('data')
    await collect({ batchSize: 0 })
    await collect({ batchSize: 2 })
    // Exercise both sides of the BSON byte cutoff. A saved document keeps its
    // original value if its record is deleted between the two getMore calls.
    const prefix = { _id: 1, p: '' }
    const payload = 'a'.repeat(2 ** 23 - BSON.calculateObjectSize(prefix))
    for (const first of [true, false])
      for (const delta of first ? [60, 61] : [59, 60]) {
        await c.deleteMany({})
        await c.insertMany([
          { _id: 1, p: payload },
          { _id: 2, p: payload.slice(delta) },
          { _id: 3 },
        ])
        let cursor = await open({ batchSize: first ? 2 : 0 })
        if (!first) cursor = await more(cursor.id, { batchSize: 2 })
        const summarize = (rows) => rows.map((r) => [r._id, r.p?.length])
        const pages = [summarize(cursor.firstBatch ?? cursor.nextBatch)]
        await c.deleteOne({ _id: 2 })
        while (!cursor.id.isZero()) {
          cursor = await more(cursor.id)
          pages.push(summarize(cursor.nextBatch))
        }
        result.push({ opts: { first, delta }, pages })
      }
    return result
  } finally {
    await session.endSession()
  }
}
try {
  const expected = await run(oracle.client)
  const actual = await run(local)
  assert.equal(actual.length, expected.length)
  for (const [i, target] of expected.entries()) {
    assert.deepEqual(actual[i], target, 'scenario ' + i + ' ' + JSON.stringify(target.opts))
    cases++
    if (target.tree) plans++
    else batches += target.pages.length
  }
  console.log(
    'Matched',
    cases - plans,
    'find scenarios,',
    batches,
    'batch and error responses and',
    plans,
    'execution plans',
  )
} finally {
  await local.close()
  await server.close()
  await oracle.close()
}
