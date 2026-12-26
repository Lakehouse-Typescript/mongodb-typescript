import assert from 'node:assert/strict'
import { isDeepStrictEqual } from 'node:util'
import { MongoClient } from 'mongodb'
import { MongoDB } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'

const oracle = await reference({ replicaSet: true })
const server = await startServer({
  database: 'streams',
  changeHistory: { maxBytes: 128 * 1024 ** 2 },
})
const client = new MongoClient(server.uri, { retryWrites: false })
const local = MongoDB.memory({
  databaseName: 'streams',
  changeHistory: { maxBytes: 128 * 1024 ** 2 },
})
const dbs = [oracle.client.db('streams'), local, client.db()]
const split = { $changeStreamSplitLargeEvent: {} }
const start = { $changeStream: {} }
const M = 1024 ** 2
let checked = 0,
  failed = 0,
  errors = 0
async function compare(label, fn) {
  const results = []
  for (const [i, db] of dbs.entries()) {
    try {
      results.push(await fn(db, i))
    } catch (e) {
      const code = e.writeErrors?.[0]?.code ?? e.code
      if (typeof code !== 'number') throw e
      results.push({ error: code, labels: e.errorLabels ?? e.details?.errorLabels ?? [] })
    }
  }
  checked++
  if (results[0]?.error) errors++
  for (const [i, v] of results.slice(1).entries())
    if (!isDeepStrictEqual(v, results[0])) {
      failed++
      console.error(JSON.stringify([i ? 'driver' : 'embedded', label, results[0], v]).slice(0, 800))
    }
}
function summary(event) {
  if (!event) return null
  assert.equal(typeof event._id._data, 'string')
  const fields = Object.keys(event).filter((key) => !['_id', 'splitEvent'].includes(key))
  const shape = fields.map((key) => {
    const value = event[key]
    if (typeof value === 'string') return [key, value.length, value.slice(0, 2), value.slice(-2)]
    if (Array.isArray(value)) return [key, value.length]
    if (value?.payload) return [key, value.payload.length, value.payload[0]]
    if (value?.updatedFields?.payload)
      return [key, value.updatedFields.payload.length, value.updatedFields.payload[0]]
    return [key]
  })
  return { part: event.splitEvent, shape }
}
const opts = { batchSize: 1, maxAwaitTimeMS: 100 }
const cursor = (db, stages, options = {}) =>
  db.collection('docs').aggregate([{ $changeStream: options }, ...stages], opts)
async function read(cur, fn) {
  try {
    return await fn(cur)
  } finally {
    await cur.close()
  }
}
try {
  for (const db of dbs)
    await db.createCollection('docs', { changeStreamPreAndPostImages: { enabled: true } })
  for (const stages of [
    [split],
    [split, { $match: {} }],
    [start, split],
    [start, split, split],
    [start, split, { $match: {} }],
    [start, split, { $project: { x: 1 } }],
    [start, split, { $limit: 1 }],
    [start, { $limit: 1 }, split],
    [start, { $facet: { x: [split] } }],
    [{ $facet: { x: [split] } }],
    [{ $lookup: { from: 'docs', pipeline: [split], as: 'joined' } }],
    [{ $unionWith: { coll: 'docs', pipeline: [split] } }],
    [start, start],
    [{ $project: { x: 1 } }, start],
    ...[null, 1, '', [], { a: 1 }, false].flatMap((v) => [
      [start, { $changeStreamSplitLargeEvent: v }],
      [{ $changeStreamSplitLargeEvent: v }],
    ]),
    ...[
      null,
      1,
      false,
      [],
      'bad',
      { bad: 1 },
      { fullDocument: 'bad' },
      { fullDocument: 1 },
      { fullDocumentBeforeChange: 'x' },
      { showExpandedEvents: 1 },
      { allChangesForCluster: true },
      { startAfter: 1 },
      { startAtOperationTime: new Date() },
      { resumeAfter: { x: 1 } },
      { resumeAfter: null },
      { fullDocumentBeforeChange: null },
    ].map(($changeStream) => [{ $changeStream }, split]),
    ...[
      { $count: 'n' },
      { $skip: 1 },
      { $sort: { x: 1 } },
      { $sample: { size: 1 } },
      { $indexStats: {} },
      { $collStats: {} },
      { $unionWith: 'docs' },
      { $facet: { a: [] } },
      { $group: { _id: 1 } },
      { $sortByCount: '$x' },
      { $lookup: { from: 'docs', as: 'a', pipeline: [] } },
      { $out: 'dest' },
      { $merge: 'dest' },
    ].map((stage) => [start, stage, split]),
  ]) {
    await compare(stages, (db) =>
      read(db.collection('docs').aggregate(stages, opts), (c) => c.tryNext()),
    )
  }
  const images = {
    fullDocument: 'required',
    fullDocumentBeforeChange: 'required',
    showExpandedEvents: true,
  }
  for (const change of [
    {},
    { showExpandedEvents: true },
    { fullDocument: 'updateLookup' },
    { ...images },
  ]) {
    await compare(['event order', change], (db) =>
      read(cursor(db, [split], change), async (cur) => {
        const docs = db.collection('docs')
        assert.equal(await cur.tryNext(), null)
        const results = []
        for (const write of [
          () => docs.insertOne({ _id: -1, n: 0 }),
          () => docs.updateOne({ _id: -1 }, { $inc: { n: 1 } }),
          () => docs.replaceOne({ _id: -1 }, { _id: -1, n: 2 }),
          () => docs.deleteOne({ _id: -1 }),
        ]) {
          await write()
          results.push(summary(await cur.next()))
        }
        return results
      }),
    )
  }
  const tokens = []
  await compare('update with both images', async (db, i) => {
    const c = db.collection('docs')
    await c.insertOne({ _id: 1, payload: 'a'.repeat(9 * M) })
    return read(cursor(db, [split], images), async (cur) => {
      assert.equal(await cur.tryNext(), null)
      await c.updateOne({ _id: 1 }, { $set: { payload: 'b'.repeat(9 * M) } })
      const parts = [],
        ids = []
      for (let j = 0; j < 3; j++) {
        const event = await cur.next()
        parts.push(summary(event))
        ids.push(event._id)
      }
      assert.equal(new Set(ids.map((v) => v._data)).size, 3)
      tokens[i] = ids
      return parts
    })
  })
  for (const [name, stages] of [
    ['same', [split]],
    ['missing', []],
    ['reduced', [{ $project: { operationType: 1 } }, split]],
    ['filtered', [{ $match: { operationType: 'insert' } }, split]],
  ]) {
    for (const after of ['resumeAfter', 'startAfter'])
      for (const index of [0, 1, 2]) {
        await compare([name, after, index], async (db, i) =>
          read(cursor(db, stages, { ...images, [after]: tokens[i][index] }), async (cur) =>
            summary(await cur.tryNext()),
          ),
        )
      }
  }
  const copies = (n) => Array(n).fill('$fullDocument.payload')
  const cases = [
    [split],
    [{ $unset: '_id' }, split],
    [{ $set: { _id: 2 } }, split],
    [{ $set: { splitEvent: 'custom' } }, split],
    [{ $project: { x: copies(16) } }, split],
    [{ $project: { x: copies(17) } }, split],
    [{ $project: { x: copies(17) } }],
    [{ $project: { x: copies(17) } }, { $unset: 'x' }, split],
    [{ $project: { x: copies(17) } }, { $match: { missing: true } }, split],
    [{ $project: { x: copies(16), small: { $literal: 's'.repeat(10000) } } }, split],
    [{ $project: { x: copies(16), small: { $literal: 's'.repeat(10000) } } }],
    [{ $project: { x: copies(12), y: copies(5), z: copies(2) } }, split],
    [{ $project: { z: copies(9), b: copies(9), a: copies(9) } }, split],
    [{ $project: { q: copies(5), s: copies(6), t: copies(7), r: copies(4) } }, split],
    [{ $project: { b: copies(10), a: copies(10), c: copies(10), t: copies(3) } }, split],
    [{ $project: { _id: 0, a: copies(9), b: copies(9) } }, split],
    [{ $set: { nested: { a: copies(10), b: copies(9) } } }, split],
    [{ $project: { a: copies(16), b: copies(16), c: copies(16) } }, split],
  ]
  for (const [i, stages] of cases.entries())
    await compare(['projection', i], (db) =>
      read(cursor(db, stages), async (cur) => {
        assert.equal(await cur.tryNext(), null)
        await db.collection('docs').insertOne({ _id: i + 2, payload: 'c'.repeat(M) })
        const results = []
        for (let j = 0; j < 6; j++) {
          const row = await cur.tryNext()
          if (!row) break
          results.push(summary(row))
          if (!row.splitEvent || row.splitEvent.fragment === row.splitEvent.of) break
        }
        return results
      }),
    )
  await compare('large event counters', async (db) => {
    const stats =
      db === local
        ? db.changeStreamStats
        : (await db.admin().command({ serverStatus: 1 })).metrics.changeStreams
    return [Number(stats.largeEventsFailed), Number(stats.largeEventsSplit)]
  })
  console.log({ checked, errors, failed })
  assert.equal(failed, 0)
} finally {
  await client.close()
  await server.close()
  await local.close()
  await oracle.close()
}
