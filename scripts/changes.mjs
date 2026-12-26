import assert from 'node:assert/strict'
import { MongoClient } from 'mongodb'
import { MongoDB } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'

const referenceServer = await reference({ replicaSet: true })
const server = await startServer({ database: 'shop' })
const driver = new MongoClient(server.uri)
const local = MongoDB.memory({ databaseName: 'shop' })
async function run(db) {
  const embedded = db instanceof MongoDB
  const options = embedded ? {} : { maxAwaitTimeMS: 50 }
  const c = await db.createCollection('items', { changeStreamPreAndPostImages: { enabled: true } })
  const streams = []
  async function watch(target, stages = [], opts = {}) {
    const stream = target.watch(stages, { ...options, ...opts })
    streams.push(stream)
    if (!opts.resumeAfter && !opts.startAfter && !opts.startAtOperationTime)
      assert.equal(await stream.tryNext(), null)
    return stream
  }
  const results = []
  const collections = new Map()
  function identity(uuid) {
    const key = Buffer.from(uuid.buffer).toString('hex')
    assert.equal(key.length, 32)
    if (!collections.has(key)) collections.set(key, collections.size + 1)
    return collections.get(key)
  }
  async function take(stream, op) {
    let event
    for (let i = 0; i < 20 && !event; i++) event = await stream.tryNext()
    assert.equal(event?.operationType, op)
    const { _id, clusterTime, wallTime, ...rest } = event
    assert(_id._data)
    assert(clusterTime)
    assert(wallTime instanceof Date)
    if (rest.collectionUUID) rest.collectionUUID = identity(rest.collectionUUID)
    if (rest.operationDescription?.dropTarget)
      rest.operationDescription.dropTarget = identity(rest.operationDescription.dropTarget)
    if (rest.ns?.coll?.startsWith('tmp.agg_out.')) rest.ns = { ...rest.ns, coll: 'tmp.agg_out' }
    results.push(rest)
    return event
  }
  try {
    const events = await watch(c, [], {
      fullDocument: 'whenAvailable',
      fullDocumentBeforeChange: 'whenAvailable',
    })
    const database = await watch(db, [
      { $match: { operationType: 'insert' } },
      {
        $project: {
          operationType: 1,
          wallTime: 1,
          clusterTime: 1,
          ns: 1,
          sku: '$fullDocument.sku',
        },
      },
    ])
    const lookup = await watch(c, [{ $match: { operationType: 'update' } }], {
      fullDocument: 'updateLookup',
    })
    await c.insertOne({ _id: 1, sku: 'one', qty: 2, arr: [1, 2], nested: { x: 3, y: 4 } })
    const first = await take(events, 'insert')
    await take(database, 'insert')
    await db.collection('other').insertOne({ _id: 2, sku: 'two' })
    await take(database, 'insert')
    await c.updateOne({}, { $set: { qty: 2 } })
    await c.updateOne(
      {},
      { $inc: { qty: 1 }, $set: { 'nested.x': 4 }, $unset: { 'nested.y': '' }, $push: { arr: 3 } },
    )
    const second = await take(events, 'update')
    await take(lookup, 'update')
    const replay = await watch(c, [], { resumeAfter: first._id })
    assert.deepEqual((await take(replay, 'update'))._id, second._id)
    const timed = await watch(c, [], { startAtOperationTime: second.clusterTime })
    assert.deepEqual((await take(timed, 'update'))._id, second._id)
    await c.updateOne({}, { $pop: { arr: 1 } })
    await take(events, 'update')
    await c.replaceOne({}, { sku: 'changed' })
    await take(events, 'replace')
    await c.deleteOne({})
    await take(events, 'delete')
    await c.updateOne({ _id: 9 }, { $set: { qty: 5 } }, { upsert: true })
    await take(events, 'insert')
    await c.drop()
    await take(events, 'drop')
    const invalidate = await take(events, 'invalidate')
    await c.insertOne({ _id: 10 })
    const restarted = await watch(c, [], { startAfter: invalidate._id })
    await take(restarted, 'insert')
    const totals = db.collection('totals')
    await totals.createIndex({ k: 1 }, { unique: true })
    await totals.insertOne({ _id: 2, k: 'b', n: 1, old: true })
    const expanded = { showExpandedEvents: true }
    const output = await watch(totals, [], expanded)
    const all = await watch(db, [], expanded)
    const rows = [
      { _id: 1, k: 'a', n: 1 },
      { _id: 2, k: 'b', n: 2 },
      { _id: 3, k: 'c', n: 3 },
    ]
    const write = (stage, docs = rows) => db.aggregate([{ $documents: docs }, stage]).toArray()
    await assert.rejects(write({ $merge: { into: 'totals', whenMatched: 'fail' } }), {
      code: 11000,
    })
    for (const stream of [all, output]) {
      await take(stream, 'insert')
      await take(stream, 'insert')
    }
    for (const [whenMatched, operation, n] of [
      ['merge', 'update', 4],
      [[{ $set: { v: '$$new.n' } }], 'update', 5],
      ['replace', 'replace', 6],
    ]) {
      await write({ $merge: { into: 'totals', whenMatched } }, [{ _id: 2, k: 'b', n }])
      await take(all, operation)
      await take(output, operation)
    }
    for (const conflict of [true, false]) {
      const stage = { $out: 'totals' }
      if (conflict)
        await assert.rejects(write(stage, [...rows, { _id: 4, k: 'b' }]), { code: 11000 })
      else await write(stage)
      for (const op of [
        'create',
        'createIndexes',
        'insert',
        'insert',
        'insert',
        conflict ? 'drop' : 'rename',
      ])
        await take(all, op)
      if (conflict) assert.equal(await output.tryNext(), null)
    }
    await take(output, 'rename')
    await take(output, 'invalidate')
    return results
  } finally {
    await Promise.all(streams.map((s) => s.close()))
  }
}
try {
  const expected = await run(referenceServer.client.db('shop'))
  for (const [label, db] of [
    ['embedded', local],
    ['driver', driver.db()],
  ]) {
    const actual = await run(db)
    assert.deepEqual(actual, expected)
    console.log(label, actual.length, 'change events matched MongoDB')
  }
} finally {
  await driver.close()
  await server.close()
  await local.close()
  await referenceServer.close()
}
