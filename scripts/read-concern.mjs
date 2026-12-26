import assert from 'node:assert/strict'
import { MongoClient, BSON, Long } from 'mongodb'
import { reference } from './reference.mjs'
import { startServer } from '../dist/server.js'

async function exercise(client, replicaSet) {
  const a = client.db('alpha'),
    x = a.collection('source')
  const results = []
  const raw = client.startSession({ causalConsistency: false })
  const command = (cmd) => a.command(cmd, { promoteLongs: false, session: raw })
  const ts = (t, i = 1) => new BSON.Timestamp({ t, i })
  const snap = { level: 'snapshot' },
    find = { find: 'source' },
    agg = { aggregate: 'source', pipeline: [], cursor: {} },
    dist = { distinct: 'source', key: 'n' }
  function clock(reply) {
    const { operationTime: op, $clusterTime: ct } = reply
    if (!replicaSet) {
      assert.equal(op, undefined)
      assert.equal(ct, undefined)
      return
    }
    assert(op instanceof BSON.Timestamp)
    assert(ct.clusterTime instanceof BSON.Timestamp)
    assert(ct.clusterTime.compare(op) >= 0)
    assert.equal(ct.signature.hash.buffer.length, 20)
    assert(ct.signature.hash.buffer.every((byte) => byte === 0))
    assert.equal(String(ct.signature.keyId), '0')
  }
  async function run(cmd, label = Object.keys(cmd)[0]) {
    let result
    try {
      result = await command(cmd)
    } catch (e) {
      if (!Number.isInteger(e.code)) throw e
      clock(e.errorResponse)
      results.push([label, e.code, e.codeName])
      return
    }
    clock(result)
    const batch = result.cursor?.firstBatch ?? result.cursor?.nextBatch
    const time = result.cursor?.atClusterTime ?? result.atClusterTime
    if (time) assert(time instanceof BSON.Timestamp && time.compare(result.operationTime) <= 0)
    results.push([label, 'ok', !!time, batch?.length, result.values, result.n?.toString()])
    return result
  }
  try {
    const w = await run({
      insert: 'source',
      documents: [
        { _id: 1, n: 1 },
        { _id: 2, n: 2 },
        { _id: 3, n: 3 },
      ],
    })
    const time = w.operationTime ?? ts(1),
      ancient = ts(1),
      future = ts(Math.floor(Date.now() / 1000) + 600)
    for (const [i, readConcern] of [
      {},
      null,
      1,
      [],
      { level: 'unknown' },
      { level: 1 },
      { level: null },
      { bad: 1 },
      { afterClusterTime: 0 },
      { afterClusterTime: null },
      { afterClusterTime: ts(0, 0) },
      { afterClusterTime: ts(0, 1) },
      { afterClusterTime: time },
      { afterClusterTime: future },
      { atClusterTime: time },
      { level: 'majority', atClusterTime: time },
      { ...snap, atClusterTime: time },
      { ...snap, atClusterTime: ts(0, 0) },
      { ...snap, atClusterTime: ancient },
      { ...snap, atClusterTime: future },
      { ...snap, afterClusterTime: time },
      { ...snap, afterClusterTime: time, atClusterTime: time },
      { level: 'available', afterClusterTime: time },
      { level: 'linearizable', afterClusterTime: time },
      { afterOpTime: { ts: time, t: Long.ONE } },
      { afterOpTime: {} },
      { afterOpTime: 2 },
      { afterOpTime: { ts: time }, afterClusterTime: time },
      { ...snap, afterOpTime: { ts: time } },
      { provenance: 'clientSupplied' },
      { provenance: 'implicitDefault' },
    ].entries())
      await run({ ...find, readConcern }, 'concern ' + i)
    for (const cmd of [
      find,
      agg,
      dist,
      { count: 'source' },
      { listCollections: 1 },
      { listIndexes: 'source' },
      { ping: 1 },
      { dbStats: 1 },
    ])
      for (const level of ['local', 'available', 'majority', 'linearizable', 'snapshot'])
        await run({ ...cmd, readConcern: { level } }, Object.keys(cmd)[0] + ' ' + level)
    for (const cmd of [
      { find: 'missing' },
      { ...find, filter: { n: 99 } },
      { ...agg, aggregate: 'missing' },
      { ...dist, distinct: 'missing' },
      { ...agg, aggregate: 1, pipeline: [{ $documents: [{ n: 1 }] }] },
      { insert: 'source', documents: [{ _id: 5 }] },
    ])
      await run({ ...cmd, readConcern: snap })
    if (replicaSet) {
      for (const cmd of [
        { create: 'extra' },
        { createIndexes: 'source', indexes: [{ key: { n: 1 }, name: 'n_1' }] },
        { listIndexes: 'source' },
        { listCollections: 1 },
        { insert: 'extra', documents: [{ _id: 2 }] },
        { drop: 'extra' },
        { ping: 1 },
        { dbStats: 1 },
        { collStats: 'source' },
      ])
        await run({ ...cmd, readConcern: { afterClusterTime: time } })
      for (const readConcern of [
        undefined,
        snap,
        { ...snap, atClusterTime: time },
        { level: 'local' },
        { level: 'majority' },
        { afterClusterTime: time },
      ]) {
        const { cursor } = await command({ ...find, batchSize: 1, readConcern: snap })
        const row = await run({
          getMore: cursor.id,
          collection: 'source',
          ...(readConcern && { readConcern }),
        })
        if (row) assert(row.cursor.atClusterTime.equals(cursor.atClusterTime))
      }
      await command({ create: 'log', capped: true, size: 4096 })
      const pinned = (await command({ insert: 'log', documents: [{ _id: 7 }] })).operationTime
      await command({ insert: 'log', documents: [{ _id: 8 }] })
      for (const spec of [
        { find: 'log', tailable: true, batchSize: 10 },
        { aggregate: 'source', pipeline: [{ $unionWith: 'log' }], cursor: { batchSize: 3 } },
      ]) {
        const readConcern = { ...snap, atClusterTime: pinned }
        const { cursor } = await command({ ...spec, readConcern })
        assert(cursor.atClusterTime.equals(pinned))
        results.push(['pinned first', cursor.firstBatch])
        const collection = spec.find ?? spec.aggregate
        const more = await command({ getMore: cursor.id, collection })
        assert(more.cursor.atClusterTime.equals(pinned))
        results.push(['pinned more', more.cursor.nextBatch])
        if (!more.cursor.id.isZero())
          await command({ killCursors: collection, cursors: [more.cursor.id] })
      }
      await client.withSession({ snapshot: true }, async (session) => {
        const cursor = x.find({}, { session, batchSize: 1 })
        const first = await cursor.next()
        const at = session.snapshotTime
        assert(at instanceof BSON.Timestamp)
        await x.updateOne({ _id: 2 }, { $set: { n: 20 } })
        await x.insertOne({ _id: 4, n: 4 })
        results.push(['cursor', first, await cursor.toArray()])
        results.push(['distinct', await x.distinct('n', {}, { session })])
        results.push(['count', await x.countDocuments({}, { session })])
        results.push([
          'aggregate',
          await x.aggregate([{ $sort: { _id: 1 } }], { session }).toArray(),
        ])
        assert(session.snapshotTime.equals(at))
      })
      for (const cmd of [find, agg, dist]) {
        const result = await run({ ...cmd, readConcern: { ...snap, atClusterTime: time } })
        assert((result.cursor?.atClusterTime ?? result.atClusterTime).equals(time))
        assert(result.operationTime.compare(time) > 0)
      }
      await client.withSession(async (session) => {
        await x.insertOne({ _id: 6, n: 6 }, { session })
        assert(session.operationTime instanceof BSON.Timestamp)
        const before = session.operationTime
        results.push(['causal', await x.findOne({ _id: 6 }, { session })])
        assert(session.operationTime.compare(before) >= 0)
      })
    }
    return results
  } finally {
    await raw.endSession()
  }
}
for (const replicaSet of [false, true]) {
  const oracle = await reference({ replicaSet })
  const server = await startServer({ transactions: replicaSet })
  const clients = [oracle.uri, server.uri].map(
    (uri) => new MongoClient(uri, { directConnection: true, retryWrites: false }),
  )
  try {
    const [expected, actual] = await Promise.all(clients.map((c) => exercise(c, replicaSet)))
    assert.equal(actual.length, expected.length)
    for (const [i, ref] of expected.entries()) assert.deepEqual(actual[i], ref)
    console.log(
      replicaSet ? 'Replica set' : 'Standalone',
      actual.length,
      'read concern comparisons matched',
    )
  } finally {
    await Promise.all(clients.map((c) => c.close()))
    await server.close()
    await oracle.close()
  }
}
