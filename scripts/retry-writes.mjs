import assert from 'node:assert/strict'
import { MongoClient, Long } from 'mongodb'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'
async function exercise(client, replicaSet) {
  const db = client.db('alpha'),
    admin = client.db('admin')
  const session = client.startSession({ causalConsistency: false })
  const results = []
  const insert = (...ids) => ({ insert: 'source', documents: ids.map((_id) => ({ _id, n: 0 })) })
  const change = (_id, opts = {}) => ({ q: { _id }, u: { $inc: { n: 1 } }, ...opts })
  const update = (...updates) => ({ update: 'source', updates })
  const remove = (_id, limit = 1) => ({ delete: 'source', deletes: [{ q: { _id }, limit }] })
  const modify = (_id, opts = {}) => ({
    findAndModify: 'source',
    query: { _id },
    update: { $inc: { n: 1 } },
    new: true,
    ...opts,
  })
  const bulk = (ops, extra = {}) => ({
    bulkWrite: 1,
    nsInfo: [{ ns: 'alpha.source' }, { ns: 'beta.target' }],
    ops,
    errorsOnly: false,
    ...extra,
  })
  function summary({ errmsg, errInfo, codeName, ...row }) {
    return row
  }
  async function send(n, cmd) {
    const txnNumber = typeof n === 'number' ? Long.fromNumber(n) : n
    const name = Object.keys(cmd)[0]
    const target = name === 'bulkWrite' ? admin : db
    try {
      const { operationTime, $clusterTime, opTime, electionId, ...row } = await target.command(
        { ...cmd, txnNumber },
        { session },
      )
      if (row.cursor) row.cursor.firstBatch = row.cursor.firstBatch.map(summary)
      if (row.writeErrors) row.writeErrors = row.writeErrors.map(summary)
      results.push([name, String(n), row])
    } catch (e) {
      if (!Number.isInteger(e.code)) throw e
      results.push([name, String(n), e.code, e.codeName])
    }
  }
  async function twice(n, cmd) {
    await send(n, cmd)
    await send(n, cmd)
  }
  try {
    if (!replicaSet) {
      for (const cmd of [
        insert(1),
        update(change(1)),
        remove(1),
        modify(1),
        { find: 'source' },
        bulk([{ insert: 0, document: { _id: 10 } }]),
      ])
        await send(1, cmd)
      return results
    }
    await twice(1, insert(1, 2, 3))
    await twice(1, { ...insert(4, 5), stmtIds: [2, 3] })
    await twice(2, {
      ...update(change(1), change(2), change(88), change(89, { upsert: true })),
      stmtId: 100,
    })
    await twice(3, {
      ...update(change(1, { u: { $set: { n: 1 } } }), change(2, { u: { $set: { n: 1 } } })),
      stmtIds: [7, 9],
    })
    await twice(4, remove(3))
    await twice(5, remove(3))
    await twice(6, modify(1))
    await twice(7, modify(999))
    await twice(8, modify(700, { upsert: true, new: false }))
    await twice(9, { ...insert(8, 8, 9), ordered: false })
    await twice(10, { ...update(change(1, { multi: true }), change(2)), ordered: false })
    await twice(11, remove(1, 0))
    await twice(
      12,
      bulk([
        { insert: 0, document: { _id: 30, n: 1 } },
        { update: 0, filter: { _id: 30 }, updateMods: { $inc: { n: 1 } } },
        { delete: 0, filter: { _id: 29 } },
      ]),
    )
    await send(6, insert(100))
    await send(13, { find: 'source' })
    await send(-1, insert(101))
    await send('invalid', insert(102))
    await send(14, { ...insert(103), stmtIds: [] })
    await send(15, { ...insert(104), stmtId: 3, stmtIds: [4] })
    await send(16, { ...insert(20), stmtId: Long.ONE })
    await send(17, { ...update(change(1)), stmtId: Long.ONE })
    await twice(
      18,
      bulk(
        [
          { update: 0, filter: {}, multi: true, updateMods: { $inc: { n: 1 } } },
          { insert: 0, document: { _id: 36 } },
        ],
        { ordered: false, stmtIds: [19, 29] },
      ),
    )
    await twice(19, bulk([{ insert: 1, document: { _id: 27 } }], { stmtId: 52 }))
    await twice(20, modify(1, { fields: { n: 1, _id: 0 } }))
    await twice(21, modify(1, { fields: { x: { $divide: [1, '$missing'] } } }))
    await twice(22, modify(1, { fields: { x: { $divide: [1, { $subtract: ['$n', '$n'] }] } } }))
    await twice(23, modify(1, { new: false, stmtId: 15 }))
    await twice(24, { findAndModify: 'source', query: { _id: 2 }, remove: true, stmtId: 71 })
    await twice(25, modify(99, { upsert: true }))
    await twice(
      26,
      bulk(
        [
          { update: 0, filter: { _id: 30 }, updateMods: { $inc: { n: 1 } } },
          { update: 1, filter: { _id: 27 }, updateMods: { $inc: { n: 1 } } },
          { delete: 0, filter: { _id: 8 } },
        ],
        { stmtIds: [4, 7, 6] },
      ),
    )
    await twice(
      27,
      bulk(
        [
          { insert: 0, document: { _id: 44 } },
          { insert: 1, document: { _id: 45 } },
        ],
        { errorsOnly: true },
      ),
    )
    await twice(28, { ...insert(50, 50, 51), ordered: true })
    await twice(29, { ...update(change(30), change(40, { upsert: true })), stmtIds: [70, 80] })
    await twice(29, { ...update(change(30), change(40, { upsert: true })), stmtIds: [80, 70] })
    await twice(30, { ...update(change(1), change(1), change(1)), stmtId: 10001 })
    await twice(31, { ...remove(50), stmtId: 4 })
    await send(31, { ...insert(52), stmtId: 5 })
    await send(31, { ...insert(53), stmtId: 5 })
    await twice(32, { ...insert(54, 55), stmtIds: [999, 12] })
    await twice(33, modify(30, { update: { $set: { n: 6 } } }))
    await db.createCollection('series', { timeseries: { timeField: 't', metaField: 'm' } })
    const doc = (n) => ({ _id: n, m: n, t: new Date(n * 1000) })
    await twice(34, { insert: 'series', documents: [doc(1), doc(2)] })
    await twice(35, {
      insert: 'series',
      documents: [doc(3), doc(4)],
      stmtIds: [12, 14],
      ordered: false,
    })
    await twice(36, { delete: 'series', deletes: [{ q: { _id: 3 }, limit: 1 }] })
    await twice(
      37,
      bulk(
        [
          { insert: 0, document: doc(5) },
          { insert: 0, document: doc(6) },
          { insert: 1, document: { _id: 80 } },
        ],
        { nsInfo: [{ ns: 'alpha.series' }, { ns: 'alpha.source' }] },
      ),
    )
    results.push(['series', await db.collection('series').find().sort({ _id: 1 }).toArray()])
    await send(38, { findAndModify: 'series', query: {}, remove: true })
    await send(39, { findAndModify: 'series', query: {}, update: { $set: { m: 9 } } })
    for (const [database, name] of [
      [db, 'source'],
      [client.db('beta'), 'target'],
    ])
      results.push([name, await database.collection(name).find().sort({ _id: 1 }).toArray()])
    return results
  } finally {
    await session.endSession()
  }
}
for (const replicaSet of [false, true]) {
  const oracle = await reference({ replicaSet })
  const local = await startServer({ transactions: replicaSet })
  const clients = [oracle.uri, local.uri].map(
    (uri) => new MongoClient(uri, { directConnection: true, retryWrites: false }),
  )
  try {
    const [expected, actual] = await Promise.all(
      clients.map((client) => exercise(client, replicaSet)),
    )
    assert.equal(actual.length, expected.length)
    for (const [i, value] of expected.entries()) assert.deepEqual(actual[i], value)
    console.log(
      replicaSet ? 'Replica set' : 'Standalone',
      actual.length,
      'retryable write comparisons matched',
    )
  } finally {
    await Promise.all(clients.map((c) => c.close()))
    await local.close()
    await oracle.close()
  }
}
