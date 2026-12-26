import assert from 'node:assert/strict'
import { setTimeout as delay } from 'node:timers/promises'
import { MongoClient } from 'mongodb'
import { EmbeddedClient } from '../dist/index.js'
import { startServer } from '../dist/server.js'
const owner = new EmbeddedClient()
const db = owner.db('shop')
const servers = await Promise.all(
  [1, 2].map(() => startServer({ client: owner, transactions: true })),
)
const clients = servers.map(
  (server, i) => new MongoClient(server.uri, { appName: 'pool-' + i, maxPoolSize: 40 }),
)
const operations = () => db.currentOperations({ idleCursors: true }).toArray()
const n = 48
const sessions = Array.from({ length: n }, (_, i) => clients[i % clients.length].startSession())
const data = (i) => clients[i % clients.length].db('shop')
const command = (i, doc) => data(i).command(doc, { session: sessions[i], promoteLongs: false })
try {
  const log = await db.createCollection('events', { capped: true, size: 16384 })
  await log.insertOne({ _id: 1 })
  const ids = await Promise.all(
    sessions.map(
      async (_, i) =>
        (
          await command(i, {
            find: 'events',
            tailable: true,
            awaitData: true,
            comment: { reader: i },
          })
        ).cursor.id,
    ),
  )
  assert.equal(new Set(ids.map(String)).size, n)
  assert.equal((await operations()).filter((r) => r.type === 'idleCursor').length, n)
  const pending = ids.map((id, i) =>
    command(i, { getMore: id, collection: 'events', maxTimeMS: 15000 }).then(
      (res) => res.cursor.nextBatch[0]?._id,
      (e) => e.code,
    ),
  )
  let running = []
  for (let i = 0; i < 500; i++) {
    const rows = await operations()
    running = rows.filter((r) => r.op === 'getmore')
    if (running.length === n) {
      assert.equal(rows.filter((r) => r.type === 'idleCursor').length, 0)
      break
    }
    await delay(10)
  }
  assert.equal(running.length, n)
  assert.equal(new Set(running.map((op) => op.opid)).size, n)
  assert.equal(new Set(running.map((op) => op.connectionId)).size, n)
  const killed = running.filter((row) => row.command.comment.reader % 3 === 1)
  await Promise.all(
    killed.map((row, i) =>
      i % 2 ? db.killOp(row.opid) : clients[0].db('admin').command({ killOp: 1, op: row.opid }),
    ),
  )
  await Promise.all(pending.filter((_, i) => i % 3 === 1))
  await log.insertOne({ _id: 2 })
  assert.deepEqual(
    await Promise.all(pending),
    ids.map((_, i) => (i % 3 === 1 ? 11601 : 2)),
  )
  const idle = (await operations()).filter((r) => r.type === 'idleCursor')
  assert.equal(idle.length, n - killed.length)
  for (const row of idle) {
    assert.equal(Number(row.cursor.nDocsReturned), 2)
    assert.equal(Number(row.cursor.nBatchesReturned), 2)
  }
  await Promise.all(ids.map((id, i) => command(i, { killCursors: 'events', cursors: [id] })))
  assert.equal((await operations()).filter((r) => r.ns === 'shop.events').length, 0)
  const streams = Array.from({ length: 512 }, () => log.watch())
  const listeners = streams.map((stream) =>
    stream.next().then(
      (row) => row.documentKey._id,
      (e) => e.code,
    ),
  )
  const active = (await db.currentOp({ ns: 'shop.events' })).inprog
  assert.equal(active.length, streams.length)
  await Promise.all(active.filter((_, i) => i % 2 === 0).map((r) => db.killOp(r.opid)))
  await log.insertOne({ _id: 3 })
  assert.deepEqual(
    await Promise.all(listeners),
    streams.map((_, i) => (i % 2 ? 3 : 11601)),
  )
  await Promise.all(streams.map((stream) => stream.close()))
  assert.deepEqual((await db.currentOp({ ns: 'shop.events' })).inprog, [])
  console.log(
    '48 concurrent getMore operations across two listeners and 512 embedded streams released all waits',
  )
} finally {
  await Promise.all(sessions.map((s) => s.endSession()))
  await Promise.all(clients.map((c) => c.close()))
  await Promise.all(servers.map((s) => s.close()))
  await owner.close()
}
