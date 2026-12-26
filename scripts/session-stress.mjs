import assert from 'node:assert/strict'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { MongoClient, UUID as DriverUUID } from 'mongodb'
import { EmbeddedClient, UUID } from '../dist/index.js'
import { startServer } from '../dist/server.js'

const options = { ttlMonitorIntervalMS: 0 }
const client = new EmbeddedClient(options)
try {
  const db = client.db('shop'),
    config = client.db('config'),
    records = config.collection('system.sessions')
  const ids = Array.from({ length: 10000 }, () => ({ id: new UUID() }))
  db.refreshSessions([...ids, ...ids])
  // The listing operation contributes the implicit embedded session.
  assert.equal((await db.aggregate([{ $listLocalSessions: {} }, { $count: 'n' }]).next()).n, 10001)
  const first = db.refreshLogicalSessionCache()
  db.refreshSessions(ids.slice(0, 150))
  db.endSessions(ids.slice(150, 4000))
  await first
  assert.equal(await records.countDocuments(), 10001)
  await db.refreshLogicalSessionCache()
  assert.equal(await records.countDocuments(), 6151)
  assert.equal((await config.runTTLPass(new Date(Date.now() + 1900000))).deletedCount, 6151)
  assert.equal(await records.countDocuments(), 0)
  console.log(
    '10,000 IDs, 20,000 initial touches, 3,850 queued removals and 6,151 expirations passed',
  )
} finally {
  await client.close()
}

const dir = await mkdtemp(join(tmpdir(), 'mdb-session-storage-'))
try {
  for (const incremental of [false, true]) {
    const path = join(dir, incremental ? 'delta' : 'snapshot')
    const open = () => EmbeddedClient.open({ ...options, path, incremental })
    const owner = await open()
    const db = owner.db('test'),
      session = db.startSession()
    const server = await startServer({ client: owner })
    const driver = new MongoClient(server.uri)
    try {
      const coll = session.collection('items')
      await coll.insertMany([{ n: 1 }, { n: 2 }])
      const pending = coll.find()
      await pending.next()
      const raw = { id: new DriverUUID(session.id.id.buffer) }
      await driver.db('admin').command({ killSessions: [raw] })
      assert(pending.closed)
      await db.refreshLogicalSessionCache()
      assert(
        await driver
          .db('config')
          .collection('system.sessions')
          .aggregate([{ $listSessions: {} }, { $match: { '_id.id': raw.id } }])
          .next(),
      )
    } finally {
      await driver.close()
      await server.close()
      await owner.close()
    }
    const reopened = await open()
    try {
      const records = reopened.db('config').collection('system.sessions')
      const record = await records
        .aggregate([{ $listSessions: {} }, { $match: { '_id.id': session.id.id } }])
        .next()
      assert(record._id.id instanceof UUID)
      assert.deepEqual(record._id.id, session.id.id)
      reopened.db('test').endSessions([session.id])
      await reopened.db('test').refreshLogicalSessionCache()
    } finally {
      await reopened.close()
    }
    const third = await open()
    try {
      assert.equal(
        await third.db('config').collection('system.sessions').findOne({ '_id.id': session.id.id }),
        null,
      )
      assert.equal(await third.db('test').collection('items').countDocuments(), 2)
    } finally {
      await third.close()
    }
    console.log({ incremental, crossAPICancel: true, reopened: 2, ended: true })
  }
} finally {
  await rm(dir, { recursive: true, force: true })
}
