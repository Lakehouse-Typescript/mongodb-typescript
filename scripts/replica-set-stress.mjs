import assert from 'node:assert/strict'
import { MongoClient } from 'mongodb'
import { startReplicaSet } from '../dist/server.js'

const set = await startReplicaSet({
  snapshotHistory: { maxVersions: 96 },
  changeHistory: { maxEvents: 40 },
})
const clients = set.members.map((n) => new MongoClient(n.uri, { serverSelectionTimeoutMS: 3500 }))
const databases = ['east', 'west', 'south', 'north']
const table = (client, db) => client.db(db).collection('ledger')
let reads = 0,
  commits = 0

async function write() {
  await set.client.transaction(async (tx) => {
    for (const db of databases) await table(tx, db).updateOne({ _id: 1 }, { $inc: { n: 1 } })
  })
  commits++
}
async function check(client, expected, session) {
  for (const name of databases) {
    const row = await table(client, name).findOne({ _id: 1 }, { session, hint: { n: 1 } })
    assert.equal(row.n, expected)
    reads++
  }
}
async function consistent(client) {
  const session = client.startSession({ snapshot: true })
  try {
    const row = await table(client, databases[0]).findOne({ _id: 1 }, { session })
    await check(client, row.n, session)
  } finally {
    await session.endSession()
  }
}
async function digest(client) {
  return Promise.all(
    databases.map(async (name) => {
      const r = await client.db(name).command({ dbHash: 1 })
      return [r.md5, r.uuids.ledger.toString('hex')]
    }),
  )
}
try {
  await Promise.all(clients.map((c) => c.connect()))
  for (const name of databases) {
    await table(set.client, name).insertOne({ _id: 1, n: 0 })
    await table(set.client, name).createIndex({ n: 1 })
  }
  for (let round = 0; round < 16; round++) {
    const lagging = 1 + (round % 2),
      live = 3 - lagging,
      before = commits
    set.members[lagging].pauseReplication()
    const writer = async () => {
      for (let i = 0; i < 64; i++) {
        await write()
        if (i % 4 === 3) await new Promise((resolve) => setImmediate(resolve))
      }
    }
    await Promise.all([
      writer(),
      ...Array.from({ length: 16 }, async (_, i) => {
        for (let j = 0; j < 4; j++) await consistent(clients[i % 2 ? live : 0])
      }),
    ])
    await check(clients[lagging], before)
    await check(clients[live], commits)
    set.members[lagging].resumeReplication()
    await check(clients[lagging], commits)
    const [primary, a, b] = await Promise.all(clients.map(digest))
    assert.deepEqual(a, primary)
    assert.deepEqual(b, primary)
  }
  console.log({ commits, databases: databases.length, reads, catchUps: 16 })
} finally {
  await Promise.all(clients.map((c) => c.close()))
  await set.close()
}
