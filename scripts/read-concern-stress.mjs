import assert from 'node:assert/strict'
import { MongoClient } from 'mongodb'
import { EmbeddedClient } from '../dist/index.js'
import { startServer } from '../dist/server.js'

const maxVersions = 64
const owner = new EmbeddedClient({
  snapshotHistory: { maxVersions },
  changeHistory: { maxEvents: 2 },
})
const servers = await Promise.all(
  [1, 2].map(() => startServer({ client: owner, transactions: true })),
)
const clients = servers.map((server) => new MongoClient(server.uri))
const names = ['north', 'south', 'east', 'west']
const source = owner.db(names[0])
const table = (client, index) => client.db(names[index % names.length]).collection('stock')
const versions = []
async function commit(n) {
  await owner.transaction(async (tx) => {
    for (const [index] of names.entries()) {
      const c = table(tx, index)
      if (n === 0) await c.insertOne({ _id: index, n })
      else await c.updateOne({ _id: index }, { $inc: { n: 1 } })
    }
  })
  const current = source.operationTime
  if (n) assert(current.compare(versions[n - 1]) > 0)
  versions.push(current)
}
const at = (n) => ({ readConcern: { level: 'snapshot', atClusterTime: versions[n] } })
const readers = Array.from({ length: 32 }, (_, i) => ({ client: clients[i % clients.length], i }))
let checked = 0
try {
  await Promise.all(clients.map((client) => client.connect()))
  await commit(0)
  for (let round = 0; round < 16; round++) {
    const first = round * maxVersions
    const snapshots = readers.map(({ client, i }) => ({
      client,
      i,
      session: client.startSession({ snapshot: true }),
    }))
    try {
      await Promise.all(
        snapshots.map(async ({ client, i, session }) => {
          assert.equal((await table(client, i).findOne({}, { session })).n, first)
        }),
      )
      for (let n = first + 1; n <= first + maxVersions; n++) await commit(n)
      await Promise.all(
        snapshots.map(async ({ client, i, session }) => {
          assert.equal((await table(client, i + 1).findOne({}, { session })).n, first)
          checked++
        }),
      )
      // Check each retained revision from every database, including both boundaries.
      for (let n = first; n <= first + maxVersions; n++)
        for (const [i] of names.entries()) {
          assert.deepEqual(await table(owner, i).findOne({}, at(n)), { _id: i, n })
          checked++
        }
      if (first) await assert.rejects(table(owner, 0).findOne({}, at(first - 1)), { code: 239 })
    } finally {
      await Promise.all(snapshots.map(({ session }) => session.endSession()))
    }
  }
  console.log({
    transactions: versions.length - 1,
    databases: names.length,
    listeners: clients.length,
    checked,
  })
} finally {
  await Promise.all(clients.map((c) => c.close()))
  await Promise.all(servers.map((s) => s.close()))
  await owner.close()
}
