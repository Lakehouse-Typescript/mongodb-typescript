import { certificates } from './certificates.mjs'
import assert from 'node:assert/strict'
import { setTimeout as delay } from 'node:timers/promises'
import { MongoClient } from 'mongodb'
import { localReplica as startReplicaSet } from './local-replica.mjs'

const set = await startReplicaSet({ setName: 'handoff' })
const clients = [set.uri, ...set.members.map((n) => n.uri)].map(
  (uri) =>
    new MongoClient(uri, {
      serverSelectionTimeoutMS: 5000,
      heartbeatFrequencyMS: 500,
      monitorCommands: true,
    }),
)
const [driver, ...direct] = clients
const ledger = (c) => c.db('shop').collection('ledger')
const rounds = 32,
  writers = 12
let attempts = 0
driver.on('commandStarted', (e) => {
  if (e.commandName === 'update') attempts++
})
try {
  await Promise.all(clients.map((c) => c.connect()))
  await ledger(driver).insertMany(Array.from({ length: writers }, (_, i) => ({ _id: i, value: 0 })))
  for (let round = 1; round <= rounds; round++) {
    const successor = (set.primary.id + 1) % direct.length
    const writes = Array.from({ length: writers }, (_, i) =>
      ledger(driver).updateOne(
        { _id: i },
        { $inc: { value: 1 } },
        { writeConcern: { w: 3, wtimeoutMS: 3000 } },
      ),
    )
    const election = direct[successor].db('admin').command({ replSetStepUp: 1 })
    const results = await Promise.all([...writes, election])
    assert(results.slice(0, -1).every((r) => r.modifiedCount === 1))
    assert.equal(set.primary.id, successor)
    const deadline = Date.now() + 5000
    while (driver.topology.description.servers.get(set.primary.host)?.type !== 'RSPrimary') {
      assert(Date.now() < deadline, 'Driver missed an election')
      await delay(10)
    }
    const hashes = await Promise.all(
      direct.map(async (c) => {
        const rows = await ledger(c).find().sort({ _id: 1 }).toArray()
        assert.equal(rows.length, writers)
        assert(rows.every((row, i) => row._id === i && row.value === round))
        return (await c.db('shop').command({ dbHash: 1 })).md5
      }),
    )
    assert.equal(new Set(hashes).size, 1)
  }
  console.log({
    elections: rounds,
    writes: rounds * writers,
    attempts,
    verifiedRows: rounds * writers * direct.length,
  })
} finally {
  await Promise.all(clients.map((c) => c.close()))
  await set.close()
}

const certs = await certificates()
try {
  for (const host of ['127.0.0.1', '::1']) {
    const tls = host === '127.0.0.1'
    const server = await startReplicaSet({
      database: 'shop',
      host,
      ...(tls && {
        tls: { cert: certs.server.cert, key: certs.server.key, ca: certs.ca },
        auth: {
          users: [
            {
              user: certs.writer.user,
              db: '$external',
              roles: [{ role: 'readWrite', db: 'shop' }],
            },
          ],
        },
      }),
    })
    const client = new MongoClient(server.uri, {
      heartbeatFrequencyMS: 500,
      serverSelectionTimeoutMS: 5000,
      socketTimeoutMS: 5000,
      ...(tls && {
        tlsCAFile: certs.caFile,
        tlsCertificateKeyFile: certs.writer.file,
        authMechanism: 'MONGODB-X509',
      }),
    })
    try {
      const items = client.db().collection('items')
      await items.insertOne({ _id: 1, n: 0 })
      for (let k = 0; k < 6; k++) {
        const old = server.primary
        await old.stop()
        assert.notEqual(old.id, server.primary.id)
        const deadline = Date.now() + 5000
        while (client.topology.description.servers.get(server.primary.host)?.type !== 'RSPrimary') {
          assert(Date.now() < deadline, 'Primary discovery timed out')
          await delay(10)
        }
        await items.updateOne({ _id: 1 }, { $inc: { n: 1 } })
        await old.restart()
        assert.equal((await items.findOne({}, { readPreference: 'secondary' })).n, k + 1)
      }
      console.log({ host, mutualTLS: tls, elections: 6 })
    } finally {
      await client.close()
      await server.close()
    }
  }
} finally {
  await certs.close()
}
