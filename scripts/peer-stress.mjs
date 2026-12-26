import assert from 'node:assert/strict'
import { MongoClient } from 'mongodb'
import { fixture, until } from './peer-fixture.mjs'
import { startReplicaMember } from '../dist/server.js'

const rounds = 16,
  writers = 8
const f = await fixture(3, 1800)
const nodes = [],
  clients = []
let attempts = 0
const writeConcern = { w: 3, wtimeoutMS: 8000 }
const rows = (c) => c.db('accounts').collection('ledger')
try {
  for (const config of f.configs)
    nodes.push(
      await startReplicaMember({
        ...config,
        checkpointInterval: 16,
        onError: (e) => console.error(e),
      }),
    )
  const primary = () => nodes.find((n) => n.isPrimary)
  await until(primary)
  const connect = (uri) => {
    const c = new MongoClient(uri, {
      heartbeatFrequencyMS: 500,
      serverSelectionTimeoutMS: 8000,
      monitorCommands: true,
    })
    clients.push(c)
    return c
  }
  const c = connect(nodes[0].uri)
  const direct = nodes.map((n) => connect(n.directUri))
  await Promise.all(clients.map((c) => c.connect()))
  c.on('commandStarted', (e) => {
    if (e.commandName === 'update') attempts++
  })
  await rows(c).insertMany(
    Array.from({ length: writers }, (_, i) => ({ _id: i, n: 0 })),
    { writeConcern },
  )
  for (let round = 1; round <= rounds; round++) {
    const target = (primary().id + 1) % nodes.length
    const election = direct[target].db('admin').command({ replSetStepUp: 1 })
    const writes = Array.from({ length: writers }, (_, i) =>
      rows(c).updateOne({ _id: i }, { $inc: { n: 1 } }, { writeConcern }),
    )
    const [_, ...replies] = await Promise.all([election, ...writes])
    assert.ok(replies.every((r) => r.modifiedCount === 1))
    assert.equal(primary().id, target)
    await until(
      () =>
        c.topology.description.servers.get('127.0.0.1:' + nodes[target].port)?.type === 'RSPrimary',
    )
    const hashes = await Promise.all(
      direct.map(async (node) => {
        const data = await rows(node)
          .find({}, { readPreference: 'secondaryPreferred' })
          .sort({ _id: 1 })
          .toArray()
        assert.equal(data.length, writers)
        assert.ok(data.every((r, i) => r.n === round && r._id === i))
        return (await node.db('accounts').command({ dbHash: 1 })).md5
      }),
    )
    assert.equal(new Set(hashes).size, 1)
  }
  console.log({
    elections: rounds,
    writes: rounds * writers,
    attempts,
    verifiedRows: rounds * writers * nodes.length,
  })
} finally {
  await Promise.all(clients.map((c) => c.close()))
  await Promise.all(nodes.map((n) => n.close()))
  await f.close()
}
