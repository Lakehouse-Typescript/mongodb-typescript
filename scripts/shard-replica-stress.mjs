import assert from 'node:assert/strict'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { MongoClient, ReadPreference } from 'mongodb'
import { startShardedCluster } from '../dist/server.js'

const directory = await mkdtemp(join(tmpdir(), 'shard-stress-'))
let cluster, client, items, admin
const ns = 'sales.items'
const rounds = 12,
  batch = 16
const replicaTags = ['a', 'b', 'c'].map((rack) => ({ rack }))
async function open(options = {}) {
  cluster = await startShardedCluster({ directory, balancerIntervalMS: 600000, ...options })
  client = new MongoClient(cluster.uri, { maxPoolSize: 24 })
  admin = client.db('admin')
  items = client.db('sales').collection('items')
}
async function verify(n) {
  for (const tags of replicaTags) {
    const readPreference = new ReadPreference('nearest', [tags])
    const rows = await items.find({}, { readPreference }).sort({ x: 1 }).toArray()
    assert.deepEqual(
      rows.map((r) => r.x),
      [-1, 1],
    )
    for (const row of rows) {
      const expected = Array.from(
        { length: (n * batch) / 2 },
        (_, i) => 2 * i + (row.x > 0 ? 1 : 0),
      )
      assert.equal(row.hits, expected.length)
      assert.deepEqual(
        row.applied.sort((a, b) => a - b),
        expected,
      )
    }
  }
}
try {
  await open({ replicaTags, writeConcernModes: { twoRacks: { rack: 2 } } })
  await admin.command({ shardCollection: ns, key: { x: 1 } })
  await admin.command({ split: ns, middle: { x: 0 } })
  await items.insertMany([-1, 1].map((x) => ({ _id: x, x, hits: 0, applied: [] })))
  await admin.command({ moveChunk: ns, to: 'shard1', find: { x: 1 } })
  for (let i = 0; i < rounds; i++) {
    const [a, b] = cluster.shards
    const offline = cluster.shards[i % 2].primary
    await offline.stop()
    const writes = Array.from({ length: batch }, async (_, j) => {
      const index = i * batch + j
      const r = await items.updateOne(
        { x: j % 2 ? 1 : -1 },
        { $inc: { hits: 1 }, $push: { applied: index } },
        { writeConcern: { w: 'twoRacks', wtimeoutMS: 5000 } },
      )
      assert.equal(r.modifiedCount, 1)
    })
    await Promise.all([
      ...writes,
      a.stepDown(),
      b.stepDown(),
      admin.command({ moveChunk: ns, to: i % 2 ? 'shard1' : 'shard0', find: { x: 1 } }),
    ])
    await offline.restart()
    await verify(i + 1)
  }
  await client.close()
  await cluster.close()
  await open()
  await verify(rounds)
  console.log(
    rounds * batch,
    'concurrent increments,',
    rounds * 3,
    'primary changes and',
    rounds,
    'range moves verified on every voter and after restart',
  )
} finally {
  await client?.close()
  await cluster?.close()
  await rm(directory, { recursive: true, force: true })
}
