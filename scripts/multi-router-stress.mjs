import assert from 'node:assert/strict'
import { randomBytes } from 'node:crypto'
import { join } from 'node:path'
import { MongoClient } from 'mongodb'
import { startShardedCluster } from '../dist/server.js'
import { shardServices } from './shard-fixture.mjs'
import { until } from './peer-fixture.mjs'

const rounds = 12
const services = await shardServices({
  routerGroup: randomBytes(12).toString('hex'),
  replicasPerShard: 3,
})
const open = new Set()
async function start(name) {
  const router = await startShardedCluster({
    directory: join(services.configServices.ca.folder, name),
    networkShards: services.networkShards,
    balancerIntervalMS: 600000,
  })
  const client = new MongoClient(router.uri, { retryReads: false, retryWrites: false })
  const handle = {
    client,
    admin: client.db('admin'),
    items: client.db('shop').collection('items'),
    async close() {
      await client.close()
      await router.close()
      open.delete(handle)
    },
  }
  open.add(handle)
  return handle
}
const close = () => Promise.all([...open].map((r) => r.close()))
const ns = 'shop.items'
const move = (to) => ({ moveChunk: ns, find: { x: 1 }, to })

async function version(reader, readPreference) {
  const rows = await reader.items.find({}, { readPreference }).sort({ x: 1 }).toArray()
  assert.deepEqual(
    rows.map((r) => [r._id, r.x]),
    [
      [1, -1],
      [2, 1],
    ],
  )
  assert.equal(rows[0].n, rows[1].n, 'A read mixed transaction versions')
  return rows[0].n
}

try {
  const writer = await start('writer')
  await writer.admin.command({ shardCollection: ns, key: { x: 1 } })
  await writer.admin.command({ split: ns, middle: { x: 0 } })
  await writer.admin.command(move('shard1'))
  await writer.items.insertMany([
    { _id: 1, x: -1, n: 0 },
    { _id: 2, x: 1, n: 0 },
  ])
  const modes = ['primary', 'secondary', 'nearest']
  const readers = await Promise.all(modes.map(start))
  const watch = readers[0].items.watch([], { maxAwaitTimeMS: 100 })
  assert.equal(await watch.tryNext(), null)
  const token = watch.resumeToken
  await watch.close()
  const counts = modes.map(() => 0)
  const positions = modes.map(() => 0)
  let done = false
  async function observe(reader, i) {
    while (!done) {
      const current = await version(reader, modes[i])
      assert.ok(current >= positions[i] && current <= rounds)
      positions[i] = current
      counts[i]++
    }
  }
  async function write() {
    try {
      for (let round = 1; round <= rounds; round++) {
        await writer.client.withSession(async (session) => {
          session.startTransaction({ writeConcern: { w: 3 } })
          for (const x of [-1, 1]) {
            const result = await writer.items.updateOne(
              { x, n: round - 1 },
              { $inc: { n: 1 } },
              { session },
            )
            assert.equal(result.modifiedCount, 1)
          }
          await session.commitTransaction()
        })
        if (round % 2 === 0) {
          await writer.admin.command(move(round % 4 === 2 ? 'shard0' : 'shard1'))
          await until(() => positions.every((n) => n === round))
        }
      }
    } finally {
      done = true
    }
  }
  const results = await Promise.allSettled([...readers.map(observe), write()])
  for (const result of results) if (result.status === 'rejected') throw result.reason
  assert.deepEqual(
    positions,
    modes.map(() => rounds),
  )
  await close()
  const fresh = await start('new-router')
  for (const mode of modes) assert.equal(await version(fresh, mode), rounds)
  const replay = fresh.items.watch([], { resumeAfter: token, maxAwaitTimeMS: 100 })
  for (let n = 1; n <= rounds; n++) {
    const pair = [await until(() => replay.tryNext()), await until(() => replay.tryNext())]
    assert.deepEqual(
      pair.map((e) => e.documentKey.x).sort((a, b) => a - b),
      [-1, 1],
    )
    assert.deepEqual(
      pair.map((e) => e.updateDescription.updatedFields.n),
      [n, n],
    )
    assert.deepEqual(pair[0].lsid, pair[1].lsid)
    assert.deepEqual(pair[0].txnNumber, pair[1].txnNumber)
  }
  assert.equal(await replay.tryNext(), null)
  await replay.close()
  console.log(
    counts.reduce((a, b) => a + b, 0),
    'consistent snapshots across',
    rounds,
    'transactions,',
    rounds / 2,
    'migrations and',
    rounds * 2,
    'replayed updates',
  )
} finally {
  await close()
  await services.close()
}
