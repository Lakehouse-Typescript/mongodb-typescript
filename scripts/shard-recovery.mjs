import assert from 'node:assert/strict'
import { fork } from 'node:child_process'
import { once } from 'node:events'
import fs from 'node:fs/promises'
import { syncBuiltinESMExports } from 'node:module'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { MongoClient, MaxKey } from 'mongodb'
import { startShardedCluster } from '../dist/server.js'

async function interrupt(directory, phase, mode) {
  const cluster = await startShardedCluster({ directory, balancerIntervalMS: 600000 })
  const client = new MongoClient(cluster.uri)
  await client.connect()
  for (const shard of cluster.shards)
    if (shard.members.length > 1) await shard.members.find((m) => m.secondary).stop()
  const rename = fs.rename
  fs.rename = async (from, to) => {
    if (to !== join(directory, 'catalog.bson')) return rename(from, to)
    if (phase === 'after') await rename(from, to)
    process.send(phase)
    await new Promise(() => {})
  }
  syncBuiltinESMExports()
  if (mode === 'auto') await cluster.runBalancerRound()
  else await client.db('admin').command({ moveChunk: 'shop.items', find: { x: 1 }, to: 'shard1' })
  throw Error('Migration completed without reaching the interruption')
}
async function verify(phase, mode, replicasPerShard) {
  const directory = await fs.mkdtemp(join(tmpdir(), 'router-recovery-'))
  let child, cluster, client
  try {
    cluster = await startShardedCluster({ directory, replicasPerShard, balancerIntervalMS: 600000 })
    client = new MongoClient(cluster.uri)
    const admin = client.db('admin')
    await admin.command({ shardCollection: 'shop.items', key: { x: 1 } })
    await admin.command({ split: 'shop.items', middle: { x: 0 } })
    const rows = Array.from({ length: 64 }, (_, i) => ({ _id: i, x: i - 32 }))
    await client.db('shop').collection('items').insertMany(rows)
    if (mode === 'auto') {
      await admin.command({ addShardToZone: 'shard1', zone: 'west' })
      await admin.command({
        updateZoneKeyRange: 'shop.items',
        min: { x: 0 },
        max: { x: new MaxKey() },
        zone: 'west',
      })
    }
    await client.close()
    await cluster.close()
    child = fork(new URL(import.meta.url), [directory, phase, mode], { execArgv: [] })
    const exit = once(child, 'exit')
    const [observed] = await Promise.race([
      once(child, 'message', { signal: AbortSignal.timeout(30000) }),
      exit,
    ])
    assert.equal(observed, phase)
    child.kill('SIGKILL')
    await exit
    cluster = await startShardedCluster({ directory, balancerIntervalMS: 600000 })
    client = new MongoClient(cluster.uri)
    assert.deepEqual(
      await client.db('shop').collection('items').find().sort({ _id: 1 }).toArray(),
      rows,
    )
    const count = async (s) => (await s.stats()).find((t) => t.ns === 'shop.items')?.count ?? 0
    assert.deepEqual(
      await Promise.all(cluster.shards.map(count)),
      phase === 'before' ? [64, 0] : [32, 32],
    )
    if (mode === 'auto') {
      const result = await client.db('admin').command({ balancerCollectionStatus: 'shop.items' })
      assert.equal(result.balancerCompliant, phase === 'after')
    }
    for (const s of cluster.shards) {
      assert.equal(s.members.length, replicasPerShard)
      const expected = await s.stats()
      for (const member of s.members) {
        assert.deepEqual(await member.stats(), expected)
        assert.equal(
          (await fs.readdir(member.directory)).filter((f) => /^[a-f0-9]{64}\.bson$/.test(f)).length,
          1,
        )
      }
    }
    await client.db('admin').command({
      moveChunk: 'shop.items',
      find: { x: 1 },
      to: phase === 'before' ? 'shard1' : 'shard0',
    })
    assert.deepEqual(
      await Promise.all(cluster.shards.map(count)),
      phase === 'before' ? [32, 32] : [64, 0],
    )
  } finally {
    if (child && child.exitCode === null && child.signalCode === null) child.kill('SIGKILL')
    await client?.close()
    await cluster?.close()
    await fs.rm(directory, { recursive: true, force: true })
  }
}
if (process.send) await interrupt(process.argv[2], process.argv[3], process.argv[4])
else {
  for (const replicas of [1, 3])
    for (const mode of ['manual', 'auto'])
      for (const phase of ['before', 'after']) await verify(phase, mode, replicas)
  console.log(
    'All eight manual and automatic migration crash cases passed with single and replicated shards',
  )
}
