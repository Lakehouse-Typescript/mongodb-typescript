import { test } from 'node:test'
import assert from 'node:assert/strict'
import { mkdtemp, rm, readdir, readFile, writeFile, rename } from 'node:fs/promises'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
import { setTimeout as delay } from 'node:timers/promises'
import { MongoClient } from 'mongodb'
import { startShardedCluster } from '../dist/server.js'

async function until(fn) {
  const deadline = Date.now() + 12000
  while (!(await fn())) {
    if (Date.now() > deadline) throw Error('Configuration election or replication timed out')
    await delay(25)
  }
}
async function identical(config) {
  await until(async () => {
    const revisions = await Promise.all(
      config.members.map(async (m) => (await m.status()).revision),
    )
    return revisions[0] && new Set(revisions).size === 1
  })
}
const ns = 'shop.items'
async function setup(t, options = {}) {
  const directory = await mkdtemp(join(tmpdir(), 'config-set-'))
  let cluster, client
  const close = async () => {
    await client?.close()
    await cluster?.close()
  }
  t.after(async () => {
    await close()
    await rm(directory, { recursive: true, force: true })
  })
  async function open(options = {}) {
    cluster = await startShardedCluster({ directory, balancerIntervalMS: 600000, ...options })
    client = new MongoClient(cluster.uri, {
      retryReads: false,
      retryWrites: false,
      serverSelectionTimeoutMS: 5000,
    })
    const admin = client.db('admin'),
      items = client.db('shop').collection('items')
    const chunks = async () =>
      (await client.db('config').collection('chunks').find().sort({ min: 1 }).toArray()).map(
        (c) => c.shard,
      )
    return { directory, client, cluster, config: cluster.config, items, admin, chunks, close, open }
  }
  const ctx = await open({ configServers: 3, ...options })
  await ctx.admin.command({ shardCollection: ns, key: { x: 1 } })
  await ctx.admin.command({ split: ns, middle: { x: 0 } })
  await ctx.items.insertMany([
    { _id: 1, x: -1 },
    { _id: 2, x: 1 },
  ])
  await identical(ctx.config)
  return ctx
}
const move = { moveChunk: ns, find: { x: 1 }, to: 'shard1' }
test('configuration leadership changes preserve placement and elect after unexpected exit', async (t) => {
  const { config, directory, admin, items, close, open, chunks } = await setup(t)
  assert.equal(new Set(config.members.map((m) => m.pid)).size, 3)
  assert.equal((await readdir(directory)).includes('catalog.bson'), false)
  const term = config.term,
    first = config.primary
  await config.stepDown()
  assert.notEqual(config.primary, first)
  assert.ok(config.term > term)
  const killed = config.primary
  process.kill(killed.pid, 'SIGKILL')
  await until(() => config.primary && config.primary !== killed)
  await admin.command(move)
  assert.deepEqual(await chunks(), ['shard0', 'shard1'])
  await killed.restart()
  await identical(config)
  assert.equal(await items.countDocuments(), 2)
  const latest = config.term
  await close()
  await assert.rejects(open({ configServers: 1 }), { code: 72 })
  const restored = await open()
  assert.ok(restored.config.term > latest)
  assert.deepEqual(await restored.chunks(), ['shard0', 'shard1'])
  assert.equal(await restored.items.countDocuments(), 2)
})
test('a missing configuration majority freezes routing while data and cross-shard transactions continue', async (t) => {
  const { config, admin, items, client, cluster, chunks, close, open } = await setup(t, {
    replicasPerShard: 3,
  })
  await admin.command(move)
  await identical(config)
  const [a, b] = config.members.filter((m) => !m.primary)
  const original = (await config.primary.status()).revision
  await a.stop()
  await b.stop()
  assert.equal(config.primary, undefined)
  await assert.rejects(admin.command({ split: ns, middle: { x: 2 } }), { code: 133 })
  await assert.rejects(admin.command({ ...move, to: 'shard0' }), { code: 133 })
  await assert.rejects(admin.command({ addShardToZone: 'shard0', zone: 'west' }), { code: 133 })
  assert.deepEqual(await chunks(), ['shard0', 'shard1'])
  await items.insertOne({ _id: 3, x: 2 })
  await items.updateOne({ x: -1 }, { $inc: { amount: 1 } })
  await client.withSession(async (session) => {
    session.startTransaction()
    await items.insertOne({ _id: 4, x: -2 }, { session })
    await items.insertOne({ _id: 5, x: 3 }, { session })
    await session.commitTransaction()
  })
  assert.equal(await items.countDocuments(), 5)
  for (const shard of cluster.shards) await shard.stepDown()
  await a.restart()
  assert.equal((await config.primary.status()).revision, original)
  await b.restart()
  await close()
  const again = await open()
  assert.equal((await again.items.findOne({ _id: 1 })).amount, 1)
  assert.equal(await again.items.countDocuments(), 5)
  assert.deepEqual(await again.chunks(), ['shard0', 'shard1'])
  await again.admin.command({ split: ns, middle: { x: 2 } })
  await close()
  const next = await open()
  assert.deepEqual(await next.chunks(), ['shard0', 'shard1', 'shard1'])
  assert.equal(await next.items.countDocuments(), 5)
})
test('configuration recovery uses a surviving majority and preserves a damaged voter before repair', async (t) => {
  const { config, admin, close, open } = await setup(t)
  await admin.command(move)
  await identical(config)
  await close()
  const path = config.members[0].directory
  const bytes = Buffer.from('damaged')
  await writeFile(join(path, 'peer.bson'), bytes)
  const again = await open()
  const damaged = again.config.members[0]
  assert.equal(damaged.online, false)
  await damaged.repair()
  await identical(again.config)
  const backup = (await readdir(config.directory)).find((s) => s.startsWith('member-0.saved-'))
  assert.deepEqual(await readFile(join(config.directory, backup, 'peer.bson')), bytes)
  assert.deepEqual(await again.chunks(), ['shard0', 'shard1'])
  await close()
  await rm(path, { recursive: true })
  const recovered = await open()
  await identical(recovered.config)
  assert.deepEqual(await recovered.chunks(), ['shard0', 'shard1'])
  await close()
  for (const m of config.members.slice(0, 2)) await rm(m.directory, { recursive: true })
  await assert.rejects(open(), { code: 14 })
})
test('a missing configuration directory cannot silently bootstrap an empty replacement', async (t) => {
  const { config, directory, open, close } = await setup(t)
  await close()
  await rename(config.directory, join(directory, 'offline'))
  await assert.rejects(open(), { code: 14 })
  await assert.rejects(open({ configServers: 3 }), { code: 14 })
  await rename(join(directory, 'offline'), config.directory)
  const again = await open()
  assert.equal(await again.items.countDocuments(), 2)
})
test('a returning data voter repairs a torn decision and stale decisions cannot undo an epoch change', async (t) => {
  const { cluster, close, open } = await setup(t, { replicasPerShard: 3 })
  const files = cluster.shards[0].members.map((m) => join(m.directory, 'decision.bson'))
  await close()
  const saved = await readFile(files[0])
  await writeFile(files[0], saved.subarray(0, 38))
  const ctx = await open()
  assert.deepEqual(await readFile(files[0]), saved)
  await ctx.admin.command(move)
  await ctx.items.deleteOne({ x: 1 })
  await close()
  const again = await open()
  assert.equal(await again.items.countDocuments(), 1)
  assert.deepEqual(await again.chunks(), ['shard0', 'shard1'])
})
test('configuration settings preserve legacy layouts and validate membership before startup', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'config-options-'))
  t.after(() => rm(directory, { recursive: true, force: true }))
  for (const configServers of [0, 2.5, 8])
    await assert.rejects(startShardedCluster({ directory, configServers }), { code: 2 })
  const cluster = await startShardedCluster({ directory })
  assert.equal(cluster.config, undefined)
  await cluster.close()
  await assert.rejects(startShardedCluster({ directory, configServers: 3 }), { code: 72 })
  await (await startShardedCluster({ directory })).close()
})

test('a missing decision is not a vote for empty history and rejoining members restore their decision', async (t) => {
  const { cluster, items, close, open } = await setup(t, { replicasPerShard: 3 })
  const [a, b, c] = cluster.shards[0].members
  const path = (m) => join(m.directory, 'decision.bson')
  await c.stop()
  await items.updateOne({ x: 1 }, { $set: { state: 'updated' } })
  await rm(path(c))
  await c.restart()
  const latest = await readFile(path(a))
  assert.deepEqual(await readFile(path(c)), latest)
  await close()
  await rm(path(a))
  await rm(path(b))
  await assert.rejects(open(), { code: 14 })
  assert.deepEqual(await readFile(path(c)), latest)
  await writeFile(path(a), latest)
  const restored = await open()
  assert.equal((await restored.items.findOne({ x: 1 })).state, 'updated')
  assert.deepEqual(await readFile(path(b)), latest)
})
