import assert from 'node:assert/strict'
import { test } from 'node:test'
import { mkdtemp, readFile, writeFile, rename, readdir, rm } from 'node:fs/promises'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
import { MongoClient, ReadPreference } from 'mongodb'
import { startShardedCluster } from '../dist/server.js'
import { readSnapshot, snapshot } from '../dist/storage/storage.js'

const ns = 'shop.items'
async function setup(t, shards = 1, options = {}) {
  const directory = await mkdtemp(join(tmpdir(), 'shard-replicas-'))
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
      db = client.db('shop'),
      coll = db.collection('items')
    return { directory, cluster, client, admin, db, coll, shard: cluster.shards[0], open, close }
  }
  const f = await open({ shards, replicasPerShard: 3, ...options })
  await f.admin.command({ shardCollection: ns, key: { x: 1 } })
  return f
}
async function until(predicate) {
  const until = Date.now() + 10000
  while (!(await predicate())) {
    if (Date.now() > until) throw Error('Timed out waiting for the shard')
    await new Promise((resolve) => setTimeout(resolve, 15))
  }
}
const count = async (member) => (await member.stats()).find((t) => t.ns === ns)?.count ?? 0
async function counts(shard) {
  return Promise.all(shard.members.map(count))
}
const image = async (member) =>
  join(
    member.directory,
    (await readdir(member.directory)).find((f) => /^[a-f0-9]{64}\.bson$/.test(f)),
  )

test('independent shard voters select a primary, route secondary reads and persist election terms', async (t) => {
  const { shard, coll, close, open, directory } = await setup(t)
  assert.equal(new Set(shard.members.map((m) => m.pid)).size, 3)
  assert.equal(shard.pid, shard.primary.pid)
  await coll.insertOne({ _id: 1, x: 1 }, { writeConcern: { w: 3 } })
  assert.deepEqual(await counts(shard), [1, 1, 1])
  const primary = shard.primary,
    term = shard.term
  const reads = shard.members.map((m) => m.reads)
  assert.equal((await coll.findOne({ x: 1 }, { readPreference: 'secondary' }))._id, 1)
  assert.equal(primary.reads, reads[primary.id])
  assert.ok(shard.members.some((m) => m.secondary && m.reads > reads[m.id]))
  await shard.stepDown()
  assert.notEqual(shard.primary.id, primary.id)
  assert.ok(shard.term > term)
  const elected = shard.primary
  const previousTerm = shard.term
  process.kill(elected.pid, 'SIGKILL')
  await until(() => shard.primary && shard.primary !== elected)
  assert.ok(shard.term > previousTerm)
  await coll.insertOne({ _id: 2, x: 2 }, { writeConcern: { w: 'majority' } })
  await elected.restart()
  assert.deepEqual(await counts(shard), [2, 2, 2])
  const finalTerm = shard.term
  for (const m of shard.members) {
    const vote = await readSnapshot(await readFile(join(m.directory, 'vote.bson')))
    assert.equal(vote.term, finalTerm)
    assert.equal(vote.candidate, shard.primary.id)
  }
  await close()
  await assert.rejects(startShardedCluster({ directory, replicasPerShard: 1 }), { code: 72 })
  const again = await open()
  assert.ok(again.shard.term > finalTerm)
  assert.deepEqual(await counts(again.shard), [2, 2, 2])
})
test('write concerns distinguish impossible acknowledgments, timeouts and a voter rejoining in time', async (t) => {
  const { shard, coll } = await setup(t)
  const insert = (_id, w, wtimeoutMS = 1000) =>
    coll.insertOne({ _id, x: _id }, { writeConcern: { w, wtimeoutMS } })
  await assert.rejects(insert(1, 4), { code: 100 })
  await assert.rejects(insert(2, 'unknown'), { code: 79 })
  const secondary = shard.members.find((m) => m.secondary)
  await secondary.stop()
  await assert.rejects(insert(3, 3, 80), { code: 64 })
  assert.equal(await coll.countDocuments(), 3)
  const pending = insert(4, 3, 5000)
  await until(async () => (await count(shard.primary)) === 4)
  await secondary.restart()
  assert.ok((await pending).acknowledged)
  assert.deepEqual(await counts(shard), [4, 4, 4])
})
test('lost quorum fences writes while a surviving secondary can serve committed reads', async (t) => {
  const { shard, coll, directory } = await setup(t)
  await coll.insertOne({ _id: 1, x: 1 })
  const [a, b] = shard.members.filter((m) => m.secondary)
  await a.stop()
  await b.stop()
  assert.equal(shard.primary, undefined)
  const before = await readFile(join(directory, 'catalog.bson'))
  await assert.rejects(coll.insertOne({ _id: 2, x: 2 }), { code: 133 })
  await assert.rejects(coll.findOne({ x: 1 }), { code: 133 })
  assert.deepEqual(await readFile(join(directory, 'catalog.bson')), before)
  for (const readPreference of ['secondary', 'nearest', 'primaryPreferred', 'secondaryPreferred'])
    assert.equal((await coll.findOne({ x: 1 }, { readPreference }))._id, 1)
  await a.restart()
  await coll.insertOne({ _id: 3, x: 3 })
  await b.restart()
  assert.deepEqual(await counts(shard), [2, 2, 2])
  assert.equal(await coll.findOne({ x: 2 }), null)
})
test('repair uses the committed checksum and fails closed when all copies are lost', async (t) => {
  const { shard, coll, close, open, directory } = await setup(t)
  await coll.insertOne({ _id: 1, x: 1 })
  await close()
  const files = await Promise.all(shard.members.map(image))
  const bytes = await readFile(files[0])
  await writeFile(files[0], bytes.subarray(0, 40))
  await rm(files[2])
  const restored = await open()
  assert.deepEqual(await counts(restored.shard), [1, 1, 1])
  await close()
  for (const p of files) assert.deepEqual(await readFile(p), bytes)
  const catalog = await readFile(join(directory, 'catalog.bson'))
  for (const p of files) await rm(p)
  await assert.rejects(open(), { code: 14 })
  assert.deepEqual(await readFile(join(directory, 'catalog.bson')), catalog)
})
test('replicated chunk migration and transactions survive rolling failover', async (t) => {
  const { cluster, client, admin, coll, close, open } = await setup(t, 2)
  const [a, b] = cluster.shards
  await admin.command({ split: ns, middle: { x: 0 } })
  await coll.insertMany([
    { _id: 1, x: -1 },
    { _id: 2, x: 1 },
  ])
  const down = [a.primary, b.primary]
  await Promise.all(down.map((m) => m.stop()))
  await admin.command({ moveChunk: ns, find: { x: 1 }, to: b.id })
  await client.withSession(async (session) => {
    session.startTransaction()
    await coll.insertOne({ _id: 3, x: -2 }, { session })
    await coll.insertOne({ _id: 4, x: 2 }, { session })
    await session.commitTransaction()
  })
  await Promise.all(down.map((m) => m.restart()))
  for (const shard of cluster.shards) assert.deepEqual(await counts(shard), [2, 2, 2])
  await Promise.all([a.stepDown(), b.stepDown()])
  assert.deepEqual(
    (await coll.find().sort({ _id: 1 }).toArray()).map((r) => r.x),
    [-1, 1, -2, 2],
  )
  await close()
  const restored = await open()
  for (const shard of restored.cluster.shards) assert.deepEqual(await counts(shard), [2, 2, 2])
})

test('a failed voting majority during prepare leaves both sides of a migration unchanged', async (t) => {
  const { cluster, coll, admin, directory, close, open } = await setup(t, 2)
  const [a, b] = cluster.shards
  await admin.command({ split: ns, middle: { x: 0 } })
  await coll.insertMany([
    { _id: 1, x: -1 },
    { _id: 2, x: 1 },
  ])
  const before = await readFile(join(directory, 'catalog.bson'))
  const followers = b.members.filter((m) => m.secondary)
  for (const m of followers) {
    await rename(m.directory, m.directory + '.saved')
    await writeFile(m.directory, 'temporarily offline')
  }
  const move = { moveChunk: ns, find: { x: 1 }, to: b.id }
  await assert.rejects(admin.command(move), { code: 10107 })
  for (const m of followers) {
    await rm(m.directory)
    await rename(m.directory + '.saved', m.directory)
  }
  assert.deepEqual(await readFile(join(directory, 'catalog.bson')), before)
  assert.deepEqual(await counts(a), [2, 2, 2])
  assert.deepEqual(await counts(b), [0, 0, 0])
  assert.equal(await coll.countDocuments(), 2)
  await close()
  const restored = await open()
  assert.equal(await restored.coll.countDocuments(), 2)
  await restored.admin.command(move)
  for (const shard of restored.cluster.shards) assert.deepEqual(await counts(shard), [1, 1, 1])
})
test('rejoining voters skip a damaged source and force a fresh election after observing a newer ballot', async (t) => {
  const { shard, coll } = await setup(t)
  const [first, second, third] = shard.members
  await third.stop()
  await coll.insertOne({ _id: 1, x: 1 })
  await writeFile(await image(first), 'damaged')
  await third.restart()
  assert.equal(first.online, false)
  assert.equal(shard.primary, second)
  assert.equal(await count(third), 1)
  const future = shard.term + 10
  await writeFile(
    join(first.directory, 'vote.bson'),
    await snapshot({ term: future, member: first.id, candidate: first.id }),
  )
  await first.restart()
  assert.ok(shard.term > future)
  await coll.insertOne({ _id: 2, x: 2 }, { writeConcern: { w: 3, wtimeoutMS: 2000 } })
  assert.deepEqual(await counts(shard), [2, 2, 2])
})

const tags = [
  { region: 'west', rack: '1' },
  { region: 'east', rack: '2' },
  { region: 'east', rack: '3' },
]
const writeConcernModes = { dual: { region: 2 }, allRacks: { rack: 3 }, extra: { region: 3 } }
test('ordered read tags, preferred fallback and a matching replica rejoining during selection', async (t) => {
  const { shard, coll, close, open } = await setup(t, 1, { replicaTags: tags, writeConcernModes })
  await coll.insertOne({ _id: 1, x: 1 })
  const [a, b, c] = shard.members
  const read = (mode, tags, maxTimeMS = 1000) =>
    coll.findOne({ x: 1 }, { readPreference: new ReadPreference(mode, tags), maxTimeMS })
  const initial = c.reads
  await read('secondary', [{ rack: '3' }, { rack: '2' }])
  assert.equal(c.reads, initial + 1)
  await c.stop()
  const fromB = b.reads
  await read('secondary', [{ rack: '3' }, { rack: '2' }])
  assert.equal(b.reads, fromB + 1)
  const fromA = a.reads
  await read('secondaryPreferred', [{ rack: '3' }])
  assert.equal(a.reads, fromA + 1)
  await assert.rejects(read('nearest', [{ rack: '3' }], 70), { code: 50 })
  const waiting = read('secondary', [{ rack: '3' }], 5000)
  await new Promise((resolve) => setTimeout(resolve, 50))
  await c.restart()
  assert.equal((await waiting)._id, 1)
  assert.equal(c.reads, initial + 2)
  await close()
  await assert.rejects(open({ replicaTags: [{}, {}, {}] }), { code: 72 })
  await assert.rejects(open({ writeConcernModes: { dual: { region: 1 } } }), { code: 72 })
  const restored = await open()
  assert.deepEqual(
    restored.shard.members.map((m) => m.tags),
    tags,
  )
  await restored.coll.insertOne({ _id: 2, x: 2 }, { writeConcern: { w: 'dual', wtimeoutMS: 2000 } })
})
test('named and inline write concerns count distinct applied tags on each shard', async (t) => {
  const { cluster, coll, admin } = await setup(t, 2, { replicaTags: tags, writeConcernModes })
  await admin.command({ split: ns, middle: { x: 0 } })
  await admin.command({ moveChunk: ns, find: { x: 1 }, to: 'shard1' })
  const western = cluster.shards[1].members[0]
  await western.stop()
  const insert = (_id, x, w, wtimeoutMS = 100) =>
    coll.insertOne({ _id, x }, { writeConcern: { w, wtimeoutMS } })
  await insert(1, -1, 'dual')
  await assert.rejects(insert(2, 1, 'dual'), { code: 64 })
  await assert.rejects(insert(3, 1, { region: 2 }), { code: 64 })
  await insert(4, 1, { rack: 2 })
  await assert.rejects(insert(5, 1, 'extra'), { code: 100 })
  await assert.rejects(insert(6, 1, { missing: 1 }), { code: 4 })
  const pending = insert(7, 1, 'allRacks', 5000)
  await until(async () => (await count(cluster.shards[1].primary)) === 6)
  await western.restart()
  assert.equal((await pending).acknowledged, true)
  assert.equal(await coll.countDocuments(), 7)
})
test('shard tag configuration validates before creating a catalog', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'shard-options-'))
  t.after(() => rm(directory, { recursive: true, force: true }))
  for (const options of [
    { replicaTags: [{ name: 1 }] },
    { replicasPerShard: 3, replicaTags: [{}] },
    { replicaTags: tags, writeConcernModes: { bad: { absent: 1 } } },
    { replicaTags: tags, writeConcernModes: { bad: { region: 0 } } },
  ]) {
    await assert.rejects(startShardedCluster({ directory, ...options }), { code: 93 })
  }
  assert.ok(!(await readdir(directory)).includes('catalog.bson'))
  const cluster = await startShardedCluster({ directory, shards: 1, replicaTags: tags })
  try {
    assert.equal(cluster.shards[0].members.length, 3)
  } finally {
    await cluster.close()
  }
})

test('distribution and collection statistics read the selected secondaries', async (t) => {
  const { admin, coll, shard } = await setup(t)
  await coll.insertOne({ _id: 1, x: 2 }, { writeConcern: { w: 3 } })
  const before = shard.members.map((m) => m.reads)
  const opts = { readPreference: 'secondary' }
  const report = await admin.aggregate([{ $shardedDataDistribution: {} }], opts).next()
  assert.equal(report.shards[0].numOwnedDocuments, 1)
  const row = await coll.aggregate([{ $collStats: { count: {} } }], opts).next()
  assert.equal(row.count, 1)
  assert.equal(row.shard, shard.id)
  assert.equal(shard.primary.reads, before[shard.primary.id])
  assert.equal(
    shard.members.reduce((sum, m) => sum + m.reads - before[m.id], 0),
    2,
  )
})

test('database statistics and listings select secondaries without reading the primary', async (t) => {
  const { shard, coll, db, admin } = await setup(t)
  await coll.insertOne({ _id: 1, x: 1 }, { writeConcern: { w: 3 } })
  const before = shard.members.map((m) => m.reads)
  const opts = { readPreference: 'secondary' }
  const stats = await db.command({ dbStats: 1 }, opts)
  assert.equal(stats.objects, 1)
  const { databases } = await admin.command(
    { listDatabases: 1, filter: { name: db.databaseName } },
    opts,
  )
  assert.equal(databases.length, 1)
  assert.equal(databases[0].sizeOnDisk, stats.totalSize)
  assert.equal(shard.primary.reads, before[shard.primary.id])
  assert.equal(
    shard.members.reduce((sum, m) => sum + m.reads - before[m.id], 0),
    2,
  )
})
