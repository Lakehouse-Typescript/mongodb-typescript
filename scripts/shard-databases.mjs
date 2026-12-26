import assert from 'node:assert/strict'
import { mkdtemp, rm } from 'node:fs/promises'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
import { MongoClient, Decimal128, Long } from 'mongodb'
import { shardFixture } from './shard-fixture.mjs'
import { shardedReference } from './sharded-reference.mjs'

const sizes = ['storageSize', 'indexSize', 'totalSize', 'fsUsedSize', 'fsTotalSize']
const counters = ['collections', 'objects', 'views', 'indexes', 'scaleFactor']
const ns = 'shop.items'
async function exercise(client, cluster) {
  const results = []
  const admin = client.db('admin'),
    db = client.db('shop'),
    items = db.collection('items')
  function summary(row, raw = false) {
    for (const k of counters) assert.equal(row[k]._bsontype, raw ? 'Long' : 'Int32', k)
    for (const k of ['ok', 'avgObjSize', 'dataSize', ...sizes]) {
      assert.equal(row[k]._bsontype, 'Double', k)
      assert.ok(Number(row[k]) >= 0)
    }
    assert.ok(Number(row.fsUsedSize) <= Number(row.fsTotalSize))
    const fields = [
      'db',
      ...counters,
      'avgObjSize',
      'dataSize',
      'freeStorageSize',
      'totalFreeStorageSize',
      'indexFreeStorageSize',
    ]
    return Object.fromEntries(
      fields.filter((k) => k in row).map((k) => [k, k === 'db' ? row[k] : Number(row[k])]),
    )
  }
  async function stats(opts = {}, command = 'dbStats') {
    const row = await db.command({ [command]: 1, ...opts }, { promoteValues: false })
    const parts = Object.entries(row.raw)
    assert.equal(parts.length, 2)
    for (const k of [...sizes, 'dataSize', 'collections', 'views', 'objects', 'indexes']) {
      assert.equal(
        Number(row[k]),
        parts.reduce((sum, [, part]) => sum + Number(part[k]), 0),
        k,
      )
    }
    const raw = Object.fromEntries(
      parts.map(([id, part]) => [id.split('/')[0], summary(part, true)]),
    )
    const total = summary(row)
    if (cluster) {
      const typed = await cluster.dbStats('shop', opts)
      for (const key of Object.keys(total)) assert.equal(typed[key], total[key])
      for (const [id, values] of Object.entries(raw))
        for (const [key, val] of Object.entries(values)) {
          assert.equal(key === 'db' ? typed.raw[id][key] : Number(typed.raw[id][key]), val)
        }
    }
    results.push({ total, raw })
  }
  async function listing(opts = {}) {
    const result = await admin.command({ listDatabases: 1, ...opts }, { promoteLongs: false })
    const names = result.databases.map((v) => v.name).sort()
    if (opts.nameOnly) {
      assert.ok(!('totalSize' in result))
      for (const row of result.databases) assert.deepEqual(Object.keys(row), ['name'])
      results.push(names)
    } else {
      const databases = result.databases
        .map((row) => {
          assert.equal(row.sizeOnDisk._bsontype, 'Long')
          const sizes = Object.values(row.shards)
          assert.ok(sizes.every((size) => size._bsontype === 'Long'))
          assert.equal(
            sizes.reduce((sum, n) => sum + n.toBigInt(), 0n),
            row.sizeOnDisk.toBigInt(),
          )
          return { name: row.name, empty: row.empty, shards: Object.keys(row.shards).sort() }
        })
        .sort((a, b) => a.name.localeCompare(b.name))
      assert.equal(
        result.totalSize.toBigInt(),
        result.databases.reduce((sum, v) => sum + v.sizeOnDisk.toBigInt(), 0n),
      )
      assert.equal(result.totalSizeMb.toBigInt(), result.totalSize.toBigInt() / 1048576n)
      results.push(databases)
    }
    if (cluster) {
      const local = await cluster.listDatabases(opts)
      assert.deepEqual(local.databases.map((row) => row.name).sort(), names)
      if (!opts.nameOnly) assert.equal(local.totalSize.toBigInt(), result.totalSize.toBigInt())
    }
  }
  const shop = { filter: { name: 'shop' } }
  await stats({ freeStorage: true })
  await listing({ nameOnly: true })
  await admin.command({ enableSharding: 'shop', primaryShard: 'shard1' })
  await listing(shop)
  await db.createCollection('items')
  await stats()
  await listing(shop)
  await items.insertMany([
    { _id: 1, x: 1 },
    { _id: 2, x: -2, z: 'a' },
    { _id: 3, x: 2, z: 'abc' },
  ])
  await items.createIndex({ x: 1 })
  await stats({ scale: 8, freeStorage: true }, 'dbstats')
  await admin.command({ shardCollection: ns, key: { x: 1 } })
  await admin.command({ split: ns, middle: { x: 0 } })
  await stats()
  const move = async (x, to) =>
    admin.command({ moveChunk: ns, find: { x }, to, _waitForDelete: true })
  await move(-1, 'shard0')
  for (const opts of [
    {},
    { scale: 8, freeStorage: true },
    { scale: 1.75 },
    { scale: null },
    { freeStorage: 1 },
    { freeStorage: null },
    { scale: 1024 },
    { scale: 2147483648 },
    { scale: 4294967297 },
    { scale: Infinity },
    { scale: 1e28 },
  ])
    await stats(opts)
  await listing(shop)
  await listing({ nameOnly: true, filter: { name: /^shop/ } })
  for (const scale of [
    Long.MAX_VALUE,
    Long.fromString('9007199254740993'),
    Decimal128.fromString('8000000000000000010'),
    Decimal128.fromString('Infinity'),
  ]) {
    const row = await db.command({ dbStats: 1, scale }, { promoteLongs: false })
    results.push([
      row.scaleFactor,
      row.dataSize,
      Object.values(row.raw)
        .map((part) => part.scaleFactor.toString())
        .sort(),
    ])
  }
  for (const scale of [1.9, false, null, 2147483648, Infinity]) {
    const { scaleFactor } = await db.command({ collStats: 'items', scale })
    results.push(scaleFactor)
  }
  for (const filter of [
    { empty: false },
    { sizeOnDisk: { $exists: true } },
    { shards: { $exists: false } },
    { 'shards.shard1': { $exists: true } },
  ])
    for (const nameOnly of [true, false])
      await listing({ nameOnly, filter: { ...filter, name: 'shop' } })
  await move(1, 'shard0')
  await stats()
  await listing(shop)
  await items.createIndex({ z: 1 })
  await stats()
  await admin.command({ unshardCollection: ns, toShard: 'shard0', maxTimeMS: 60000 })
  await stats()
  await listing(shop)
  await items.drop()
  await stats()
  await listing(shop)
  await items.insertOne({ _id: 0 })
  await admin.command({ moveCollection: ns, toShard: 'shard0', maxTimeMS: 60000 })
  await stats()
  await listing(shop)
  await db.createCollection('view', { viewOn: 'items', pipeline: [] })
  await db.createCollection('events', { timeseries: { timeField: 't', metaField: 'm' } })
  await stats()
  for (const cmd of [
    { dbStats: 1 },
    { dbstats: 1 },
    { collStats: 'items' },
    { collstats: 'items' },
    { listDatabases: 1 },
  ]) {
    const opts = [
      { writeConcern: { w: 1 } },
      { readConcern: { level: 'majority' } },
      { readConcern: { level: 'snapshot' } },
      { typo: 1 },
    ]
    if (!cmd.listDatabases)
      opts.push(
        { apiVersion: '1', apiStrict: true },
        { scale: -1 },
        { scale: 0 },
        { scale: '1' },
        { scale: NaN },
        { scale: -Infinity },
      )
    if (cmd.dbStats) opts.push({ freeStorage: 'bad' })
    for (const spec of opts) {
      const where = cmd.listDatabases ? admin : db
      await assert.rejects(where.command({ ...cmd, ...spec }), (e) => {
        assert.ok(e.code && e.codeName)
        results.push([e.code, e.codeName])
        return true
      })
    }
  }
  await db.dropDatabase()
  await stats()
  await listing(shop)
  return results
}
const directory = await mkdtemp(join(tmpdir(), 'mdb-db-stats-'))
let real, cluster, client
try {
  real = await shardedReference()
  for (const node of [real.config[0], ...real.shards.flat()])
    await node.db('admin').command({
      setParameter: 1,
      reshardingMinimumOperationDurationMillis: 1000,
      reshardingDelayBeforeRemainingOperationTimeQueryMillis: 1000,
    })
  cluster = await shardFixture({ directory })
  client = new MongoClient(cluster.uri, { promoteLongs: false })
  const actual = await exercise(client, cluster)
  const expected = await exercise(real.client)
  assert.equal(actual.length, expected.length)
  for (const [i, row] of actual.entries())
    assert.deepEqual(row, expected[i], 'comparison ' + (i + 1))
  console.log(actual.length, 'database statistics and listing comparisons passed')
} finally {
  await client?.close()
  await cluster?.close()
  await real?.close()
  await rm(directory, { recursive: true, force: true })
}
