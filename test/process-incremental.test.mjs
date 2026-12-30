import { test } from 'node:test'
import assert from 'node:assert/strict'
import { mkdtemp, readFile, readdir, rm, stat, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { MongoClient } from 'mongodb'
import { startProcessReplicaSet } from '../dist/server.js'
import { readSnapshot, snapshot } from '../dist/storage/storage.js'

const rows = (client, name = 'items') => client.db('shop').collection(name)
const admin = (c, cmd) => c.db('admin').command(cmd)
async function setup(t) {
  const directory = await mkdtemp(join(tmpdir(), 'mdb-segments-'))
  const control = join(directory, 'replica.bson')
  let set,
    clients = []
  async function close() {
    await Promise.all(clients.map((c) => c.close()))
    clients = []
    await set?.close()
  }
  async function open(incremental) {
    await close()
    set = await startProcessReplicaSet({ directory, incremental })
    clients = set.members.map((n) => new MongoClient(n.uri, { serverSelectionTimeoutMS: 5000 }))
    return { set, clients, primary: clients[0] }
  }
  async function info() {
    const head = await readSnapshot(await readFile(control))
    const path = (i) =>
      join(set.members[i].directory, 'snapshot-' + (head.generation % 2) + '.bson')
    const manifest = await readSnapshot(await readFile(path(0)))
    const segment = (i, n) =>
      join(set.members[i].directory, 'segment-' + head.id + '-' + manifest.parts.at(n) + '.bson')
    return { head, manifest, path, segment }
  }
  t.after(async () => {
    await close()
    await rm(directory, { recursive: true, force: true })
  })
  return { directory, control, info, open, close }
}

test('replica catch-up repairs disjoint missing and damaged segments and preserves healthy files', async (t) => {
  const { open, info, close, directory } = await setup(t)
  const { set, primary } = await open()
  await rows(primary).insertOne({ _id: 1, n: 0 })
  const first = await info()
  assert.equal(first.manifest.interval, 64)
  const original = await stat(first.segment(2, 0), { bigint: true })
  await set.members[2].stop()
  for (let i = 0; i < 4; i++) await rows(primary).updateOne({}, { $inc: { n: 1 } })
  await set.members[2].restart()
  const { manifest, segment } = await info()
  assert.equal(manifest.parts.length, 5)
  assert.equal((await stat(segment(2, 0), { bigint: true })).ctimeNs, original.ctimeNs)
  await close()
  const copies = await Promise.all(manifest.parts.map((_, i) => readFile(segment(0, i))))
  await rm(segment(0, 0))
  await writeFile(segment(1, 1), 'broken')
  await writeFile(segment(2, 2), copies[3])
  const repaired = await open()
  for (const [member, c] of repaired.clients.entries()) {
    assert.deepEqual(await rows(c).findOne(), { _id: 1, n: 4 })
    for (const [index, bytes] of copies.entries())
      assert.deepEqual(await readFile(segment(member, index)), bytes)
  }
  await close()
  for (let i = 0; i < 3; i++) await rm(segment(i, 3))
  await assert.rejects(
    startProcessReplicaSet({ directory }),
    /No intact copy of committed replica segment/,
  )
  await writeFile(segment(1, 3), copies[3])
  assert.equal((await rows((await open()).primary).findOne()).n, 4)
})

test('old snapshot directories retain their format, switch on write and checkpoint only committed history', async (t) => {
  const { open, info, close, control, directory } = await setup(t)
  for (const incremental of [
    null,
    0,
    { checkpointInterval: 0 },
    { checkpointInterval: 4097 },
    { typo: 2 },
  ])
    await assert.rejects(startProcessReplicaSet({ directory, incremental }), { code: 2 })
  assert.deepEqual(await readdir(directory), [])
  const initial = await open(false)
  await rows(initial.primary).insertOne({ _id: 1, n: 0 })
  await close()
  const old = await readSnapshot(await readFile(control))
  delete old.interval
  await writeFile(control, await snapshot(old))
  const legacy = await open()
  await rows(legacy.primary).updateOne({}, { $inc: { n: 1 } })
  assert.equal((await info()).manifest.format, 'mdbts-client-1')
  const current = await open({ checkpointInterval: 2 })
  await rows(current.primary).updateOne({}, { $inc: { n: 1 } })
  const first = await info()
  const keep = join(
    current.set.members[0].directory,
    'segment-123456789012345678901234-' + first.manifest.parts[0] + '.bson',
  )
  await writeFile(keep, 'external')
  assert.equal(first.manifest.parts.length, 1)
  await rows(current.primary).updateOne({}, { $inc: { n: 1 } })
  assert.equal((await info()).manifest.parts.length, 2)
  const reopened = await open()
  await rows(reopened.primary).updateOne({}, { $inc: { n: 1 } })
  assert.equal((await info()).manifest.interval, 2)
  assert.equal((await info()).manifest.parts.length, 1)
  await assert.rejects(stat(first.segment(1, 0)), { code: 'ENOENT' })
  const classic = await open(false)
  await rows(classic.primary).updateOne({}, { $inc: { n: 1 } })
  assert.equal((await info()).manifest.format, 'mdbts-client-1')
  for (const member of classic.set.members)
    assert(
      !(await readdir(member.directory)).some((f) =>
        f.startsWith('segment-' + first.head.id + '-'),
      ),
    )
  assert.equal(await readFile(keep, 'utf8'), 'external')
  assert.deepEqual(await rows((await open()).primary).findOne(), { _id: 1, n: 5 })
})

test('a follower detects corruption of a retained base before voting and resynchronizes on restart', async (t) => {
  const { open, info } = await setup(t)
  const { set, clients, primary } = await open()
  await rows(primary).insertOne({ _id: 1 })
  const { segment } = await info()
  await writeFile(segment(2, 0), 'damaged')
  await rows(primary).insertOne({ _id: 2 }, { writeConcern: { w: 'majority' } })
  assert(!set.members[2].online)
  await set.members[2].restart()
  assert.deepEqual(await rows(clients[2]).distinct('_id'), [1, 2])
  assert.deepEqual(await readFile(segment(2, 0)), await readFile(segment(0, 0)))
})

test('live edits keep record IDs, final unique keys, prepared duplicates, buckets, capped eviction and renames through failover', async (t) => {
  const { open, info } = await setup(t)
  const { primary, clients } = await open({ checkpointInterval: 128 })
  const c = rows(primary)
  await c.insertMany([
    { _id: 1, n: 1, v: 1 },
    { _id: 2, n: 2, v: 1 },
    { _id: 3, n: 3, v: 3 },
  ])
  await c.createIndex({ n: 1 }, { unique: true })
  await c.createIndex({ '$**': 1 }, { name: 'wild' })
  await primary.withSession((s) =>
    s.withTransaction(async (session) => {
      for (const [id, n] of [
        [1, 4],
        [2, 1],
        [1, 2],
      ])
        await c.updateOne({ _id: id }, { $set: { n } }, { session })
      await c.updateOne({ _id: 1 }, { $set: { array: [3, 4] } }, { session })
      await c.updateOne({ _id: 1 }, { $unset: { array: 1 } }, { session })
      await c.deleteOne({ _id: 3 }, { session })
      await c.insertOne({ _id: 4, n: 4, v: 4 }, { session })
      await rows(primary, 'log').insertOne({ _id: 1 }, { session })
    }),
  )
  const delta = await readSnapshot(await readFile((await info()).segment(0, -1)))
  assert.equal(delta.changes[0].tables.find((t) => t.name === 'items').records.length, 3)
  await c.createIndex({ v: 1 })
  await primary
    .db('shop')
    .command({ collMod: 'items', index: { name: 'v_1', prepareUnique: true } })
  await c.updateOne({ _id: 1 }, { $set: { label: 'duplicate' } })
  await c.rename('renamed')
  await primary.db('shop').createCollection('cap', { capped: true, size: 1024, max: 3 })
  for (let i = 0; i < 6; i++) await rows(primary, 'cap').insertOne({ _id: i })
  await primary
    .db('shop')
    .createCollection('measurements', { timeseries: { timeField: 'time', metaField: 'sensor' } })
  for (let i = 0; i < 8; i++)
    await rows(primary, 'measurements').insertOne({
      _id: i % 2,
      sensor: i % 2,
      time: new Date(i * 1000),
      value: i,
    })
  const collect = async (client) => {
    const db = client.db('shop')
    const result = await db.command({
      find: 'renamed',
      filter: {},
      showRecordId: true,
      sort: { _id: 1 },
    })
    const caps = await rows(client, 'cap').find().toArray()
    const buckets = await rows(client, 'system.buckets.measurements')
      .find()
      .sort({ _id: 1 })
      .toArray()
    const indexed = await rows(client, 'renamed')
      .find({ n: { $gte: 1 } })
      .hint({ n: 1 })
      .sort({ n: 1 })
      .toArray()
    return {
      hash: (await db.command({ dbHash: 1 })).md5,
      buckets,
      caps,
      indexed,
      rows: result.cursor.firstBatch,
    }
  }
  const expected = await collect(primary)
  assert.deepEqual(
    expected.caps.map((d) => d._id),
    [3, 4, 5],
  )
  assert.deepEqual(
    expected.indexed.map((d) => d.n),
    [1, 2, 4],
  )
  for (const peer of clients.slice(1)) assert.deepEqual(await collect(peer), expected)
  await admin(clients[1], { replSetStepUp: 1 })
  await rows(clients[1], 'measurements').insertOne({
    _id: 2,
    sensor: 0,
    time: new Date(9999),
    value: 10,
  })
  await rows(clients[1], 'renamed').deleteOne({ _id: 1 })
  const after = await collect(clients[1])
  const recovered = await open()
  for (const peer of recovered.clients) assert.deepEqual(await collect(peer), after)
})
