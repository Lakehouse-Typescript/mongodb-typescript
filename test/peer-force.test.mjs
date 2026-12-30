import assert from 'node:assert/strict'
import { test } from 'node:test'
import { join } from 'node:path'
import { readdir, readFile } from 'node:fs/promises'
import { MongoClient } from 'mongodb'
import { fixture, until } from '../scripts/peer-fixture.mjs'
import { startReplicaMember } from '../dist/server.js'
import { EmbeddedClient } from '../dist/index.js'
import { readSnapshot } from '../dist/storage/storage.js'

const w = (n) => ({ writeConcern: { w: n, wtimeoutMS: 6000 } })
const read = { readPreference: 'secondaryPreferred' }
async function setup(t, count = 3) {
  const f = await fixture(count, 1200)
  const clients = [],
    nodes = [],
    errors = []
  const open = async (i) => {
    nodes[i] = await startReplicaMember({ ...f.configs[i], onError: (e) => errors.push(e) })
    clients[i] = new MongoClient(nodes[i].directUri, {
      retryWrites: false,
      heartbeatFrequencyMS: 500,
      serverSelectionTimeoutMS: 5000,
    })
  }
  const stop = async (i) => {
    await clients[i]?.close(true)
    await nodes[i]?.close()
  }
  t.after(async () => {
    await Promise.all(nodes.map((_, i) => stop(i)))
    await f.close()
    assert.deepEqual(errors, [])
  })
  const admin = (i, cmd) => clients[i].db('admin').command(cmd)
  const config = async (i) => (await admin(i, { replSetGetConfig: 1 })).config
  const status = (i) => admin(i, { replSetGetStatus: 1 })
  const hello = (i) => admin(i, { hello: 1 })
  const rbid = async (i) => (await admin(i, { replSetGetRBID: 1 })).rbid
  const data = (i, db = 'shop') => clients[i].db(db).collection('orders')
  const change = async (i, edit, force = true) => {
    const d = await config(i)
    if (!force) d.version++
    edit(d)
    return admin(i, { replSetReconfig: d, force, maxTimeMS: 5000 })
  }
  const keep =
    (...ids) =>
    (d) => {
      d.members = d.members.filter((m) => ids.includes(m._id))
    }
  const add = (id) => (d) =>
    d.members.push({ _id: id, host: '127.0.0.1:' + f.configs[id].members[id].port })
  const dir = (i) => f.configs[i].directory
  const meta = async (i) => readSnapshot(await readFile(join(dir(i), 'peer.bson')))
  await Promise.all(f.configs.map((_, i) => open(i)))
  await admin(0, { replSetStepUp: 1 })
  await data(0).insertOne({ _id: 0 }, w(count))
  return {
    nodes,
    clients,
    open,
    stop,
    admin,
    config,
    status,
    hello,
    rbid,
    data,
    change,
    keep,
    add,
    dir,
    meta,
  }
}
test('forced single-survivor recovery replaces a divergent majority only after archiving its data', async (t) => {
  const { open, stop, nodes, config, status, hello, rbid, data, change, keep, add, dir, meta } =
    await setup(t)
  await stop(2)
  await data(0, 'local').insertOne({ _id: 'private' }, w(1))
  for (let i = 1; i <= 6; i++) await data(0).insertOne({ _id: i }, w('majority'))
  await Promise.all([stop(0), stop(1)])
  await open(2)
  await assert.rejects(change(2, keep(2), false), { code: 10107 })
  await change(2, keep(2))
  const recovered = await config(2)
  assert.ok(recovered.version > 10000)
  assert.equal(recovered.members.length, 1)
  await until(() => nodes[2].isPrimary)
  await data(2).insertOne({ _id: 9 }, w('majority'))
  assert.equal((await meta(2)).format, 'mdbts-peer-5')
  await stop(2)
  await open(2)
  await until(() => nodes[2].isPrimary)
  assert.equal((await config(2)).version, recovered.version)
  for (const i of [0, 1]) {
    await open(i)
    await until(async () => (await hello(i)).isreplicaset)
    await assert.rejects(status(i), { code: 93 })
    assert.equal((await hello(i)).hosts, undefined)
    assert.equal(await rbid(i), 1)
    assert.equal(
      (await readdir(dir(i))).some((name) => name.startsWith('rollback-')),
      false,
    )
    await change(2, add(i), false)
    await until(async () => (await hello(i)).secondary)
    assert.equal(await rbid(i), 2)
    assert.deepEqual(await data(i).find({}, read).sort({ _id: 1 }).toArray(), [
      { _id: 0 },
      { _id: 9 },
    ])
    const saved = await EmbeddedClient.open(join(dir(i), 'rollback-2.bson'))
    try {
      assert.equal(await saved.db('shop').collection('orders').countDocuments(), 7)
      assert.equal(await saved.db('local').collection('orders').countDocuments(), 0)
    } finally {
      await saved.close()
    }
  }
  assert.equal(await data(0, 'local').countDocuments({}, read), 1)
  await data(2).insertOne({ _id: 10 }, w(3))
  await stop(0)
  await open(0)
  assert.equal(await rbid(0), 2)
  assert.equal(await data(0).countDocuments({}, read), 3)
  assert.equal((await readdir(dir(0))).filter((n) => n.startsWith('rollback-')).length, 1)
})
test('a forced configuration survives restart without enough new voters for an election', async (t) => {
  const { open, stop, nodes, config, admin, change, keep, data, meta, rbid } = await setup(t, 5)
  await Promise.all([0, 1, 2, 3].map(stop))
  await change(4, keep(3, 4))
  const v = (await config(4)).version
  assert.equal((await meta(4)).forced.version, v)
  assert.equal(nodes[4].isPrimary, false)
  await assert.rejects(admin(4, { replSetStepUp: 1 }), { code: 125 })
  await assert.rejects(data(4).insertOne({ _id: 1 }, w(1)), { code: 10107 })
  await stop(4)
  await open(4)
  assert.equal((await config(4)).version, v)
  await open(3)
  const primary = await until(() => nodes.find((n) => n.isPrimary))
  await data(primary.id).insertOne({ _id: 2 }, w(2))
  for (const i of [3, 4]) {
    assert.equal((await config(i)).version, v)
    assert.equal(await rbid(i), 1)
    assert.equal(await data(i).countDocuments({}, read), 2)
  }
})
test('a non-electable survivor propagates forced membership to an eligible candidate', async (t) => {
  const { stop, nodes, config, data, change, keep, hello } = await setup(t, 5)
  await Promise.all([0, 1, 2].map(stop))
  await change(4, (d) => {
    keep(3, 4)(d)
    d.members[1].priority = 0
  })
  await until(() => nodes[3].isPrimary)
  assert.equal((await config(3)).version, (await config(4)).version)
  assert.equal((await hello(4)).passive, true)
  await data(3).insertOne({ _id: 'restored' }, w(2))
  assert.equal(await data(4).countDocuments({}, read), 2)
})
test('forcing on a primary respects validation and preserves the current election', async (t) => {
  const { open, stop, admin, config, rbid, hello, change, keep, data } = await setup(t)
  const before = await hello(0)
  for (const [edit, code] of [
    [keep(1), 74],
    [keep(), 103],
    [(d) => (d.version = 0), 93],
    [(d) => (d.members[0].host = 'example.test:1'), 103],
    [(d) => d.members.forEach((m) => (m.priority = 0)), 103],
  ]) {
    await assert.rejects(change(0, edit), { code })
  }
  assert.equal((await config(0)).version, 1)
  await change(0, () => {})
  const next = await config(0)
  assert.ok(next.version > 10000)
  assert.equal(next.term, undefined)
  assert.ok((await hello(0)).electionId.equals(before.electionId))
  await data(0).insertOne({ _id: 1 }, w(3))
  await change(0, (d) => (d.version = 1))
  assert.ok((await config(0)).version > next.version)
  await data(0).insertOne({ _id: 2 }, w(3))
  await change(0, (d) => (d.members[1].priority = 0), false)
  const final = await config(0)
  assert.ok(final.term > 0)
  await data(0).insertOne({ _id: 3 }, w(3))
  await stop(1)
  await open(1)
  assert.equal(await rbid(1), 1)
  assert.equal((await config(1)).version, final.version)
  assert.equal(await data(1).countDocuments({}, read), 4)
  await assert.rejects(admin(1, { replSetReconfig: final }), { code: 10107 })
})

test('the freshest surviving voter wins when a lagging secondary requests recovery', async (t) => {
  const { open, stop, nodes, data, rbid, change, keep, dir } = await setup(t, 5)
  await stop(4)
  for (let i = 1; i <= 6; i++) await data(0).insertOne({ _id: i }, w(4))
  await Promise.all([0, 1, 2].map(stop))
  await open(4)
  await change(4, keep(3, 4))
  await until(() => nodes[3].isPrimary)
  await data(3).insertOne({ _id: 7 }, w(2))
  assert.equal(await data(4).countDocuments({}, read), 8)
  assert.equal(await rbid(4), 1)
  assert.deepEqual(
    (await readdir(dir(4))).filter((n) => n.startsWith('rollback-')),
    [],
  )
})

test('forcing a demotion fences primary writes and allows the remaining candidate to lead', async (t) => {
  const { nodes, hello, data, change, keep, config } = await setup(t)
  await change(0, (d) => {
    keep(0, 1)(d)
    d.members[0].priority = 0
  })
  assert.equal(nodes[0].isPrimary, false)
  await assert.rejects(data(0).insertOne({ _id: 2 }, w(1)), { code: 10107 })
  await until(() => nodes[1].isPrimary)
  await until(async () => (await hello(2)).isreplicaset)
  await data(1).insertOne({ _id: 3 }, w(2))
  assert.equal(await data(0).countDocuments({}, read), 2)
  assert.equal((await config(1)).version, (await config(0)).version)
})
