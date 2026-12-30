import assert from 'node:assert/strict'
import { test } from 'node:test'
import fs, { readdir, readFile } from 'node:fs/promises'
import { syncBuiltinESMExports } from 'node:module'
import { setTimeout as delay } from 'node:timers/promises'
import { join } from 'node:path'
import { MongoClient } from 'mongodb'
import { fixture, until } from '../scripts/peer-fixture.mjs'
import { startReplicaMember } from '../dist/server.js'
import { readSnapshot } from '../dist/storage/storage.js'
import { bootstrap, quorum } from '../dist/replication/peer-membership.js'

const wc = (w, wtimeoutMS = 5000) => ({ writeConcern: { w, wtimeoutMS } })
const code = (n) => (e) => e.code === n
async function setup(t, count = 3, initialMembers) {
  const f = await fixture(count, 1600)
  f.configs[0].members[count - 1].arbiterOnly = true
  const nodes = [],
    clients = [],
    errors = []
  const arbiter = count - 1
  async function stop(id) {
    await clients[id]?.close(true)
    await nodes[id]?.close()
  }
  async function open(id) {
    const node = (nodes[id] = await startReplicaMember({
      ...f.configs[id],
      initialMembers,
      onError: (e) => errors.push(e),
    }))
    clients[id] = new MongoClient(node.directUri, {
      heartbeatFrequencyMS: 500,
      serverSelectionTimeoutMS: 5000,
      retryWrites: false,
    })
  }
  t.after(async () => {
    await Promise.all(nodes.map((_, id) => stop(id)))
    await f.close()
    assert.deepEqual(errors, [])
  })
  const admin = (id, cmd) => clients[id].db('admin').command(cmd)
  const data = (id) => clients[id].db('shop').collection('orders')
  const hello = (id) => admin(id, { hello: 1 })
  const status = (id) => admin(id, { replSetGetStatus: 1 })
  const config = async (id = 0) => (await admin(id, { replSetGetConfig: 1 })).config
  const host = (id) => '127.0.0.1:' + nodes[id].port
  const change = async (edit) => {
    const next = await config()
    next.version++
    edit(next)
    return admin(0, { replSetReconfig: next, maxTimeMS: 5000 })
  }
  const rbid = async (id) => (await admin(id, { replSetGetRBID: 1 })).rbid
  const assertEmpty = async () => {
    const directory = f.configs[arbiter].directory
    const names = await readdir(directory)
    assert.deepEqual(
      names.filter(
        (name) =>
          !['peer-owner.lock', 'peer.bson.lock', 'peer.bson', 'identity.bson'].includes(name),
      ),
      [],
    )
    const state = await readSnapshot(await readFile(join(directory, 'peer.bson')))
    for (const point of [state.committed, state.tail]) {
      assert.equal(point.data, undefined)
      assert.equal(point.window, undefined)
      assert.equal(point.ends, undefined)
    }
    assert.equal(state.local, null)
    return state
  }
  await Promise.all(f.configs.map((_, i) => open(i)))
  await admin(0, { replSetStepUp: 1 })
  if (count > 2) await until(async () => (await hello(1)).secondary)
  return {
    nodes,
    clients,
    open,
    stop,
    host,
    admin,
    data,
    hello,
    status,
    config,
    change,
    rbid,
    assertEmpty,
    f,
  }
}
test('a voting arbiter participates in elections and never contributes a data copy', () => {
  const psa = bootstrap(3, undefined, 2)
  assert.equal(quorum(psa, new Set([0, 2])), true)
  assert.equal(quorum(psa, new Set([0, 2]), true), false)
  assert.equal(quorum(psa, new Set([0, 1]), true), true)
  assert.throws(() => bootstrap(3, [2], 2), /electable/)
})
test('arbiter discovery, direct commands, durable votes and data isolation', async (t) => {
  const { nodes, open, stop, host, admin, data, hello, status, config, change, assertEmpty } =
    await setup(t)
  const h = await hello(2)
  assert.equal(h.arbiterOnly, true)
  assert.equal(h.secondary, false)
  assert.equal(h.isWritablePrimary, false)
  assert.equal(h.passive, undefined)
  assert.deepEqual(h.hosts, [host(0), host(1)])
  assert.deepEqual((await hello(0)).arbiters, [host(2)])
  assert.ok(!nodes[0].uri.includes(host(2)))
  const s = await status(0)
  assert.deepEqual(
    [s.votingMembersCount, s.writableVotingMembersCount, s.majorityVoteCount, s.writeMajorityCount],
    [3, 2, 2, 2],
  )
  assert.equal(s.members[2].stateStr, 'ARBITER')
  assert.equal(s.members[2].optime, undefined)
  assert.equal((await status(2)).myState, 7)
  assert.equal((await config(2)).members[2].priority, 0)
  await assert.rejects(admin(2, { replSetStepUp: 1 }), code(125))
  await assert.rejects(admin(2, { listDatabases: 1 }), code(13436))
  await assert.rejects(data(2).findOne({}), code(13436))
  await assert.rejects(data(2).insertOne({ _id: 'forbidden' }), code(10107))
  for (const [values, n] of [
    [{ votes: 0 }, 93],
    [{ tags: { zone: 'a' } }, 93],
    [{ priority: 2 }, 103],
    [{ arbiterOnly: false }, 103],
  ])
    await assert.rejects(
      change((c) => Object.assign(c.members[2], values)),
      code(n),
    )
  await change((c) => {
    c.members[2].priority = 1
  })
  assert.equal((await config()).members[2].priority, 0)
  await until(async () => (await config(2)).version === 2)
  const before = await assertEmpty()
  for (let i = 0; i < 8; i++)
    await data(0).insertOne({ _id: i, body: 'private'.repeat(100) }, wc('majority'))
  await assert.rejects(data(0).insertOne({ _id: 99 }, wc(3)), code(100))
  assert.equal((await assertEmpty()).tail.index, before.tail.index)
  await stop(2)
  await open(2)
  await until(async () => (await hello(2)).primary === host(0))
  const after = await assertEmpty()
  assert.equal(after.vote, before.vote)
  assert.equal(after.term, before.term)
})
test('an isolated primary rolls back only the divergent branch after failover', async (t) => {
  const { open, stop, host, admin, data, hello, rbid, assertEmpty } = await setup(t)
  await data(0).insertOne({ _id: 1 }, wc('majority'))
  await stop(1)
  await data(0).insertOne({ _id: 2 }, wc(1))
  await assert.rejects(data(0).insertOne({ _id: 3 }, wc('majority', 100)), code(64))
  assert.equal(await data(0).countDocuments(), 3)
  assert.equal(await rbid(0), 1)
  await stop(0)
  await open(1)
  await admin(1, { replSetStepUp: 1 })
  assert.equal((await hello(1)).primary, host(1))
  assert.equal(await data(1).countDocuments(), 1)
  await data(1).insertOne({ _id: 4 }, wc(1))
  await open(0)
  await until(async () => (await hello(0)).primary === host(1) && (await rbid(0)) === 2)
  await data(1).insertOne({ _id: 5 }, wc('majority'))
  const read = () =>
    data(0).find({}, { readPreference: 'secondaryPreferred' }).sort({ _id: 1 }).toArray()
  assert.deepEqual(await read(), [{ _id: 1 }, { _id: 4 }, { _id: 5 }])
  await stop(0)
  await open(0)
  await until(async () => (await hello(0)).secondary)
  assert.equal(await rbid(0), 2)
  assert.deepEqual(await read(), [{ _id: 1 }, { _id: 4 }, { _id: 5 }])
  await assertEmpty()
})
test('a majority read stays on the replicated snapshot while writes continue locally', async (t) => {
  const { stop, open, clients, data, admin } = await setup(t)
  await data(0).insertOne({ _id: 1 }, wc('majority'))
  await stop(1)
  await data(0).insertOne({ _id: 2 })
  const db = clients[0].db('shop')
  const majority = (cmd, rc = {}) =>
    db.command({ ...cmd, readConcern: { level: 'majority', ...rc }, maxTimeMS: 1000 })
  assert.equal((await majority({ count: 'orders' })).n, 1)
  assert.deepEqual((await majority({ find: 'orders' })).cursor.firstBatch, [{ _id: 1 }])
  assert.deepEqual(
    (await majority({ aggregate: 'orders', pipeline: [{ $count: 'n' }], cursor: {} })).cursor
      .firstBatch,
    [{ n: 1 }],
  )
  assert.deepEqual((await majority({ distinct: 'orders', key: '_id' })).values, [1])
  const point = (await admin(0, { hello: 1 })).lastWrite.opTime.ts
  await assert.rejects(majority({ find: 'orders' }, { afterClusterTime: point }), code(50))
  assert.deepEqual(
    (await db.command({ find: 'orders', readConcern: { level: 'snapshot' } })).cursor.firstBatch,
    [{ _id: 1 }],
  )
  await open(1)
  await until(async () => (await majority({ count: 'orders' })).n === 2)
})
test('cluster defaults survive a live arbiter addition, removal and restart', async (t) => {
  const { stop, open, host, data, hello, admin, change, config, assertEmpty } = await setup(
    t,
    3,
    [0, 1],
  )
  const add = (c) => c.members.push({ _id: 2, host: host(2), arbiterOnly: true })
  const get = (id) => admin(id, { getDefaultRWConcern: 1 })
  const set = (change) => admin(0, { setDefaultRWConcern: 1, ...change })
  assert.equal((await get(0)).defaultWriteConcern.w, 'majority')
  await data(0).insertOne({ _id: 1 }, wc(2))
  await assert.rejects(change(add), code(103))
  await assert.rejects(set({ defaultWriteConcern: { w: 0 } }), code(2))
  await assert.rejects(set({ defaultWriteConcern: { w: 'missing' } }), code(79))
  await assert.rejects(set({ defaultReadConcern: { level: 'snapshot' } }), code(2))
  const defaults = await set({
    defaultWriteConcern: { w: 'majority', wtimeout: 150 },
    defaultReadConcern: { level: 'majority' },
  })
  assert.equal(defaults.defaultReadConcernSource, 'global')
  assert.equal(defaults.defaultWriteConcernSource, 'global')
  assert.equal((await config()).version, 1)
  await assert.rejects(set({ defaultWriteConcern: {} }), code(20))
  await change(add)
  await until(async () => (await hello(2)).arbiterOnly && (await config(2)).version === 2)
  await assertEmpty()
  await stop(1)
  await assert.rejects(data(0).insertOne({ _id: 2 }), code(64))
  await data(0).insertOne({ _id: 3 }, wc(1))
  assert.equal(await data(0).countDocuments(), 1)
  assert.equal(await data(0).countDocuments({}, { readConcern: { level: 'local' } }), 3)
  await open(1)
  await data(0).insertOne({ _id: 4 }, wc('majority'))
  await change((c) => c.members.pop())
  await until(async () => (await config(2)).version === 3)
  assert.equal((await hello(0)).arbiters, undefined)
  await stop(0)
  await open(0)
  await admin(0, { replSetStepUp: 1 })
  assert.equal((await get(0)).defaultReadConcern.level, 'majority')
  assert.deepEqual((await get(0)).defaultWriteConcern, { w: 'majority', wtimeout: 150 })
  assert.equal((await get(1)).defaultWriteConcernSource, 'global')
  await change(add)
  await until(async () => (await config(2)).version === 4)
  await assertEmpty()
})
test('a longer new branch replaces a shorter divergent one across checkpoints', async (t) => {
  const { open, stop, data, admin, rbid, hello, host } = await setup(t)
  await data(0).insertOne({ _id: 0 }, wc('majority'))
  await stop(1)
  await data(0).insertOne({ _id: 'fork' }, wc(1))
  await stop(0)
  await open(1)
  await admin(1, { replSetStepUp: 1 })
  for (let i = 1; i <= 9; i++) await data(1).insertOne({ _id: i }, wc(1))
  await open(0)
  await until(async () => (await hello(0)).primary === host(1) && (await rbid(0)) === 2)
  await data(1).insertOne({ _id: 10 }, wc(2))
  assert.equal(await data(0).countDocuments({}, { readPreference: 'secondaryPreferred' }), 11)
  assert.equal(
    await data(0).findOne({ _id: 'fork' }, { readPreference: 'secondaryPreferred' }),
    null,
  )
  await admin(0, { replSetStepUp: 1 })
  await data(0).insertOne({ _id: 11 }, wc(2))
  assert.equal(await rbid(1), 1)
})

test('change streams wait for a data majority and resume on the original cursor', async (t) => {
  const { stop, open, clients, data } = await setup(t)
  await data(0).insertOne({ _id: 0 }, wc('majority'))
  const db = clients[0].db('shop')
  const { cursor } = await db.command({
    aggregate: 'orders',
    pipeline: [{ $changeStream: { fullDocument: 'updateLookup' } }],
    cursor: {},
  })
  const next = async (maxTimeMS = 150) =>
    (await db.command({ getMore: cursor.id, collection: 'orders', maxTimeMS })).cursor
  await stop(1)
  await data(0).insertOne({ _id: 1 }, wc(1))
  await data(0).updateOne({ _id: 1 }, { $set: { n: 1 } }, wc(1))
  const waiting = await next()
  assert.deepEqual(waiting.nextBatch, [])
  assert.deepEqual(waiting.postBatchResumeToken, cursor.postBatchResumeToken)
  const pending = next(8000)
  await open(1)
  const events = (await pending).nextBatch
  assert.deepEqual(
    events.map((e) => e.operationType),
    ['insert', 'update'],
  )
  assert.deepEqual(events[1].fullDocument, { _id: 1, n: 1 })
})

test('arbiter endpoints are permanent and restricted to election metadata', async (t) => {
  const { configuration, transport } = await import('../dist/replication/peer-transport.js')
  const f = await fixture(3, 3500)
  const [a, b, c] = f.configs
  c.members[2].arbiterOnly = true
  const id = JSON.stringify([configuration(a), 4, false, false])
  const received = []
  const observer = await transport(c, id, 2000, async (_, msg) => {
    if (msg.action === 'append') received.push(msg)
    return { ok: true, term: msg.term }
  })
  const nodes = [],
    clients = []
  t.after(async () => {
    await Promise.all(clients.map((c) => c.close(true)))
    await Promise.all(nodes.map((n) => n.close()))
    await observer.close()
    await f.close()
  })
  for (const cfg of [a, b]) {
    const node = await startReplicaMember(cfg)
    nodes.push(node)
    clients.push(
      new MongoClient(node.directUri, { retryWrites: false, serverSelectionTimeoutMS: 5000 }),
    )
  }
  const admin = (cmd) => clients[0].db('admin').command(cmd)
  await admin({ replSetStepUp: 1 })
  await clients[0]
    .db('shop')
    .collection('orders')
    .insertOne({ _id: 1, private: 'only on data members' }, wc(2))
  await until(() => received.length >= 2)
  for (const msg of received) {
    assert.equal(msg.witness, true)
    assert.equal(msg.segment, undefined)
    assert.ok(Object.keys(msg.point).every((k) => k === 'term' || k === 'membership'))
  }
  await assert.rejects(observer.call(0, { action: 'fetch', part: 'unavailable' }), code(93))
  await nodes[1].close()
  await assert.rejects(
    startReplicaMember({ ...b, members: b.members.map((m) => ({ ...m, arbiterOnly: false })) }),
    /configuration differs/,
  )
  await assert.rejects(
    startReplicaMember({
      ...b,
      members: b.members.map((m, i) => ({ ...m, arbiterOnly: i !== 0 })),
    }),
    /at most one arbiter/,
  )
})

test('two voters with one data member count one data acknowledgment and two election votes', async (t) => {
  const { data, admin, status, stop, nodes, assertEmpty } = await setup(t, 2)
  const view = await status(0)
  assert.deepEqual(
    [view.majorityVoteCount, view.writeMajorityCount, view.writableVotingMembersCount],
    [2, 1, 1],
  )
  await data(0).insertOne({ _id: 1 }, wc('majority'))
  await assert.rejects(data(0).insertOne({ _id: 2 }, wc(2)), code(100))
  await assertEmpty()
  await stop(1)
  await until(() => !nodes[0].isPrimary)
  await assert.rejects(admin(0, { replSetStepUp: 1 }), code(125))
})

test('a four-voter majority needs three data copies even when the arbiter votes', async (t) => {
  const { data, admin, status, stop, open, change } = await setup(t, 4)
  const view = await status(0)
  assert.deepEqual(
    [view.majorityVoteCount, view.writeMajorityCount, view.writableVotingMembersCount],
    [3, 3, 3],
  )
  assert.equal((await admin(0, { getDefaultRWConcern: 1 })).defaultWriteConcern, undefined)
  await data(0).insertOne({ _id: 1 }, wc('majority'))
  await stop(2)
  await data(0).insertOne({ _id: 2 })
  await data(0).insertOne({ _id: 3 }, wc(2))
  await assert.rejects(data(0).insertOne({ _id: 4 }, wc('majority', 150)), code(64))
  await assert.rejects(
    change((c) => {
      c.members[1].priority = 0
    }),
    code(74),
  )
  const pending = data(0).insertOne({ _id: 5 }, wc('majority'))
  await until(async () => (await data(0).countDocuments()) === 5)
  await open(2)
  assert.equal((await pending).insertedId, 5)
  assert.equal(await data(2).countDocuments({}, { readPreference: 'secondaryPreferred' }), 5)
})

for (const extraWrite of [false, true])
  test(
    'election-only positions rejoin without a rollback ' +
      (extraWrite ? 'after a new write' : 'before another write'),
    async (t) => {
      const { data, stop, open, admin, rbid, host, hello } = await setup(t)
      const promote = (id) =>
        until(async () => {
          try {
            await admin(id, { replSetStepUp: 1 })
            return true
          } catch (error) {
            if (error.code !== 125) throw error
            return false
          }
        })
      await data(0).insertOne({ _id: 1 }, wc('majority'))
      await stop(1)
      for (let i = 0; i < 3; i++) {
        await stop(0)
        await open(0)
        await promote(0)
      }
      await stop(0)
      await open(1)
      await promote(1)
      if (extraWrite) await data(1).insertOne({ _id: 'extra' }, wc(1))
      await open(0)
      await until(async () => (await hello(0)).primary === host(1), 4000)
      assert.equal(await rbid(0), 1)
      await data(1).insertOne({ _id: 2 }, wc('majority'))
      assert.equal(await rbid(0), 1)
    },
  )

test('an arbiter can initiate a metadata-only force while data members keep their defaults', async (t) => {
  const { admin, data, config, hello, assertEmpty, f } = await setup(t)
  await admin(0, { setDefaultRWConcern: 1, defaultWriteConcern: { w: 'majority', wtimeout: 4000 } })
  await data(0).insertOne({ _id: 1 }, wc(2))
  await until(
    async () => (await assertEmpty()).committed.membership?.defaults?.write?.w === 'majority',
  )
  const d = await config(2)
  const election = (await hello(0)).electionId
  // Give the secondary a full heartbeat tick while the primary persists
  // recovery, well inside the 1600 ms election timeout.
  const rename = fs.rename
  let delayed = false
  fs.rename = async (from, to) => {
    if (
      !delayed &&
      to === join(f.configs[0].directory, 'peer.bson') &&
      (await readSnapshot(await readFile(from))).forced
    ) {
      delayed = true
      await delay(550)
    }
    return rename(from, to)
  }
  syncBuiltinESMExports()
  try {
    await admin(2, { replSetReconfig: d, force: true })
    await until(() => delayed)
  } finally {
    fs.rename = rename
    syncBuiltinESMExports()
  }
  const version = (await config(2)).version
  assert.ok(version > d.version)
  await until(
    async () => (await config(0)).version === version && (await config(1)).version === version,
  )
  await until(async () => (await hello(0)).isWritablePrimary || (await hello(1)).isWritablePrimary)
  const primary = (await hello(0)).isWritablePrimary ? 0 : 1
  await data(primary).insertOne({ _id: 2 }, wc('majority'))
  assert.equal(primary, 0)
  assert.ok((await hello(primary)).electionId.equals(election))
  assert.equal(
    (await admin(primary, { getDefaultRWConcern: 1 })).defaultWriteConcernSource,
    'global',
  )
  assert.equal((await admin(2, { getDefaultRWConcern: 1 })).defaultWriteConcernSource, 'implicit')
  assert.equal((await hello(2)).arbiterOnly, true)
  assert.equal(await data(primary).countDocuments(), 2)
  await assertEmpty()
})
