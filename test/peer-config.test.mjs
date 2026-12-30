import { setTimeout as delay } from 'node:timers/promises'
import { readdir, readFile, writeFile } from 'node:fs/promises'
import { join } from 'node:path'
import { configuration, transport } from '../dist/replication/peer-transport.js'
import { readSnapshot } from '../dist/storage/storage.js'
import assert from 'node:assert/strict'
import { test } from 'node:test'
import { Long, MongoClient } from 'mongodb'
import { fixture, until } from '../scripts/peer-fixture.mjs'
import { startReplicaMember } from '../dist/server.js'
import { quorum, bootstrap } from '../dist/replication/peer-membership.js'

const admin = (c, cmd) => c.db('admin').command(cmd)
const hello = (c) => admin(c, { hello: 1 })
const status = (c) => admin(c, { replSetGetStatus: 1 })
const config = async (c) => (await admin(c, { replSetGetConfig: 1 })).config
const rows = (c) => c.db('shop').collection('rows')
const read = { readPreference: 'secondaryPreferred' }
const w = (n) => ({ writeConcern: { w: n, wtimeoutMS: 6000 } })
async function reconfigure(c, edit, extra = {}) {
  const next = await config(c)
  next.version++
  edit(next)
  return admin(c, { replSetReconfig: next, maxTimeMS: 8000, ...extra })
}
async function setup(t, count = 4, initialMembers = [0, 1, 2], auth) {
  const f = await fixture(count, 1500)
  const nodes = [],
    clients = [],
    direct = [],
    errors = []
  const credentials = auth
    ? { authSource: 'admin', auth: { username: 'root', password: 'pass' } }
    : {}
  function connect(uri, options = {}) {
    const c = new MongoClient(uri, {
      heartbeatFrequencyMS: 500,
      serverSelectionTimeoutMS: 7000,
      ...credentials,
      ...options,
    })
    clients.push(c)
    return c
  }
  async function open(id) {
    const node = (nodes[id] = await startReplicaMember({
      ...f.configs[id],
      initialMembers,
      auth,
      onError: (e) => errors.push(e),
    }))
    direct[id] = connect(node.directUri, { retryWrites: false })
  }
  t.after(async () => {
    await Promise.all(clients.map((c) => c.close(true)))
    await Promise.all(nodes.map((n) => n.close()))
    await f.close()
    assert.deepEqual(errors, [])
  })
  await Promise.all(f.configs.map((_, i) => open(i)))
  const leader = initialMembers[0]
  await admin(direct[leader], { replSetStepUp: 1 })
  const host = (id) => '127.0.0.1:' + nodes[id].port
  const seat = (id) => ({ _id: id, host: host(id) })
  return { f, open, nodes, direct, connect, host, seat, client: connect(nodes[leader].uri) }
}

test('a joint quorum requires independent majorities of both configurations', () => {
  const prior = bootstrap(4, [0, 1, 2]).members
  const joint = { ...bootstrap(4, [0, 1, 2, 3]), previous: prior }
  assert.equal(quorum(joint, new Set([0, 1])), false)
  assert.equal(quorum(joint, new Set([0, 1, 3])), true)
  const remove = { ...bootstrap(4, [0, 1]), previous: prior }
  assert.equal(quorum(remove, new Set([0, 2])), false)
  assert.equal(quorum(remove, new Set([0, 1])), true)
})
test('a trusted spare joins a running set, follows checkpoints and replaces an offline voter', async (t) => {
  const { f, open, nodes, direct, client, host, seat } = await setup(t)
  const state = async () => readSnapshot(await readFile(join(f.configs[0].directory, 'peer.bson')))
  assert.equal((await state()).format, 'mdbts-peer-1')
  const [primary] = direct
  assert.deepEqual((await hello(primary)).hosts, [0, 1, 2].map(host))
  await assert.rejects(status(direct[3]), { code: 93 })
  await assert.rejects(rows(direct[3]).findOne({}, read), { code: 13436 })
  for (let i = 0; i < 7; i++) await rows(client).insertOne({ _id: i }, w(3))
  await reconfigure(primary, (d) => d.members.push(seat(3)))
  await rows(client).insertOne({ _id: 7 }, w(4))
  const persisted = await state()
  assert.equal(persisted.format, 'mdbts-peer-2')
  assert.equal(persisted.committed.membership.version, 2)
  assert.equal(persisted.committed.membership.previous, undefined)
  assert.ok(nodes[0].uri.includes(host(3)))
  assert.equal(await rows(direct[3]).countDocuments({}, read), 8)
  assert.equal((await status(primary)).majorityVoteCount, 3)
  assert.equal((await hello(primary)).setVersion, 2)
  assert.deepEqual(
    (await config(primary)).members.map((m) => m._id),
    [0, 1, 2, 3],
  )
  await nodes[1].close()
  const pending = assert.rejects(rows(primary).insertOne({ _id: 77 }, w(4)), { code: 100 })
  await until(() => rows(direct[2]).findOne({ _id: 77 }, read))
  await reconfigure(primary, (d) => {
    d.members = d.members.filter((m) => m._id !== 1)
  })
  await pending
  assert.equal((await rows(primary).findOne({ _id: 77 }))._id, 77)
  assert.ok(!nodes[0].uri.includes(host(1)))
  assert.equal((await status(primary)).majorityVoteCount, 2)
  assert.deepEqual((await hello(primary)).hosts, [0, 2, 3].map(host))
  await rows(client).insertOne({ _id: 8 }, w(3))
  await open(1)
  await until(async () => (await hello(direct[1])).isreplicaset)
  await assert.rejects(status(direct[1]), { code: 93 })
  await assert.rejects(rows(direct[1]).findOne({}, read), { code: 13436 })
  await assert.rejects(admin(direct[1], { replSetStepUp: 1 }), { code: 125 })
  await nodes[0].close()
  await until(() => nodes[2].isPrimary || nodes[3].isPrimary)
  await rows(client).insertOne({ _id: 9 }, w('majority'))
  await open(0)
  await rows(client).insertOne({ _id: 10 }, w(3))
  await reconfigure(client, (d) => d.members.push(seat(1)))
  await rows(client).insertOne({ _id: 11 }, w(4))
  for (const c of direct) assert.equal(await rows(c).countDocuments({}, read), 13)
  await Promise.all(nodes.map((n) => n.close()))
  await assert.rejects(
    startReplicaMember({ ...f.configs[0], initialMembers: [0, 1] }),
    /configuration differs/,
  )
  await Promise.all(nodes.map((_, i) => open(i)))
  await until(() => nodes.some((n) => n.isPrimary))
  for (const c of direct) {
    assert.equal((await config(c)).version, 4)
    assert.equal(await rows(c).countDocuments({}, read), 13)
  }
})

test('hidden nonvoters replicate and acknowledge numeric concerns without electing a primary', async (t) => {
  const { nodes, direct, client, host, open } = await setup(t, 3)
  const [a, , c] = direct
  await reconfigure(a, (d) => Object.assign(d.members[2], { priority: 0, votes: 0, hidden: true }))
  await rows(client).insertOne({ _id: 1 }, w(3))
  assert.equal((await status(a)).votingMembersCount, 2)
  assert.deepEqual((await hello(a)).hosts, [host(0), host(1)])
  assert.equal((await hello(c)).hidden, true)
  assert.equal((await rows(c).findOne({}, read))._id, 1)
  await assert.rejects(admin(c, { replSetStepUp: 1 }), { code: 125 })
  await nodes[1].close()
  await assert.rejects(rows(a).insertOne({ _id: 2 }, w('majority')), { code: 10107 })
  await until(() => !nodes[0].isPrimary)
  assert.equal(await rows(c).countDocuments({}, read), 1)
  await assert.rejects(admin(a, { replSetStepUp: 1 }), { code: 125 })
  await open(1)
  await until(() => nodes.some((n) => n.isPrimary))
  await reconfigure(client, (d) =>
    Object.assign(d.members[2], { priority: 0, votes: 1, hidden: false }),
  )
  await rows(client).insertOne({ _id: 3 }, w(3))
  assert.deepEqual((await hello(client)).passives, [host(2)])
  assert.equal((await status(client)).votingMembersCount, 3)
  await assert.rejects(admin(c, { replSetStepUp: 1 }), { code: 125 })
  await reconfigure(client, (d) => {
    d.members[2].priority = 2
  })
  await rows(client).insertOne({ _id: 4 }, w(3))
  await admin(c, { replSetStepUp: 1 })
  assert.equal((await hello(c)).isWritablePrimary, true)
  await until(async () => (await status(direct[1])).myState === 2)
})

test('only authorized administrators can change membership and rejected changes leave the version intact', async (t) => {
  const auth = {
    users: [
      { user: 'root', pwd: 'pass', roles: ['root'] },
      { user: 'reader', pwd: 'pass', roles: ['readAnyDatabase'] },
    ],
  }
  const { nodes, direct, connect, seat } = await setup(t, 4, [0, 1, 2], auth)
  const a = direct[0]
  const reader = connect(nodes[0].directUri, { auth: { username: 'reader', password: 'pass' } })
  const original = await config(a)
  await assert.rejects(admin(reader, { replSetReconfig: original }), { code: 13 })
  await assert.rejects(admin(a, { replSetReconfig: original }), { code: 103 })
  await assert.rejects(
    reconfigure(reader, () => {}, { force: true }),
    { code: 13 },
  )
  await assert.rejects(
    reconfigure(a, (d) => {
      d.members[0].priority = 0
    }),
    { code: 104 },
  )
  await assert.rejects(
    reconfigure(a, (d) => {
      d.members[1].votes = 0
    }),
    { code: 93 },
  )
  await assert.rejects(
    reconfigure(a, (d) => {
      d.members = d.members.slice(0, 1)
    }),
    { code: 103 },
  )
  await assert.rejects(
    reconfigure(a, (d) => {
      d.members[2].host = 'localhost:65530'
    }),
    { code: 103 },
  )
  await assert.rejects(
    reconfigure(direct[1], () => {}),
    { code: 10107 },
  )
  await nodes[3].close()
  await assert.rejects(
    reconfigure(a, (d) => d.members.push(seat(3))),
    { code: 74 },
  )
  assert.deepEqual(await config(a), original)
  assert.equal(
    (await admin(a, { replSetGetConfig: 1, commitmentStatus: true })).commitmentStatus,
    true,
  )
})

test('joining peers respect command deadlines and serialize reconfiguration', async (t) => {
  const { f, nodes, direct, seat } = await setup(t)
  const a = direct[0]
  await nodes[3].close()
  const peer = f.configs[3]
  const identity = JSON.stringify([configuration(peer), 4, false, false, [0, 1, 2]])
  const release = Promise.withResolvers()
  let arrived = false
  const mock = await transport(peer, identity, 2000, async (_, msg) => {
    arrived = true
    await release.promise
    return { ok: true, term: msg.term }
  })
  try {
    const request = assert.rejects(
      reconfigure(a, (d) => d.members.push(seat(3)), { maxTimeMS: 450 }),
      { code: 50 },
    )
    await until(() => arrived, 2500)
    await assert.rejects(
      reconfigure(a, () => {}),
      { code: 117 },
    )
    await request
    release.resolve()
    await rows(a).insertOne({ _id: 1 }, w(3))
    assert.equal((await config(a)).version, 1)
    await reconfigure(a, (d) => {
      d.members[1].priority = 0.5
    })
    assert.equal((await config(a)).version, 2)
  } finally {
    release.resolve()
    await mock.close()
  }
})

test('tags route driver reads and count distinct values through write waits, reconfiguration and restart', async (t) => {
  const { nodes, direct, client, open } = await setup(t, 3)
  const a = direct[0]
  const tags = [
    { region: 'west', rack: 'r1' },
    { region: 'west', rack: 'r2' },
    { region: 'east', rack: 'r3' },
  ]
  const modes = { regions: { region: 2 }, complete: { region: 2, rack: 3 }, three: { region: 3 } }
  await reconfigure(a, (d) => {
    d.members.forEach((m, i) => {
      m.tags = tags[i]
    })
    d.settings.getLastErrorModes = modes
  })
  await rows(client).insertOne({ _id: 1 }, w('complete'))
  for (const [i, c] of direct.entries()) assert.deepEqual((await hello(c)).tags, tags[i])
  const chosen = await client
    .db('admin')
    .command({ hello: 1 }, { readPreference: { mode: 'secondary', tags: [{ region: 'east' }] } })
  assert.equal(chosen.me, (await hello(direct[2])).me)
  assert.equal(chosen.secondary, true)
  await assert.rejects(rows(a).insertOne({ _id: 2 }, w('three')), { code: 100 })
  await assert.rejects(rows(a).insertOne({ _id: 3 }, w('constructor')), { code: 79 })
  await nodes[2].close()
  await assert.rejects(
    rows(a).insertOne({ _id: 4 }, { writeConcern: { w: 'regions', wtimeoutMS: 120 } }),
    { code: 64 },
  )
  const waiting = rows(a).insertOne({ _id: 5 }, w('regions'))
  await until(() => rows(direct[1]).findOne({ _id: 5 }, read))
  await open(2)
  await waiting
  assert.equal((await rows(direct[2]).findOne({ _id: 5 }, read))._id, 5)
  await reconfigure(a, (d) => Object.assign(d.members[2], { priority: 0, votes: 0, hidden: true }))
  await rows(client).insertOne({ _id: 6 }, w('complete'))
  await Promise.all(nodes.map((n) => n.close()))
  await Promise.all(nodes.map((_, i) => open(i)))
  await admin(direct[0], { replSetStepUp: 1 })
  const persisted = await config(direct[0])
  assert.deepEqual(persisted.settings.getLastErrorModes, modes)
  assert.deepEqual(
    persisted.members.map((m) => m.tags),
    tags,
  )
  await rows(direct[0]).insertOne({ _id: 7 }, w('complete'))
  await nodes[2].close()
  const pending = assert.rejects(rows(direct[0]).insertOne({ _id: 8 }, w('regions')), { code: 79 })
  await until(() => rows(direct[1]).findOne({ _id: 8 }, read))
  await reconfigure(direct[0], (d) => {
    delete d.settings.getLastErrorModes.regions
  })
  await pending
  assert.equal(await rows(direct[0]).countDocuments(), 8)
})

test('seven voters can add an eighth data-bearing member and transfer a vote to it', async (t) => {
  const initial = [1, 2, 3, 4, 5, 6, 7]
  const { direct, nodes, seat, host } = await setup(t, 8, initial)
  const primary = direct[1]
  assert.throws(() => bootstrap(8), /one to seven/)
  assert.throws(() => bootstrap(8, [0, 2, 2]), /unique/)
  assert.throws(() => bootstrap(8, [0, 8]), /member IDs/)
  assert.deepEqual((await hello(primary)).hosts, initial.map(host))
  await assert.rejects(status(direct[0]), { code: 93 })
  await assert.rejects(
    reconfigure(primary, (d) => d.members.push(seat(0))),
    { code: 103 },
  )
  await reconfigure(primary, (d) => d.members.push({ ...seat(0), votes: 0, priority: 0 }))
  await rows(primary).insertOne({ _id: 1 }, w(8))
  assert.equal((await status(primary)).majorityVoteCount, 4)
  assert.deepEqual((await hello(primary)).passives, [host(0)])
  await assert.rejects(
    reconfigure(primary, (d) => {
      Object.assign(d.members[1], { votes: 0, priority: 0 })
      Object.assign(d.members.at(-1), { votes: 1, priority: 1 })
    }),
    { code: 103 },
  )
  await reconfigure(primary, (d) => Object.assign(d.members[1], { votes: 0, priority: 0 }))
  await reconfigure(primary, (d) => Object.assign(d.members.at(-1), { votes: 1, priority: 1 }))
  await rows(primary).insertOne({ _id: 2 }, w(8))
  await admin(direct[0], { replSetStepUp: 1 })
  assert.equal(nodes[0].isPrimary, true)
  assert.equal((await status(direct[0])).votingMembersCount, 7)
  assert.equal(await rows(direct[0]).countDocuments(), 2)
})

test('priority takeovers wait for catch-up, respect a freeze and abandon superseded settings', async (t) => {
  const { direct, nodes, open, client } = await setup(t, 3)
  const primary = direct[0]
  const setPriority = (priority) =>
    reconfigure(primary, (d) => {
      d.members[2].priority = priority
    })
  await rows(client).insertOne({ _id: 1 }, w(3))
  await setPriority(3)
  await rows(client).insertOne({ _id: 2 }, w(3))
  await setPriority(1)
  await rows(client).insertOne({ _id: 3 }, w(3))
  const term = nodes[0].term
  await delay(2600)
  assert.equal(nodes[0].term, term)
  assert.ok(nodes[0].isPrimary)
  await nodes[2].close()
  await setPriority(2)
  for (let i = 4; i <= 10; i++) await rows(client).insertOne({ _id: i }, w(2))
  await open(2)
  await admin(direct[2], { replSetFreeze: 60 })
  await rows(client).insertOne({ _id: 11 }, w(3))
  await delay(2600)
  assert.equal(nodes[0].term, term)
  assert.ok(nodes[0].isPrimary)
  await admin(direct[2], { replSetFreeze: 0 })
  await until(() => nodes[2].isPrimary)
  assert.equal(nodes[2].term, term + 1)
  assert.equal(await rows(direct[2]).countDocuments(), 11)
  await rows(client).insertOne({ _id: 12 }, w(3))
  assert.equal(await rows(primary).countDocuments({}, read), 12)
})

const configureDelay = (primary, seconds, id = 2) =>
  reconfigure(primary, (d) => {
    Object.assign(
      d.members.find((m) => m._id === id),
      { priority: 0, secondaryDelaySecs: seconds, hidden: true, tags: { archive: 'yes' } },
    )
    d.settings.getLastErrorModes.archive = { archive: 1 }
  })
const appliedTime = async (c) => (await status(c)).optimes.appliedOpTime.ts
const metadata = async (f, id) =>
  readSnapshot(await readFile(join(f.configs[id].directory, 'peer.bson')))

test('a delayed secondary shows only due writes and waits for numeric and tagged concerns', async (t) => {
  const { direct, client, f, host } = await setup(t, 3)
  const [a, b, c] = direct
  await rows(client).insertOne({ _id: 1 }, w(3))
  const before = await appliedTime(c)
  // Hold the prefix while inspecting it, even on a busy test host.
  await configureDelay(a, 60)
  await until(async () => Number((await hello(c)).secondaryDelaySecs) === 60)
  assert.equal((await hello(c)).hidden, true)
  assert.deepEqual((await hello(a)).hosts, [host(0), host(1)])
  await assert.rejects(admin(c, { replSetStepUp: 1 }), { code: 125 })
  await assert.rejects(rows(a).insertOne({ _id: 2 }, { writeConcern: { w: 3, wtimeoutMS: 180 } }), {
    code: 64,
  })
  await assert.rejects(
    rows(a).insertOne({ _id: 3 }, { writeConcern: { w: 'archive', wtimeoutMS: 180 } }),
    { code: 64 },
  )
  await rows(a).insertOne({ _id: 4 }, w('majority'))
  assert.equal(await rows(b).countDocuments({}, read), 4)
  assert.equal(await rows(c).countDocuments({}, read), 1)
  const due = await appliedTime(a)
  await until(
    async () => (await metadata(f, 2)).committed.index === (await metadata(f, 0)).committed.index,
  )
  const state = await metadata(f, 2)
  assert.equal(state.format, 'mdbts-peer-3')
  assert.ok(state.appliedIndex < state.committed.index)
  assert.ok((await appliedTime(c)).equals(before))
  assert.ok((await hello(c)).lastWrite.majorityOpTime.ts.equals(before))
  await assert.rejects(
    c.db('shop').command(
      {
        find: 'rows',
        filter: {},
        readConcern: { level: 'majority', afterClusterTime: due },
        maxTimeMS: 120,
      },
      read,
    ),
    { code: 50 },
  )
  // Measure the tagged write itself, independently of the inspection time.
  await configureDelay(a, 2)
  await until(async () => Number((await hello(c)).secondaryDelaySecs) === 2)
  const start = Date.now()
  await rows(a).insertOne({ _id: 5 }, w('archive'))
  assert.ok(Date.now() - start >= 2000)
  assert.equal(await rows(c).countDocuments({}, read), 5)
  assert.ok((await appliedTime(c)).equals(await appliedTime(a)))
})
test('the entire set can restart inside a delay window and a disconnected member advances independently', async (t) => {
  const { direct, nodes, f, open } = await setup(t, 3)
  await rows(direct[0]).insertOne({ _id: 0 }, w(3))
  await configureDelay(direct[0], 60)
  await nodes[2].close()
  for (let i = 1; i <= 10; i++) await rows(direct[0]).insertOne({ _id: i }, w(2))
  await Promise.all(nodes.map((n) => n.close()))
  await Promise.all(nodes.map((_, i) => open(i)))
  await admin(direct[0], { replSetStepUp: 1 })
  await until(
    async () => (await metadata(f, 2)).committed.index === (await metadata(f, 0)).committed.index,
  )
  assert.equal(await rows(direct[2]).countDocuments({}, read), 1)
  assert.equal(await rows(direct[0]).countDocuments(), 11)
  const afterClusterTime = await appliedTime(direct[0])
  await Promise.all(nodes.map((n) => n.close()))
  await open(2)
  assert.equal(await rows(direct[2]).countDocuments({}, read), 1)
  await assert.rejects(
    direct[2]
      .db('shop')
      .command(
        { find: 'rows', filter: {}, readConcern: { afterClusterTime }, maxTimeMS: 120 },
        read,
      ),
    { code: 50 },
  )
  await Promise.all([open(0), open(1)])
  await admin(direct[0], { replSetStepUp: 1 })
  await configureDelay(direct[0], 2)
  await rows(direct[0]).insertOne({ _id: 11 }, w(2))
  await until(
    async () => (await metadata(f, 2)).committed.index === (await metadata(f, 0)).committed.index,
  )
  assert.equal(await rows(direct[2]).findOne({ _id: 11 }, read), null)
  await Promise.all([nodes[0].close(), nodes[1].close()])
  await until(async () => (await rows(direct[2]).countDocuments({}, read)) === 12)
  assert.equal((await status(direct[2])).myState, 2)
})
test('changing a delay preserves the visible prefix, releases retained checkpoints and restores electability', async (t) => {
  const { direct, nodes, open, f } = await setup(t, 3)
  const a = direct[0]
  await configureDelay(a, 60, 1)
  await configureDelay(a, 1, 2)
  for (let i = 1; i <= 6; i++) await rows(a).insertOne({ _id: i }, w(1))
  await until(async () => (await rows(direct[2]).countDocuments({}, read)) === 6)
  assert.equal(await rows(direct[1]).countDocuments({}, read), 0)
  await configureDelay(a, 60, 2)
  await rows(a).insertOne({ _id: 7 }, w(1))
  await until(
    async () => (await metadata(f, 2)).committed.index === (await metadata(f, 0)).committed.index,
  )
  await nodes[2].close()
  await open(2)
  assert.equal(await rows(direct[2]).countDocuments({}, read), 6)
  await reconfigure(a, (d) => {
    for (const m of d.members)
      Object.assign(m, { priority: 1, secondaryDelaySecs: 0, hidden: false })
  })
  await rows(a).insertOne({ _id: 8 }, w(3))
  for (const c of direct) assert.equal(await rows(c).countDocuments({}, read), 8)
  for (let i = 0; i < 3; i++) {
    const m = await metadata(f, i)
    assert.equal(m.committed.window, undefined)
    assert.equal(m.appliedIndex, undefined)
    await until(
      async () =>
        (await readdir(f.configs[i].directory)).filter((x) => x.startsWith('segment-')).length <= 4,
    )
  }
  await admin(direct[2], { replSetStepUp: 1 })
  assert.equal(await rows(direct[2]).countDocuments(), 8)
})

test('retained pre-checkpoint segments are checked at open and pruned when the delay window advances', async (t) => {
  const { direct, nodes, open, f } = await setup(t, 3)
  const primary = direct[0]
  await configureDelay(primary, 60)
  await reconfigure(primary, (d) => {
    d.members[2].votes = 0
  })
  await rows(primary).insertOne({ _id: 1 }, w(2))
  const first = (await readSnapshot((await metadata(f, 0)).committed.data.buffer)).parts.at(-1)
  for (let i = 2; i <= 9; i++) await rows(primary).insertOne({ _id: i }, w(2))
  await until(
    async () => (await metadata(f, 2)).committed.index === (await metadata(f, 0)).committed.index,
  )
  const dir = f.configs[2].directory
  const path = join(dir, 'segment-' + f.configs[2].setId + '-' + first + '.bson')
  assert.ok(
    !(await readSnapshot((await metadata(f, 2)).committed.data.buffer)).parts.includes(first),
  )
  await nodes[2].close()
  const bytes = await readFile(path)
  const changed = Buffer.from(bytes)
  changed[changed.length - 1] ^= 1
  await writeFile(path, changed)
  await assert.rejects(open(2), /checksum mismatch/)
  await writeFile(path, bytes)
  await open(2)
  assert.equal(await rows(direct[2]).countDocuments({}, read), 0)
  await configureDelay(primary, 1)
  await until(async () => (await rows(direct[2]).countDocuments({}, read)) === 9)
  await rows(primary).insertOne({ _id: 10 }, w(2))
  await until(async () => !(await readdir(dir)).some((name) => name.endsWith(first + '.bson')))
  await nodes[2].close()
  await open(2)
  await until(async () => (await rows(direct[2]).countDocuments({}, read)) === 10)
  assert.equal((await status(primary)).votingMembersCount, 2)
})

test('clearing a delay preserves each intermediate snapshot across multiple checkpoints', async (t) => {
  const { direct, f } = await setup(t, 3)
  const [primary, , archive] = direct
  await rows(primary).insertOne({ _id: 1, version: 0 }, w(3))
  await configureDelay(primary, 120)
  const times = []
  for (let version = 1; version <= 10; version++) {
    await rows(primary).updateOne({ _id: 1 }, { $set: { version } }, w(2))
    times.push(await appliedTime(primary))
  }
  await until(
    async () => (await metadata(f, 2)).committed.index === (await metadata(f, 0)).committed.index,
  )
  assert.equal((await rows(archive).findOne({}, read)).version, 0)
  await configureDelay(primary, 0)
  await until(async () => (await appliedTime(archive)).equals(times.at(-1)))
  for (const [i, atClusterTime] of times.entries()) {
    const result = await archive
      .db('shop')
      .command(
        { find: 'rows', filter: { _id: 1 }, readConcern: { level: 'snapshot', atClusterTime } },
        read,
      )
    assert.equal(result.cursor.firstBatch[0].version, i + 1)
  }
})

test('a delayed member receiving a coalesced checkpoint retains retry history for every session on promotion', async (t) => {
  const { nodes, direct, client, open, host } = await setup(t, 3)
  await rows(client).insertOne({ _id: 1, n: 0 }, w(3))
  await configureDelay(direct[0], 60)
  await until(async () => Number((await hello(direct[2])).secondaryDelaySecs) === 60)
  await nodes[2].close()
  const sessions = Array.from({ length: 6 }, () => client.startSession())
  const increment = (session) =>
    client.db('shop').command(
      {
        update: 'rows',
        updates: [{ q: { _id: 1 }, u: { $inc: { n: 1 } } }],
        txnNumber: Long.fromInt(19),
        writeConcern: { w: 2, wtimeout: 6000 },
      },
      { session },
    )
  try {
    for (const session of sessions) assert.equal((await increment(session)).nModified, 1)
    await reconfigure(direct[0], (d) =>
      Object.assign(d.members[2], { secondaryDelaySecs: 0, priority: 1, hidden: false }),
    )
    await open(2)
    await rows(client).insertOne({ _id: 2 }, w(3))
    await admin(direct[2], { replSetStepUp: 1 })
    await until(() => client.topology.description.servers.get(host(2))?.type === 'RSPrimary')
    for (const session of sessions) assert.deepEqual((await increment(session)).retriedStmtIds, [0])
    assert.equal((await rows(client).findOne({ _id: 1 })).n, sessions.length)
  } finally {
    await Promise.all(sessions.map((s) => s.endSession()))
  }
})

test('a causal read waiting on a delayed member stops when that member is removed', async (t) => {
  const { direct, f } = await setup(t, 3)
  const [primary, , archive] = direct
  await configureDelay(primary, 60)
  await rows(primary).insertOne({ _id: 1 }, w(2))
  const afterClusterTime = await appliedTime(primary)
  await until(
    async () => (await metadata(f, 2)).committed.index === (await metadata(f, 0)).committed.index,
  )
  const pending = assert.rejects(
    archive
      .db('shop')
      .command(
        { find: 'rows', filter: {}, readConcern: { afterClusterTime }, maxTimeMS: 8000 },
        read,
      ),
    { code: 13436 },
  )
  await until(
    async () => (await admin(archive, { currentOp: 1, ns: 'shop.rows' })).inprog.length > 0,
  )
  await reconfigure(primary, (d) => {
    d.members.pop()
    delete d.settings.getLastErrorModes.archive
  })
  await pending
  await assert.rejects(status(archive), { code: 93 })
})
