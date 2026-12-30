import { test } from 'node:test'
import assert from 'node:assert/strict'
import { readFile, readdir, writeFile } from 'node:fs/promises'
import { join } from 'node:path'
import { Long, MongoClient } from 'mongodb'
import { startReplicaMember } from '../dist/server.js'
import { readSnapshot } from '../dist/storage/storage.js'
import { fixture, until } from '../scripts/peer-fixture.mjs'

async function setup(t, count = 3, extra = {}) {
  const f = await fixture(count)
  const nodes = [],
    clients = [],
    errors = []
  const { configs } = f
  async function open(id) {
    return (nodes[id] = await startReplicaMember({
      ...configs[id],
      ...extra,
      onError: (e) => {
        errors.push(e)
        console.error(e)
      },
    }))
  }
  function driver(uri, settings = {}) {
    const c = new MongoClient(uri, {
      heartbeatFrequencyMS: 500,
      serverSelectionTimeoutMS: 10000,
      ...settings,
    })
    clients.push(c)
    return c
  }
  const primary = () => until(() => nodes.find((n) => n?.isPrimary))
  const metadata = async (id) =>
    readSnapshot(await readFile(join(configs[id].directory, 'peer.bson')))
  t.after(async () => {
    await Promise.all(clients.map((c) => c.close()))
    await Promise.all(nodes.map((n) => n.close()))
    await f.close()
    assert.deepEqual(errors, [])
  })
  await Promise.all(configs.map((_, id) => open(id)))
  return { ...f, nodes, open, primary, metadata, driver }
}
const rows = (c, db = 'shop') => c.db(db).collection('rows')
const all = { writeConcern: { w: 3, wtimeoutMS: 5000 } }
const read = { readPreference: 'secondaryPreferred' }
test('independent voters elect a primary, commit transactions, and recover an offline member across checkpoints', async (t) => {
  const { nodes, primary, driver, metadata, open, configs } = await setup(t, 3, {
    compressors: ['zstd'],
  })
  const first = await primary()
  const c = driver(first.uri, { compressors: ['zlib', 'zstd'] })
  assert.deepEqual((await c.db('admin').command({ hello: 1 })).compression, ['zstd'])
  await rows(c).insertOne({ _id: 1 }, all)
  const follower = nodes.find((n) => !n.isPrimary)
  const direct = driver(follower.directUri)
  assert.deepEqual(await rows(direct).findOne({}, read), { _id: 1 })
  await c.withSession((s) =>
    s.withTransaction(
      async () => {
        await rows(c).insertOne({ _id: 2 }, { session: s })
        await rows(c, 'other').insertOne({ _id: 2 }, { session: s })
      },
      { writeConcern: { w: 3, wtimeoutMS: 5000 } },
    ),
  )
  const term = first.term
  await first.close()
  const next = await primary()
  assert.ok(next.term > term)
  assert.equal(await rows(c, 'other').countDocuments(), 1)
  for (let id = 3; id <= 10; id++)
    await rows(c).insertOne({ _id: id }, { writeConcern: { w: 'majority' } })
  assert.equal(
    (await rows(c).findOne({ _id: 10 }, { readConcern: { level: 'linearizable' } }))._id,
    10,
  )
  const recovered = await open(first.id)
  await rows(c).insertOne({ _id: 11 }, all)
  assert.equal(await rows(driver(recovered.directUri)).countDocuments({}, read), 11)
  for (const n of nodes) {
    assert.equal((await metadata(n.id)).committed.index, (await metadata(next.id)).committed.index)
    assert.ok(
      (await readdir(configs[n.id].directory)).filter((x) => x.startsWith('segment-')).length <= 4,
    )
  }
  await Promise.all(nodes.map((n) => n.close()))
  await Promise.all(configs.map((_, id) => open(id)))
  const after = await primary()
  assert.ok(after.term > next.term)
  assert.equal(await rows(driver(after.uri)).countDocuments(), 11)
})

test('election controls preserve retries, local data and authenticated driver sessions', async (t) => {
  const auth = { users: [{ user: 'dbuser', pwd: 'local-pass', roles: ['root'] }] }
  const { nodes, primary, driver, open } = await setup(t, 3, { auth })
  const first = await primary()
  const creds = { authSource: 'admin', auth: { username: 'dbuser', password: 'local-pass' } }
  const c = driver(first.uri, creds)
  const direct = nodes.map((n) => driver(n.directUri, creds))
  const admin = (id, command) => direct[id].db('admin').command(command)
  await rows(c).insertOne({ _id: 1, n: 0 }, all)
  await rows(direct[first.id], 'local').insertOne({ _id: 2 }, all)
  const second = nodes.find((n) => n !== first)
  const third = nodes.find((n) => n !== first && n !== second)
  await rows(direct[second.id])
    .aggregate([{ $project: { roles: '$$USER_ROLES' } }, { $out: 'copy' }], all)
    .toArray()
  const copy = await direct[third.id].db('shop').collection('copy').findOne({}, read)
  assert(copy.roles.some((r) => r.role === 'root'))
  await admin(third.id, { replSetFreeze: 30 })
  await assert.rejects(admin(third.id, { replSetStepUp: 1 }), { code: 125 })
  const replay = driver(first.uri, creds)
  await replay.withSession(async (session) => {
    const write = () =>
      replay.db('shop').command(
        {
          update: 'rows',
          updates: [{ q: { _id: 1 }, u: { $inc: { n: 1 } } }],
          txnNumber: Long.fromInt(47),
          writeConcern: { w: 3, wtimeout: 5000 },
        },
        { session },
      )
    assert.equal((await write()).nModified, 1)
    await admin(first.id, { replSetStepDown: 20, secondaryCatchUpPeriodSecs: 0 })
    assert.equal((await primary()).id, second.id)
    assert.deepEqual((await write()).retriedStmtIds, [0])
  })
  assert.equal((await rows(c).findOne()).n, 1)
  assert.equal(await rows(c, 'local').countDocuments(), 0)
  await assert.rejects(
    admin(second.id, { createUser: 'other', pwd: 'temporary', roles: ['read'] }),
    { code: 115 },
  )
  await admin(third.id, { replSetFreeze: 0 })
  await admin(third.id, { replSetStepUp: 1 })
  assert.ok(third.isPrimary)
  await first.close()
  const restarted = await open(first.id)
  await rows(c).insertOne({ _id: 3 }, all)
  assert.equal(await rows(driver(restarted.directUri, creds), 'local').countDocuments({}, read), 1)
})

test('a returning voter satisfies a waiting write concern and a minority fails linearizable reads', async (t) => {
  const { nodes, open, primary, driver } = await setup(t)
  const first = await primary()
  const [a, b] = nodes.filter((n) => n !== first)
  const c = driver(first.directUri, { retryWrites: false })
  await rows(c).insertOne({ _id: 1 }, all)
  await b.close()
  await assert.rejects(rows(c).insertOne({ _id: 2 }, { writeConcern: { w: 3, wtimeoutMS: 100 } }), {
    code: 64,
  })
  const pending = rows(c).insertOne({ _id: 3 }, all)
  await until(async () => (await rows(c).countDocuments()) === 3)
  const returning = await open(b.id)
  assert.equal((await pending).insertedId, 3)
  await Promise.all([a.close(), returning.close()])
  await assert.rejects(
    rows(c).findOne({ _id: 1 }, { readConcern: { level: 'linearizable' } }),
    (e) => [10107, 13435].includes(e.code),
  )
  await until(() => !first.isPrimary)
  assert.equal(await rows(c).countDocuments({}, read), 3)
})

test('member configuration, directory leases, and checksummed election state protect restarts', async (t) => {
  const { nodes, open, primary, driver, configs, ca } = await setup(t, 1)
  const first = await primary()
  const options = configs[0]
  const c = driver(first.uri)
  await rows(c).insertOne({ _id: 1 })
  await assert.rejects(startReplicaMember(options), { code: 112 })
  await assert.rejects(
    startReplicaMember({
      ...options,
      peerTLS: { cert: ca.server.cert, key: ca.server.key, ca: ca.ca },
    }),
    /matching member certificate/,
  )
  await assert.rejects(
    startReplicaMember({ ...options, members: [{ ...options.members[0], peerPort: first.port }] }),
    /distinct driver/,
  )
  await first.close()
  await assert.rejects(
    startReplicaMember({ ...options, setName: 'different' }),
    /configuration differs/,
  )
  await open(0)
  await primary()
  await nodes[0].close()
  const file = join(options.directory, 'peer.bson')
  const bytes = await readFile(file)
  bytes[42] ^= 1
  await writeFile(file, bytes)
  await assert.rejects(open(0), /checksum mismatch/)
})

test('a voter persists its ballot before responding and binds votes to the configured certificate and set', async (t) => {
  const { configuration, transport } = await import('../dist/replication/peer-transport.js')
  const f = await fixture(3, 4000)
  const [a, b, c] = f.configs
  const config = JSON.stringify([configuration(a), 4, false, false])
  const sockets = []
  let member
  t.after(async () => {
    await Promise.all(sockets.map((s) => s.close()))
    await member?.close()
    await f.close()
  })
  const mock = async (peer, identity = config) => {
    const endpoint = await transport(peer, identity, 1000, async () => ({ ok: false }))
    sockets.push(endpoint)
    return endpoint
  }
  const vote = { action: 'vote', term: 42, lastTerm: 0, index: 0 }
  member = await startReplicaMember(a)
  const unknown = await mock({
    ...b,
    peerTLS: { ...b.peerTLS, cert: f.ca.server.cert, key: f.ca.server.key },
  })
  await assert.rejects(unknown.call(0, vote), /Unknown peer/)
  await unknown.close()
  const other = await mock(b, config + '-other')
  await assert.rejects(other.call(0, vote), /configuration mismatch/)
  await other.close()
  assert.equal(member.term, 0)
  const first = await mock(b)
  const second = await mock(c)
  assert.equal((await first.call(0, vote)).ok, true)
  await member.close()
  member = await startReplicaMember(a)
  assert.equal(member.term, 42)
  assert.equal((await second.call(0, vote)).ok, false)
  assert.equal((await first.call(0, vote)).ok, true)
  assert.equal((await second.call(0, { ...vote, term: 43 })).ok, true)
  assert.equal((await first.call(0, vote)).ok, false)
})

test('an externally changed segment takes a voter offline before it can acknowledge the next append', async (t) => {
  const f = await fixture(3, 1400)
  const nodes = [],
    errors = []
  let c
  t.after(async () => {
    await c?.close()
    await Promise.all(nodes.map((n) => n.close()))
    await f.close()
  })
  for (const config of f.configs)
    nodes.push(
      await startReplicaMember({ ...config, onError: (e) => errors.push([config.id, e.code]) }),
    )
  const primary = await until(() => nodes.find((n) => n.isPrimary))
  const damaged = nodes.find((n) => n !== primary)
  c = new MongoClient(primary.uri, { heartbeatFrequencyMS: 500, serverSelectionTimeoutMS: 5000 })
  await rows(c).insertOne({ _id: 1 }, all)
  const dir = f.configs[damaged.id].directory
  const segment = (await readdir(dir)).find((s) => s.startsWith('segment-'))
  await writeFile(join(dir, segment), 'changed')
  await rows(c).insertOne({ _id: 2 }, { writeConcern: { w: 'majority' } })
  await until(() => errors.length)
  assert.deepEqual(errors, [[damaged.id, 112]])
  await damaged.close()
  await assert.rejects(startReplicaMember(f.configs[damaged.id]), /Missing replica segment/)
  assert.equal(await rows(c).countDocuments(), 2)
})

test('a new voter advertises initial sync until it installs its first committed state', async (t) => {
  const f = await fixture(3, 1000)
  const nodes = []
  let direct
  t.after(async () => {
    await direct?.close()
    await Promise.all(nodes.map((n) => n.close()))
    await f.close()
  })
  nodes.push(await startReplicaMember(f.configs[0]))
  direct = new MongoClient(nodes[0].directUri, {
    serverSelectionTimeoutMS: 3000,
    heartbeatFrequencyMS: 500,
  })
  const hello = await direct.db('admin').command({ hello: 1 })
  assert.equal(hello.isWritablePrimary, false)
  assert.equal(hello.secondary, false)
  assert.equal((await direct.db('admin').command({ replSetGetStatus: 1 })).myState, 5)
  await assert.rejects(rows(direct).findOne({}, read), { code: 13436 })
  nodes.push(await startReplicaMember(f.configs[1]))
  await until(() => nodes.some((n) => n.isPrimary))
  await until(async () => {
    const h = await direct.db('admin').command({ hello: 1 })
    return h.secondary || h.isWritablePrimary
  })
  assert.equal(await rows(direct).findOne({}, read), null)
})
