import assert from 'node:assert/strict'
import { MongoClient } from 'mongodb'
import { startReplicaMember } from '../dist/server.js'
import { fixture, until } from './peer-fixture.mjs'
import { reference } from './reference.mjs'

const f = await fixture(3, 10000)
const refs = [],
  nodes = [],
  local = []
const admin = (c, cmd) => c.db('admin').command(cmd)
const hello = (c) => admin(c, { hello: 1 })
const config = async (c) => (await admin(c, { replSetGetConfig: 1 })).config
let checks = 0
async function result(fn) {
  try {
    return await fn()
  } catch (e) {
    if (!e.code) throw e
    return { code: e.code, codeName: e.codeName }
  }
}
function pick(doc, fields) {
  return Object.fromEntries(fields.map((k) => [k, doc[k]]))
}
try {
  f.configs[0].members[2].arbiterOnly = true
  for (let i = 0; i < 3; i++) {
    refs.push(await reference({ replicaSet: true, initiate: false }))
    const member = await startReplicaMember({ ...f.configs[i], setName: 'rs0' })
    nodes.push(member)
    local.push(
      new MongoClient(member.directUri, { retryWrites: false, serverSelectionTimeoutMS: 5000 }),
    )
  }
  const real = refs.map((r) => r.client)
  const members = refs.map((r, i) => ({
    _id: i,
    host: r.uri.slice('mongodb://'.length),
    ...(i === 2 ? { arbiterOnly: true } : i === 1 ? { priority: 0 } : {}),
  }))
  await admin(real[0], { replSetInitiate: { _id: 'rs0', members } })
  await admin(local[0], { replSetStepUp: 1 })
  const initial = await config(local[0])
  initial.version++
  initial.members[1].priority = 0
  await admin(local[0], { replSetReconfig: initial })
  for (const group of [real, local])
    await until(async () => {
      const [a, b, c] = await Promise.all(group.map(hello))
      return (
        a.isWritablePrimary &&
        b.secondary &&
        c.arbiterOnly &&
        c.primary === a.me &&
        b.primary === a.me &&
        c.setVersion === a.setVersion &&
        b.setVersion === a.setVersion
      )
    }, 45000)
  async function compare(id, label, fn) {
    const expected = await result(() => fn(real[id]))
    const actual = await result(() => fn(local[id]))
    assert.deepEqual(
      actual,
      expected,
      label + ' on ' + id + ' ' + JSON.stringify({ expected, actual }),
    )
    checks++
  }
  for (const i of [0, 1, 2]) {
    await compare(i, 'hello', async (c) => {
      const h = await hello(c)
      const ids = (await config(c)).members.map((m) => m.host)
      return {
        ...pick(h, [
          'isWritablePrimary',
          'secondary',
          'passive',
          'arbiterOnly',
          'setName',
          'logicalSessionTimeoutMinutes',
        ]),
        primary: ids.indexOf(h.primary),
        hosts: h.hosts.map((x) => ids.indexOf(x)),
        passives: h.passives?.map((x) => ids.indexOf(x)),
        arbiters: h.arbiters?.map((x) => ids.indexOf(x)),
      }
    })
    await compare(i, 'status', async (c) => {
      const s = await admin(c, { replSetGetStatus: 1 })
      return {
        ...pick(s, [
          'myState',
          'votingMembersCount',
          'writableVotingMembersCount',
          'majorityVoteCount',
          'writeMajorityCount',
        ]),
        arbiter: pick(s.members[2], [
          '_id',
          'self',
          'state',
          'stateStr',
          'health',
          'syncSourceId',
          'syncSourceHost',
          'optime',
          'optimeDate',
          'optimeDurable',
          'lastAppliedWallTime',
          'lastWrittenWallTime',
        ]),
      }
    })
    await compare(i, 'config', async (c) =>
      (await config(c)).members.map(({ host, ...member }) => member),
    )
  }
  for (const cmd of [
    { ping: 1 },
    { replSetFreeze: 5 },
    { replSetFreeze: 0 },
    { replSetStepUp: 1 },
    { replSetGetRBID: 1 },
    { listDatabases: 1 },
    { find: 'orders', filter: {} },
    { count: 'orders' },
    { insert: 'orders', documents: [{ _id: 1 }] },
  ]) {
    await compare(2, JSON.stringify(cmd), async (c) =>
      pick(await admin(c, cmd), ['ok', 'info', 'rbid']),
    )
  }
  for (const edit of [
    { votes: 0 },
    { priority: 2 },
    { tags: { zone: 'a' } },
    { arbiterOnly: false },
    null,
    { priority: 1 },
  ]) {
    await compare(0, 'change ' + JSON.stringify(edit), async (c) => {
      const d = await config(c)
      d.version++
      if (edit === null) d.members.pop()
      else Object.assign(d.members[2], edit)
      await admin(c, { replSetReconfig: d, maxTimeMS: 8000 })
      return (await config(c)).members[2].priority
    })
  }
  await compare(2, 'force configuration from arbiter', async (c) => {
    const d = await config(c)
    await admin(c, { replSetReconfig: d, force: true, maxTimeMS: 8000 })
    return (await config(c)).version > d.version
  })
  for (const group of [real, local]) {
    const version = (await config(group[2])).version
    await until(
      async () =>
        (await config(group[0])).version === version &&
        (await config(group[1])).version === version,
      20000,
    )
  }
  await compare(0, 'force still checks the implicit default', async (c) => {
    const d = await config(c)
    d.members.pop()
    return admin(c, { replSetReconfig: d, force: true, maxTimeMS: 8000 })
  })
  for (const w of [1, 2, 'majority', 3]) {
    await compare(0, 'write ' + w, async (c) => {
      const res = await c
        .db('shop')
        .command({ insert: 'orders', documents: [{ _id: w }], writeConcern: { w, wtimeout: 3000 } })
      return [res.n, res.writeConcernError?.code, res.writeConcernError?.codeName]
    })
  }
  for (const cmd of [
    { getDefaultRWConcern: 1 },
    { setDefaultRWConcern: 1 },
    { setDefaultRWConcern: 1, defaultWriteConcern: { w: 0 } },
    { setDefaultRWConcern: 1, defaultReadConcern: { level: 'snapshot' } },
    { setDefaultRWConcern: 1, defaultWriteConcern: { w: 'unspecified' } },
    { setDefaultRWConcern: 1, defaultWriteConcern: { w: 'majority', wtimeout: 3000 } },
    { getDefaultRWConcern: 1, inMemory: true },
    { setDefaultRWConcern: 1, defaultReadConcern: { level: 'majority' } },
    { setDefaultRWConcern: 1, defaultReadConcern: {} },
    { setDefaultRWConcern: 1, defaultWriteConcern: {} },
    { setDefaultRWConcern: 1, defaultWriteConcern: { w: 1 } },
  ]) {
    await compare(0, JSON.stringify(cmd), async (c) =>
      pick(await admin(c, cmd), [
        'defaultReadConcern',
        'defaultWriteConcern',
        'defaultReadConcernSource',
        'defaultWriteConcernSource',
        'inMemory',
      ]),
    )
  }
  await compare(2, 'arbiter default concerns', async (c) =>
    pick(await admin(c, { getDefaultRWConcern: 1 }), [
      'defaultReadConcern',
      'defaultWriteConcern',
      'defaultReadConcernSource',
      'defaultWriteConcernSource',
    ]),
  )
  await compare(0, 'remove arbiter with explicit defaults', async (c) => {
    const d = await config(c)
    d.version++
    d.members.pop()
    await admin(c, { replSetReconfig: d, maxTimeMS: 8000 })
    return (await hello(c)).arbiters
  })
  console.log(checks + ' arbiter and cluster default comparisons passed')
} finally {
  await Promise.all(local.map((c) => c.close(true)))
  await Promise.all(nodes.map((n) => n.close()))
  await Promise.all(refs.map((r) => r.close()))
  await f.close()
}
