import assert from 'node:assert/strict'
import { MongoClient } from 'mongodb'
import { reference } from './reference.mjs'
import { startReplicaMember } from '../dist/server.js'
import { fixture, until } from './peer-fixture.mjs'

const admin = (c, cmd) => c.db('admin').command(cmd)
const config = async (c) => (await admin(c, { replSetGetConfig: 1 })).config
const hello = (c) => admin(c, { hello: 1 })
const status = (c) => admin(c, { replSetGetStatus: 1 })
const orders = (c) => c.db('shop').collection('orders')
const f = await fixture(3, 6000)
const nodes = [],
  local = []
let ref,
  checks = 0
async function result(fn) {
  try {
    return await fn()
  } catch (e) {
    if (!e.code) throw e
    return { code: e.code, codeName: e.codeName }
  }
}
async function force(c, edit) {
  const d = await config(c)
  const previous = d.version
  edit(d)
  await admin(c, { replSetReconfig: d, force: true, maxTimeMS: 7000 })
  const after = await config(c)
  return {
    newer: after.version > previous,
    large: after.version - previous >= 10000,
    term: after.term,
    ids: after.members.map((m) => m._id),
  }
}
try {
  ref = await reference({ replicaSet: true, members: 3 })
  const real = [ref.client, ...ref.peers.map((p) => p.client)]
  for (const cfg of f.configs) {
    const node = await startReplicaMember({ ...cfg, setName: 'rs0' })
    nodes.push(node)
    local.push(
      new MongoClient(node.directUri, { retryWrites: false, serverSelectionTimeoutMS: 12000 }),
    )
  }
  await admin(local[0], { replSetStepUp: 1 })
  const d = await config(local[0])
  d.version++
  d.members[1].priority = d.members[2].priority = 0
  await admin(local[0], { replSetReconfig: d })
  async function compare(i, label, fn) {
    const expected = await result(() => fn(real[i]))
    const actual = await result(() => fn(local[i]))
    assert.deepEqual(actual, expected, label + ' ' + JSON.stringify({ expected, actual }))
    checks++
  }
  await compare(
    0,
    'baseline',
    async (c) =>
      (await orders(c).insertOne({ _id: 1 }, { writeConcern: { w: 3, wtimeoutMS: 10000 } }))
        .insertedId,
  )
  for (const [label, edit] of [
    ['missing version', (d) => delete d.version],
    ['zero version', (d) => (d.version = 0)],
    ['empty configuration', (d) => (d.members = [])],
    ['no eligible member', (d) => (d.members[0].priority = 0)],
    [
      'local member removed',
      (d) => {
        d.members.shift()
        d.members[0].priority = 1
      },
    ],
    ['same version', () => {}],
    ['older version', (d) => (d.version = 1)],
    ['higher version', (d) => d.version++],
  ])
    await compare(0, label, (c) => force(c, edit))
  for (const group of [real, local]) {
    const v = (await config(group[0])).version
    await until(
      async () => (await config(group[1])).version === v && (await config(group[2])).version === v,
      25000,
    )
  }
  await compare(0, 'primary still writable', async (c) => (await hello(c)).isWritablePrimary)
  await compare(1, 'ordinary reconfig on secondary', async (c) =>
    admin(c, { replSetReconfig: await config(c) }),
  )
  await compare(1, 'force from secondary', (c) =>
    force(c, (d) => {
      d.members = [d.members[1]]
      d.members[0].priority = 1
    }),
  )
  for (const group of [real, local]) {
    await until(async () => (await hello(group[1])).isWritablePrimary, 25000)
    for (const i of [0, 2]) await until(async () => (await hello(group[i])).isreplicaset, 25000)
  }
  for (const i of [0, 1, 2]) {
    await compare(i, 'discovery ' + i, async (c) => {
      const h = await hello(c)
      return {
        primary: h.isWritablePrimary,
        secondary: h.secondary,
        ghost: h.isreplicaset,
        hosts: h.hosts?.length,
        me: !!h.me,
        setName: h.setName,
        version: !!h.setVersion,
      }
    })
    await compare(i, 'status ' + i, async (c) => {
      const s = await status(c)
      return [s.myState, s.votingMembersCount, s.writeMajorityCount]
    })
    await compare(i, 'configuration ' + i, async (c) =>
      (await config(c)).members.map((m) => [m._id, m.priority, m.votes]),
    )
  }
  await compare(
    1,
    'majority write',
    async (c) =>
      (await orders(c).insertOne({ _id: 2 }, { writeConcern: { w: 'majority', wtimeoutMS: 5000 } }))
        .insertedId,
  )
  await compare(1, 'data after recovery', (c) => orders(c).find().sort({ _id: 1 }).toArray())
  console.log(checks + ' forced recovery comparisons passed')
} finally {
  await Promise.all(local.map((c) => c.close(true)))
  await Promise.all(nodes.map((n) => n.close()))
  await ref?.close()
  await f.close()
}
