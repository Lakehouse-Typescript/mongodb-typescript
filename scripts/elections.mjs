import assert from 'node:assert/strict'
import { MongoClient, Long } from 'mongodb'
import { localReplica } from './local-replica.mjs'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'

let checked = 0
const admin = (c, cmd) => c.db('admin').command(cmd, { promoteLongs: false })
async function response(c, cmd, db) {
  try {
    const { ok, info, warning } = await c.db(db).command(cmd)
    return { ok, info, warning }
  } catch (e) {
    if (!e.code) throw e
    return { code: e.code, codeName: e.codeName }
  }
}
function equal(a, b, label) {
  assert.deepEqual(a, b, label)
  checked++
}
async function compare(actual, expected, cmd, db = 'admin') {
  equal(await response(actual, cmd, db), await response(expected, cmd, db), JSON.stringify(cmd))
}
async function elected(clients) {
  const deadline = Date.now() + 20000
  for (;;) {
    const replies = await Promise.all(clients.map((c) => admin(c, { hello: 1 })))
    const leaders = replies.filter((r) => r.isWritablePrimary)
    if (leaders.length === 1 && replies.every((h) => h.primary === leaders[0].me)) return replies
    assert(Date.now() < deadline, 'Election timed out')
    await new Promise((resolve) => setTimeout(resolve, 100))
  }
}
async function run(members) {
  const ref = await reference({ replicaSet: !!members, members, elections: true })
  const local = members ? await localReplica({ members }) : await startServer()
  const clients = (members ? local.members : [local]).map(
    (node) => new MongoClient(node.uri, { serverSelectionTimeoutMS: 5000, retryWrites: false }),
  )
  const refs = [ref.client, ...ref.peers.map((p) => p.client)]
  try {
    // All reference members can win the first election. Compare by role.
    if (members > 1) {
      const primary = (await elected(refs)).findIndex((h) => h.isWritablePrimary)
      refs.unshift(...refs.splice(primary, 1))
    }
    const [a] = clients,
      [b] = refs
    for (const cmd of [
      { replSetStepUp: 1 },
      { replSetFreeze: 5 },
      { replSetStepDown: 2, secondaryCatchUpPeriodSecs: 0 },
    ]) {
      for (const extra of [
        { apiVersion: '1', apiStrict: true },
        { writeConcern: { w: 1 } },
        { readConcern: { level: 'majority' } },
      ])
        await compare(a, b, { ...cmd, ...extra })
      await compare(a, b, cmd, 'shop')
      if (!members) await compare(a, b, cmd)
    }
    const versions = await Promise.all(
      [a, b].map(async (c) => (await admin(c, { hello: 1 })).topologyVersion),
    )
    for (const build of [
      (v) => ({ topologyVersion: v }),
      () => ({ maxAwaitTimeMS: 1 }),
      (v) => ({ topologyVersion: v, maxAwaitTimeMS: -1 }),
      (v) => ({ topologyVersion: { ...v, counter: Long.fromNumber(9999) }, maxAwaitTimeMS: 1 }),
      (v) => ({ topologyVersion: { ...v, counter: Long.fromNumber(-1) }, maxAwaitTimeMS: 1 }),
      (v) => ({ topologyVersion: { ...v, counter: 1 }, maxAwaitTimeMS: 1 }),
      (v) => ({ topologyVersion: { ...v, x: 1 }, maxAwaitTimeMS: 1 }),
      () => ({ topologyVersion: {}, maxAwaitTimeMS: 1 }),
      (v) => ({ topologyVersion: v, maxAwaitTimeMS: 5 }),
    ]) {
      const results = await Promise.all(
        [a, b].map((c, i) => response(c, { hello: 1, ...build(versions[i]) }, 'admin')),
      )
      equal(results[0], results[1], String(build))
    }
    if (!members) return
    for (const cmd of [
      { replSetFreeze: 1 },
      { replSetFreeze: 0 },
      { replSetStepUp: 1 },
      { replSetStepDown: -1 },
      { replSetStepDown: 1 },
      { replSetStepDown: 1, secondaryCatchUpPeriodSecs: 2 },
      { replSetStepDown: 2, secondaryCatchUpPeriodSecs: -1 },
    ])
      await compare(a, b, cmd)
    if (members === 1) {
      await compare(a, b, { replSetStepDown: 5, secondaryCatchUpPeriodSecs: 0 })
      return
    }
    for (const client of [a, b])
      await client
        .db('shop')
        .collection('ledger')
        .insertOne({ _id: 1 }, { writeConcern: { w: 3, wtimeoutMS: 10000 } })
    for (const cmd of [
      { replSetStepDown: 5, secondaryCatchUpPeriodSecs: 0 },
      { replSetFreeze: 1 },
      { replSetFreeze: 0 },
      { replSetFreeze: 60 },
      { replSetStepUp: 1 },
    ])
      await compare(clients[1], refs[1], cmd)
    const initial = await Promise.all([clients, refs].map(elected))
    await compare(a, b, { replSetStepDown: 60, secondaryCatchUpPeriodSecs: 0 })
    const promoted = await Promise.all([clients, refs].map(elected))
    for (const [i, peers] of promoted.entries()) {
      equal(
        peers.map((p) => p.isWritablePrimary),
        [false, false, true],
        'eligible successor',
      )
      assert(peers[2].electionId.toHexString() > initial[i][0].electionId.toHexString())
      for (const node of [0, 2])
        assert(
          peers[node].topologyVersion.counter.greaterThan(initial[i][node].topologyVersion.counter),
        )
    }
    await compare(a, b, { replSetStepUp: 1 })
    await compare(a, b, { replSetFreeze: 0 })
    await compare(a, b, { replSetStepUp: 1 })
    for (const clients2 of [clients, refs]) {
      const again = await elected(clients2)
      equal(
        again.map((p) => p.isWritablePrimary),
        [true, false, false],
        'explicit promotion',
      )
      equal(
        await clients2[0].db('shop').collection('ledger').findOne(),
        { _id: 1 },
        'preserved write',
      )
    }
  } finally {
    await Promise.all(clients.map((c) => c.close()))
    await Promise.all([local.close(), ref.close()])
  }
}
for (const members of [0, 1, 3]) await run(members)
console.log('Election and awaitable hello comparisons passed:', checked)
