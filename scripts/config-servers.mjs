import { until } from './peer-fixture.mjs'
import assert from 'node:assert/strict'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { mkdtemp, rm } from 'node:fs/promises'
import { MongoClient } from 'mongodb'
import { shardFixture } from './shard-fixture.mjs'
import { shardedReference } from './sharded-reference.mjs'

async function changePrimary(members) {
  async function primary() {
    const states = await Promise.all(members.map((m) => m.db('admin').command({ hello: 1 })))
    return states.findIndex((s) => s.isWritablePrimary)
  }
  const before = await primary()
  assert.ok(before >= 0)
  await members[before].db('admin').command({ replSetStepDown: 30, secondaryCatchUpPeriodSecs: 10 })
  const until = Date.now() + 45000
  while (Date.now() < until) {
    const current = await primary()
    if (current >= 0 && current !== before) return
    await new Promise((r) => setTimeout(r, 100))
  }
  throw Error('Timed out waiting for a new configuration primary')
}
async function unavailable(members, work) {
  const admins = members.map((m) => m.db('admin'))
  const roles = await Promise.all(admins.map((a) => a.command({ hello: 1 })))
  const primary = roles.findIndex((h) => h.isWritablePrimary)
  assert.ok(primary >= 0)
  const peers = admins.filter((_, i) => i !== primary)
  await Promise.all(peers.map((a) => a.command({ replSetFreeze: 60 })))
  try {
    await admins[primary].command({ replSetStepDown: 60, force: true })
    const now = await Promise.all(admins.map((a) => a.command({ hello: 1 })))
    assert.ok(now.every((h) => !h.isWritablePrimary))
    await work()
  } finally {
    await Promise.all(admins.map((a) => a.command({ replSetFreeze: 0 }).catch(() => {})))
    await admins[primary].command({ replSetStepUp: 1 }).catch(() => {})
  }
}
async function scenario(client, elect, withoutPrimary) {
  const admin = client.db('admin'),
    config = client.db('config'),
    items = client.db('shop').collection('items'),
    ns = 'shop.items'
  const result = {}
  const run = async (key, cmd) => {
    result[key] = (await admin.command(cmd)).ok
  }
  const placement = async () => {
    const { uuid } = await config.collection('collections').findOne({ _id: ns })
    return (await config.collection('chunks').find({ uuid }).sort({ min: 1 }).toArray()).map(
      (c) => [c.min.x._bsontype ?? c.min.x, c.max.x._bsontype ?? c.max.x, c.shard],
    )
  }
  await run('stop', { balancerStop: 1 })
  await run('enable', { enableSharding: 'shop', primaryShard: 'shard0' })
  await run('create', { shardCollection: ns, key: { x: 1 } })
  await items.insertMany([-2, -1, 1, 2, 3].map((x) => ({ _id: x, x })))
  await run('split', { split: ns, middle: { x: 0 } })
  result.initial = await placement()
  await elect()
  result.elected = await placement()
  result.updated = (await items.updateOne({ x: 2 }, { $set: { active: true } })).modifiedCount
  await run('move', { moveChunk: ns, find: { x: 2 }, to: 'shard1', _waitForDelete: true })
  await run('zone', { addShardToZone: 'shard1', zone: 'east' })
  result.moved = await placement()
  result.rows = await items.find().sort({ x: 1 }).toArray()
  await elect()
  result.reelected = await placement()
  result.zoneMembers = (await config.collection('shards').find({ tags: 'east' }).toArray()).map(
    (s) => s._id,
  )
  await run('splitAgain', { split: ns, middle: { x: 2 } })
  result.final = await placement()
  result.rowsAfter = await items.find().sort({ x: 1 }).toArray()
  result.primary = (await config.collection('databases').findOne({ _id: 'shop' })).primary
  await withoutPrimary(async () => {
    result.noLeaderRead = await items.findOne({ x: 2 }, { maxTimeMS: 5000 })
    result.noLeaderUpdate = (
      await items.updateOne({ x: 2 }, { $inc: { hits: 1 } }, { maxTimeMS: 5000 })
    ).modifiedCount
    result.noLeaderInsert = (
      await items.insertOne({ _id: 4, x: 4 }, { maxTimeMS: 5000 })
    ).acknowledged
    result.noLeaderRows = await items.find({}, { maxTimeMS: 5000 }).sort({ x: 1 }).toArray()
  })
  return result
}
const directory = await mkdtemp(join(tmpdir(), 'config-parity-'))
let reference, cluster, client
try {
  reference = await shardedReference({ configServers: 3 })
  const expected = await scenario(
    reference.client,
    () => changePrimary(reference.config),
    (work) => unavailable(reference.config, work),
  )
  assert.deepEqual(expected.elected, expected.initial)
  assert.deepEqual(expected.reelected, expected.moved)
  assert.equal(expected.final.length, 3)
  assert.deepEqual(expected.rows, expected.rowsAfter)
  assert.deepEqual(expected.zoneMembers, ['shard1'])
  cluster = await shardFixture({ directory, configServers: 3, replicasPerShard: 3 })
  client = new MongoClient(cluster.uri)
  const actual = await scenario(
    client,
    () => cluster.config.stepDown(),
    async (work) => {
      const secondaries = cluster.config.members.filter((m) => !m.primary)
      const services = cluster.configServices
      const primary = cluster.config.members.find((m) => m.primary)
      for (const member of secondaries) {
        if (services) await services.voters[member.id].close()
        else await member.stop()
      }
      if (services)
        await until(
          async () =>
            !cluster.config.primary && !(await services.voters[primary.id].status()).primary,
        )
      try {
        assert.equal(cluster.config.primary, undefined)
        await work()
      } finally {
        for (const member of secondaries) {
          if (services) await services.start(member.id)
          else await member.restart()
        }
        if (services)
          await until(() => cluster.config.primary && cluster.config.members.every((m) => m.online))
      }
    },
  )
  assert.deepEqual(actual, expected)
  console.log(
    Object.keys(actual).length,
    'configuration server comparisons passed across two elections',
  )
} finally {
  await client?.close()
  await cluster?.close()
  await reference?.close()
  await rm(directory, { recursive: true, force: true })
}
