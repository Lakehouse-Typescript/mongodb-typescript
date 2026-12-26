import assert from 'node:assert/strict'
import { mkdtemp, rm } from 'node:fs/promises'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
import { Long, MongoClient, MinKey, MaxKey } from 'mongodb'
import { shardFixture } from './shard-fixture.mjs'
import { shardedReference } from './sharded-reference.mjs'

async function scenario(client) {
  const admin = client.db('admin'),
    cfg = client.db('config'),
    db = client.db('balance')
  const ns = 'balance.orders',
    orders = db.collection('orders')
  const answers = {}
  const run = async (label, command, project = (r) => r.ok, expected) => {
    try {
      const result = await admin.command(command)
      assert.equal(expected, undefined, 'Expected ' + expected + ' for ' + label)
      answers[label] = project(result)
    } catch (e) {
      if (e.code !== expected || !expected) throw e
      answers[label] = e.code
    }
  }
  const error = (label, cmd, expected) => run(label, cmd, undefined, expected)
  const status = (label) =>
    run(label, { balancerCollectionStatus: ns }, (r) => [
      Number(r.chunkSize),
      r.balancerCompliant,
      r.firstComplianceViolation ?? null,
    ])
  async function placement(label) {
    const meta = await cfg.collection('collections').findOne({ _id: ns })
    const chunks = await cfg
      .collection('chunks')
      .find({ uuid: meta.uuid })
      .sort({ min: 1 })
      .toArray()
    answers[label] = chunks.map(({ min, max, shard }) => [
      min.x._bsontype ?? min.x,
      max.x._bsontype ?? max.x,
      shard,
    ])
  }
  const configure = (options) => ({ configureCollectionBalancing: ns, ...options })
  await run('stop', { balancerStop: 1 })
  await run('stopped', { balancerStatus: 1 }, (r) => [
    r.mode,
    r.inBalancerRound,
    Number.isInteger(r.numBalancerRounds),
  ])
  await error('missing collection', { balancerCollectionStatus: ns }, 118)
  await error('missing config', configure({ chunkSize: 1 }), 118)
  await run('database', { enableSharding: 'balance', primaryShard: 'shard0' })
  await error('unknown shard', { addShardToZone: 'absent', zone: 'east' }, 70)
  await run('west', { addShardToZone: 'shard0', zone: 'west' })
  await run('east', { addShardToZone: 'shard1', zone: 'east' })
  await run('duplicate membership', { addShardToZone: 'shard1', zone: 'east' })
  await run('membership', { listShards: 1 }, (r) => r.shards.map((s) => [s._id, s.tags]).sort())
  const right = { updateZoneKeyRange: ns, min: { x: 0 }, max: { x: new MaxKey() }, zone: 'east' }
  const left = { updateZoneKeyRange: ns, min: { x: new MinKey() }, max: { x: 0 }, zone: 'west' }
  await error('unknown zone', { ...right, zone: 'missing' }, 177)
  await run('lower range', left)
  await run('upper range', right)
  await run('duplicate range', right)
  await error('in use', { removeShardFromZone: 'shard1', zone: 'east' }, 163)
  await run('create', { shardCollection: ns, key: { x: 1 } })
  await placement('initial ranges')
  await status('initial')
  await error('invalid boundary', { ...right, min: { y: 1 }, max: { y: 2 } }, 61)
  await error('reversed', { ...right, max: { x: -1 } }, 9)
  await error('overlap', { ...right, min: { x: 1 } }, 178)
  await error('size below minimum', configure({ chunkSize: -1 }), 72)
  await error('size above maximum', configure({ chunkSize: 1025 }), 72)
  await error('size type', configure({ chunkSize: '1' }), 14)
  await error('boolean type', configure({ enableBalancing: 1 }), 14)
  await run(
    'settings',
    configure({ chunkSize: 1, enableBalancing: false, enableAutoMerger: false }),
  )
  await status('configured')
  const config = await cfg.collection('collections').findOne({ _id: ns })
  answers.settingsFields = [
    config.noBalance,
    config.enableAutoMerge,
    Number(config.maxChunkSizeBytes),
  ]
  await orders.insertMany([-4, -2, 0, 1, 2, 9].map((x) => ({ _id: x, x })))
  await run('block', { setAllowMigrations: ns, allowMigrations: false })
  await error('blocked migration', { moveChunk: ns, find: { x: 1 }, to: 'shard0' }, 117)
  await run('unblock', { setAllowMigrations: ns, allowMigrations: true })
  await error('missing range', { moveRange: ns, toShard: 'shard0' }, 72)
  await error(
    'missing destination',
    { moveRange: ns, min: { x: 0 }, max: { x: 2 }, toShard: 'absent' },
    70,
  )
  await run('move range', {
    moveRange: ns,
    min: { x: 0 },
    max: { x: 2 },
    toShard: 'shard0',
    _waitForDelete: true,
  })
  await placement('after move')
  await status('misplaced')
  await run('reset', configure({ chunkSize: 0, enableBalancing: true }))
  await status('reset size')
  await run('start', { balancerStart: 1 })
  await run('started', { balancerStatus: 1 }, (r) => r.mode)
  const deadline = Date.now() + 65000
  while (!(await admin.command({ balancerCollectionStatus: ns })).balancerCompliant) {
    if (Date.now() > deadline) throw Error('Timed out waiting for automatic zone placement')
    await new Promise((resolve) => setTimeout(resolve, 200))
  }
  await run('stop after movement', { balancerStop: 1 })
  await status('repaired')
  answers.repairedOwners = await Promise.all(
    [-2, 1, 2].map(async (x) => {
      const plan = (await orders.find({ x }).explain('queryPlanner')).queryPlanner.winningPlan
      return plan.shards.map((s) => s.shardName)
    }),
  )
  answers.rows = await orders.find().sort({ x: 1 }).toArray()
  await run('remove range', { ...right, zone: null })
  await run('remove assignment', { removeShardFromZone: 'shard1', zone: 'east' })
  await run('drop lower range', { ...left, zone: null })
  await run('disable', configure({ chunkSize: 1, enableBalancing: false }))
  await db
    .collection('large')
    .insertMany(Array.from({ length: 32 }, (_, x) => ({ _id: x, x, p: 'x'.repeat(128000) })))
  await db.collection('large').createIndex({ x: 1 })
  await run('large collection', { shardCollection: 'balance.large', key: { x: 1 } })
  await run('small target', { configureCollectionBalancing: 'balance.large', chunkSize: 1 })
  await run('size imbalance', { balancerCollectionStatus: 'balance.large' }, (r) => [
    r.balancerCompliant,
    r.firstComplianceViolation,
  ])
  await run('start size balancing', { balancerStart: 1 })
  const sizeDeadline = Date.now() + 65000
  while (!(await admin.command({ balancerCollectionStatus: 'balance.large' })).balancerCompliant) {
    if (Date.now() > sizeDeadline) throw Error('Timed out waiting for data size balancing')
    await new Promise((resolve) => setTimeout(resolve, 200))
  }
  await run('stop size balancing', { balancerStop: 1 })
  const large = db.collection('large')
  const plan = (await large.find().explain('executionStats')).executionStats.executionStages
  answers.activeShards = plan.shards
    .filter((s) => Number(s.nReturned) > 0)
    .map((s) => s.shardName)
    .sort()
  answers.allIds = await large
    .find({}, { projection: { _id: 1 } })
    .sort({ _id: 1 })
    .toArray()
  await run('hash collection', { shardCollection: 'balance.hash', key: { x: 'hashed' } })
  const hashRange = {
    updateZoneKeyRange: 'balance.hash',
    min: { x: Long.ZERO },
    max: { x: new MaxKey() },
    zone: 'west',
  }
  await error('bad hashed boundary', { ...hashRange, min: { x: 0 } }, 72)
  await run('hashed range', hashRange)
  await error('no jumbo bounds', { clearJumboFlag: 'balance.hash' }, 72)
  await run('clear jumbo', { clearJumboFlag: 'balance.hash', find: { x: 1 } })
  await error(
    'bad jumbo bounds',
    { clearJumboFlag: 'balance.hash', bounds: [{ x: new MinKey() }, { x: new MaxKey() }] },
    51261,
  )
  return answers
}
const folder = await mkdtemp(join(tmpdir(), 'mdb-ts-balance-'))
let reference, cluster, client
try {
  reference = await shardedReference()
  const expected = await scenario(reference.client)
  assert.deepEqual(expected.activeShards, ['shard0', 'shard1'])
  assert.equal(expected.allIds.length, 32)
  assert.deepEqual(expected.repairedOwners, [['shard0'], ['shard1'], ['shard1']])
  assert.deepEqual(expected['size imbalance'], [false, 'chunksImbalance'])
  cluster = await shardFixture({ directory: folder, balancerIntervalMS: 40 })
  client = new MongoClient(cluster.uri, { promoteLongs: false })
  const actual = await scenario(client)
  assert.deepEqual(actual, expected)
  console.log(Object.keys(actual).length, 'balancer comparisons passed')
} finally {
  await client?.close()
  await cluster?.close()
  await reference?.close()
  await rm(folder, { recursive: true, force: true })
}
