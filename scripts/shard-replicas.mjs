import assert from 'node:assert/strict'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { MongoClient, ReadPreference } from 'mongodb'
import { shardedReference } from './sharded-reference.mjs'
import { shardFixture } from './shard-fixture.mjs'

const settings = {
  replicasPerShard: 3,
  replicaTags: [
    { region: 'west', rack: '1' },
    { region: 'east', rack: '2' },
    { region: 'east', rack: '3' },
  ],
  writeConcernModes: { dual: { region: 2 }, allRacks: { rack: 3 }, extra: { region: 3 } },
}

async function until(fn) {
  const end = Date.now() + 45000
  for (;;) {
    const value = await fn()
    if (value) return value
    if (Date.now() > end) throw Error('Replica selection timed out')
    await new Promise((resolve) => setTimeout(resolve, 200))
  }
}

async function elect(peers) {
  const primary = async () => {
    const roles = await Promise.all(
      peers.map(async (peer) => (await peer.db('admin').command({ hello: 1 })).isWritablePrimary),
    )
    return peers[roles.indexOf(true)]
  }
  const old = await until(primary)
  await old.db('admin').command({ replSetStepDown: 60, secondaryCatchUpPeriodSecs: 10 })
  await until(async () => {
    const next = await primary()
    return next && next !== old
  })
}

async function scenario(client, stepDown) {
  const db = client.db('shop'),
    admin = client.db('admin'),
    items = db.collection('items')
  const answers = {}
  const ns = 'shop.items'
  await admin.command({ balancerStop: 1 })
  await admin.command({ enableSharding: 'shop', primaryShard: 'shard0' })
  await admin.command({ shardCollection: ns, key: { x: 1 } })
  await admin.command({ split: ns, middle: { x: 0 } })
  await admin.command({ moveChunk: ns, find: { x: 1 }, to: 'shard1', _waitForDelete: true })
  for (const w of [1, 2, 3, 'majority', 4, 'unknown']) {
    try {
      const r = await items.insertOne(
        { _id: String(w), x: 1 },
        { writeConcern: { w, wtimeoutMS: 10000 } },
      )
      answers['w=' + w] = r.acknowledged
    } catch (e) {
      if (![100, 79].includes(e.code)) throw e
      answers['w=' + w] = e.code
    }
  }
  answers.persisted = await items.find().sort({ _id: 1 }).toArray()
  await items.insertMany(
    [
      { _id: 'a', x: -1 },
      { _id: 'b', x: -2 },
    ],
    { writeConcern: { w: 3 } },
  )
  for (const readPreference of [
    'primary',
    'secondary',
    'secondaryPreferred',
    'primaryPreferred',
    'nearest',
  ]) {
    const opts = { readPreference, readConcern: { level: 'majority' } }
    answers['point ' + readPreference] = await items.findOne({ x: -1 }, opts)
    answers['scatter ' + readPreference] = await items.find({}, opts).sort({ _id: 1 }).toArray()
    answers['group ' + readPreference] = await items
      .aggregate([{ $group: { _id: null, total: { $sum: '$x' } } }], opts)
      .toArray()
  }
  for (const [name, w] of Object.entries({
    dual: 'dual',
    allRacks: 'allRacks',
    extra: 'extra',
    inline: { region: 2 },
    missing: { missing: 1 },
    zero: { region: 0 },
    negative: { region: -1 },
    fraction: { region: 2.5 },
    missingZero: { missing: 0 },
    large: { rack: 2147483648 },
    invalid: { rack: 'a' },
    empty: {},
    tooMany: { rack: 4 },
  })) {
    try {
      answers[name] = (
        await items.updateOne(
          { x: -1 },
          { $set: { label: name } },
          { writeConcern: { w, wtimeoutMS: 5000 } },
        )
      ).acknowledged
    } catch (error) {
      if (![100, 4, 9].includes(error.code)) throw error
      answers[name] = error.code
    }
  }
  for (const mode of ['primaryPreferred', 'secondaryPreferred', 'secondary', 'nearest']) {
    for (const tags of [[{ region: 'east' }], [{ region: 'absent' }, {}], [{ region: 'absent' }]]) {
      const key = mode + JSON.stringify(tags)
      try {
        answers[key] = await items.findOne(
          { x: -1 },
          { readPreference: new ReadPreference(mode, tags), maxTimeMS: 1000 },
        )
      } catch (error) {
        if (error.code !== 50) throw error
        answers[key] = error.code
      }
    }
  }
  await Promise.all([stepDown(0), stepDown(1)])
  answers.afterElection = await items.find({}).sort({ _id: 1 }).toArray()
  answers.afterWrite = (
    await items.updateOne(
      { x: -1 },
      { $inc: { v: 1 } },
      { writeConcern: { w: 3, wtimeoutMS: 10000 } },
    )
  ).modifiedCount
  await client.withSession(async (session) =>
    session.withTransaction(
      async () => {
        await items.insertOne({ _id: 'left', x: -4 }, { session })
        await items.insertOne({ _id: 'right', x: 4 }, { session })
      },
      { writeConcern: { w: 'majority' } },
    ),
  )
  answers.transaction = await items.find({}).sort({ _id: 1 }).toArray()
  await admin.command({ moveChunk: ns, find: { x: -1 }, to: 'shard1', _waitForDelete: true })
  answers.moved = await items.find({}).sort({ _id: 1 }).toArray()
  return answers
}
const directory = await mkdtemp(join(tmpdir(), 'mdb-replicated-shards-'))
let reference, cluster, client
try {
  reference = await shardedReference(settings)
  const expected = await scenario(reference.client, (id) => elect(reference.shards[id]))
  assert.equal(expected.persisted.length, 6)
  assert.equal(expected['w=4'], 100)
  assert.equal(expected['w=unknown'], 79)
  assert.equal(expected.dual, true)
  assert.equal(expected.inline, true)
  assert.equal(expected.missing, 4)
  assert.equal(expected.tooMany, 100)
  assert.equal(expected.extra, 100)
  assert.equal(expected.transaction.length, 10)
  assert.deepEqual(expected.transaction, expected.moved)
  cluster = await shardFixture({ directory, ...settings })
  client = new MongoClient(cluster.uri, { promoteLongs: false })
  const actual = await scenario(client, (id) => cluster.shards[id].stepDown())
  assert.deepEqual(actual, expected)
  console.log(Object.keys(actual).length, 'replicated shard comparisons passed')
} finally {
  await client?.close()
  await cluster?.close()
  await reference?.close()
  await rm(directory, { recursive: true, force: true })
}
