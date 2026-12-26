import assert from 'node:assert/strict'
import { randomBytes } from 'node:crypto'
import { join } from 'node:path'
import { MongoClient } from 'mongodb'
import { startShardedCluster } from '../dist/server.js'
import { shardedReference } from './sharded-reference.mjs'
import { shardServices } from './shard-fixture.mjs'
import { until } from './peer-fixture.mjs'

async function scenario(a, b) {
  const db = (c) => c.db('shop').collection('items')
  const left = db(a),
    right = db(b)
  const ns = 'shop.items'
  const admin = (c) => c.db('admin')
  const rows = (c) => db(c).find().sort({ x: 1 }).toArray()
  const placement = async (c) => {
    const { uuid } = await c.db('config').collection('collections').findOne({ _id: ns })
    return c
      .db('config')
      .collection('chunks')
      .find({ uuid })
      .sort({ 'min.x': 1 })
      .map((row) => row.shard)
      .toArray()
  }
  const out = {}
  await admin(a).command({ enableSharding: 'shop', primaryShard: 'shard0' })
  await admin(b).command({ shardCollection: ns, key: { x: 1 } })
  await admin(a).command({ split: ns, middle: { x: 0 } })
  out.split = await placement(b)
  await left.insertMany([
    { _id: 1, x: -1, n: 0 },
    { _id: 2, x: 1, n: 0 },
  ])
  out.first = await rows(b)
  await admin(b).command({ moveChunk: ns, find: { x: 1 }, to: 'shard1' })
  out.move = await placement(a)
  const inc = async (collection) => {
    let changed = 0
    for (let i = 0; i < 10; i++)
      changed += (await collection.updateOne({ x: 1 }, { $inc: { n: 1 } })).modifiedCount
    return changed
  }
  out.increments = await Promise.all([inc(left), inc(right)])
  out.left = await rows(a)
  out.right = await rows(b)
  const watch = right.watch([], { maxAwaitTimeMS: 200 })
  await watch.tryNext()
  await a.withSession(async (session) => {
    session.startTransaction()
    await left.insertOne({ _id: 3, x: -2, n: 1 }, { session })
    await left.insertOne({ _id: 4, x: 2, n: 2 }, { session })
    out.inFlight = await rows(b)
    await session.commitTransaction()
  })
  // After a move an idle shard can hold back the merged stream. Use
  // the same deadline as the sharded stream comparison.
  const first = await until(() => watch.tryNext(), 35000)
  const second = await until(() => watch.tryNext(), 35000)
  out.events = [first, second]
    .map((e) => ({ type: e.operationType, key: e.documentKey }))
    .sort((m, n) => m.key.x - n.key.x)
  out.sameTransaction =
    first.txnNumber.equals(second.txnNumber) && first.lsid.id.equals(second.lsid.id)
  await watch.close()
  out.committed = await rows(b)
  await admin(a).command({ moveChunk: ns, find: { x: 1 }, to: 'shard0' })
  out.back = await placement(b)
  const replay = left.watch([], {
    resumeAfter: second._id,
    maxAwaitTimeMS: 200,
    fullDocument: 'updateLookup',
  })
  assert.equal((await right.updateOne({ x: 1 }, { $inc: { n: 1 } })).modifiedCount, 1)
  const update = await until(() => replay.tryNext(), 35000)
  out.resume = { type: update.operationType, key: update.documentKey, doc: update.fullDocument }
  await replay.close()
  out.final = await rows(a)
  return out
}

const ref = await shardedReference()
let expected
try {
  expected = await scenario(ref.client, await ref.addRouter())
  assert.equal(expected.final.length, 4)
  assert.equal(expected.final.find((r) => r.x === 1).n, 21)
  assert.deepEqual(expected.move, ['shard0', 'shard1'])
  assert.equal(expected.sameTransaction, true)
} finally {
  await ref.close()
}
const services = await shardServices({ routerGroup: randomBytes(12).toString('hex') })
const routers = [],
  clients = []
try {
  for (const name of ['router-a', 'router-b']) {
    const cluster = await startShardedCluster({
      directory: join(services.configServices.ca.folder, name),
      networkShards: services.networkShards,
      balancerIntervalMS: 600000,
    })
    routers.push(cluster)
    clients.push(new MongoClient(cluster.uri, { promoteLongs: false }))
  }
  assert.deepEqual(await scenario(...clients), expected)
  console.log(
    Object.keys(expected).length,
    'multi-router comparisons passed against two mongos processes',
  )
} finally {
  await Promise.all(clients.map((c) => c.close()))
  await Promise.all(routers.map((r) => r.close()))
  await services.close()
}
