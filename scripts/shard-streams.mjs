import assert from 'node:assert/strict'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { MongoClient } from 'mongodb'
import { shardFixture } from './shard-fixture.mjs'
import { shardedReference } from './sharded-reference.mjs'

async function next(stream) {
  const deadline = Date.now() + 35000
  while (Date.now() < deadline) {
    const row = await stream.tryNext()
    if (row) return row
  }
  throw Error('Timed out waiting for a change event')
}

async function scenario(client) {
  const admin = client.db('admin'),
    db = client.db('shop'),
    items = db.collection('items')
  const ns = 'shop.items'
  const key = { 'addr.x': 1, category: 1 }
  const results = []
  const options = {
    showExpandedEvents: true,
    fullDocument: 'updateLookup',
    maxAwaitTimeMS: 250,
    batchSize: 1,
  }
  await admin.command({ enableSharding: 'shop', primaryShard: 'shard0' })
  const changes = client.watch([{ $match: { 'ns.db': 'shop' } }], options)
  assert.equal(await changes.tryNext(), null)
  let uuid, previous
  const tokens = new Set()
  function normalize(row) {
    const { _id, clusterTime, wallTime, collectionUUID, lsid, txnNumber, ...event } = row
    assert.ok(wallTime instanceof Date)
    if (event.ns.coll === 'items') {
      uuid ??= collectionUUID
      assert.ok(collectionUUID.equals(uuid))
    }
    return {
      ...event,
      fields: Object.keys(row.documentKey ?? {}),
      transaction: !!lsid && txnNumber !== undefined,
    }
  }
  async function read(type) {
    const row = await next(changes)
    assert.equal(row.operationType, type)
    assert.ok(!previous || previous.compare(row.clusterTime) <= 0)
    assert.ok(!tokens.has(row._id._data))
    tokens.add(row._id._data)
    previous = row.clusterTime
    results.push(normalize(row))
    return row
  }
  await admin.command({ shardCollection: ns, key })
  await admin.command({ split: ns, middle: { 'addr.x': 0, category: 0 } })
  const move = (to) =>
    admin.command({ moveChunk: ns, find: { 'addr.x': 1, category: 2 }, to, _waitForDelete: true })
  await move('shard1')
  const doc = (x) => ({ _id: x, addr: { x }, category: x })
  for (const row of [doc(-1), doc(2), { _id: 10 }]) await items.insertOne(row)
  await items.updateOne({ _id: 2 }, { $inc: { count: 1 } })
  await items.replaceOne({ _id: -1, 'addr.x': -1, category: -1 }, { ...doc(-1), addr: { x: -2 } })
  await items.deleteOne({ _id: 10 })
  await items.updateOne({ _id: -1, 'addr.x': -2, category: -1 }, { $set: { 'addr.x': 1 } })
  await client.withSession((session) =>
    session.withTransaction(async () => {
      for (const x of [3, -4, 5, -6]) await items.insertOne(doc(x), { session })
    }),
  )
  for (const type of ['create', 'createIndexes', 'shardCollection', 'insert', 'insert'])
    await read(type)
  const checkpoint = await read('insert')
  await read('update')
  await read('replace')
  await read('delete')
  const deletion = await read('delete'),
    insertion = await read('insert')
  assert.deepEqual(deletion.lsid, insertion.lsid)
  assert.deepEqual(deletion.txnNumber, insertion.txnNumber)
  const transaction = []
  for (let i = 0; i < 4; i++) transaction.push(await read('insert'))
  for (const row of transaction) {
    assert.deepEqual(row.lsid, transaction[0].lsid)
    assert.deepEqual(row.txnNumber, transaction[0].txnNumber)
  }
  // Participants may be ordered differently. Check statement order and
  // the commit time within each participant before comparing their groups.
  const parts = results.splice(-4)
  for (const sign of [-1, 1]) {
    const group = transaction.filter((row) => Math.sign(row.documentKey._id) === sign)
    assert.equal(group.length, 2)
    assert.ok(group[0].clusterTime.equals(group[1].clusterTime))
    results.push(...parts.filter((row) => Math.sign(row.documentKey._id) === sign))
  }
  await move('shard0')
  await items.updateOne({ _id: 2 }, { $inc: { count: 1 } })
  await read('update')
  const replay = items.watch([], { ...options, resumeAfter: checkpoint._id })
  const latest = await next(replay)
  assert.equal(latest.fullDocument.count, 2)
  results.push(normalize(latest))
  await replay.close()
  const fromTime = db.watch([{ $match: { operationType: 'update' } }], {
    ...options,
    startAtOperationTime: latest.clusterTime,
  })
  const same = await next(fromTime)
  assert.deepEqual(same._id, latest._id)
  results.push(normalize(same))
  await fromTime.close()
  await items.drop()
  await read('drop')
  await admin.command({ shardCollection: 'shop.hashed', key: { bucket: 'hashed' } })
  await db.collection('hashed').insertOne({ _id: 11, bucket: 'east' })
  for (const type of ['create', 'createIndexes', 'shardCollection', 'insert']) await read(type)
  await changes.close()
  return results
}
const directory = await mkdtemp(join(tmpdir(), 'shard-streams-'))
let ref, cluster, client
try {
  ref = await shardedReference()
  cluster = await shardFixture({ directory })
  client = new MongoClient(cluster.uri, { promoteLongs: false })
  const expected = await scenario(ref.client)
  const actual = await scenario(client)
  assert.deepEqual(actual, expected)
  console.log(actual.length, 'sharded change stream comparisons passed')
} finally {
  await client?.close()
  await cluster?.close()
  await ref?.close()
  await rm(directory, { recursive: true, force: true })
}
