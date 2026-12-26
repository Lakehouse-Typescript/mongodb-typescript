import assert from 'node:assert/strict'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { Binary, MongoClient, UUID, Long } from 'mongodb'
import { startServer, startShardedCluster } from '../dist/server.js'
import { reference } from './reference.mjs'
import { shardedReference } from './sharded-reference.mjs'

const router = process.argv.includes('--sharded')
const strict = { apiVersion: '1', apiStrict: true }
const unknown = new UUID()
const binary = new Binary(new Uint8Array(16))
function requests(name) {
  return [
    { find: name, filter: {} },
    { aggregate: name, pipeline: [], cursor: {} },
    { insert: name, documents: [{ _id: 1, n: 1 }] },
    { update: name, updates: [{ q: { _id: 1 }, u: { $inc: { n: 1 } }, upsert: true }] },
    { delete: name, deletes: [{ q: { _id: 1 }, limit: 1 }] },
    { createIndexes: name, indexes: [{ key: { n: 1 }, name: 'n_1' }] },
    { dropIndexes: name, index: 'n_1' },
    { collMod: name, validationLevel: 'moderate' },
    { drop: name },
  ]
}

async function exercise(client) {
  const db = client.db('shop'),
    admin = client.db('admin')
  await db.createCollection('items')
  await db.createCollection('other')
  await db.createCollection('catalog', { viewOn: 'items', pipeline: [] })
  await db.createCollection('sensor', { timeseries: { timeField: 'ts' } })
  const id = async (name) => (await db.listCollections({ name }).next()).info.uuid
  const right = await id('items'),
    wrong = await id('other'),
    bucket = await id('system.buckets.sensor')
  const ids = new Map([
    [String(right), 'items'],
    [String(wrong), 'other'],
    [String(bucket), 'bucket'],
    [String(unknown), 'unknown'],
  ])
  const results = []
  function error(e) {
    const result = { code: e.code }
    for (const key of [
      'index',
      'idx',
      'db',
      'codeName',
      'actualCollection',
      'expectedCollection',
      'n',
      'nModified',
    ])
      if (Object.hasOwn(e, key)) result[key] = e[key]
    if (e.collectionUUID) result.collectionUUID = ids.get(String(e.collectionUUID)) ?? 'unexpected'
    return result
  }
  async function run(label, cmd, target = db, options = {}) {
    try {
      const r = await target.command(cmd, options)
      const result = { ok: r.ok }
      if (r.writeErrors) result.errors = r.writeErrors.map(error)
      for (const key of [
        'n',
        'nModified',
        'nErrors',
        'nInserted',
        'nDeleted',
        'nMatched',
        'retriedStmtIds',
      ])
        if (Object.hasOwn(r, key)) result[key] = r[key]
      if (cmd.bulkWrite) result.rows = r.cursor.firstBatch.map(error)
      else if (cmd.find || cmd.aggregate) result.count = r.cursor.firstBatch.length
      results.push([label, result])
    } catch (e) {
      if (!e.errorResponse) throw e
      results.push([label, error(e.errorResponse)])
    }
  }
  for (const [name, collectionUUID] of [
    ['items', wrong],
    ['absent', wrong],
    ['catalog', wrong],
    ['sensor', wrong],
    ['sensor', bucket],
    ['items', unknown],
    ['items', binary],
    ['items', 'bad'],
  ]) {
    for (const op of requests(name))
      await run(name + ' ' + Object.keys(op)[0], { ...op, collectionUUID })
  }
  for (const cmd of [
    { count: 'items' },
    { distinct: 'items', key: 'n' },
    { findAndModify: 'items', remove: true },
    { listIndexes: 'items' },
    { collStats: 'items' },
    { create: 'existing' },
    { dataSize: 'shop.items' },
  ]) {
    for (const collectionUUID of [wrong, 'bad', null])
      await run(Object.keys(cmd)[0], { ...cmd, collectionUUID })
  }
  for (const cmd of requests('items')) {
    const name = Object.keys(cmd)[0]
    await run(name + ' strict', { ...cmd, collectionUUID: wrong, ...strict })
    if (['find', 'aggregate', 'delete', 'update'].includes(name))
      for (const collectionUUID of [wrong, 'bad', right])
        await run(name + ' explain', { explain: { ...cmd, collectionUUID } })
  }
  for (const op of requests('items').slice(2, 5)) {
    const k = Object.keys(op)[1]
    for (const ordered of [true, false])
      await run(k + ' batch ' + ordered, {
        ...op,
        [k]: [...op[k], ...op[k]],
        ordered,
        collectionUUID: wrong,
      })
  }
  const ops = [
    { insert: 0, document: { _id: 5 } },
    { update: 0, filter: {}, multi: false, updateMods: { $set: { n: 3 } } },
    { delete: 0, filter: {}, multi: true },
  ]
  for (const ns of ['shop.items', 'shop.absent', 'shop.catalog', 'shop.sensor']) {
    for (const ordered of [true, false])
      await run(
        'bulk ' + ns + ' ' + ordered,
        { bulkWrite: 1, ordered, ops, nsInfo: [{ ns, collectionUUID: wrong }] },
        admin,
      )
  }
  for (const collectionUUID of ['bad', wrong, null])
    await run(
      'bulk strict',
      { bulkWrite: 1, ops, ...strict, nsInfo: [{ ns: 'shop.items', collectionUUID }] },
      admin,
    )
  for (const cmd of [
    { aggregate: 1, pipeline: [{ $documents: [] }], cursor: {} },
    { aggregate: 'items', pipeline: [{ $changeStream: {} }], cursor: {} },
    { aggregate: 'items', pipeline: [{ $out: 'output' }], cursor: {} },
    { aggregate: 'items', pipeline: [{ $merge: 'output' }], cursor: {} },
    { aggregate: 'items', pipeline: [{ $collStats: { count: {} } }], cursor: {} },
    { find: 'items', batchSize: 0 },
  ])
    await run('special ' + JSON.stringify(cmd), { ...cmd, collectionUUID: wrong })
  for (const collectionUUID of [bucket, wrong]) {
    await run('read bucket', { find: 'system.buckets.sensor', collectionUUID })
    await run('aggregate bucket', {
      aggregate: 'system.buckets.sensor',
      pipeline: [],
      cursor: {},
      collectionUUID,
    })
  }
  if (!router) {
    const session = client.startSession()
    try {
      for (const [i, cmd] of requests('items').slice(2, 5).entries()) {
        for (const collectionUUID of [right, wrong])
          await run(
            'replay ' + i,
            { ...cmd, collectionUUID, txnNumber: Long.fromNumber(i + 1) },
            db,
            { session },
          )
      }
    } finally {
      await session.endSession()
    }
  }
  if (router) {
    await admin.command({ enableSharding: 'shop', primaryShard: 'shard0' })
    await admin.command({ shardCollection: 'shop.items', key: { _id: 1 } })
    await admin.command({ moveChunk: 'shop.items', find: { _id: 1 }, to: 'shard1' })
    for (const collectionUUID of [right, wrong]) {
      await run('moved find', { find: 'items', filter: { _id: 1 }, collectionUUID })
      await run('moved update', {
        update: 'items',
        updates: [{ q: { _id: 1 }, u: { $set: { n: 1 } } }],
        collectionUUID,
      })
    }
    await run('other owner', { find: 'other', collectionUUID: right })
  }
  for (const op of requests('items'))
    await run('valid ' + Object.keys(op)[0], { ...op, collectionUUID: right })
  await db.command({ insert: 'items', documents: [{ _id: 42 }] })
  for (const op of requests('items'))
    await run('replaced ' + Object.keys(op)[0], { ...op, collectionUUID: right })
  results.push(['remaining', await db.collection('items').find().toArray()])
  results.push([
    'catalog',
    (await db.listCollections({}, { nameOnly: true }).toArray()).map((c) => c.name).sort(),
  ])
  return results
}
let directory, server, client, oracle
try {
  if (router) directory = await mkdtemp(join(tmpdir(), 'collection-uuid-'))
  oracle = router ? await shardedReference() : await reference({ replicaSet: true })
  server = router
    ? await startShardedCluster({ directory })
    : await startServer({ transactions: true })
  client = new MongoClient(server.uri)
  const [expected, actual] = await Promise.all([exercise(oracle.client), exercise(client)])
  assert.equal(actual.length, expected.length)
  let failed = 0
  for (const [i, row] of expected.entries())
    try {
      assert.deepEqual(actual[i], row)
    } catch {
      if (failed++ < 15) console.error(JSON.stringify({ i, expected: row, actual: actual[i] }))
    }
  console.log({ router, compared: actual.length, failed })
  assert.equal(failed, 0)
} finally {
  await client?.close()
  await server?.close()
  await oracle?.close()
  if (directory) await rm(directory, { recursive: true, force: true })
}
