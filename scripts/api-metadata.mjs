import assert from 'node:assert/strict'
import { mkdtemp, rm } from 'node:fs/promises'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
import { MongoClient } from 'mongodb'
import { EmbeddedClient } from '../dist/index.js'
import { startServer, startShardedCluster } from '../dist/server.js'
import { reference } from './reference.mjs'
import { shardedReference } from './sharded-reference.mjs'

const router = process.argv.includes('--sharded')
const oracle = router ? await shardedReference() : await reference()
const options = { apiParameters: { version: '1', strict: true } }
const strict = { apiVersion: '1', apiStrict: true }
let directory,
  embedded,
  server,
  client,
  compared = 0,
  errors = 0,
  issues = 0
const mismatches = []
async function outcome(fn) {
  try {
    return await fn()
  } catch (e) {
    if (typeof e.code !== 'number') throw e
    return { code: e.code, ...(e.codeName && { codeName: e.codeName }) }
  }
}
function normalize(result) {
  if (!result.apiVersionErrors) return result
  // Namespace and shard iteration order varies with catalog UUIDs.
  return {
    errors: result.apiVersionErrors
      .slice()
      .sort((a, b) =>
        (a.ns + ' ' + (a.shard ?? '') + ' ' + a.errmsg).localeCompare(
          b.ns + ' ' + (b.shard ?? '') + ' ' + b.errmsg,
        ),
      ),
    hasMoreErrors: result.hasMoreErrors,
  }
}
function compare(label, actual, expected) {
  compared++
  if (expected.code) errors++
  if (expected.errors?.length) issues += expected.errors.length
  try {
    assert.deepEqual(actual, expected)
  } catch {
    if (mismatches.length < 5)
      console.error(
        label,
        JSON.stringify(actual).slice(0, 430),
        JSON.stringify(expected).slice(0, 430),
      )
    mismatches.push(label)
  }
}
async function validate(extra = {}, native = true, target = 'admin') {
  const args = { ...options, ...extra }
  const wire = async (c) =>
    normalize(await outcome(() => c.db(target).command({ validateDBMetadata: 1, ...args })))
  const label = JSON.stringify(args)
  const expected = await wire(oracle.client)
  compare(label, await wire(client), expected)
  if (!native) return
  const { db, ...rest } = args
  const plain = expected.code ? { code: expected.code } : expected
  compare(
    'native ' + label,
    normalize(await outcome(() => (embedded ?? server).validateDBMetadata(args))),
    plain,
  )
  if (embedded && db === 'shop')
    compare(
      'database ' + label,
      normalize(await outcome(() => embedded.db(db).validateDBMetadata(rest))),
      plain,
    )
}
async function apply(fn) {
  for (const c of [oracle.client, client]) await fn(c.db('shop'), c.db('admin'))
}
async function setup(db, admin) {
  if (router) await admin.command({ enableSharding: 'shop', primaryShard: 'shard0' })
  const c = db.collection('items')
  await c.insertMany([{ _id: 1, a: 1, title: 'red pen' }, { _id: 2, a: 2 }, { _id: 3 }])
  await c.createIndex({ a: 1 }, { sparse: true })
  await c.createIndex({ title: 'text' }, { name: 'search' })
  await c.createIndex({ partial: 1 }, { partialFilterExpression: { partial: { $exists: true } } })
  await c.createIndex({ hash: 'hashed' })
  await c.createIndex({ hidden: 1 }, { hidden: true, sparse: true })
  await db.collection('dotted.name').createIndex({ k: 1 }, { sparse: true, name: '索引' })
  await db.createCollection('safe', {
    viewOn: 'items',
    pipeline: [{ $project: { literal: { $literal: { $meta: 'indexKey' } } } }],
  })
  await db.createCollection('unsafe', {
    viewOn: 'items',
    pipeline: [{ $project: { m: { $meta: 'indexKey' } } }],
  })
  await db.createCollection('nested', {
    viewOn: 'items',
    pipeline: [{ $facet: { scores: [{ $addFields: { k: { $meta: 'indexKey' } } }] } }],
  })
  await db.createCollection('derived', { viewOn: 'unsafe', pipeline: [] })
  if (!router) {
    await db.createCollection('measurements', {
      timeseries: { timeField: 'at', metaField: 'device' },
    })
    await db
      .collection('measurements')
      .createIndex({ 'device.id': 1 }, { sparse: true, name: 'device' })
    await db.client.db('warehouse').collection('items').createIndex({ n: -1 }, { sparse: true })
  }
}
async function probes() {
  await apply(setup)
  for (const db of [undefined, 'shop', 'warehouse', 'missing'])
    for (const collection of [
      undefined,
      'items',
      'dotted.name',
      'safe',
      'unsafe',
      'derived',
      'nested',
      'measurements',
      'system.buckets.measurements',
      'missing',
    ])
      for (const apiParameters of [
        options.apiParameters,
        { version: '1' },
        { version: '1', strict: false, deprecationErrors: true },
        { version: '1', strict: true, deprecationErrors: true },
        { version: '2', strict: true },
      ]) {
        await validate(
          { apiParameters, ...(db && { db }), ...(collection && { collection }) },
          true,
          'shop',
        )
      }
  for (const apiParameters of [
    null,
    4,
    {},
    [],
    { version: 1 },
    { version: null },
    { version: '1', strict: null },
    { version: '1', strict: 0 },
    { version: '1', deprecationErrors: 'yes' },
    { apiVersion: '1' },
  ])
    await validate({ apiParameters })
  for (const fields of [
    { db: '' },
    { db: 4 },
    { db: 'bad.name' },
    { db: 'a b' },
    { db: 'é'.repeat(32) },
    { collection: 1 },
    { collection: '' },
    { collection: '.x' },
    { collection: null },
    { db: null },
  ])
    await validate(fields)
  for (const fields of [
    { unexpected: true },
    { writeConcern: { w: 1 } },
    { readConcern: { level: 'majority' } },
    { readConcern: { level: 'local' } },
    strict,
    { apiVersion: '2' },
    { apiVersion: '1', apiStrict: false },
  ])
    await validate(fields, false)
  if (router) {
    const move = async (to) =>
      apply((db, admin) =>
        admin.command({ moveChunk: 'shop.items', find: { _id: 1 }, to, _waitForDelete: true }),
      )
    const report = () => validate({ db: 'shop', collection: 'items' })
    await apply((db, admin) => admin.command({ shardCollection: 'shop.items', key: { _id: 1 } }))
    await move('shard1')
    await report()
    await apply((db) => db.collection('items').dropIndex('a_1'))
    await report()
    await apply((db) => db.collection('items').createIndex({ b: -1 }, { sparse: true }))
    await report()
    await move('shard0')
    await report()
    await apply((db, admin) => admin.command({ split: 'shop.items', middle: { _id: 2 } }))
    await move('shard1')
    await report()
  }
  await apply((db) =>
    db.createCollection('filled', {
      viewOn: 'items',
      pipeline: [{ $fill: { output: { a: { value: 1 } } } }],
    }),
  )
  for (const fields of [
    { db: 'shop' },
    { collection: 'filled' },
    { db: 'shop', collection: 'filled' },
    { db: 'shop', collection: 'items' },
  ])
    await validate(fields)
  const query = { a: 1 }
  const commands = [
    { find: 'items', filter: query },
    { count: 'items', query },
    { aggregate: 'items', pipeline: [{ $match: query }], cursor: {} },
    { find: 'items', filter: { $text: { $search: 'pen' } } },
    { find: 'filled' },
    { find: 'unsafe' },
    { aggregate: 'derived', pipeline: [], cursor: {} },
    { count: 'filled' },
  ]
  for (const cmd of commands)
    for (const hint of [undefined, 'a_1', { a: 1 }]) {
      if (cmd.find !== 'items' && cmd.count !== 'items' && cmd.aggregate !== 'items' && hint)
        continue
      const op = { ...cmd, ...(hint && { hint }) }
      for (const explain of [false, true]) {
        const body = { ...(explain ? { explain: op } : op), ...strict }
        const read = (c) =>
          outcome(async () => {
            const result = await c.db('shop').command(body)
            if (explain && !router)
              return JSON.stringify(result.queryPlanner.winningPlan).includes('COLLSCAN')
            return result.n ?? result.cursor?.firstBatch.length ?? result.ok
          })
        compare(JSON.stringify(body), await read(client), await read(oracle.client))
      }
    }
}
try {
  if (router) directory = await mkdtemp(join(tmpdir(), 'validate-api-'))
  else embedded = new EmbeddedClient()
  server = router
    ? await startShardedCluster({ directory })
    : await startServer({ client: embedded })
  client = new MongoClient(server.uri)
  await probes()
  console.log({ router, compared, errors, issues, mismatches: mismatches.length })
  assert.equal(mismatches.length, 0)
} finally {
  await client?.close()
  await server?.close()
  await embedded?.close()
  await oracle.close()
  if (directory) await rm(directory, { recursive: true, force: true })
}
