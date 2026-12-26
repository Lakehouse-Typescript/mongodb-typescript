import assert from 'node:assert/strict'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { MongoClient } from 'mongodb'
import { startServer, startShardedCluster } from '../dist/server.js'
import { reference } from './reference.mjs'
import { shardedReference } from './sharded-reference.mjs'

const router = process.argv.includes('--sharded')
const version = { apiVersion: '1' }
const strict = { ...version, apiStrict: true }
const flags = [
  {},
  version,
  strict,
  { ...version, apiStrict: false },
  { ...strict, apiDeprecationErrors: true },
  { ...strict, apiDeprecationErrors: false },
]
let checks = 0

async function compare(label, fn) {
  const values = []
  for (const client of [oracle.client, local]) {
    try {
      values.push(await fn(client))
    } catch (error) {
      if (typeof error.code !== 'number') throw error
      values.push({ code: error.code, codeName: error.codeName })
    }
  }
  assert.deepEqual(values[1], values[0], label)
  checks++
}

async function run() {
  const commands = async (client) =>
    (await client.db('admin').command({ listCommands: 1 })).commands
  const expected = await commands(oracle.client)
  const actual = await commands(local)
  for (const [name, entry] of Object.entries(actual)) {
    const { help, ...metadata } = entry
    const { help: description, ...referenceMetadata } = expected[name]
    assert.ok(description && help)
    assert.deepEqual(metadata, referenceMetadata, name)
    checks++
  }
  for (const [name, entry] of Object.entries(expected)) {
    if (!name.startsWith('_') && entry.apiVersions.includes('1')) assert.ok(actual[name], name)
  }
  const checkCommand = (cmd) =>
    compare(JSON.stringify(cmd), async (client) => (await client.db('admin').command(cmd)).ok)
  for (const [name, entry] of Object.entries(actual)) {
    if (!entry.apiVersions.length) await checkCommand({ [name]: 1, ...strict })
    await checkCommand({ [name]: 1, apiVersion: '2' })
  }
  for (const options of [
    ...flags,
    { apiVersion: null },
    { apiVersion: '2' },
    { apiVersion: 1 },
    { apiVersion: '' },
    { apiStrict: true },
    { apiStrict: false },
    { apiDeprecationErrors: false },
    { apiDeprecationErrors: true },
    { ...version, apiStrict: 1 },
    { ...version, apiDeprecationErrors: 'yes' },
    { apiVersion: '2', apiStrict: 0 },
  ]) {
    for (const cmd of [{ ping: 1 }, { find: 'rows' }, { listCommands: 1 }, { unknownCommand: 1 }]) {
      await checkCommand({ ...cmd, ...options })
    }
  }
  for (const option of [
    'min',
    'max',
    'returnKey',
    'showRecordId',
    'noCursorTimeout',
    'tailable',
    'awaitData',
    'oplogReplay',
    'readOnce',
    'allowSpeculativeMajorityRead',
    'mirrored',
    '$_requestResumeToken',
    '$_resumeAfter',
    'unexpected',
  ])
    await checkCommand({ find: 'rows', [option]: false, ...strict })
  for (const stage of [
    { $fill: { output: { n: { value: 1 } } } },
    { $indexStats: {} },
    { $planCacheStats: {} },
    { $listSessions: {} },
    { $listLocalSessions: {} },
    { $queryStats: {} },
    { $listClusterCatalog: {} },
    { $currentOp: {} },
    { $collStats: { storageStats: {} } },
    { $changeStream: { showExpandedEvents: false } },
    { $facet: { nested: [{ $fill: { output: { n: { value: 0 } } } }] } },
    { $project: { result: { $literal: { $fill: {} } } } },
  ])
    await checkCommand({ aggregate: 'rows', cursor: {}, pipeline: [stage], ...strict })
  for (const cmd of [
    { listCollections: 1, includePendingDrops: false },
    { listIndexes: 'rows', includeIndexBuildInfo: false },
    { explain: { find: 'rows', showRecordId: true } },
    { insert: 'system.js', documents: [{ n: 1 }] },
    { createIndexes: 'rows', indexes: [{ key: { n: 'text' }, name: 'txt' }] },
    { find: 'rows', randomOption: 1 },
    { explain: { find: 'rows' }, randomOption: 1 },
    { find: 'rows', projection: { k: { $meta: 'indexKey' } } },
    { find: 'rows', projection: { k: { $literal: { $meta: 'indexKey' } } } },
    { find: 'rows', sort: { s: { $meta: 'textScore' } } },
    { find: 'rows', filter: { $expr: { $gt: [{ $meta: 'textScore' }, 1] } } },
    { aggregate: 'rows', pipeline: [{ $project: { k: { $meta: 'searchScore' } } }], cursor: {} },
    { aggregate: 'rows', pipeline: [{ $collStats: { custom: {} } }], cursor: {} },
    { ping: 1, randomOption: 1 },
  ])
    await checkCommand({ ...cmd, ...strict })

  for (const client of [oracle.client, local])
    await client
      .db('api')
      .collection('rows')
      .insertMany([{ n: 1 }, { n: 2 }, { n: 3 }])
  if (router) {
    for (const move of [
      { movePrimary: 1, to: 'shard0' },
      { movePrimary: 'missing', to: 'shard0' },
      { movePrimary: 'api', to: 'badShard' },
      { movePrimary: 'api', to: 'shard1' },
    ])
      await checkCommand({ ...move, ...strict })
  }
  for (const first of flags)
    for (const next of flags) {
      await compare('getMore ' + JSON.stringify([first, next]), (client) =>
        client.withSession(async (session) => {
          const db = client.db('api')
          const run = (command) => db.command(command, { session, promoteLongs: false })
          const { cursor } = await run({ find: 'rows', sort: { n: 1 }, batchSize: 1, ...first })
          const more = { getMore: cursor.id, collection: 'rows', batchSize: 1 }
          try {
            const result = await run({ ...more, ...next })
            return result.cursor.nextBatch[0].n
          } catch (error) {
            if (error.code !== 347) throw error
            const retry = await run({ ...more, ...first }).catch((failure) => {
              if (failure.code !== 43) throw failure
              return { code: failure.code, codeName: failure.codeName }
            })
            return [error.code, error.codeName, retry.cursor?.nextBatch[0].n ?? retry]
          } finally {
            await run({ killCursors: 'rows', cursors: [cursor.id], ...first })
          }
        }),
      )
      if (!router)
        await compare('transaction ' + JSON.stringify([first, next]), (client) =>
          client.withSession(async (session) => {
            session.startTransaction()
            const run = (command) => client.db('api').command(command, { session })
            try {
              await run({ find: 'rows', ...first })
              return (await run({ find: 'rows', ...next })).ok
            } finally {
              await client.db('admin').command({ abortTransaction: 1, ...first }, { session })
            }
          }),
        )
    }
  console.log(
    checks +
      ' Stable API checks matched, including ' +
      Object.keys(actual).length +
      ' command metadata records',
  )
}

const oracle = router ? await shardedReference() : await reference({ replicaSet: true })
let server, local, directory
try {
  if (router) directory = await mkdtemp(join(tmpdir(), 'api-parity-'))
  server = router
    ? await startShardedCluster({ directory })
    : await startServer({ transactions: true })
  local = new MongoClient(server.uri)
  await run()
} finally {
  await local?.close()
  await server?.close()
  await oracle.close()
  if (directory) await rm(directory, { recursive: true, force: true })
}
