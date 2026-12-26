import assert from 'node:assert/strict'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { BSON, MongoClient } from 'mongodb'
import { startServer, startShardedCluster } from '../dist/server.js'
import { reference } from './reference.mjs'
import { shardedReference } from './sharded-reference.mjs'

const routed = process.argv.includes('--sharded')
const zero = new BSON.Timestamp(0n)
const fields = {
  z: zero,
  a: zero,
  nested: { t: zero },
  list: [zero],
  small: new BSON.Timestamp(1n),
}
const doc = { _id: 1, ...fields }
const query = { _id: 1 }
const strict = { apiVersion: '1', apiStrict: true }
const nsInfo = [{ ns: 'clock.items' }]
const replacement = { update: 0, filter: query, updateMods: doc, upsert: true }
const supplied = {
  ...replacement,
  updateMods: [{ $set: { ...fields, n: '$$n' } }],
  constants: { new: { ...doc, n: 7 }, n: 8 },
  upsertSupplied: true,
}
const commands = {
  insert: { insert: 'items', documents: [doc, { ...doc, _id: 2 }] },
  zeroId: { insert: 'items', documents: [{ ...doc, _id: zero }] },
  replace: { update: 'items', updates: [{ q: query, u: doc, upsert: true }] },
  modifier: { update: 'items', updates: [{ q: query, u: { $set: fields }, upsert: true }] },
  pipeline: { update: 'items', updates: [{ q: query, u: [{ $set: fields }], upsert: true }] },
  supplied: {
    update: 'items',
    updates: [
      {
        q: query,
        u: supplied.updateMods,
        upsert: true,
        c: supplied.constants,
        upsertSupplied: true,
      },
    ],
  },
  image: { findAndModify: 'items', query, update: doc, new: true, upsert: true },
  remove: { delete: 'items', deletes: [{ q: query, limit: 1 }] },
  bulkInsert: { bulkWrite: 1, nsInfo, ops: [{ insert: 0, document: doc }] },
  bulkReplace: { bulkWrite: 1, nsInfo, ops: [replacement] },
  bulkSupplied: { bulkWrite: 1, nsInfo, ops: [supplied] },
  aggregate: { aggregate: 'items', pipeline: [], cursor: {} },
}

// Wall times and increments vary by server. Preserve their ordering, repeated
// values, BSON types and all literal timestamps in the compared documents.
function normalize(rows) {
  const ticks = []
  for (const row of rows)
    for (const key of ['z', 'a']) {
      if (!Object.hasOwn(row, key)) continue
      const value = row[key]
      assert.ok(value instanceof BSON.Timestamp)
      if (value.toBigInt() !== 0n) ticks.push(value.toBigInt())
    }
  const sorted = [...new Set(ticks)].sort((a, b) => (a < b ? -1 : 1))
  return rows.map((row) => {
    const copy = { ...row }
    for (const key of ['z', 'a'])
      if (copy[key] instanceof BSON.Timestamp) copy[key] = sorted.indexOf(copy[key].toBigInt()) + 1
    return BSON.serialize(copy)
  })
}

async function execute(client, cmd, existing) {
  const db = client.db('clock'),
    c = db.collection('items')
  await c.deleteMany({})
  if (existing)
    await db.command({ insert: 'items', documents: [doc], bypassEmptyTsReplacement: true })
  let result
  try {
    const reply = await (cmd.bulkWrite ? client.db('admin') : db).command(cmd)
    const errors =
      reply.writeErrors ?? (cmd.bulkWrite ? reply.cursor.firstBatch.filter((row) => !row.ok) : [])
    const stats = reply.executionStats?.executionStages
    result = {
      stage: reply.queryPlanner?.winningPlan?.stage,
      n: reply.n,
      modified: reply.nModified,
      inserted: reply.nInserted,
      upserted: reply.nUpserted,
      wouldModify: stats?.shards?.map((s) => s.executionStages.nWouldModify) ?? stats?.nWouldModify,
      errors: errors.map((e) => [e.index ?? e.idx, e.code]),
    }
    if (reply.value) assert.deepEqual(reply.value, await c.findOne(query))
  } catch (e) {
    if (!Number.isInteger(e.code)) throw e
    result = { code: e.code }
  }
  return { result, rows: normalize(await c.find().sort({ _id: 1 }).toArray()) }
}

const oracle = routed ? await shardedReference() : await reference()
let directory,
  server,
  driver,
  checked = 0
try {
  if (routed) directory = await mkdtemp(join(tmpdir(), 'clock-parity-'))
  server = routed ? await startShardedCluster({ directory }) : await startServer()
  driver = new MongoClient(server.uri)
  async function compare(label, cmd, existing = false) {
    const [expected, actual] = await Promise.all(
      [oracle.client, driver].map((c) => execute(c, cmd, existing)),
    )
    assert.deepEqual(actual, expected, label)
    checked++
  }
  const flags = [
    {},
    ...[true, false, null, 1, 'true', {}].flatMap((bypassEmptyTsReplacement) => [
      { bypassEmptyTsReplacement },
      { bypassEmptyTsReplacement, ...strict },
    ]),
  ]
  for (const [name, cmd] of Object.entries(commands)) {
    for (const options of flags) {
      const label = name + ' ' + JSON.stringify(options)
      await compare(label, { ...cmd, ...options })
      if (cmd.update || cmd.findAndModify || cmd.ops?.[0].update === 0)
        await compare(label + ' matched', { ...cmd, ...options }, true)
      if (['replace', 'image', 'remove'].includes(name)) {
        const { apiStrict, apiVersion, ...inner } = options
        await compare(
          label + ' explained',
          {
            explain: { ...cmd, ...inner },
            verbosity: 'executionStats',
            ...(apiStrict && { apiStrict, apiVersion }),
          },
          true,
        )
      }
    }
  }
  for (const patch of [
    { constants: {} },
    { constants: 1 },
    { upsert: false },
    { upsertSupplied: 1 },
    { upsertSupplied: false },
    { updateMods: doc },
    { bypassEmptyTsReplacement: true },
  ]) {
    await compare(JSON.stringify(patch), { bulkWrite: 1, nsInfo, ops: [{ ...supplied, ...patch }] })
  }
  console.log({ routed, checked })
} finally {
  await driver?.close()
  await server?.close()
  await oracle.close()
  if (directory) await rm(directory, { recursive: true, force: true })
}
