import assert from 'node:assert/strict'
import { MongoClient } from 'mongodb'
import { MongoDB } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'
import { summarize } from './write-stages.mjs'

const ref = await reference()
const server = await startServer()
const client = new MongoClient(server.uri)
const wires = [ref.client.db('plans'), client.db()]
const memory = MongoDB.memory()
const dbs = [...wires, memory]
const rows = [
  { _id: 1, k: 1, n: 1, a: [1, 3, 4] },
  { _id: 2, k: 0, n: 2, a: [2] },
  { _id: 3, k: 1, n: 2, a: [] },
]
const inc = { $inc: { n: 1 } }
const update = (entry = {}, extra = {}) => ({
  update: 'items',
  updates: [{ q: {}, u: inc, ...entry }],
  ...extra,
})
const remove = (entry = {}, extra = {}) => ({
  delete: 'items',
  deletes: [{ q: {}, limit: 1, ...entry }],
  ...extra,
})
let plans = 0,
  embedded = 0,
  commands = 0,
  failures = 0
async function capture(fn) {
  try {
    return await fn()
  } catch (e) {
    if (typeof e.code !== 'number') throw e
    return { code: e.code }
  }
}
function compare(expected, actual, context) {
  try {
    assert.deepEqual(actual, expected)
  } catch (e) {
    failures++
    if (failures <= 10) console.error(JSON.stringify(context), e.message.slice(-490))
  }
}
async function plan(cmd) {
  for (const verbosity of ['queryPlanner', 'executionStats', 'allPlansExecution']) {
    const [expected, actual] = await Promise.all(
      wires.map((db) =>
        capture(async () => summarize(await db.command({ explain: cmd, verbosity }))),
      ),
    )
    compare(expected, actual, { cmd, verbosity })
    plans++
    if (verbosity !== 'executionStats' || !expected.tree) continue
    const x = memory.collection(cmd.update ?? cmd.delete)
    const { q, u, limit, multi, ...rest } = (cmd.updates ?? cmd.deletes)[0]
    const options = { ...rest, multi: multi ?? limit === 0, let: cmd.let }
    const local = await capture(() =>
      cmd.delete ? x.explainDelete(q, options) : x.explainUpdate(q, u, options),
    )
    const stage = expected.tree
    const stats = {
      stage: stage.stage,
      executionSuccess: expected.success,
      errorCode: expected.code,
      totalDocsExamined: expected.docs,
      totalKeysExamined: expected.keys,
      nWouldModify: stage.nWouldModify ?? 0,
      nWouldDelete: stage.nWouldDelete ?? 0,
      nWouldUpsert: stage.nWouldUpsert ?? 0,
    }
    if (stage.nMatched !== undefined) stats.nMatched = stage.nMatched
    compare(stats, Object.fromEntries(Object.keys(stats).map((k) => [k, local[k]])), cmd)
    embedded++
  }
}

async function command(cmd) {
  for (const explain of [true, false]) {
    const [expected, actual] = await Promise.all(
      wires.map((db) =>
        capture(async () => {
          const r = await db.command(explain ? { explain: cmd } : cmd)
          return {
            n: r.n,
            modified: r.nModified,
            errors: r.writeErrors?.map((e) => [e.index, e.code]),
            stage: r.queryPlanner?.winningPlan.stage,
          }
        }),
      ),
    )
    compare(expected, actual, { cmd, explain })
    commands++
  }
}
try {
  for (const db of dbs) await db.collection('items').insertMany(structuredClone(rows))
  for (const indexed of [false, true]) {
    if (indexed) for (const db of dbs) await db.collection('items').createIndex({ k: 1 })
    for (const multi of [false, true]) {
      for (const spec of [
        {},
        { q: { _id: 1 } },
        { q: { _id: 90 } },
        { q: { _id: { $eq: 1 } } },
        { q: { k: 1 } },
        { q: { k: 9 } },
        { q: { n: 2 } },
        { q: { n: 9 } },
        { hint: '_id_' },
        { q: { _id: 2 }, hint: '_id_' },
        { hint: { $natural: -1 } },
        { q: { $expr: { $divide: [1, '$k'] } } },
        ...(indexed
          ? [
              { hint: 'k_1', q: { k: 1 } },
              { hint: { k: 1 }, q: { n: 2 } },
            ]
          : []),
      ]) {
        await plan(update({ ...spec, multi }))
        await plan(remove({ ...spec, limit: multi ? 0 : 1 }))
      }
      for (const spec of [
        { u: { $set: { n: 1 } } },
        { q: { _id: 1 }, u: { $set: { n: 1 } } },
        { q: { _id: 90 }, upsert: true },
        { q: { _id: 1 }, upsert: true },
        { q: { n: 90 }, upsert: true },
        { q: { k: 90 }, upsert: true },
        { u: { $inc: { 'a.$[v]': 1 } }, arrayFilters: [{ v: { $gt: 2 } }] },
        { u: [{ $set: { v: { $divide: [1, '$k'] } } }] },
        { u: { $inc: { _id: 1 } } },
        { q: { _id: 1 }, u: { $inc: { _id: 1 } } },
        { sort: { k: 1 } },
        { sort: { n: -1 } },
        { sort: { n: 1 }, q: { k: 1 } },
        { sort: { k: 1 }, q: { _id: 1 } },
        ...(indexed
          ? [
              { hint: 'k_1', sort: { n: -1 } },
              { hint: '_id_', u: [{ $set: { v: { $divide: [1, '$k'] } } }] },
            ]
          : []),
      ])
        await plan(update({ ...spec, multi }))
    }
    await plan(update({ u: { n: 3 } }))
    await plan(update({ q: { _id: 1 }, u: { n: 3 } }))
    await plan(
      update(
        { q: { $expr: { $eq: ['$k', '$$key'] } }, u: [{ $set: { v: '$$key' } }] },
        { let: { key: 1 } },
      ),
    )
    await plan(update({ upsert: true }, { update: 'missing' }))
    await plan(remove({}, { delete: 'missing' }))
  }
  for (const db of dbs)
    assert.deepEqual(await db.collection('items').find().sort({ _id: 1 }).toArray(), rows)
  for (const del of [true, false]) {
    const key = del ? 'deletes' : 'updates'
    const make = del ? remove : update
    const base = make({ q: { _id: 99 } })
    const entry = base[key][0]
    for (const batch of [
      [],
      [entry, entry],
      {},
      [1],
      [{}],
      [{ q: {} }],
      [entry, { ...entry, q: 1 }],
      [{ ...entry, q: null }],
      [{ ...entry, bad: 1 }],
      [{ ...entry, hint: 1 }],
      [{ ...entry, hint: 'unknown' }],
      [{ ...entry, collation: 1 }],
    ]) {
      await command({ ...base, [key]: batch })
    }
    for (const outer of [{ bad: 1 }, { let: 1 }, { ordered: 1 }, { stmtIds: [1, 2] }])
      await command({ ...base, ...outer })
  }
  for (const limit of [2, -1, 1.5, '0']) await command(remove({ limit, q: { _id: 99 } }))
  for (const extra of [
    { u: 1 },
    { u: null },
    { u: [1] },
    { multi: 1 },
    { multi: true, u: { n: 1 } },
    { multi: true, sort: { n: -1 } },
    { upsert: 1 },
    { u: { $xyz: { a: 1 } } },
    { arrayFilters: [1] },
    { sort: 1 },
    { u: [], arrayFilters: [] },
  ])
    await command(update({ q: { _id: 99 }, ...extra }))
  const pipeline = [{ $set: { n: '$$rate' } }]
  const supplied = {
    q: { _id: 10, k: 2 },
    u: [{ $set: { n: { $divide: [1, 0] } } }],
    upsert: true,
    upsertSupplied: true,
  }
  for (const entry of [
    { c: { rate: 5 } },
    { c: {}, u: { k: 2 } },
    { q: { _id: 1 }, c: { rate: { $add: [1, 2] } }, u: pipeline },
    { q: { $expr: { $eq: ['$k', '$$rate'] } }, multi: true, c: { rate: 1 }, u: pipeline },
    { c: { NOW: 1 }, u: pipeline },
    { c: { '1x': 1 }, u: pipeline },
    { ...supplied, c: {} },
    { ...supplied, c: { new: 'x' } },
    { ...supplied, c: { new: { _id: 9 } } },
    { ...supplied, c: { new: { n: 6 } } },
    { q: { k: 1 }, sort: { n: 'bad' } },
    { q: { k: 1 }, sort: { n: 0 } },
  ]) {
    await command(update(entry, { let: { rate: 0 } }))
    const [expected, actual] = await Promise.all(
      wires.map((db) => db.collection('items').find().sort({ _id: 1 }).toArray()),
    )
    compare(expected, actual, entry)
  }
  assert.equal(failures, 0)
  console.log(
    'Matched',
    plans,
    'write plans,',
    embedded,
    'embedded summaries and',
    commands,
    'command outcomes',
  )
} finally {
  await client.close()
  await server.close()
  await memory.close()
  await ref.close()
}
