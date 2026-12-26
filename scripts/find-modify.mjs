import { summarize } from './write-stages.mjs'
import assert from 'node:assert/strict'
import { BSON, MongoClient } from 'mongodb'
import { MongoDB } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'

const referenceServer = await reference()
const embedded = MongoDB.memory()
const server = await startServer()
const client = new MongoClient(server.uri)
const databases = [referenceServer.client.db('edits'), embedded, client.db()]
const wires = [databases[0], databases[2]]
const inc = { $inc: { n: 1 } }
const fixture = () => [
  {
    _id: 1,
    k: 1,
    n: 1,
    z: 0,
    a: [
      { i: 1, q: 2 },
      { i: 3, q: 4 },
      { i: 5, q: 8 },
    ],
  },
  { _id: 2, k: 0, n: 2 },
  { _id: 3, k: 1, n: 2 },
]
const coll = (db) => db.collection('items')
const contents = (db) => coll(db).find().sort({ _id: 1 }).toArray()
async function reset(db) {
  const c = coll(db)
  await c.deleteMany({})
  await c.insertMany(fixture())
}
let operations = 0,
  commands = 0,
  plans = 0,
  errors = 0
async function capture(fn, names) {
  try {
    return { result: await fn() }
  } catch (e) {
    if (!Number.isInteger(Number(e.code))) throw e
    return { error: Number(e.code), ...(names && { codeName: e.codeName }) }
  }
}

async function compare(label, targets, fn) {
  const [expected, ...others] = await Promise.all(
    targets.map(async (db) => {
      await reset(db)
      const reply = await capture(() => fn(db), targets === wires)
      return { ...reply, rows: await contents(db) }
    }),
  )
  for (const actual of others)
    assert.deepEqual(
      actual,
      expected,
      JSON.stringify(label) + ' ' + JSON.stringify({ actual, expected }).slice(0, 560),
    )
  if (expected.error) errors++
}

async function operation(method, query, update, options) {
  await compare([method, query, update, options], databases, (db) => {
    const c = coll(db)
    const args = method === 'findOneAndDelete' ? [query, options] : [query, update, options]
    return c[method](...args)
  })
  operations++
}
const cmd = (spec) => ({ findAndModify: 'items', ...spec })
async function command(spec) {
  await compare(spec, wires, async (db) => {
    const response = await db.command(cmd(spec), { promoteValues: false })
    // Includes the original BSON types and order of fields in the reply.
    return BSON.serialize(response).toString('hex')
  })
  commands++
}

async function plan(spec, verbosity = 'executionStats') {
  const [expected, actual] = await Promise.all(
    wires.map(async (db) => {
      const r = await db.command({ explain: cmd(spec), verbosity })
      return summarize(r)
    }),
  )
  assert.deepEqual(
    actual,
    expected,
    JSON.stringify(spec) + ' ' + JSON.stringify({ actual, expected }).slice(0, 600),
  )
  plans++
}
try {
  for (const includeResultMetadata of [false, true]) {
    for (const method of ['findOneAndDelete', 'findOneAndUpdate', 'findOneAndReplace']) {
      const deleting = method === 'findOneAndDelete'
      for (const returnDocument of deleting ? ['before'] : ['before', 'after']) {
        for (const [query, opts] of [
          [{ _id: 1 }, {}],
          [{ _id: 9 }, {}],
          [{ _id: 1 }, { projection: { _id: 0, absent: 1 } }],
          [{ n: 2 }, { sort: { k: -1 }, projection: { k: 1 } }],
          [{}, { sort: { n: -1, _id: -1 }, projection: { _id: 0, x: { $add: ['$n', 1] } } }],
          [{ _id: 1 }, { let: { q: 31 }, projection: { q: '$$q' } }],
          [{ _id: 1 }, { projection: { x: { $divide: [1, '$z'] } } }],
          [{ _id: 1 }, { projection: { x: { $divide: [1, 0] } } }],
          [{ _id: 99 }, { projection: { x: 1, y: 0 } }],
          [{ 'a.i': 3 }, { projection: { 'a.$': 1 } }],
          ...(!deleting
            ? [1, 4, 0, null, false, 'key', { a: 1 }].map((_id) => [{ _id }, { upsert: true }])
            : []),
        ])
          await operation(method, query, method === 'findOneAndUpdate' ? inc : { n: 3 }, {
            includeResultMetadata,
            returnDocument,
            ...opts,
          })
      }
    }
  }
  const meta = { includeResultMetadata: true, returnDocument: 'after' }
  for (const update of [
    { $set: { n: 1 } },
    [{ $set: { n: { $add: ['$n', 1] } } }],
    { $inc: { _id: 1 } },
    { $set: { 'a.$[].q': 42 } },
  ])
    await operation('findOneAndUpdate', { _id: 1 }, update, meta)
  for (const filter of [
    { 'it.i': 1 },
    { $and: [{ 'it.i': { $gte: 3 } }, { 'it.q': 4 }] },
    { $or: [{ 'it.i': 1 }, { 'it.q': 8 }] },
    { $nor: [{ 'it.i': 1 }, { 'it.q': 8 }] },
    { $and: [{ $or: [{ 'it.i': 1 }, { 'it.i': 5 }] }, { 'it.q': { $gt: 1 } }] },
    { $or: [{ 'it.i': 1 }, { 'b.i': 2 }] },
    { 'other.i': 1 },
    {},
    { $or: [] },
    { $expr: { $gt: ['$it.i', 2] } },
    { $text: { $search: 'a' } },
    { 'it.i': { $z: 5 } },
    { 'A.i': 2 },
    { $comment: 'abc', 'it.i': 1 },
  ])
    await operation(
      'findOneAndUpdate',
      { _id: 1 },
      { $inc: { 'a.$[it].i': 10 } },
      { ...meta, arrayFilters: [filter] },
    )

  for (const spec of [
    {},
    { remove: false },
    { remove: true, update: inc },
    { remove: true, new: true },
    { remove: true, upsert: true },
    { remove: true, arrayFilters: [] },
    { update: [] },
    { update: [], arrayFilters: [] },
    { update: [1] },
    { update: [{ $match: {} }] },
    { update: null },
    { update: 1 },
    { update: { $unknown: { n: 1 } } },
    { update: { $inc: { n: 'no' } } },
    { update: { x: 1, $bad: 1 } },
    { query: { _id: 99 }, update: { x: 1, $bad: 1 } },
    { update: inc, writeConcern: { w: 0 } },
    { update: inc, writeConcern: { w: 2 } },
    { update: inc, readConcern: { level: 'majority' } },
    { update: inc, new: 1 },
    { remove: 1 },
    { remove: true, query: { _id: 99 } },
    { update: inc, fields: { r: { $meta: 'recordId' } } },
    { update: inc, fields: { s: { $meta: 'sortKey' } } },
    { update: inc, sort: { $natural: -1 } },
    { update: inc, query: { _id: 1, n: 999 }, upsert: true },
    { update: inc, upsert: true, query: { _id: null } },
    { update: inc, upsert: true, new: true, query: { _id: 0 } },
    { update: inc, query: { _id: 8 } },
    {
      update: [{ $set: { date: '$$NOW' } }],
      new: true,
      runtimeConstants: {
        localNow: new Date(1234),
        clusterTime: new BSON.Timestamp({ t: 123, i: 1 }),
      },
    },
  ])
    await command(spec)
  const constants = { localNow: new Date(1200), clusterTime: new BSON.Timestamp({ t: 24, i: 2 }) }
  for (const fields of [{ date: '$$NOW' }, { roles: '$$USER_ROLES' }, { time: '$$CLUSTER_TIME' }]) {
    for (const spec of [
      {},
      { userRoles: [{ role: 'reader' }] },
      { clusterTime: new BSON.Timestamp({ t: 0, i: 0 }) },
    ])
      await command({ update: inc, fields, runtimeConstants: { ...constants, ...spec } })
  }
  for (const spec of [
    { jsScope: 2 },
    { isMapReduce: 1 },
    { userRoles: 5 },
    { other: 2 },
    { localNow: null },
    { clusterTime: 1 },
  ])
    await command({ update: inc, runtimeConstants: { ...constants, ...spec } })
  for (const [key, value] of Object.entries({
    query: 3,
    fields: 'bad',
    sort: [],
    let: 1,
    hint: 5,
    collation: 3,
    arrayFilters: {},
    new: 'x',
    upsert: 'y',
    remove: 'foo',
    bypassDocumentValidation: 'yes',
    multi: true,
    projection: { _id: 1 },
    bogus: true,
    stmtId: 'bad',
  })) {
    for (const v of [value, null]) await command({ query: { _id: 1 }, update: inc, [key]: v })
  }
  for (const sort of [
    { n: 0 },
    { n: -1.5 },
    { n: null },
    { n: true },
    { n: { $foo: 'x' } },
    { 'a.': 1 },
    { '': 1 },
    { $other: 1 },
    { $natural: -2 },
  ])
    await command({ update: inc, sort })
  await Promise.all(wires.map(reset))
  for (const hint of [undefined, 'k_1']) {
    if (hint) await Promise.all(wires.map((db) => coll(db).createIndex({ k: 1 })))
    for (const rest of [
      { query: { _id: 1 } },
      { query: { _id: 44 } },
      { query: { _id: { $eq: 1 } } },
      { query: { n: 2 } },
      { update: { $set: { n: 1 } } },
      { update: { x: 1 } },
      { query: { _id: 50 }, upsert: true },
      { query: { k: 9 } },
      { remove: true },
      { query: { _id: 1 }, remove: true },
      { query: { k: 50 }, remove: true },
      { fields: { n: 1 } },
      { new: true, fields: { n: 1 } },
      { sort: { k: 1 } },
      { sort: { n: 1 } },
      { sort: { n: -1 }, fields: { k: 1 } },
      { query: { k: 1 }, sort: { n: 1 } },
      { query: { k: 20 }, sort: { n: 1 }, upsert: true },
      { query: { _id: 1 }, fields: { n: 1 } },
      { query: { _id: 3 }, remove: true, fields: { n: 1 } },
      { query: { _id: 44 }, upsert: true, new: true },
      { update: { $inc: { _id: 1 } } },
      { update: [{ $set: { n: { $divide: [1, 0] } } }] },
    ]) {
      const spec = { ...(!rest.remove && { update: inc }), ...rest, ...(hint && { hint }) }
      for (const verbosity of ['queryPlanner', 'executionStats']) await plan(spec, verbosity)
    }
  }
  for (const db of wires) assert.deepEqual(await contents(db), fixture())
  console.log(
    'Matched',
    operations,
    'operations through both APIs,',
    commands,
    'raw replies and',
    plans,
    'plans including',
    errors,
    'command and operation errors',
  )
} finally {
  await client.close()
  await server.close()
  await embedded.close()
  await referenceServer.close()
}
