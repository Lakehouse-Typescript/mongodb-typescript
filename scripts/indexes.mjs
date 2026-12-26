import assert from 'node:assert/strict'
import { MongoClient } from 'mongodb'
import { MongoDB } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'

const oracle = await reference()
const server = await startServer({ database: 'index_test' })
const driver = new MongoClient(server.uri)
const local = MongoDB.memory()
const databases = [oracle.client.db('index_test'), local, driver.db()]
let passed = 0,
  failed = 0
async function compare(label, read) {
  const result = await Promise.all(
    databases.map(async (db, i) => {
      try {
        return await read(db, i === 1)
      } catch (error) {
        if (typeof error.code !== 'number') throw error
        return { error: error.code }
      }
    }),
  )
  for (let i = 1; i < result.length; i++) {
    try {
      assert.deepEqual(result[i], result[0])
    } catch (e) {
      failed++
      if (failed <= 12)
        console.error(label, i === 1 ? 'embedded' : 'driver', e.message.slice(0, 650))
      return
    }
  }
  passed++
}
async function verify(name, keys, docs, filters, options = {}) {
  for (const db of databases) {
    const c = db.collection(name)
    await c.insertMany(structuredClone(docs))
    await c.createIndex(keys, { ...options, name: 'lookup' })
  }
  await compare(name + ' key counts', async (db, embedded) => {
    const v = embedded
      ? await db.collection(name).validate()
      : await db.command({ validate: name, full: true })
    return [v.valid, Number(v.nrecords), Number(v.keysPerIndex.lookup)]
  })
  await compare(name + ' path metadata', async (db, embedded) => {
    const cursor = db.collection(name).find({}, { hint: 'lookup' })
    const plan = await cursor.explain('executionStats')
    let stage = embedded ? plan : plan.queryPlanner.winningPlan
    while (stage.inputStage || stage.queryPlan) stage = stage.inputStage ?? stage.queryPlan
    return [stage.isMultiKey, stage.multiKeyPaths]
  })
  await compare(name + ' scan order', async (db) =>
    (await db.collection(name).find({}, { hint: 'lookup' }).toArray()).map((d) => d._id),
  )
  for (const sort of [
    keys,
    Object.fromEntries(Object.entries(keys).map(([k, dir]) => [k, -dir])),
  ]) {
    await compare(name + ' sort ' + JSON.stringify(sort), async (db) =>
      (
        await db
          .collection(name)
          .find({}, { hint: { $natural: 1 } })
          .sort({ ...sort, _id: 1 })
          .toArray()
      ).map((d) => d._id),
    )
  }
  for (const filter of filters) {
    for (const hint of [undefined, 'lookup', { $natural: 1 }]) {
      async function ids(db, plan) {
        const rows = await db
          .collection(name)
          .find(filter, { hint: plan })
          .sort({ _id: 1 })
          .toArray()
        return rows.map((d) => d._id)
      }
      await compare(name + ' ' + JSON.stringify({ filter, hint }), (db) => ids(db, hint))
    }
  }
}
async function verifyPositionalReadsAndWrites() {
  const path = 'a.0.x'
  const docs = [
    { _id: 0 },
    { _id: 2, a: null },
    { _id: 3, a: [{ x: 1 }] },
    { _id: 4, a: [{ x: 2 }, { x: 3 }] },
    { _id: 5, a: [{ x: null }] },
    { _id: 6, a: [{}] },
    { _id: 7, a: [1] },
    { _id: 8, a: { 0: { x: null } } },
    { _id: 9, a: { 0: { x: 1 } } },
    { _id: 14, a: [null] },
    { _id: 15, a: [1, { x: 3 }] },
    { _id: 16, a: [{ x: 1 }, { y: 1 }] },
  ]
  const ids = (rows) => rows.map((row) => row._id).sort((a, b) => a - b)
  for (const [multikey, sparse] of [
    [false, false],
    [true, false],
    [false, true],
    [true, true],
  ]) {
    const name = (multikey ? 'position_multi' : 'position_scalar') + (sparse ? '_sparse' : '')
    const extra = multikey
      ? [
          { _id: 1, a: [] },
          { _id: 10, a: [{ x: [] }] },
          { _id: 11, a: [{ x: [1, 2] }] },
          { _id: 12, a: [{ x: [null, 1] }] },
          { _id: 13, a: [[]] },
        ]
      : []
    for (const db of databases) {
      const c = db.collection(name)
      await c.insertMany(structuredClone([...docs, ...extra].sort((a, b) => a._id - b._id)))
      await c.createIndex({ [path]: 1 }, { name: 'byX', sparse })
    }
    if (!sparse) {
      for (const clause of [null, { $in: [null, 2] }, { $ne: null }, { $nin: [null, 2] }]) {
        const term = { [path]: clause }
        for (const query of [
          { $and: [term, { _id: { $gte: 3 } }] },
          { $or: [term, { _id: 0 }] },
          { $or: [term, { _id: 9 }] },
          { $or: [term, { _id: 3 }] },
          { $and: [{ _id: { $gte: 1 } }, { $or: [term, { _id: 2 }] }] },
        ]) {
          await compare(JSON.stringify({ name, query }), async (db) => {
            const c = db.collection(name)
            return {
              read: ids(await c.find(query).toArray()),
              count: await c.countDocuments(query),
            }
          })
        }
      }
    }
    for (const clause of [
      null,
      { $in: [null, 2] },
      { $ne: null },
      { $nin: [null, 2] },
      { $not: { $eq: null } },
      { $not: { $in: [null, 2] } },
      { $lte: null },
      { $gte: null },
      { $exists: false },
      { $type: 'null' },
    ]) {
      const query = { [path]: clause }
      for (const hint of [undefined, 'byX', { $natural: 1 }]) {
        const opts = hint ? { hint } : {}
        await compare(JSON.stringify({ name, query, hint }), async (db, embedded) => {
          const c = db.collection(name)
          const read = ids(await c.find(query, opts).toArray())
          const aggregate = ids(await c.aggregate([{ $match: query }], opts).toArray())
          const count = embedded
            ? await c.count(query, opts)
            : (await db.command({ count: name, query, ...opts })).n
          const paged = await c.countDocuments(query, { ...opts, skip: 1, limit: 7 })
          const distinct = (await c.distinct('_id', query, opts)).sort((a, b) => a - b)
          const update = await c.updateMany(query, { $set: { marked: true } }, opts)
          const changed = ids(await c.find({ marked: true }).toArray())
          await c.updateMany({ marked: true }, { $unset: { marked: 1 } })
          return { read, aggregate, count, paged, distinct, matched: update.matchedCount, changed }
        })
      }
    }
    for (const clause of [{ $ne: null }, { $in: [null, 2] }]) {
      await compare(name + ' delete ' + JSON.stringify(clause), async (db) => {
        const c = db.collection(name)
        const { deletedCount } = await c.deleteMany({ [path]: clause })
        return { deletedCount, remaining: ids(await c.find({}).toArray()) }
      })
    }
  }
}
function samples() {
  let seed = 137
  const n = () => {
    seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0
    return seed % 9
  }
  return Array.from({ length: 50 }, (_, i) => ({
    _id: i,
    tenant: i % 3,
    a: Array.from({ length: 1 + (n() % 4) }, () => ({ x: n(), y: n() })),
  }))
}
try {
  await verifyPositionalReadsAndWrites()
  const conditions = [
    null,
    0,
    1,
    2,
    { $gt: 3 },
    { $lte: 6 },
    { $gte: 2, $lt: 5 },
    { $gt: 6, $lt: 3 },
    { $in: [1, 3, 4] },
    { $in: [null, 2] },
    { $exists: false },
  ]
  const filters = conditions.flatMap((v) => [
    { 'a.x': v },
    { 'a.y': v },
    { 'a.x': 2, 'a.y': v },
    { 'a.x': { $in: [2, 3] }, 'a.y': v },
    { a: { $elemMatch: { x: 2, y: v } } },
    { $and: [{ 'a.x': 2 }, { 'a.y': v }] },
    { a: { $elemMatch: { x: v } } },
  ])
  const samples1 = samples().concat(
    [
      {},
      { a: [] },
      { a: null },
      { a: [{ x: 2 }, { y: 3 }] },
      {
        a: [
          { x: [1, 2], y: 3 },
          { x: 4, y: [2, 4] },
        ],
      },
      { a: [{ x: [], y: null }] },
      { a: [{}] },
      { a: [1, { x: 1, y: 4 }] },
    ].map((d, i) => ({ ...d, _id: 50 + i })),
  )
  await verify('correlated', { 'a.x': 1, 'a.y': -1 }, samples1, filters)
  await verify('sparse', { 'a.x': -1, 'a.y': 1 }, samples1, filters, { sparse: true })
  await verify(
    'partial',
    { 'a.x': 1, 'a.y': 1 },
    samples(),
    filters.slice(0, 12).flatMap((f) => [f, { ...f, tenant: 1 }]),
    { partialFilterExpression: { tenant: 1 } },
  )
  await verify(
    'nested',
    { 'outer.a.x': 1, 'outer.a.y': -1 },
    samples().map(({ _id, a }) => ({ _id, outer: [{ a: a.slice(0, 1) }, { a: a.slice(1) }] })),
    conditions.flatMap((v) => [
      { 'outer.a.x': 2, 'outer.a.y': v },
      { outer: { $elemMatch: { 'a.x': 2, 'a.y': v } } },
      { outer: { $elemMatch: { a: { $elemMatch: { x: 2, y: v } } } } },
    ]),
  )
  await verify(
    'position',
    { 'a.0.x': -1 },
    samples(),
    conditions.map((v) => ({ 'a.0.x': v })),
  )
  await verify(
    'scores',
    { n: -1 },
    [[1, 2, 3], [8, 4], [7, 3, 1], [7, 7, 7], [2], [], [null], [[2, 4]], 4, 8].map((n, _id) => ({
      _id,
      n,
    })),
    conditions.flatMap((v) => [
      { n: v },
      ...(typeof v === 'object' && v !== null ? [{ n: { $elemMatch: v } }] : []),
    ]),
  )
  for (const db of databases) {
    const c = db.collection('double_nested')
    await c.insertMany([
      { _id: 1, a: [[1, 2]] },
      { _id: 2, a: [[{ x: 1 }]] },
      { _id: 3, a: [1, 2] },
    ])
    await c.createIndex({ a: 1 })
    await c.createIndex({ 'a.x': 1 })
    const sorted = db.collection('ordered')
    await sorted.insertMany(
      Array.from({ length: 100 }, (_, i) => ({ _id: i, qty: (i * 17) % 47, tenant: i % 3 })),
    )
    await sorted.createIndex({ tenant: 1, qty: -1, _id: 1 }, { name: 'ordered' })
  }
  for (const filter of [
    { a: { $elemMatch: { $elemMatch: { $eq: 1 } } } },
    { a: { $elemMatch: { $elemMatch: { x: 1 } } } },
  ]) {
    for (const hint of [undefined, 'a_1', 'a.x_1', { $natural: 1 }]) {
      await compare('double nested ' + JSON.stringify({ filter, hint }), async (db) =>
        (
          await db.collection('double_nested').find(filter, { hint }).sort({ _id: 1 }).toArray()
        ).map((d) => d._id),
      )
    }
  }
  for (const filter of [
    {},
    { tenant: 1 },
    { tenant: 1, qty: { $gte: 10, $lt: 28 } },
    { tenant: { $in: [2, 0, 2] } },
    { tenant: { $in: [0, 2] }, qty: { $gt: 20 } },
  ]) {
    for (const sort of [
      { tenant: 1, qty: -1, _id: 1 },
      { tenant: -1, qty: 1, _id: -1 },
      { qty: 1, _id: -1 },
      { qty: -1, _id: 1 },
      { $natural: -1 },
    ]) {
      for (const hint of [undefined, 'ordered', { $natural: 1 }]) {
        await compare('order ' + JSON.stringify({ filter, sort, hint }), async (db) =>
          (
            await db
              .collection('ordered')
              .find(filter, { hint })
              .sort(sort)
              .skip(3)
              .limit(8)
              .toArray()
          ).map((d) => d._id),
        )
      }
    }
  }
  const conflicts = [
    [{ 'a.x': 1, 'a.y': 1 }, { a: [{ x: [1], y: [2] }] }],
    [{ 'a.x': 1, 'a.y': 1 }, { a: [{ x: [], y: [] }] }],
    [
      { 'a.x': 1, 'a.y': 1 },
      {
        a: [
          { x: [1], y: 2 },
          { x: 1, y: [2] },
        ],
      },
    ],
    [
      { 'a.x': 1, b: 1 },
      { a: [{ x: 1 }], b: [2] },
    ],
    [
      { 'a.0': 1, b: 1 },
      { a: [1], b: [2] },
    ],
    [{ 'a.0': 1 }, { a: [{ 0: 1 }, 2] }],
    [{ 'a.0': 1 }, { a: [1, { 0: 2 }] }],
    [{ 'a.1': 1 }, { a: [{ 1: 1 }] }],
    [{ 'a.0.x': 1, 'a.1.y': 1 }, { a: [{ x: [1, 2] }, { y: [3, 4] }] }],
  ]
  for (const [n, [keys, doc]] of conflicts.entries()) {
    for (const before of [true, false]) {
      await compare('build ' + n + ' ' + before, async (db) => {
        const c = db.collection('build' + n + before)
        if (before) await c.createIndex(keys)
        await c.insertOne(structuredClone(doc))
        if (!before) await c.createIndex(keys)
        return c.countDocuments()
      })
    }
  }
  for (const db of databases)
    await db
      .collection('unique_pairs')
      .createIndex({ 'a.x': 1, 'a.y': 1 }, { name: 'pair', unique: true })
  for (const [i, a] of [
    [
      { x: 1, y: 2 },
      { x: 2, y: 1 },
      { x: 1, y: 2 },
    ],
    [{ x: 1, y: 1 }],
    [{ x: 1, y: 2 }],
    [{ x: 2 }],
    [{ x: 2, y: null }],
    [{ y: 4 }],
    [{ x: null, y: 4 }],
    [],
    [{}, {}],
  ].entries()) {
    await compare(
      'unique ' + i,
      async (db) =>
        (await db.collection('unique_pairs').insertOne({ _id: i, a: structuredClone(a) }))
          .insertedId,
    )
  }
  await verify(
    'fixed_array',
    { 'a.0': 1 },
    [[[1, 2]], [1], [[2]], [[1]], [3]].map((a, _id) => ({ a, _id })),
    [
      { 'a.0': { $elemMatch: { $eq: 1 } } },
      { 'a.0': { $elemMatch: { $gt: 0, $lt: 2 } } },
      { 'a.0': 1 },
    ],
  )
  const english = { locale: 'en', strength: 2, numericOrdering: true }
  for (const db of databases) {
    const c = await db.createCollection('locale', { collation: english })
    await c.insertMany(
      [
        'Alice',
        'alice',
        'Álice',
        'bob',
        'Bob',
        'Agent2',
        'agent10',
        'AGENT1',
        'céline',
        'CELINE',
      ].map((name, _id) => ({ _id, name, items: [{ name }], tags: [name, name.toLowerCase()] })),
    )
    await c.createIndex({ name: 1, _id: 1 }, { name: 'localized' })
    await c.createIndex({ name: 1, _id: 1 }, { name: 'binary', collation: { locale: 'simple' } })
    await c.createIndex({ 'items.name': 1 }, { name: 'items' })
    await c.createIndex({ tags: 1 }, { name: 'tags' })
  }
  for (const collation of [
    undefined,
    { locale: 'simple' },
    english,
    { locale: 'en', strength: 1 },
  ]) {
    for (const query of [
      { name: 'ALICE' },
      { name: { $in: ['alice', 'Alice', 'Bob'] } },
      { name: { $gt: 'Agent2', $lte: 'bob' } },
      { name: { $gte: 'agent1', $lt: 'Alice' } },
      { 'items.name': 'ALICE' },
      { items: { $elemMatch: { name: 'ALICE' } } },
      { tags: 'BOB' },
      { items: [{ name: 'ALICE' }] },
      {},
    ]) {
      for (const hint of [undefined, 'binary', 'localized', { $natural: 1 }]) {
        await compare('collation ' + JSON.stringify({ query, collation, hint }), async (db) => {
          const rows = await db
            .collection('locale')
            .find(query, { collation, hint })
            .sort({ name: 1, _id: 1 })
            .toArray()
          return rows.map((x) => x._id)
        })
      }
    }
    await compare('group ' + JSON.stringify(collation), async (db) => {
      const groups = await db
        .collection('locale')
        .aggregate(
          [
            { $group: { _id: '$name', first: { $min: '$_id' }, n: { $sum: 1 } } },
            { $sort: { first: 1 } },
            { $project: { _id: 0 } },
          ],
          { collation },
        )
        .toArray()
      return groups.map((g) => [g.first, g.n])
    })
  }
  for (const db of databases) {
    const c = await db.createCollection('constraints', { collation: english })
    await c.createIndex({ name: 1 }, { name: 'uniqueName', unique: true, hidden: true })
    await c.insertOne({ _id: 'First', name: 'Ada' })
  }
  for (const [label, task] of [
    ['hidden unique', async (c) => (await c.insertOne({ _id: 'Second', name: 'ada' })).insertedId],
    ['collated id', async (c) => (await c.insertOne({ _id: 'FIRST', name: 'Ben' })).insertedId],
    ['hidden hint', async (c) => c.find({ name: 'Ada' }).hint('uniqueName').toArray()],
    ['same name different key', (c) => c.createIndex({ x: 1 }, { name: 'uniqueName' })],
    [
      'different name same index',
      (c) => c.createIndex({ name: 1 }, { name: 'second', unique: true }),
    ],
    [
      'invalid partial',
      (c) => c.createIndex({ partial: 1 }, { partialFilterExpression: { x: { $ne: 1 } } }),
    ],
    ['invalid locale', (c) => c.createIndex({ n: 1 }, { collation: { locale: 'unknown' } })],
    [
      'invalid strength',
      (c) => c.createIndex({ n: 1 }, { collation: { locale: 'en', strength: 8 } }),
    ],
    ['extra id option', (c) => c.createIndex({ _id: 1 }, { unique: true })],
    ['invalid id direction', (c) => c.createIndex({ _id: -1 })],
  ])
    await compare(label, async (db) => task(db.collection('constraints')))
  for (const index of [
    { name: 'uniqueName', hidden: false },
    { keyPattern: { name: 1 }, hidden: true },
    { name: '_id_', hidden: true },
    { name: 'absent', hidden: true },
  ]) {
    await compare('hide ' + JSON.stringify(index), async (db, embedded) => {
      const res = embedded
        ? await db.modifyCollection('constraints', { index })
        : await db.command({ collMod: 'constraints', index })
      return [res.hidden_old, res.hidden_new]
    })
  }
  for (const db of databases) {
    const c = db.collection('branches')
    await c.insertMany(
      samples().map(({ _id, tenant, a }) => ({
        _id,
        tenant,
        a,
        n: _id % 10,
        enabled: _id % 2 === 0,
      })),
    )
    await c.createIndex({ 'a.x': 1 })
    await c.createIndex({ 'a.y': -1 }, { partialFilterExpression: { tenant: { $gte: 1 } } })
    await c.createIndex({ n: 1 }, { partialFilterExpression: { enabled: true } })
  }
  for (const x of conditions)
    for (const query of [
      { $or: [{ 'a.x': x }, { 'a.y': 3, tenant: 2 }] },
      { tenant: { $gt: 1 }, $or: [{ 'a.x': 2 }, { 'a.y': x }] },
      { $and: [{ enabled: true }, { $or: [{ n: x }, { 'a.x': { $in: [2, 3] } }] }] },
      {
        $or: [
          { n: x, enabled: true },
          { $or: [{ 'a.x': x }, { 'a.y': x, tenant: { $in: [1, 2] } }] },
        ],
      },
      { $and: [{ $or: [{ 'a.x': x }, { 'a.x': 4 }] }, { $or: [{ n: 3 }, { 'a.y': 2 }] }] },
      { $or: [{ 'a.x': x }, { n: 1 }] },
    ]) {
      for (const sort of [{ _id: 1 }, { n: -1, _id: 1 }]) {
        await compare('union ' + JSON.stringify({ query, sort }), async (db) =>
          (await db.collection('branches').find(query).sort(sort).skip(1).limit(12).toArray()).map(
            (d) => d._id,
          ),
        )
      }
    }
  const words = [
    'A B',
    'AB',
    'A-B',
    'A.B',
    'A\tB',
    'a b',
    'àb',
    'ab',
    'ＡＢ',
    'à',
    'a\u0300',
    'aa',
    'âa',
    'aâ',
    'áa',
    'aá',
    'cote',
    'coté',
    'côte',
    'côté',
    'file2',
    'file02',
    'file10',
    'ä',
    'ae',
    'az',
    'a',
    'A',
  ]
  for (const db of databases)
    await db.collection('words').insertMany(words.map((word, _id) => ({ word, _id })))
  for (const options of [
    {},
    { locale: 'en_US' },
    { locale: 'de@collation=phonebook', strength: 1 },
    { strength: 1, caseLevel: true },
    { strength: 2 },
    { strength: 3, caseFirst: 'upper' },
    { strength: 2, normalization: true },
    { strength: 4, alternate: 'shifted' },
    { strength: 5, alternate: 'shifted' },
    { alternate: 'shifted', maxVariable: 'space' },
    { alternate: 'shifted', maxVariable: 'punct' },
    { backwards: true },
    { backwards: false },
    { locale: 'fr_CA' },
    { locale: 'fr_CA', backwards: false },
    { strength: 5, numericOrdering: true },
  ]) {
    const collation = { locale: 'en', ...options }
    for (const filter of [
      {},
      { word: 'AB' },
      { word: 'a' },
      { word: 'file2' },
      { word: { $gt: 'côté' } },
      { word: { $gte: 'aâ', $lt: 'côte' } },
    ]) {
      await compare('words ' + JSON.stringify({ collation, filter }), async (db) =>
        (
          await db
            .collection('words')
            .find(filter, { collation })
            .sort({ word: 1, _id: 1 })
            .toArray()
        ).map((d) => d._id),
      )
    }
  }
  for (const options of [
    { locale: 'en-UK' },
    { locale: 'de_DE' },
    { locale: 'EN' },
    { locale: '' },
    { locale: 1 },
    { strength: '2' },
    { version: '1.0' },
    { version: 5 },
    { caseFirst: 'bad' },
    { caseFirst: false },
    { backwards: 1 },
    { alternate: 1 },
    { maxVariable: 'bad' },
    { foo: true },
  ]) {
    const collation = { locale: 'en', ...options }
    await compare('invalid collation ' + JSON.stringify(collation), async (db) =>
      (await db.collection('words').find({ word: 'AB' }, { collation }).toArray()).map(
        (d) => d._id,
      ),
    )
  }
  console.log({ passed, failed })
  if (failed) process.exitCode = 1
} finally {
  await driver.close()
  await server.close()
  await local.close()
  await oracle.close()
}
