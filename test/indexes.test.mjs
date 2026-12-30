import assert from 'node:assert/strict'
import { test } from 'node:test'
import { TreeMap } from '../dist/storage/tree.js'
import { MongoDB } from '../dist/index.js'

function random(seed) {
  return (n) => {
    seed = (Math.imul(1664525, seed) + 1013904223) >>> 0
    return Math.floor((seed / 4294967296) * n)
  }
}
test('persistent tree mutations, range scans, and old roots agree with an independent Map', () => {
  const rand = random(123)
  const tree = new TreeMap((a, b) => a - b)
  const model = new Map(),
    snapshots = []
  for (let i = 0; i < 12000; i++) {
    const k = rand(1000)
    if (rand(3) === 0) {
      tree.delete(k)
      model.delete(k)
    } else {
      tree.set(k, i)
      model.set(k, i)
    }
    assert.equal(tree.size, model.size)
    if (i % 300 === 0) {
      const sorted = [...model].sort(([a], [b]) => a - b)
      snapshots.push([tree.fork(), sorted])
      const lower = rand(900),
        upper = lower + rand(100)
      const range = tree.range((x) => (x < lower ? -1 : x >= upper ? 1 : 0))
      assert.deepEqual(
        [...range],
        sorted.filter(([x]) => x >= lower && x < upper),
      )
    }
  }
  for (const [snapshot, expected] of snapshots) assert.deepEqual([...snapshot], expected)
})
test('indexed reads agree with full scans after inserts, updates and deletions', async () => {
  const rand = random(7824)
  const db = MongoDB.memory()
  const indexed = db.collection('indexed'),
    scan = db.collection('scan')
  await indexed.createIndex({ tenant: 1, n: -1 })
  await indexed.createIndex({ tags: 1 })
  await indexed.createIndex({ nested: 1 }, { sparse: true })
  const data = Array.from({ length: 300 }, (_, i) => ({
    _id: i,
    tenant: rand(5),
    n: rand(20),
    tags: [rand(7), rand(7)],
    ...(i % 3 ? { nested: i % 2 ? null : i } : {}),
  }))
  for (const c of [indexed, scan]) await c.insertMany(data)
  for (let round = 0; round < 60; round++) {
    const id = rand(300),
      n = rand(20),
      tenant = rand(5)
    for (const c of [indexed, scan]) {
      if (round % 5 === 0) await c.deleteOne({ _id: id })
      else
        await c.updateOne(
          { _id: id },
          { $set: { n, tenant, tags: [n % 7, (n + 1) % 7] } },
          { upsert: true },
        )
    }
    for (const filter of [
      { tenant, n },
      { tenant, n: { $gte: n, $lt: n + 4 } },
      { tags: { $gt: 4, $lt: 3 } },
      { nested: null },
      { tenant },
      { tags: n % 7 },
    ]) {
      const read = (c) => c.find(filter).sort({ _id: 1 }).project({ _id: 1 }).toArray()
      assert.deepEqual(await read(indexed), await read(scan))
    }
  }
  assert.equal((await indexed.find({ tenant: 2, n: { $gte: 10 } }).explain()).stage, 'IXSCAN')
})
test('one transaction can delete and rebuild an index without changing a concurrent snapshot', async () => {
  const db = MongoDB.memory()
  const c = db.collection('items')
  await c.createIndex({ v: 1 })
  await c.insertMany(Array.from({ length: 120 }, (_, i) => ({ _id: i, v: i % 3 })))
  await db.transaction(async (tx) => {
    const staged = tx.collection('items')
    await staged.deleteMany({ v: 1 })
    assert.equal(await c.countDocuments({ v: 1 }), 40)
    await staged.dropIndex('v_1')
    await staged.createIndex({ v: -1 })
    assert.equal((await c.find({ v: 0 }).explain()).indexName, 'v_1')
  })
  assert.equal((await c.find({ v: 0 }).explain()).indexName, 'v_-1')
  assert.equal(await c.countDocuments(), 80)
})

test('shared arrays generate correlated compound keys and preserve cross-element matches', async () => {
  const db = MongoDB.memory()
  const c = db.collection('orders')
  const key = { 'items.sku': 1, 'items.qty': -1 }
  await c.createIndex(key, { name: 'line' })
  await c.insertMany([
    {
      _id: 1,
      items: [
        { sku: 'a', qty: 4 },
        { sku: 'b', qty: 100 },
      ],
    },
    { _id: 2, items: [{ sku: 'a', qty: 5 }] },
    {
      _id: 3,
      items: [
        { sku: 'a', qty: 4 },
        { sku: 'a', qty: 7 },
      ],
    },
    { _id: 4, items: [{ sku: 'a', qty: 6 }] },
  ])
  const cross = { 'items.sku': 'a', 'items.qty': 100 }
  const correlated = { items: { $elemMatch: { sku: 'a', qty: 100 } } }
  assert.deepEqual(
    (await c.find(cross).toArray()).map((x) => x._id),
    [1],
  )
  assert.deepEqual(await c.find(correlated).toArray(), [])
  assert.equal((await c.find(cross).explain()).totalDocsExamined, 4)
  const plan = await c.find(correlated).explain('executionStats')
  assert.equal(plan.totalDocsExamined, 0)
  assert.equal(plan.isMultiKey, true)
  assert.deepEqual(plan.multiKeyPaths, { 'items.sku': ['items'], 'items.qty': ['items'] })
  plan.multiKeyPaths['items.sku'].push('mutated')
  assert.deepEqual((await c.find(cross).explain('executionStats')).multiKeyPaths['items.sku'], [
    'items',
  ])
  for (const rows of [
    await c.find().sort(key).toArray(),
    await c.find({}, { hint: 'line' }).toArray(),
    await c.aggregate([{ $sort: key }]).toArray(),
  ])
    assert.deepEqual(
      rows.map((x) => x._id),
      [3, 4, 2, 1],
    )
  const info = await db.listCollections({ name: 'orders' }).next()
  assert.deepEqual(await c.validate(), {
    ns: 'test.orders',
    uuid: info.info.uuid,
    valid: true,
    repaired: false,
    warnings: [],
    nInvalidDocuments: 0,
    nNonCompliantDocuments: 0,
    extraIndexEntries: [],
    missingIndexEntries: [],
    corruptRecords: [],
    indexDetails: { _id_: { valid: true }, line: { valid: true } },
    nrecords: 4,
    nIndexes: 2,
    keysPerIndex: { _id_: 4, line: 6 },
    errors: [],
  })
  await db.close()
})

test('unique multikey validation pairs siblings, deduplicates keys, and restores prior state on errors', async () => {
  const db = MongoDB.memory()
  const c = db.collection('users')
  await c.createIndex({ 'a.x': 1, 'a.y': 1 }, { unique: true, name: 'pairs' })
  await c.insertOne({
    _id: 1,
    a: [
      { x: 1, y: 2 },
      { x: 2, y: 1 },
      { x: 1, y: 2 },
    ],
  })
  await c.insertOne({ _id: 2, a: [{ x: 1, y: 1 }] })
  await assert.rejects(c.updateOne({ _id: 2 }, { $set: { a: [{ x: 2, y: 1 }] } }), (error) => {
    assert.equal(error.code, 11000)
    assert.deepEqual(error.details.keyValue, { 'a.x': 2, 'a.y': 1 })
    return true
  })
  assert.deepEqual((await c.findOne({ _id: 2 })).a, [{ x: 1, y: 1 }])
  assert.equal((await c.validate()).keysPerIndex.pairs, 3)
  await c.deleteOne({ _id: 1 })
  await c.insertOne({
    _id: 3,
    a: [
      { x: [1, 2], y: 3 },
      { x: 3, y: [1, 2] },
    ],
  })
  const before = await c.validate()
  assert.equal(before.keysPerIndex.pairs, 5)
  await assert.rejects(c.insertOne({ _id: 4, a: [{ x: [1], y: [2] }] }), { code: 171 })
  await assert.rejects(c.insertOne({ _id: 4, a: [{ x: [], y: [] }] }), { code: 171 })
  assert.deepEqual(await c.validate(), before)
  assert.deepEqual((await c.find({}, { hint: 'pairs' }).explain('executionStats')).multiKeyPaths, {
    'a.x': ['a', 'a.x'],
    'a.y': ['a', 'a.y'],
  })
  const parallel = db.collection('parallel')
  await parallel.insertOne({ a: [{ x: 1 }], b: [1] })
  await assert.rejects(parallel.createIndex({ 'a.x': 1, b: 1 }), { code: 171 })
  await assert.rejects(parallel.find().sort({ 'a.x': 1, b: 1 }).toArray(), { code: 171 })
  assert.equal((await parallel.indexes()).length, 1)
  await db.close()
})

test('only shared elemMatch scopes can intersect multikey bounds', async () => {
  const db = MongoDB.memory()
  const c = db.collection('nested')
  await c.createIndex({ 'a.b.x': 1, 'a.b.y': -1 })
  await c.insertMany([
    {
      _id: 1,
      a: [
        {
          b: [
            { x: 1, y: 2 },
            { x: 2, y: 1 },
          ],
        },
      ],
    },
    { _id: 2, a: [{ b: [{ x: 1, y: 1 }] }] },
    { _id: 3, a: [{ b: [{ x: 1, y: 2 }] }, { b: [{ x: 2, y: 1 }] }] },
  ])
  const cases = [
    [{ 'a.b.x': 1, 'a.b.y': 1 }, [1, 2, 3], 3],
    [{ a: { $elemMatch: { 'b.x': 1, 'b.y': 1 } } }, [1, 2], 3],
    [{ a: { $elemMatch: { b: { $elemMatch: { x: 1, y: 1 } } } } }, [2], 3],
    [{ 'a.b': { $elemMatch: { x: 1, y: 1 } } }, [2], 1],
    [{ 'a.b': { $all: [{ $elemMatch: { x: 1, y: 1 } }] } }, [2], 1],
    [{ 'a.b': { $all: [{ $elemMatch: { x: 1 } }, { $elemMatch: { y: 1 } }] } }, [1, 2, 3], 3],
    [
      { $and: [{ a: { $elemMatch: { 'b.x': 1 } } }, { a: { $elemMatch: { 'b.y': 1 } } }] },
      [1, 2, 3],
      3,
    ],
  ]
  for (const [query, ids, examined] of cases) {
    const ordered = c.find(query).sort({ _id: 1 })
    const automatic = await ordered.explain()
    assert.equal(automatic.indexName, '_id_')
    assert.equal(automatic.totalDocsExamined, 3)
    assert.deepEqual(
      (await ordered.toArray()).map((r) => r._id),
      ids,
    )
    // Isolate multikey bound intersection from the ordered _id candidate.
    const cursor = c.find(query, { hint: { 'a.b.x': 1, 'a.b.y': -1 } }).sort({ _id: 1 })
    const plan = await cursor.explain()
    assert.equal(plan.stage, 'IXSCAN')
    assert.equal(plan.totalDocsExamined, examined)
    assert.deepEqual(
      (await cursor.toArray()).map((r) => r._id),
      ids,
    )
  }
  const other = db.collection('scores')
  await other.createIndex({ n: -1 })
  await other.insertMany([
    { _id: 1, n: [1, 8] },
    { _id: 2, n: [5] },
    { _id: 3, n: [[5]] },
  ])
  assert.deepEqual(
    (await other.find({ n: { $gt: 7, $lt: 2 } }).toArray()).map((r) => r._id),
    [1],
  )
  const within = other.find({ n: { $elemMatch: { $gte: 4, $lt: 6 } } })
  assert.equal((await within.explain()).totalDocsExamined, 1)
  assert.deepEqual(
    (await within.toArray()).map((r) => r._id),
    [2],
  )
  await db.close()
})

test('positional components, sparse array branches and numeric ambiguity', async () => {
  const db = MongoDB.memory(),
    c = db.collection('docs')
  await c.createIndex({ 'a.0': 1 }, { name: 'position' })
  await c.insertMany([
    { _id: 1, a: [[1, 2], 3] },
    { _id: 2, a: [1, 2] },
    { _id: 3, a: [{ x: 1 }] },
  ])
  await assert.rejects(c.insertOne({ _id: 4, a: [{ x: 1 }, { 0: 2 }] }), { code: 16746 })
  for (const hint of [{ $natural: 1 }, 'position'])
    assert.deepEqual(
      (await c.find({ 'a.0': 1 }, { hint }).toArray()).map((d) => d._id),
      [2],
    )
  assert.equal((await c.find({}, { hint: 'position' }).explain('executionStats')).isMultiKey, false)
  const sparse = db.collection('sparse')
  await sparse.createIndex({ 'a.x': 1, 'a.y': 1 }, { sparse: true, name: 'pairs' })
  await sparse.insertMany([
    { _id: 1, a: [{}, 1, { x: 1 }] },
    { _id: 2, a: [] },
    { _id: 3, a: [{ y: null }] },
    { _id: 4, a: [{ x: [] }] },
    { _id: 5, a: 1 },
  ])
  assert.equal((await sparse.validate()).keysPerIndex.pairs, 3)
  assert.equal((await sparse.find({ 'a.x': null }).explain()).stage, 'COLLSCAN')
  assert.deepEqual(
    (await sparse.find({}, { hint: 'pairs' }).sort({ _id: 1 }).toArray()).map((r) => r._id),
    [1, 3, 4],
  )
  await db.close()
})

test('persistent multikey paths survive deletes, aborted branches and restarts', async () => {
  let file
  const storage = {
    async load() {
      return file
    },
    async save(data) {
      file = data
    },
  }
  const db = await MongoDB.open({ storage }),
    c = db.collection('docs')
  await c.createIndex({ 'a.x': 1, 'a.y': 1 }, { name: 'pairs' })
  await c.insertOne({ _id: 1, a: { x: 1, y: 1 } })
  const tx = await db.beginTransaction()
  await tx.db.collection('docs').insertOne({ _id: 2, a: [{ x: 1, y: 2 }] })
  const plan = (c) => c.find({}, { hint: 'pairs' }).explain('executionStats')
  assert.equal((await plan(tx.db.collection('docs'))).isMultiKey, true)
  assert.equal((await plan(c)).isMultiKey, false)
  await tx.abort()
  assert.equal((await plan(c)).isMultiKey, false)
  await c.insertOne({ _id: 2, a: [{ x: 1, y: 2 }] })
  await c.deleteOne({ _id: 2 })
  await db.close()
  const reopened = await MongoDB.open({ storage })
  const copy = reopened.collection('docs')
  assert.equal((await plan(copy)).isMultiKey, true)
  assert((await copy.validate()).valid)
  await copy.dropIndex('pairs')
  await copy.createIndex({ 'a.x': 1, 'a.y': 1 }, { name: 'pairs' })
  assert.equal((await plan(copy)).isMultiKey, false)
  await reopened.close()
})

test('nested arrays at a single path remain values in index keys', async () => {
  const c = MongoDB.memory().collection('docs')
  await c.insertMany([
    { _id: 1, a: [[1, 2]] },
    { _id: 2, a: [[{ x: 1 }]] },
    { _id: 3, a: [1, 2] },
  ])
  await c.createIndex({ a: 1 })
  await c.createIndex({ 'a.x': 1 })
  await c.createIndex({ 'a.0': 1 })
  const rows = await c
    .find({ 'a.0': { $elemMatch: { $eq: 1 } } })
    .hint('a.0_1')
    .toArray()
  assert.deepEqual(
    rows.map((row) => row._id),
    [1],
  )
  for (const hint of ['a_1', 'a.x_1', { $natural: 1 }]) {
    for (const [arg, id] of [
      [{ $eq: 1 }, 1],
      [{ x: 1 }, 2],
    ]) {
      const filter = { a: { $elemMatch: { $elemMatch: arg } } }
      assert.deepEqual(
        (await c.find(filter).hint(hint).toArray()).map((r) => r._id),
        [id],
      )
    }
  }
})

test('ordered compound scans stop after skip and limit in both directions', async () => {
  const c = MongoDB.memory().collection('docs')
  await c.insertMany(Array.from({ length: 200 }, (_, i) => ({ _id: i, tenant: i % 2, score: i })))
  await c.createIndex({ tenant: 1, score: -1 }, { name: 'scores' })
  const filter = { tenant: 1, score: { $gte: 40, $lt: 100 } }
  for (const dir of [-1, 1]) {
    const cursor = c.find(filter).sort('score', dir).skip(4).limit(3)
    const plan = await cursor.explain('executionStats')
    assert.equal(plan.indexName, 'scores')
    assert.equal(plan.direction, dir === 1 ? 'backward' : 'forward')
    assert.equal(plan.inMemorySort, false)
    assert.equal(plan.skipBeforeFetch, true)
    assert.equal(plan.totalDocsExamined, 3)
    assert.equal(plan.totalKeysExamined, 7)
    assert.deepEqual(
      (await cursor.toArray()).map((x) => x.score),
      dir === 1 ? [49, 51, 53] : [91, 89, 87],
    )
  }
  const rows = await c
    .find({ tenant: { $in: [1, 0, 1] } })
    .sort({ tenant: -1, score: 1 })
    .limit(3)
    .toArray()
  assert.deepEqual(
    rows.map((r) => r.score),
    [1, 3, 5],
  )
  assert.deepEqual(
    (await c.find({}).sort({ $natural: -1 }).limit(2).toArray()).map((d) => d._id),
    [199, 198],
  )
  await assert.rejects(c.find({}).sort({ $natural: -1 }).hint({ $natural: 1 }).toArray(), {
    code: 2,
  })
  assert.equal(
    (
      await c
        .find({ score: { $gt: 40 } })
        .sort({ score: 1 })
        .hint('scores')
        .explain('executionStats')
    ).inMemorySort,
    true,
  )
})

test('multikey sorts consider every element even when a range matches just one', async () => {
  const c = MongoDB.memory().collection('data')
  await c.insertMany([
    { _id: 1, v: [1, 9] },
    { _id: 2, v: [2, 6] },
    { _id: 3, v: [3, 5] },
  ])
  await c.createIndex({ v: 1 })
  const cursor = c
    .find({ v: { $gte: 5 } })
    .hint('v_1')
    .sort('v', 1)
    .limit(1)
  assert.equal((await cursor.explain('executionStats')).inMemorySort, true)
  assert.equal((await cursor.next())._id, 1)
  assert.equal((await c.find().sort({ v: -1 }).explain('executionStats')).inMemorySort, false)
  assert.deepEqual(
    (await c.find().sort({ v: -1 }).toArray()).map((d) => d._id),
    [1, 2, 3],
  )
})

test('partial and sparse plans must prove that matching rows are represented', async () => {
  const c = MongoDB.memory().collection('items')
  await c.insertMany([
    { _id: 1, k: 1, a: [] },
    { _id: 2, k: 1, a: [{ x: 1 }, {}] },
    { _id: 3, k: 1, a: [{ x: 2 }] },
  ])
  await c.createIndex(
    { k: 1 },
    { name: 'present', partialFilterExpression: { 'a.x': { $exists: true } } },
  )
  const filter = { k: 1, 'a.x': { $ne: null } }
  assert.equal((await c.find(filter).explain()).stage, 'COLLSCAN')
  assert.deepEqual(
    (await c.find(filter).toArray()).map((d) => d._id),
    [1, 3],
  )
  assert.equal((await c.find({ k: 1, 'a.x': 1 }).explain()).indexName, 'present')
  await c.createIndex({ 'a.x': 1 }, { sparse: true })
  assert.deepEqual(
    (await c.find({ 'a.x': { $eq: null, $exists: true } }).toArray()).map((d) => d._id),
    [2],
  )
})

test('tree range counts and reverse traversal agree with exhaustive filters', () => {
  const tree = new TreeMap((a, b) => a - b)
  for (let i = 0; i < 501; i += 3) tree.set(i, i)
  for (let min = -1; min <= 501; min += 11) {
    const position = (k) => (k < min ? -1 : k >= min + 40 ? 1 : 0)
    const expected = [...tree].filter(([k]) => !position(k))
    assert.equal(tree.rangeSize(position), expected.length)
    assert.deepEqual([...tree.range(position, true)], expected.reverse())
  }
})

test('collection defaults, explicit binary collation and hidden unique indexes persist together', async () => {
  let file
  const storage = {
    async load() {
      return file
    },
    async save(bytes) {
      file = bytes
    },
  }
  const db = await MongoDB.open({ storage })
  const collation = { locale: 'en', strength: 2, numericOrdering: true }
  const c = await db.createCollection('people', { collation })
  await c.createIndex({ name: 1 }, { name: 'locale', unique: true, hidden: true })
  await c.createIndex({ name: 1 }, { name: 'binary', collation: { locale: 'simple' } })
  await c.insertMany([
    { _id: 'First', name: 'Agent10', tags: ['Ada', 'ada'] },
    { _id: 'Second', name: 'agent2', tags: ['ADA'] },
  ])
  await assert.rejects(c.insertOne({ _id: 'FIRST', name: 'Other' }), { code: 11000 })
  await assert.rejects(c.insertOne({ _id: 'New', name: 'AGENT2' }), { code: 11000 })
  await assert.rejects(c.find({}).hint('locale').toArray(), { code: 2 })
  assert.equal((await c.find({ name: 'agent2' }).explain()).stage, 'COLLSCAN')
  const tx = await db.beginTransaction()
  await tx.db.modifyCollection('people', { index: { name: 'locale', hidden: false } })
  assert.equal(
    (await tx.db.collection('people').find({ name: 'AGENT2' }).explain()).indexName,
    'locale',
  )
  assert.equal((await c.indexes()).find((x) => x.name === 'locale').hidden, true)
  await tx.abort()
  await db.close()
  const reopened = await MongoDB.open({ storage })
  const people = reopened.collection('people')
  assert.equal((await people.findOne({ name: 'AGENT2' }))._id, 'Second')
  assert.equal(await people.find({ name: 'AGENT2' }).collation({ locale: 'simple' }).next(), null)
  await assert.rejects(people.find().hint('locale').toArray(), { code: 2 })
  assert.deepEqual(
    await reopened.modifyCollection('people', { index: { name: 'locale', hidden: false } }),
    { ok: 1, hidden_old: true, hidden_new: false },
  )
  assert.equal((await people.find({ name: 'AGENT2' }).explain()).indexName, 'locale')
  assert.deepEqual(
    (await people.find().sort({ name: 1 }).toArray()).map((x) => x.name),
    ['agent2', 'Agent10'],
  )
  assert.deepEqual(await people.distinct('tags'), ['Ada'])
  await people.updateOne({ _id: 'FIRST' }, { $addToSet: { tags: 'aDa' } })
  assert.deepEqual((await people.findOne({ _id: 'first' })).tags, ['Ada', 'ada'])
  const grouped = await people
    .aggregate([
      { $unwind: '$tags' },
      { $group: { _id: '$tags', n: { $sum: 1 }, names: { $addToSet: '$tags' } } },
    ])
    .toArray()
  assert.deepEqual(grouped, [{ _id: 'Ada', n: 3, names: ['Ada'] }])
  await assert.rejects(people.dropIndex({ name: 1 }), { code: 181 })
  await people.dropIndex('binary')
  await people.dropIndex({ name: 1 })
  assert.equal((await people.indexes()).length, 1)
  await reopened.close()
})

test('aggregation plans consume leading bounds and explain never executes output stages', async () => {
  const db = MongoDB.memory(),
    c = db.collection('items')
  await c.insertMany(Array.from({ length: 100 }, (_, i) => ({ _id: i, tenant: i % 3, n: i })))
  await c.createIndex({ tenant: 1, n: -1 }, { name: 'byTenant' })
  const stages = [
    { $match: { tenant: 2 } },
    { $sort: { n: 1 } },
    { $skip: 2 },
    { $limit: 4 },
    { $project: { n: 1, _id: 0 } },
  ]
  const cursor = c.aggregate(stages)
  const plan = await cursor.explain('executionStats')
  assert.equal(plan.indexName, 'byTenant')
  assert.equal(plan.direction, 'backward')
  assert.equal(plan.covered, true)
  assert.equal(plan.totalKeysExamined, 6)
  assert.equal(plan.totalDocsExamined, 0)
  assert.deepEqual(await cursor.toArray(), [{ n: 8 }, { n: 11 }, { n: 14 }, { n: 17 }])
  await assert.rejects(c.aggregate(stages).hint('missing').toArray(), { code: 2 })
  const output = db.collection('output')
  await output.insertOne({ _id: 999 })
  const stream = output.watch()
  for (const write of [{ $out: 'output' }, { $merge: 'output' }]) {
    await c.aggregate([...stages, write]).explain()
    assert.deepEqual(await output.find().toArray(), [{ _id: 999 }])
    assert.equal(await stream.tryNext(), null)
  }
  const writer = c.aggregate([...stages, { $out: 'output' }])
  await writer.explain()
  await writer.toArray()
  assert.equal(await output.countDocuments(), 4)
  await db.close()
})

test('partial range, membership and collation predicates retain every matching record', async () => {
  const db = MongoDB.memory()
  const c = await db.createCollection('partial', { collation: { locale: 'en', strength: 2 } })
  await c.insertMany(
    [{}, { n: null }, { n: 1 }, { n: 2 }, { n: 3 }, { n: [0, 5] }, { n: '2' }, { n: [2, 3] }].map(
      (doc, _id) => ({ ...doc, _id, k: 1, state: _id % 2 ? 'Paid' : 'New' }),
    ),
  )
  await c.createIndex(
    { k: 1 },
    {
      name: 'eligible',
      partialFilterExpression: { n: { $gt: 1, $lte: 4 }, state: { $in: ['PAID', 'NEW'] } },
    },
  )
  for (const [n, eligible] of [
    [2, true],
    [{ $in: [2, 3] }, true],
    [{ $gte: 2, $lt: 5 }, false],
    [{ $gt: 1, $lt: 4 }, true],
    [{ $gt: 1 }, false],
    [{ $gte: 1, $lte: 4 }, false],
    [{ $in: [2, 3, null] }, false],
    ['2', false],
  ]) {
    const filter = { k: 1, n, state: 'paid' }
    assert.equal((await c.find(filter).explain()).indexName, eligible ? 'eligible' : undefined)
    assert.deepEqual(
      await c.find(filter).toArray(),
      await c.find(filter).hint({ $natural: 1 }).toArray(),
    )
  }
  await db.close()
})

test('union plans deduplicate multikey and overlapping queries before limits and writes', async () => {
  const c = MongoDB.memory().collection('u')
  await c.insertMany(
    Array.from({ length: 100 }, (_, i) => ({
      _id: i,
      x: [i, i + 1],
      y: i % 10,
      active: i % 2 === 0,
    })),
  )
  await c.createIndex({ x: 1 })
  await c.createIndex({ y: 1 }, { partialFilterExpression: { active: true } })
  const filter = { active: true, $or: [{ x: { $in: [0, 1, 2] } }, { y: 0 }] }
  const plan = await c.find(filter).explain('executionStats')
  assert.equal(plan.stage, 'OR')
  assert.deepEqual(
    plan.inputStages.map((s) => s.indexName),
    ['x_1', 'y_1'],
  )
  assert.equal(plan.totalKeysExamined, 16)
  assert.equal(plan.totalDocsExamined, 12)
  assert.equal(plan.nReturned, 11)
  assert.equal((await c.find(filter).limit(1).explain('executionStats')).totalKeysExamined, 1)
  for (const query of [
    filter,
    { $and: [{ active: true }, { $or: [{ x: 0 }, { y: 0 }] }] },
    { $or: [{ x: 3 }, { $or: [{ x: 4 }, { active: true, y: 2 }] }] },
    { $and: [{ $or: [{ x: 1 }, { x: 3 }] }, { $or: [{ x: 2 }, { x: 4 }] }] },
  ]) {
    const expected = await c
      .find(query)
      .hint({ $natural: 1 })
      .sort({ _id: -1 })
      .skip(1)
      .limit(4)
      .toArray()
    assert.deepEqual(await c.find(query).sort({ _id: -1 }).skip(1).limit(4).toArray(), expected)
    assert.deepEqual(
      await c
        .aggregate([{ $match: query }, { $sort: { _id: -1 } }, { $skip: 1 }, { $limit: 4 }])
        .toArray(),
      expected,
    )
  }
  assert.equal((await c.find({ $or: [{ x: 1 }, { y: 0 }] }).explain()).stage, 'COLLSCAN')
  assert.equal((await c.find(filter).hint('x_1').explain()).stage, 'IXSCAN')
  const points = await c
    .find({ $or: Array.from({ length: 65 }, (_, x) => ({ x })) })
    .explain('executionStats')
  assert.equal(points.stage, 'IXSCAN')
  assert.equal(points.indexName, 'x_1')
  assert.equal(points.totalKeysExamined, 130)
  assert.equal(points.totalDocsExamined, 65)
  assert.equal((await c.updateMany(filter, { $inc: { visits: 1 } })).modifiedCount, 11)
  assert.equal(await c.countDocuments({ visits: 1 }), 11)
  assert.equal((await c.deleteMany(filter)).deletedCount, 11)
  assert.equal((await c.validate()).valid, true)
})

test('locale strength, punctuation, accent direction and option validation govern indexed comparisons', async () => {
  const c = MongoDB.memory().collection('words')
  const words = [
    'cote',
    'coté',
    'côte',
    'côté',
    'AB',
    'A B',
    'A-B',
    'file2',
    'file02',
    'à',
    'a\u0300',
  ]
  await c.insertMany(words.map((word, _id) => ({ word, _id })))
  const checks = [
    [{ backwards: true }, { word: { $gte: 'cote', $lte: 'côté' } }, [0, 2, 1, 3]],
    [{ locale: 'fr_CA', backwards: false }, { word: { $gte: 'cote', $lte: 'côté' } }, [0, 1, 2, 3]],
    [{ alternate: 'shifted', maxVariable: 'space' }, { word: 'AB' }, [4, 5]],
    [{ alternate: 'shifted' }, { word: 'AB' }, [4, 5, 6]],
    [{ alternate: 'shifted', strength: 4 }, { word: 'AB' }, [4]],
    [{ strength: 5, numericOrdering: true }, { word: 'file2' }, [7]],
    [{ strength: 5, normalization: true }, { word: 'à' }, [9, 10]],
  ]
  for (const [i, [options, filter, expected]] of checks.entries()) {
    const collation = { locale: 'en', ...options }
    const name = 'words' + i
    await c.createIndex({ word: 1, _id: 1 }, { name, collation })
    const cursor = c.find(filter, { collation }).sort({ word: 1, _id: 1 })
    const plan = await cursor.explain('executionStats')
    assert.equal(plan.indexName, name)
    assert.equal(plan.inMemorySort, false)
    assert.deepEqual(
      (await cursor.toArray()).map((x) => x._id),
      expected,
    )
  }
  for (const [collation, code] of [
    [{ strength: 1 }, 40414],
    [{ locale: 'en', other: true }, 40415],
    [{ locale: 'en', strength: '2' }, 14],
    [{ locale: 'en', version: '1.0' }, 161],
    [{ locale: 'en', caseLevel: 1 }, 14],
    [{ locale: 'en', strength: 0 }, 2],
  ]) {
    await assert.rejects(c.find({}, { collation }).toArray(), { code })
  }
})
