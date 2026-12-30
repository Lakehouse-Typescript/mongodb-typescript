import assert from 'node:assert/strict'
import fs from 'node:fs'
import { test } from 'node:test'
import { MongoClient } from 'mongodb'
import { MongoDB, EmbeddedClient } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { sortedEntries } from '../dist/query/planning/sorter.js'
import { sortBudget } from '../dist/query/planning/sort-budget.js'
import { aggregationMemory } from '../dist/aggregation/aggregation-memory.js'

const name = 'internalQueryMaxBlockingSortMemoryUsageBytes',
  flag = 'allowDiskUseByDefault'
const order = { k: 1 }
const docs = (n) =>
  Array.from({ length: n }, (_, i) => ({ _id: i, k: n - i - 1, s: 'x'.repeat(100) }))
const ids = (rows) => rows.map((row) => row._id)
const rejected = (p) => assert.rejects(p, { code: 292 })
async function setup(t, sortBytes, allowDiskUseByDefault = false, n = 24) {
  const db = MongoDB.memory({ aggregationLimits: { sortBytes }, allowDiskUseByDefault })
  t.after(() => db.close())
  const c = db.collection('items')
  await c.insertMany(docs(n))
  return { db, c }
}

test('the retained page and merge reservation both count towards the blocking sort budget', async (t) => {
  const { c } = await setup(t, 458)
  const sorted = () => c.find().sort(order)
  assert.deepEqual(ids(await sorted().limit(2).toArray()), [23, 22])
  await rejected(sorted().skip(1).limit(2).toArray())
  await rejected(sorted().toArray())
  await rejected(c.aggregate([{ $sort: order }]).toArray())
  assert.equal((await sorted().limit(1).explain('executionStats')).sortStats.totalDataSizeSorted, 0)
  assert.equal(
    (await sorted().limit(2).explain('executionStats')).sortStats.totalDataSizeSorted,
    322,
  )
  assert.equal((await sorted().explain('executionStats')).totalDocsExamined, 3)
  assert.deepEqual(ids(await sorted().allowDiskUse().skip(1).limit(2).toArray()), [22, 21])
  const { c: all } = await setup(t, 4272)
  assert.equal((await all.find().sort(order).toArray()).length, 24)
  const { c: less } = await setup(t, 4271)
  await rejected(less.find().sort(order).toArray())
  await c.insertOne({ _id: 40, k: 99, s: 'x'.repeat(2000) })
  assert.deepEqual(ids(await sorted().limit(2).toArray()), [23, 22])
  await c.insertOne({ _id: 41, k: -1, s: 'x'.repeat(2000) })
  await rejected(sorted().limit(2).toArray())
  assert.equal((await sorted().limit(1).next())._id, 41)
})

test('multi-pass merges retain BSON metadata, collation and exact page order', async (t) => {
  const { c } = await setup(t, 0, true, 1031)
  const ordered = docs(1031).reverse()
  const stats = await c.find().sort(order).explain('executionStats')
  assert.ok(stats.sortStats.spills > 1031)
  assert.equal(stats.sortStats.usedDisk, true)
  assert.deepEqual(await c.find().sort(order).toArray(), ordered)
  const rows = await c
    .find()
    .showRecordId()
    .sort(order)
    .skip(17)
    .limit(13)
    .project({ k: 1, key: { $meta: 'sortKey' } })
    .toArray()
  assert.deepEqual(ids(rows), ids(ordered.slice(17, 30)))
  for (const row of rows) {
    assert.deepEqual(row.key, [row.k])
    assert.equal(row.$recordId.toNumber(), row._id + 1)
  }
  const numeric = await c
    .aggregate(
      [{ $set: { value: { $toString: '$k' } } }, { $sort: { value: -1 } }, { $limit: 11 }],
      { collation: { locale: 'en', numericOrdering: true } },
    )
    .toArray()
  assert.deepEqual(ids(numeric), ids(docs(11)))
  await rejected(c.find().sort(order).allowDiskUse(false).toArray())
  await c.createIndex(order)
  assert.deepEqual(await c.find().sort(order).allowDiskUse(false).toArray(), ordered)
  assert.equal((await c.find().sort(order).explain('executionStats')).sortStats, undefined)
})

test('nested stages, windows, transactions, views and index-key sorts inherit the query setting', async (t) => {
  const { db, c } = await setup(t, 200)
  const stages = [{ $set: { copy: '$k' } }, { $sort: { copy: 1 } }]
  const view = await db.createCollection('ordered', { viewOn: 'items', pipeline: stages })
  await rejected(view.find().toArray())
  assert.equal((await view.find().allowDiskUse().next())._id, 23)
  const win = {
    $setWindowFields: {
      partitionBy: { $mod: ['$k', 2] },
      sortBy: order,
      output: { n: { $documentNumber: {} } },
    },
  }
  for (const pipeline of [
    stages,
    [{ $facet: { branch: stages } }],
    [win],
    [{ $group: { _id: '$k' } }, { $sort: { _id: 1 } }],
  ]) {
    await rejected(c.aggregate(pipeline).toArray())
    assert.ok((await c.aggregate(pipeline).allowDiskUse().toArray()).length)
  }
  await db.transaction(async (tx) => {
    await rejected(tx.collection('items').find().sort(order).toArray())
    assert.equal((await tx.collection('items').find().sort(order).allowDiskUse().next())._id, 23)
  })
  await c.createIndex({ s: 1, k: 1 })
  const indexed = () => c.find().hint({ s: 1, k: 1 }).sort(order)
  await rejected(indexed().toArray())
  const p = await indexed().allowDiskUse().skip(2).limit(4).explain('executionStats')
  assert.equal(p.totalDocsExamined, 4)
  assert.equal(p.sortStats.type, 'default')
  assert.equal(p.sortStats.usedDisk, true)
})

test('driver defaults, opt-in, deferred batches and explain distinguish planning from execution', async (t) => {
  const owner = new EmbeddedClient({ aggregationLimits: { sortBytes: 400 } })
  const server = await startServer({ client: owner })
  const client = new MongoClient(server.uri, { serverSelectionTimeoutMS: 3000 })
  t.after(async () => {
    await client.close()
    await server.close()
    await owner.close()
  })
  const admin = client.db('admin'),
    db = client.db('sorting')
  const c = owner.db('sorting').collection('items')
  await c.insertMany(docs(24))
  const cmd = { find: 'items', sort: order }
  const query = (verbosity, opts = {}) => db.command({ explain: { ...cmd, ...opts }, verbosity })
  assert.equal((await admin.command({ setParameter: 1, [flag]: false })).was, true)
  await rejected(c.find().sort(order).toArray())
  await assert.rejects(db.command(cmd), {
    code: 292,
    codeName: 'QueryExceededMemoryLimitNoDiskUseAllowed',
  })
  const first = await db.command({ ...cmd, batchSize: 0 })
  assert.deepEqual(first.cursor.firstBatch, [])
  await rejected(db.command({ getMore: first.cursor.id, collection: 'items' }))
  const planned = await query('queryPlanner')
  assert.equal(planned.queryPlanner.winningPlan.memLimit, 400)
  assert.equal(planned.queryPlanner.winningPlan.usedDisk, undefined)
  assert.equal(planned.executionStats, undefined)
  const failed = (await query('executionStats')).executionStats
  assert.equal(failed.executionSuccess, false)
  assert.equal(failed.errorCode, 292)
  assert.equal(failed.totalDocsExamined, 2)
  assert.equal(failed.executionStages.failed, true)
  const ok = (await query('executionStats', { allowDiskUse: true })).executionStats
  assert.equal(ok.executionSuccess, true)
  assert.equal(ok.executionStages.totalDataSizeSorted, 3864)
  assert.equal(ok.executionStages.usedDisk, true)
  assert.equal(ok.executionStages.spilledDataStorageSize, 96)
  const residual = await db.command({
    explain: {
      aggregate: 'items',
      pipeline: [{ $set: { v: '$k' } }, { $sort: { v: 1 } }],
      cursor: {},
      allowDiskUse: true,
    },
    verbosity: 'executionStats',
  })
  assert.equal(residual.stages.at(-1).usedDisk, true)
  assert.equal(residual.stages.at(-1).nReturned, 24)
  await assert.rejects(admin.command({ setParameter: 1, [flag]: true, [name]: -1 }), { code: 2 })
  assert.equal((await admin.command({ getParameter: 1, [flag]: 1 }))[flag], false)
  await admin.command({ setParameter: 1, [name]: 4272 })
  assert.equal((await c.find().sort(order).toArray()).length, 24)
  await assert.rejects(db.command({ ...cmd, allowDiskUse: 1 }), { code: 14 })
})

test('temporary files hold only row ordinals and close on early return, write failure or input failure', (t) => {
  const dirs = [],
    writes = []
  const create = fs.mkdtempSync,
    write = fs.writeSync
  t.mock.method(fs, 'mkdtempSync', (...args) => {
    const dir = create(...args)
    dirs.push(dir)
    return dir
  })
  let fail = false
  t.mock.method(fs, 'writeSync', (fd, data, offset, length, pos) => {
    if (!(data instanceof Uint8Array) || typeof pos !== 'number')
      return write(fd, data, offset, length, pos)
    assert.equal(fs.fstatSync(fd).mode & 0o077, 0)
    if (fail) throw new Error('test write failure')
    writes.push(length)
    return write(fd, data, offset, length, pos)
  })
  const sorted = (input) =>
    sortedEntries(
      [input],
      (a, b) => a.k - b.k,
      Infinity,
      sortBudget({ [aggregationMemory]: { sortBytes: 0 } }, () => 100),
    )
  const it = sorted(docs(4))
  assert.equal(it.next().value.k, 0)
  assert.deepEqual(writes, [4, 4, 4, 4])
  it.return()
  function* broken() {
    yield* docs(3)
    throw new Error('test input failure')
  }
  assert.throws(() => Array.from(sorted(broken())), /test input failure/)
  fail = true
  assert.throws(() => Array.from(sorted(docs(4))), /test write failure/)
  assert.equal(dirs.length, 3)
  assert.ok(dirs.every((dir) => !fs.existsSync(dir)))
})

test('sort settings validate at the owner and command boundaries', async (t) => {
  for (const options of [
    { allowDiskUseByDefault: 'yes' },
    { aggregationLimits: { sortBytes: -1 } },
    { aggregationLimits: { sortBytes: 2147483648 } },
  ]) {
    assert.throws(() => MongoDB.memory(options))
    assert.throws(() => new EmbeddedClient(options))
    await assert.rejects(startServer(options))
  }
  const { db, c } = await setup(t, 0)
  await assert.rejects(startServer({ db, allowDiskUseByDefault: true }))
  await assert.rejects(c.find({}, { allowDiskUse: null }).toArray(), { code: 14 })
})

test('large runs merge across page boundaries, including short filesystem reads and writes', (t) => {
  const input = Array.from({ length: 15877 }, (_, i) => (i * 4723) % 15877)
  const compare = (a, b) => a - b
  const read = fs.readSync,
    write = fs.writeSync
  t.mock.method(fs, 'readSync', (fd, data, offset, n, pos) =>
    read(fd, data, offset, Math.min(n, 379), pos),
  )
  t.mock.method(fs, 'writeSync', (fd, data, offset, n, pos) =>
    write(fd, data, offset, Math.min(n, 541), pos),
  )
  const budget = sortBudget({ [aggregationMemory]: { sortBytes: 5200 } }, () => 1)
  const result = Array.from(sortedEntries([input], compare, Infinity, budget))
  assert.deepEqual(result, input.slice().sort(compare))
  assert.equal(budget.stats.spills, 4)
  assert.equal(budget.stats.spilledDataStorageSize, 4 * input.length)
})

test('planning a sort validates its pattern and leaves the input unread', async (t) => {
  const { c } = await setup(t, 0, true)
  const plan = await c.find().sort(order).explain('queryPlanner')
  assert.equal(plan.totalDocsExamined, 0)
  assert.equal(plan.sortStats.usedDisk, false)
  await assert.rejects(c.find().sort({ k: 7 }).explain('queryPlanner'))
})
