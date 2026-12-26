import assert from 'node:assert/strict'
import { MongoClient } from 'mongodb'
import { MongoDB } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'

const oracle = await reference()
const embedded = MongoDB.memory({ databaseName: 'ordering' })
const server = await startServer({ db: embedded, database: 'ordering' })
const driver = new MongoClient(server.uri, { serverSelectionTimeoutMS: 3000 })
const ref = oracle.client.db('ordering'),
  local = driver.db('ordering')
const admins = [oracle.client, driver].map((client) => client.db('admin'))
const name = 'internalQueryMaxBlockingSortMemoryUsageBytes',
  flag = 'allowDiskUseByDefault'
const sort = { k: 1 },
  find = { find: 'items', sort },
  agg = { aggregate: 'items', pipeline: [{ $sort: sort }], cursor: {} }
let checks = 0,
  errors = 0,
  plans = 0,
  spills = 0
async function observe(fn) {
  try {
    return await fn()
  } catch (err) {
    if (!err.code) throw err
    return { error: err.code }
  }
}
async function admin(cmd) {
  const [a, b] = await Promise.all(admins.map((db) => observe(() => db.command(cmd))))
  assert.deepEqual(b, a, JSON.stringify(cmd))
  checks++
}
async function compare(cmd) {
  const [a, b, c] = await Promise.all(
    [ref, local, embedded].map((db) =>
      observe(async () => {
        const items = db.collection('items')
        const cursor = cmd.find
          ? items.find(cmd.filter ?? {}, cmd)
          : items.aggregate(cmd.pipeline, cmd)
        return (await cursor.toArray()).map((row) => row._id)
      }),
    ),
  )
  assert.deepEqual(b, a, 'wire ' + JSON.stringify(cmd))
  assert.deepEqual(c, a, 'embedded ' + JSON.stringify(cmd))
  if (a.error) errors++
  checks++
}
async function explain(cmd, verbosity = 'executionStats') {
  const [a, b] = await Promise.all(
    [ref, local].map((db) =>
      observe(async () => {
        const result = await db.command({ explain: cmd, verbosity })
        const stats = result.executionStats
        let stage = stats?.executionStages ?? result.queryPlanner.winningPlan
        while (stage && stage.stage !== 'SORT') stage = stage.inputStage
        assert.ok(stage, JSON.stringify(cmd))
        const {
          type,
          sortPattern,
          memLimit,
          limitAmount,
          nReturned,
          usedDisk,
          totalDataSizeSorted,
          failed,
        } = stage
        if (usedDisk !== undefined) {
          assert.equal(stage.spills > 0, usedDisk)
          assert.equal(stage.spilledDataStorageSize > 0, usedDisk)
        }
        return {
          type,
          sortPattern,
          memLimit,
          limitAmount,
          nReturned,
          usedDisk,
          totalDataSizeSorted,
          failed,
          success: stats?.executionSuccess,
          code: stats?.errorCode,
        }
      }),
    ),
  )
  assert.deepEqual(b, a, JSON.stringify([cmd, verbosity]))
  plans++
  if (a.usedDisk) spills++
}
try {
  const docs = Array.from({ length: 24 }, (_, i) => ({ _id: i, k: 23 - i, s: 'x'.repeat(100) }))
  for (const db of [ref, embedded]) await db.collection('items').insertMany(docs)
  await admin({ getParameter: 1, [name]: 1, [flag]: 1 })
  for (const n of [-1, '1', 2147483648, 0, 400.9]) await admin({ setParameter: 1, [name]: n })
  for (const n of [0, 1, 296, 297, 400, 457, 458, 618, 619, 4271, 4272, 104857600]) {
    await admin({ setParameter: 1, [name]: n })
    for (const allowDiskUse of [false, true]) {
      for (const cmd of [
        find,
        agg,
        { ...find, limit: 1 },
        { ...find, limit: 2 },
        { ...find, limit: 2, skip: 1 },
        { ...agg, pipeline: [...agg.pipeline, { $skip: 1 }, { $limit: 2 }] },
      ]) {
        const op = { ...cmd, allowDiskUse }
        await compare(op)
        await explain(op)
      }
    }
  }
  // Force ties inside individual runs, at a heap boundary, and across
  // multiple disk merges. Preserve the original fixture for the index tests.
  for (const db of [ref, embedded]) await db.collection('items').updateMany({}, { $set: { k: 0 } })
  for (const n of [0, 400, 500, 800, 1600, 3100, 4271, 4272]) {
    await admin({ setParameter: 1, [name]: n })
    for (const limit of [0, 5]) {
      await compare({ ...find, limit })
      await compare({ ...agg, pipeline: [...agg.pipeline, ...(limit ? [{ $limit: limit }] : [])] })
    }
  }
  for (const db of [ref, embedded])
    await db.collection('items').updateMany({}, [{ $set: { k: { $subtract: [23, '$_id'] } } }])
  await admin({ setParameter: 1, [name]: 400 })
  await admin({ setParameter: 1, [flag]: false })
  await admin({ getParameter: 1, [flag]: 1, [name]: 1 })
  for (const cmd of [find, agg]) {
    await compare(cmd)
    await compare({ ...cmd, allowDiskUse: true })
    await explain(cmd, 'queryPlanner')
    await explain(cmd, 'allPlansExecution')
  }
  for (const pipeline of [
    [{ $set: { j: '$k' } }, { $sort: { j: 1 } }],
    [{ $project: { k: 1, s: 1 } }, { $sort: sort }],
    [{ $setWindowFields: { sortBy: sort, output: { position: { $documentNumber: {} } } } }],
    [{ $facet: { page: agg.pipeline } }],
    [{ $group: { _id: '$k' } }, { $sort: { _id: -1 } }],
  ])
    for (const allowDiskUse of [false, true]) await compare({ ...agg, pipeline, allowDiskUse })
  for (const db of [ref, embedded]) await db.collection('items').createIndex({ s: 1, k: 1 })
  for (const allowDiskUse of [false, true]) {
    const cmd = { ...find, hint: { s: 1, k: 1 }, allowDiskUse }
    await compare(cmd)
    await explain(cmd)
  }
  for (const db of [ref, embedded]) await db.collection('items').createIndex(sort)
  await compare(find)
  await compare(agg)
  await admin({ setParameter: 1, [flag]: true })
  console.log('Sort budgets matched on MongoDB and both local APIs', {
    checks,
    errors,
    plans,
    spills,
  })
} finally {
  await driver.close()
  await server.close()
  await embedded.close()
  await oracle.close()
}
