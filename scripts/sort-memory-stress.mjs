import assert from 'node:assert/strict'
import { MongoClient } from 'mongodb'
import { MongoDB } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'

// Keep the projections small so only the sort crosses the default budget.
const oracle = await reference()
const db = MongoDB.memory()
const server = await startServer({ db })
const driver = new MongoClient(server.uri, { serverSelectionTimeoutMS: 4000 })
const sources = [oracle.client.db('test'), db, driver.db('test')].map((d) => d.collection('items'))
const sort = { k: 1 },
  projection = { _id: 1 }
let checked = 0
try {
  const payload = 'x'.repeat(1024 * 1024)
  for (let i = 0; i < 102; i += 6) {
    const docs = Array.from({ length: 6 }, (_, j) => ({ _id: i + j, k: 101 - i - j, payload }))
    for (const c of sources.slice(0, 2)) await c.insertMany(docs)
  }
  for (const n of [98, 100, 102]) {
    const filter = { _id: { $lt: n } }
    const expected = Array.from({ length: n }, (_, i) => ({ _id: n - 1 - i }))
    for (const c of sources) {
      for (const allowDiskUse of [false, true]) {
        for (const op of [
          () => c.find(filter, { sort, projection, allowDiskUse }),
          () =>
            c.aggregate([{ $match: filter }, { $sort: sort }, { $project: projection }], {
              allowDiskUse,
            }),
        ]) {
          if (!allowDiskUse && n >= 100) await assert.rejects(op().toArray(), { code: 292 })
          else assert.deepEqual(await op().toArray(), expected)
          checked++
        }
      }
      assert.deepEqual(
        await c.find(filter, { sort, projection, allowDiskUse: false, limit: 5 }).toArray(),
        expected.slice(0, 5),
      )
      checked++
      const plan = await c.find(filter, { sort, allowDiskUse: true }).explain('executionStats')
      const stats = plan.sortStats ?? plan.executionStats.executionStages
      assert.equal(stats.usedDisk, n >= 100)
      assert.equal(stats.spills > 0, n >= 100)
      checked++
    }
  }
  console.log('Default sort limits matched for 98, 100 and 102 MiB of payload', { checked })
} finally {
  await driver.close()
  await server.close()
  await db.close()
  await oracle.close()
}
