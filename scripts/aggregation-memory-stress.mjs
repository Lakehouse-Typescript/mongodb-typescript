import assert from 'node:assert/strict'
import { MongoClient } from 'mongodb'
import { MongoDB } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'

// Exercise default budgets with a compact input. Reduce large intermediates
// inside the pipeline so the BSON reply limit never determines the outcome.
const oracle = await reference()
const db = MongoDB.memory()
const server = await startServer({ db })
const driver = new MongoClient(server.uri, { serverSelectionTimeoutMS: 4000 })
const source = [oracle.client.db('test'), db, driver.db('test')].map((d) => d.collection('items'))
let checked = 0
async function compare(stages, expected) {
  for (const c of source) {
    const result = c.aggregate(stages, { allowDiskUse: true }).toArray()
    if (typeof expected === 'number') await assert.rejects(result, { code: expected })
    else assert.deepEqual(await result, [{ n: expected.n }])
  }
  checked++
}
try {
  const row = { _id: 1, s: 'x'.repeat(1024 * 1024) }
  for (const c of source.slice(0, 2)) await c.insertOne(row)
  for (const n of [99, 100]) {
    const ok = { n }
    const input = { $range: [0, n] }
    const expand = [{ $set: { i: input } }, { $unwind: '$i' }]
    const size = { $project: { _id: 0, n: { $size: '$values' } } }
    await compare(
      [{ $project: { values: { $map: { input, in: '$s' } } } }, size],
      n < 100 ? ok : 146,
    )
    await compare(
      [...expand, { $group: { _id: null, values: { $push: '$s' } } }, size],
      n < 100 ? ok : 146,
    )
    await compare(
      [...expand, { $group: { _id: null, values: { $firstN: { n, input: '$s' } } } }, size],
      n < 100 ? ok : 146,
    )
    await compare([...expand, { $group: { _id: null, values: { $addToSet: '$s' } } }, size], {
      n: 1,
    })
    await compare([...expand, { $facet: { values: [] } }, size], n < 100 ? ok : 4031700)
  }
  await compare(
    [
      { $project: { values: { $range: [0, 6553600] } } },
      { $project: { _id: 0, n: { $size: '$values' } } },
    ],
    146,
  )
  console.log('Default 100 MiB limits matched on MongoDB and both local APIs', { checked })
} finally {
  await driver.close()
  await server.close()
  await db.close()
  await oracle.close()
}
