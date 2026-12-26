import assert from 'node:assert/strict'
import { MongoDB } from '../dist/index.js'

const db = MongoDB.memory()
try {
  const source = db.collection('events')
  const size = 100000,
    width = 100
  for (let base = 0; base < size; base += 2500) {
    await source.insertMany(
      Array.from({ length: 2500 }, (_, i) => ({
        _id: base + i,
        team: (base + i) % width,
        seq: base + i,
        payload: 'entry #' + (base + i),
      })),
    )
  }
  const team = await db.createCollection('team', {
    viewOn: 'events',
    pipeline: [{ $match: { team: 17 } }],
  })
  const view = await db.createCollection('compact', {
    viewOn: 'team',
    pipeline: [{ $project: { team: 1, seq: 1, _id: 0 } }],
  })
  const all = Array.from({ length: size / width }, (_, i) => ({
    team: 17,
    seq: 17 + width * i,
  })).reverse()
  const scan = () => view.find().explain('executionStats')
  const before = await scan()
  assert.equal(before.totalDocsExamined, size)
  assert.deepEqual(await view.find().toArray(), all.slice().reverse())
  await source.createIndex({ team: 1, seq: -1 })
  const after = await scan()
  assert.equal(after.indexName, 'team_1_seq_-1')
  assert.equal(after.totalDocsExamined, 0)
  assert.equal(after.totalKeysExamined, all.length)
  const count = await team.explainCount()
  assert.equal(count.stage, 'COUNT_SCAN')
  assert.equal(count.totalDocsExamined, 0)
  assert.equal(count.nCounted, all.length)
  let pages = 0
  for (const skip of [0, 1, 13, 200, 505, 982, 998, 999, 1000, 1002])
    for (const limit of [1, 3, 7, 30, 1050]) {
      const wanted = all.slice(skip, skip + limit)
      const q = () => view.find().skip(skip).limit(limit)
      const plan = await q().explain('executionStats')
      assert.equal(plan.totalDocsExamined, 0)
      assert.equal(plan.totalKeysExamined, Math.min(skip + limit, all.length))
      assert.deepEqual(await q().toArray(), wanted)
      assert.deepEqual(await view.aggregate([{ $skip: skip }, { $limit: limit }]).toArray(), wanted)
      pages++
    }
  const short = await team.find().project({ _id: 0, seq: 1 }).limit(5).explain('executionStats')
  assert.equal(short.totalKeysExamined, 5)
  assert.equal(short.totalDocsExamined, 0)
  console.log({
    size,
    pages,
    matched: all.length,
    fullReads: before.totalDocsExamined,
    coveredReads: after.totalDocsExamined,
    keys: after.totalKeysExamined,
    previewKeys: short.totalKeysExamined,
  })
} finally {
  await db.close()
}
