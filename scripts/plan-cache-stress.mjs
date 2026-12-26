import assert from 'node:assert/strict'
import { MongoDB } from '../dist/index.js'

const db = MongoDB.memory()
const c = db.collection('entries')
await c.insertMany(Array.from({ length: 120 }, (_, i) => ({ _id: i, p: i % 3, q: i % 15 })))
await c.createIndex({ p: 1 })
await c.createIndex({ q: 1 })
const shape = (i) => ({ p: 1, q: 1, ['field' + i]: null })
const run = async (i) => {
  assert.equal((await c.find(shape(i)).toArray()).length, 8)
}
await run(0)
await run(0)
for (let i = 1; i < 5000; i++) await run(i)
await run(0)
await run(5000)
const cursor = c.planCacheStats()
const latest = await cursor.next()
assert.deepEqual(latest.createdFromQuery.query, shape(5000))
await c.planCacheClear()
assert.equal(await c.planCacheStats().next(), null)
let count = 1,
  bytes = Number(latest.estimatedSizeBytes),
  active = 0
while (await cursor.hasNext()) {
  const entry = await cursor.next()
  count++
  bytes += Number(entry.estimatedSizeBytes)
  assert.ok(!Object.hasOwn(entry.createdFromQuery.query, 'field1'))
  if (entry.isActive) {
    active++
    assert.deepEqual(entry.createdFromQuery.query, shape(0))
  }
}
assert.equal(active, 1)
assert.equal(count, 5000)
assert.ok(bytes <= 32 * 1024 * 1024)
const payload = 'x'.repeat(32768)
for (let i = 0; i < 500; i++) {
  const docs = await c.find({ p: 1, q: 1, ['text' + i]: payload }).toArray()
  assert.equal(docs.length, 0)
}
const remaining = await c.planCacheStats().toArray()
const size = remaining.reduce((n, entry) => n + Number(entry.estimatedSizeBytes), 0)
assert.ok(size <= 32 * 1024 * 1024)
assert.ok(size + Number(remaining[0].estimatedSizeBytes) > 32 * 1024 * 1024)
assert.ok(remaining.length < 500)
assert.ok(Object.hasOwn(remaining[0].createdFromQuery.query, 'text499'))
await db.close()
console.log({ count, active, bytes, largeEntries: remaining.length, largeBytes: size })
