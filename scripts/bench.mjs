import { MongoDB } from '../dist/index.js'
for (const n of [2000, 8000, 32000]) {
  const db = MongoDB.memory()
  const c = db.collection('data')
  await c.createIndex({ tag: 1 })
  let start = performance.now()
  await c.insertMany(Array.from({ length: n }, (_, i) => ({ _id: i, tag: 'same', price: i })))
  const insertMs = Math.round(performance.now() - start)
  start = performance.now()
  for (let i = 0; i < 100; i++) await c.updateOne({ _id: i }, { $inc: { price: 1 } })
  const updateMs = Math.round(performance.now() - start)
  console.log({ documents: n, insertMs, updateMs })
  await db.close()
}
