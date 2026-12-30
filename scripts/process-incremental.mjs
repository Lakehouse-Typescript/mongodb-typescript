import assert from 'node:assert/strict'
import { mkdtemp, readFile, readdir, rm, stat } from 'node:fs/promises'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
import { MongoClient } from 'mongodb'
import { startProcessReplicaSet } from '../dist/server.js'
import { readSnapshot } from '../dist/storage/storage.js'

const docs = 1024,
  updates = 48,
  checkpointInterval = 20
const rows = (c) => c.db('shop').collection('items')
const log = (c) => c.db('audit').collection('log')
async function run(incremental) {
  const directory = await mkdtemp(join(tmpdir(), 'mdb-replica-bytes-'))
  const expected = Array.from({ length: docs }, (_, i) => ({
    _id: i,
    n: i,
    payload: 'x'.repeat(1024),
  }))
  const set = await startProcessReplicaSet({
    directory,
    changeHistory: { maxEvents: 8 },
    incremental: incremental && { checkpointInterval },
  })
  const clients = set.members.map((n) => new MongoClient(n.uri, { serverSelectionTimeoutMS: 8000 }))
  const client = clients[0]
  const transaction = (fn) =>
    client.withSession((s) => s.withTransaction(fn, { writeConcern: { w: 3, wtimeoutMS: 10000 } }))
  let written = 0,
    checkpoints = 0,
    peakDelta = 0
  const start = performance.now()
  try {
    await transaction(async (session) => {
      await rows(client).insertMany(expected, { session })
      await log(client).insertOne({ _id: 0 }, { session })
    })
    await rows(client).createIndex({ n: 1 })
    const control = join(directory, 'replica.bson')
    const generation = (await readSnapshot(await readFile(control))).generation
    for (let i = 1; i <= updates; i++) {
      const key = (i * 593) % docs
      await transaction(async (session) => {
        await rows(client).updateOne({ _id: key }, { $inc: { n: 1 } }, { session })
        await log(client).insertOne({ _id: i, key }, { session })
      })
      expected[key].n++
      const record = await readFile(control)
      const head = await readSnapshot(record)
      assert.equal(head.generation, generation + i)
      written += record.length
      for (const node of set.members) {
        const bytes = await readFile(
          join(node.directory, 'snapshot-' + (head.generation % 2) + '.bson'),
        )
        written += bytes.length
        if (!incremental) continue
        const manifest = await readSnapshot(bytes)
        assert(manifest.parts.length <= checkpointInterval)
        const segments = (await readdir(node.directory)).filter((f) => f.startsWith('segment-'))
        assert.equal(segments.length, manifest.parts.length)
        const file = 'segment-' + head.id + '-' + manifest.parts.at(-1) + '.bson'
        const size = (await stat(join(node.directory, file))).size
        written += size
        if (manifest.parts.length === 1) {
          if (!node.id) checkpoints++
        } else peakDelta = Math.max(peakDelta, size)
      }
    }
    const elapsedMS = Math.round(performance.now() - start)
    for (const c of clients) {
      assert.deepEqual(await rows(c).find().sort({ _id: 1 }).hint({ n: 1 }).toArray(), expected)
      assert.equal(await log(c).countDocuments(), updates + 1)
      assert.equal((await c.db('shop').command({ validate: 'items', full: true })).valid, true)
    }
    return { written, checkpoints, peakDelta, elapsedMS }
  } finally {
    await Promise.all(clients.map((c) => c.close()))
    await set.close()
    await rm(directory, { recursive: true, force: true })
  }
}
const incremental = await run(true),
  snapshot = await run(false)
assert.equal(incremental.checkpoints, 2)
assert(incremental.peakDelta < 16384)
assert(incremental.written < snapshot.written / 10)
console.log({
  docs,
  updates,
  checkpointInterval,
  incremental,
  snapshot,
  reductionPercent: +(100 * (1 - incremental.written / snapshot.written)).toFixed(2),
})
