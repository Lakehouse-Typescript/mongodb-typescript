import assert from 'node:assert/strict'
import { mkdtemp, readFile, readdir, stat, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { EmbeddedClient } from '../dist/index.js'
import { readSnapshot } from '../dist/storage/storage.js'

const dir = await mkdtemp(join(tmpdir(), 'mdbts-incremental-'))
const docs = 4096,
  updates = 80,
  checkpointInterval = 32
const items = (client) => client.db('shop').collection('items')
const log = (client) => client.db('audit').collection('entries')
const settings = { ttlMonitorIntervalMS: 0, changeHistory: { maxEvents: 20 } }
async function run(incremental) {
  const path = join(dir, incremental ? 'incremental.db' : 'snapshot.db')
  const client = await EmbeddedClient.open({
    path,
    ...settings,
    incremental: incremental && { checkpointInterval },
  })
  const expected = Array.from({ length: docs }, (_, i) => ({
    _id: i,
    n: i,
    payload: 'x'.repeat(512),
  }))
  let written = 0,
    checkpointBytes = 0,
    checkpoints = 0,
    peakDelta = 0,
    reads = 0
  try {
    await client.transaction(async (tx) => {
      await items(tx).createIndex({ n: 1 })
      await items(tx).insertMany(expected)
      await log(tx).insertOne({ _id: 0 })
    })
    // Measure all published payloads after the seed transaction, including
    // each manifest and any full checkpoints in the update workload.
    for (let i = 1; i <= updates; i++) {
      const key = (i * 3931) % docs
      const token = client.watch()
      const resumeAfter = token.resumeToken
      await token.close()
      await client.transaction(async (tx) => {
        await items(tx).updateOne({ _id: key }, { $inc: { n: 1 } })
        await log(tx).insertOne({ _id: i, key })
      })
      expected[key].n++
      written += (await stat(path)).size
      if (incremental) {
        const { scope, parts } = await readSnapshot(await readFile(path))
        assert(parts.length <= checkpointInterval)
        const file = join(path + '.parts', 'mdbts-' + scope + '-' + parts.at(-1) + '.segment')
        const size = (await stat(file)).size
        assert.equal((await readdir(path + '.parts')).length, parts.length)
        written += size
        if (parts.length === 1) {
          checkpoints++
          checkpointBytes += size
        } else peakDelta = Math.max(size, peakDelta)
      }
      if (i % 10 === 0 || [1, 31, 32, 33, 63, 64, 65].includes(i)) {
        const reader = await EmbeddedClient.open({ path, ...settings })
        try {
          assert.deepEqual(await items(reader).find().toArray(), expected)
          assert.equal(await log(reader).countDocuments(), i + 1)
          assert.equal((await items(reader).validate()).valid, true)
          const changes = reader.watch([], { resumeAfter })
          const first = await changes.tryNext(),
            second = await changes.tryNext()
          assert.equal(first.documentKey._id, key)
          assert.equal(second.documentKey._id, i)
          assert.deepEqual(first.clusterTime, second.clusterTime)
          assert.equal(await changes.tryNext(), null)
          await changes.close()
          reads++
        } finally {
          await reader.close()
        }
      }
    }
  } finally {
    await client.close()
  }
  return { written, checkpointBytes, checkpoints, peakDelta, reads }
}
try {
  const incremental = await run(true),
    snapshot = await run(false)
  assert.equal(incremental.checkpoints, Math.floor(updates / checkpointInterval))
  assert(incremental.written < snapshot.written / 10)
  console.log({
    docs,
    updates,
    checkpointInterval,
    incremental,
    snapshot,
    reductionPercent: +(100 * (1 - incremental.written / snapshot.written)).toFixed(2),
  })
} finally {
  await rm(dir, { recursive: true, force: true })
}
