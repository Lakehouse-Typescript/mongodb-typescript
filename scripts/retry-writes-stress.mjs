import assert from 'node:assert/strict'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { MongoClient, Long } from 'mongodb'
import { startServer } from '../dist/server.js'

const size = 4000
async function run(options, n, restart) {
  let server = await startServer({ transactions: true, ...options })
  const client = new MongoClient(server.uri, {
    serverSelectionTimeoutMS: 10000,
    heartbeatFrequencyMS: 500,
  })
  const session = client.startSession({ causalConsistency: false })
  const names = ['east', 'west', 'north', 'south']
  const nsInfo = names.map((db) => ({ ns: db + '.rows' }))
  const ops = Array.from({ length: n }, (_, i) => ({
    update: i % names.length,
    filter: { _id: i },
    updateMods: { $inc: { n: 1 } },
    upsert: true,
  }))
  const req = {
    bulkWrite: 1,
    nsInfo,
    ops,
    txnNumber: Long.fromNumber(100),
    errorsOnly: true,
    ordered: false,
  }
  const send = () => client.db('admin').command(req, { session })
  try {
    const first = await send()
    assert.equal(first.nUpserted, n)
    assert.equal(first.nErrors, 0)
    assert.equal(first.retriedStmtIds, undefined)
    const time = first.operationTime
    if (restart) {
      const port = server.port
      await server.close()
      server = await startServer({ transactions: true, ...options, port })
    }
    const again = await send()
    assert.equal(again.nUpserted, n)
    assert.equal(again.nErrors, 0)
    assert(again.operationTime.equals(time))
    assert.deepEqual(
      again.retriedStmtIds,
      ops.map((_, i) => i),
    )
    for (const db of names) {
      const table = client.db(db).collection('rows')
      assert.equal(await table.countDocuments({ n: 1 }), n / names.length)
      assert.equal(await table.countDocuments({ n: { $ne: 1 } }), 0)
    }
    console.log({
      statements: n,
      replayed: again.retriedStmtIds.length,
      databases: names.length,
      restart,
    })
  } finally {
    await session.endSession()
    await client.close()
    await server.close()
  }
}
await run({ changeHistory: { maxEvents: 2 } }, size, false)
const dir = await mkdtemp(join(tmpdir(), 'retry-storage-'))
try {
  for (const incremental of [false, { checkpointInterval: 16 }])
    await run(
      {
        clientPath: join(dir, incremental ? 'parts' : 'full'),
        incremental,
        changeHistory: { maxEvents: 1 },
      },
      64,
      true,
    )
} finally {
  await rm(dir, { recursive: true, force: true })
}
