import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import assert from 'node:assert/strict'
import { BSON, MongoClient } from 'mongodb'
import { EmbeddedClient } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'

const oracle = await reference({ replicaSet: true })
const local = new EmbeddedClient()
const server = await startServer({ transactions: true })
const driver = new MongoClient(server.uri, { promoteLongs: false, retryWrites: false })
const names = ['north', 'south', 'central']
const folder = await mkdtemp(join(tmpdir(), 'mdbts-tx-'))
const paths = []
const sides = [oracle.client, local, driver]
const durable = []
for (const incremental of [false, { checkpointInterval: 12 }]) {
  const mode = incremental ? 'incremental' : 'snapshot'
  const path = join(folder, mode + '-embedded')
  const clientPath = join(folder, mode + '-server')
  const client = await EmbeddedClient.open({ path, incremental })
  const host = await startServer({ clientPath, incremental, transactions: true })
  const remote = new MongoClient(host.uri, { promoteLongs: false, retryWrites: false })
  paths.push(path, clientPath)
  sides.push(client, remote)
  durable.push({ client, host, remote })
}
let shutDown
function closeDurable() {
  return (shutDown ??= Promise.all(
    durable.map(async ({ client, host, remote }) => {
      await remote.close()
      await host.close()
      await client.close()
    }),
  ))
}
const collection = (client, name) => client.db(name).collection('accounts')
const models = (round) => {
  const from = names[round % 3],
    to = names[(round + 1) % 3],
    ledger = names[(round + 2) % 3]
  const amount = 1 + (round % 8)
  return [
    {
      name: 'updateOne',
      namespace: from + '.accounts',
      filter: { _id: round % 6 },
      update: { $inc: { balance: -amount } },
    },
    {
      name: 'updateOne',
      namespace: to + '.accounts',
      filter: { _id: (round + 2) % 6 },
      update: { $inc: { balance: amount } },
    },
    {
      name: 'insertOne',
      namespace: ledger + '.accounts',
      document: { _id: 1000 + round, from, to, amount },
    },
    {
      name: 'updateOne',
      namespace: from + '.accounts',
      filter: { _id: round % 6 },
      update: { $push: { ledger: round } },
    },
    ...(round % 3 === 1
      ? [{ name: 'deleteOne', namespace: ledger + '.accounts', filter: { _id: 1000 + round } }]
      : []),
    ...(round % 3 === 2
      ? [
          {
            name: 'replaceOne',
            namespace: ledger + '.accounts',
            filter: { _id: 1000 + round },
            replacement: { _id: 1000 + round, complete: true, amount },
          },
        ]
      : []),
  ]
}

async function begin(client, level = 'snapshot') {
  const options = { readConcern: { level } }
  if (client instanceof EmbeddedClient) return client.beginTransaction(options)
  const session = client.startSession()
  session.startTransaction(options)
  return {
    session,
    db: (name) => client.db(name),
    bulkWrite: (models, options) => client.bulkWrite(models, { ...options, session }),
    async commit() {
      try {
        await session.commitTransaction()
      } finally {
        await session.endSession()
      }
    },
    async abort() {
      try {
        await session.abortTransaction()
      } finally {
        await session.endSession()
      }
    },
  }
}
const opts = (tx) => (tx.session ? { session: tx.session } : {})
async function run(client, stream, round) {
  const changes = models(round)
  const tx = await begin(client)
  const abort = round % 5 === 0
  const counts = []
  const balances = []
  const current = async (db, i, options) =>
    (await collection(db, names[i]).findOne({ _id: round % 6 }, options)).balance
  const first = await current(tx, round % 3, opts(tx))
  const id = tx.session?.id.id
  try {
    if (round % 2) {
      const result = await tx.bulkWrite(changes, { verboseResults: true })
      counts.push(
        result.insertedCount,
        result.matchedCount,
        result.modifiedCount,
        result.deletedCount,
        result.upsertedCount,
        [...result.insertResults.keys()],
        [...result.updateResults.keys()],
        [...result.deleteResults.keys()],
      )
    } else {
      for (const { name, namespace, filter, document, update, replacement } of changes) {
        const c = collection(tx, namespace.split('.')[0])
        if (name === 'insertOne') counts.push((await c.insertOne(document, opts(tx))).insertedId)
        else if (name === 'deleteOne')
          counts.push((await c.deleteOne(filter, opts(tx))).deletedCount)
        else counts.push((await c[name](filter, update ?? replacement, opts(tx))).modifiedCount)
      }
    }
    balances.push(
      first,
      await current(tx, round % 3, opts(tx)),
      await current(client, round % 3, {}),
    )
    assert.equal(balances[0], balances[2])
    assert.equal(balances[1], first - (1 + (round % 8)))
    if (abort) await tx.abort()
    else await tx.commit()
  } catch (error) {
    await tx.abort().catch(() => {})
    throw error
  }
  balances.push(await current(client, round % 3, {}))
  assert.equal(balances[3], abort ? first : balances[1])
  const events = []
  let start
  if (!abort)
    for (const change of changes) {
      const e = await stream.tryNext()
      assert(e, 'Missing transaction event in round ' + round)
      assert.equal(e.ns.db, change.namespace.split('.')[0])
      if (!start) start = e
      assert.deepEqual(e.clusterTime, start.clusterTime)
      assert.deepEqual(e.wallTime, start.wallTime)
      assert.deepEqual(e.lsid, start.lsid)
      assert.deepEqual(e.txnNumber, start.txnNumber)
      assert(Number(e.txnNumber) >= 1)
      if (id) assert.deepEqual(e.lsid.id.buffer, id.buffer)
      const { _id, wallTime, clusterTime, lsid, txnNumber, collectionUUID, ...rest } = e
      events.push([Buffer.from(lsid.uid.buffer).toString('hex'), rest])
    }
  return { counts, balances, events }
}
async function snapshot(client) {
  const all = []
  for (const db of names) {
    const docs = await collection(client, db).find({}).sort({ _id: 1 }).batchSize(2).toArray()
    all.push(docs)
  }
  return all
}
async function outcome(client, kind) {
  const tx = await begin(
    client,
    kind === 'localIndex' ? 'local' : kind === 'majorityCreate' ? 'majority' : 'snapshot',
  )
  try {
    const a = collection(tx, 'north'),
      b = collection(tx, 'south')
    if (kind === 'stale') {
      await a.findOne({}, opts(tx))
      await collection(client, 'south').updateOne({ _id: 1 }, { $inc: { balance: 3 } })
      const snapshot = await b.findOne({ _id: 1 }, opts(tx))
      assert.equal(
        snapshot.balance + 3,
        (await collection(client, 'south').findOne({ _id: 1 })).balance,
      )
      await b.updateOne({ _id: 1 }, { $inc: { balance: 1 } }, opts(tx))
    } else if (kind === 'local' || kind === 'config')
      await tx.db(kind).collection('test').findOne({}, opts(tx))
    else if (kind === 'ordered' || kind === 'unordered') {
      await tx.bulkWrite(
        [
          ['north', 9000],
          ['south', 1],
          ['central', 9001],
        ].map(([db, _id]) => ({
          name: 'insertOne',
          namespace: db + '.accounts',
          document: { _id },
        })),
        { ordered: kind === 'ordered', verboseResults: true },
      )
    } else if (kind === 'duplicate') {
      await a.insertOne({ _id: 9000 }, opts(tx))
      await b.insertOne({ _id: 1 }, opts(tx))
    } else if (kind === 'majorityCreate') {
      await a.findOne({}, opts(tx))
      await tx.db('south').createCollection('blocked', opts(tx))
    } else if (kind === 'existingIndex' || kind === 'localIndex') {
      if (client instanceof EmbeddedClient) await b.createIndex({ balance: 1 })
      else
        await tx
          .db('south')
          .command(
            { createIndexes: 'accounts', indexes: [{ key: { balance: 1 }, name: 'balance_1' }] },
            opts(tx),
          )
    } else if (kind === 'drop') await b.drop(opts(tx))
    else throw Error('Unknown case')
    throw Error('Expected transaction failure for ' + kind)
  } catch (error) {
    if (error.writeErrors instanceof Map) {
      return {
        errors: [...error.writeErrors].map(([i, e]) => [i, e.code]),
        inserted: error.partialResult?.insertedCount,
      }
    }
    if (!error.code) throw error
    return { code: error.code, labels: error.errorLabels ?? error.details?.errorLabels ?? [] }
  } finally {
    await tx.abort()
    for (const db of names)
      assert.equal(await collection(client, db).countDocuments({ _id: { $gte: 9000 } }), 0)
  }
}
const streams = []
let writes = 0,
  events = 0,
  commits = 0,
  aborts = 0,
  errors = 0
try {
  for (const client of sides) {
    for (const name of names) {
      const c = await client
        .db(name)
        .createCollection('accounts', { changeStreamPreAndPostImages: { enabled: true } })
      await c.insertMany(
        Array.from({ length: 6 }, (_, i) => ({ _id: i, balance: 40 + i, ledger: [] })),
      )
    }
    const stream = client.watch([{ $match: { 'ns.coll': 'accounts' } }], {
      fullDocument: 'required',
      fullDocumentBeforeChange: 'required',
      showExpandedEvents: true,
      maxAwaitTimeMS: 500,
    })
    assert.equal(await stream.tryNext(), null)
    streams.push(stream)
  }
  for (let round = 0; round < 60; round++) {
    const [expected, ...actual] = await Promise.all(
      sides.map((client, i) => run(client, streams[i], round)),
    )
    for (const item of actual) assert.deepEqual(item, expected)
    writes += models(round).length
    events += expected.events.length
    if (expected.events.length) commits++
    else aborts++
  }
  const checkpoints = streams.slice(-paths.length).map((stream) => stream.resumeToken)
  for (const stream of streams) {
    assert.equal(await stream.tryNext(), null)
    await stream.close()
  }
  for (const kind of [
    'stale',
    'ordered',
    'unordered',
    'duplicate',
    'local',
    'config',
    'existingIndex',
    'localIndex',
    'majorityCreate',
    'drop',
  ]) {
    const [expected, ...actual] = await Promise.all(sides.map((client) => outcome(client, kind)))
    for (const item of actual)
      assert.deepEqual(item, expected, kind + ' ' + JSON.stringify([expected, item]))
    errors++
  }
  const [expected, ...actual] = await Promise.all(sides.map(snapshot))
  for (const rows of actual)
    assert.deepEqual(BSON.serialize({ rows }), BSON.serialize({ rows: expected }))
  await closeDurable()
  for (const [i, path] of paths.entries()) {
    const restored = await EmbeddedClient.open(path)
    try {
      const rows = await snapshot(restored)
      assert.deepEqual(BSON.serialize({ rows }), BSON.serialize({ rows: expected }))
      const replay = restored.watch([], { resumeAfter: checkpoints[i] })
      const event = await replay.tryNext()
      assert.equal(event.operationType, 'update')
      assert.deepEqual(event.ns, { db: 'south', coll: 'accounts' })
      assert.equal(event.documentKey._id, 1)
      assert.equal(await replay.tryNext(), null)
    } finally {
      await restored.close()
    }
  }
  console.log({
    commits,
    aborts,
    writes,
    events,
    errors,
    rows: expected.flat().length,
    restarts: paths.length,
  })
} finally {
  for (const stream of streams) await stream.close()
  await local.close()
  await driver.close()
  await server.close()
  await closeDurable()
  await rm(folder, { recursive: true, force: true })
  await oracle.close()
}
