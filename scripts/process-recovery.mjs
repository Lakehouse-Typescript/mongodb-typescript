import assert from 'node:assert/strict'
import { fork } from 'node:child_process'
import { once } from 'node:events'
import fs from 'node:fs/promises'
import { syncBuiltinESMExports } from 'node:module'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { setTimeout as delay } from 'node:timers/promises'
import { MongoClient } from 'mongodb'
import { readSnapshot } from '../dist/storage/storage.js'
import { startProcessReplicaSet } from '../dist/server.js'

const items = (client, db) => client.db(db).collection('items')
const namespaces = ['shop', 'audit']
async function transfer(client, id) {
  await client.withSession((s) =>
    s.withTransaction(
      async (session) => {
        for (const db of namespaces)
          await items(client, db).insertOne({ _id: id, item: 'item-' + id }, { session })
      },
      { writeConcern: { w: 3, wtimeoutMS: 10000 } },
    ),
  )
}
// Intercept only the supervisor's decision record, leaving child servers and
// their independent data files on the normal filesystem path.
async function writer(directory, phase) {
  const set = await startProcessReplicaSet({ directory })
  const client = new MongoClient(set.uri, { serverSelectionTimeoutMS: 5000 })
  const path = join(directory, 'replica.bson')
  const rename = fs.rename,
    open = fs.open
  let armed = true
  async function pause(point) {
    if (!armed || point !== phase) return
    armed = false
    const waiting = once(process, 'message')
    process.send({ point, hosts: set.members.map((n) => n.uri) })
    await waiting
  }
  fs.rename = async (from, to) => {
    if (to === path) await pause('prepared')
    await rename(from, to)
    if (to === path) await pause('published')
  }
  fs.open = async (file, ...args) => {
    const handle = await open(file, ...args)
    if (file.startsWith(join(path + '.lock', 'active'))) {
      const write = handle.writeFile.bind(handle)
      handle.writeFile = async (bytes) => {
        const split = Math.floor(bytes.length / 2)
        await write(bytes.subarray(0, split))
        await pause('partial')
        await write(bytes.subarray(split))
      }
    }
    if (file === directory) {
      const sync = handle.sync.bind(handle)
      handle.sync = async () => {
        await sync()
        await pause('durable')
      }
    }
    return handle
  }
  syncBuiltinESMExports()
  try {
    await transfer(client, 2)
    await pause('acknowledged')
  } finally {
    await client.close()
    await set.close()
  }
}
async function interrupt(directory, phase) {
  const child = fork(new URL(import.meta.url), ['writer', directory, phase], {
    execArgv: [],
    stdio: ['ignore', 'inherit', 'inherit', 'ipc'],
  })
  const exited = once(child, 'exit')
  const timer = new AbortController()
  let paused
  try {
    ;[paused] = await Promise.race([
      once(child, 'message'),
      exited.then(() => {
        throw Error('Supervisor exited before ' + phase)
      }),
      delay(30000, null, { signal: timer.signal }).then(() => {
        throw Error('Timed out at ' + phase)
      }),
    ])
    assert.equal(paused.point, phase)
  } finally {
    timer.abort()
    child.kill('SIGKILL')
    await exited
  }
  await Promise.all(
    paused.hosts.map(async (uri) => {
      const c = new MongoClient(uri, { serverSelectionTimeoutMS: 400, connectTimeoutMS: 250 })
      try {
        await assert.rejects(c.db().command({ ping: 1 }))
      } finally {
        await c.close()
      }
    }),
  )
}
async function verify(phase, checkpointInterval) {
  const directory = await fs.mkdtemp(join(tmpdir(), 'mdb-supervisor-recovery-'))
  let set,
    clients = []
  const driver = (uri) => {
    const c = new MongoClient(uri, { serverSelectionTimeoutMS: 5000 })
    clients.push(c)
    return c
  }
  async function close() {
    await Promise.all(clients.map((c) => c.close()))
    clients = []
    await set?.close()
  }
  try {
    set = await startProcessReplicaSet({ directory, incremental: { checkpointInterval } })
    const initial = driver(set.uri)
    for (const db of namespaces) await items(initial, db).createIndex({ item: 1 }, { unique: true })
    await transfer(initial, 1)
    const watch = items(initial, 'shop').watch([], { maxAwaitTimeMS: 100 })
    await watch.tryNext()
    const token = watch.resumeToken
    await watch.close()
    await close()
    await interrupt(directory, phase)
    set = await startProcessReplicaSet({ directory })
    const committed = ['published', 'durable', 'acknowledged'].includes(phase)
    const ids = committed ? [1, 2] : [1]
    const head = await readSnapshot(await fs.readFile(join(directory, 'replica.bson')))
    assert.equal(head.generation, committed ? 4 : 3)
    for (const member of set.members) {
      const slots = await readSnapshot(
        await fs.readFile(join(member.directory, 'snapshot-' + (head.generation % 2) + '.bson')),
      )
      const retained = committed && checkpointInterval === 3 ? 1 : head.generation
      assert.equal(slots.parts.length, retained)
      assert.equal(
        (await fs.readdir(member.directory)).filter((f) => f.startsWith('segment-')).length,
        retained,
      )
    }
    const peers = set.members.map((n) => driver(n.uri))
    for (const peer of peers)
      for (const db of namespaces) {
        const rows = await items(peer, db)
          .find({}, { hint: { item: 1 } })
          .toArray()
        assert.deepEqual(
          rows.map((row) => row._id),
          ids,
        )
      }
    const resumed = items(peers[0], 'shop').watch([], { resumeAfter: token, maxAwaitTimeMS: 100 })
    await transfer(peers[0], 3)
    if (committed) assert.equal((await resumed.tryNext()).fullDocument._id, 2)
    assert.equal((await resumed.tryNext()).fullDocument._id, 3)
    await resumed.close()
    console.log(
      'Recovered supervisor',
      checkpointInterval === 3 ? 'checkpoint' : 'delta',
      'after',
      phase,
      'with transaction IDs',
      ids,
    )
  } finally {
    await close()
    await fs.rm(directory, { recursive: true, force: true })
  }
}
// Kill the process holding the driver's request after the decision rename
// and before the supervisor can send its publication acknowledgements.
async function lostReply() {
  const directory = await fs.mkdtemp(join(tmpdir(), 'mdb-lost-reply-'))
  const set = await startProcessReplicaSet({ directory })
  const client = new MongoClient(set.uri, {
    heartbeatFrequencyMS: 500,
    serverSelectionTimeoutMS: 10000,
    monitorCommands: true,
  })
  const rename = fs.rename
  const attempts = []
  client.on('commandStarted', (e) => {
    if (e.commandName === 'update') attempts.push(e.command.txnNumber.toString())
  })
  try {
    const rows = items(client, 'shop')
    await rows.insertOne({ _id: 1, n: 0 })
    const old = set.primary
    fs.rename = async (from, to) => {
      await rename(from, to)
      if (to === join(directory, 'replica.bson')) {
        fs.rename = rename
        syncBuiltinESMExports()
        process.kill(old.pid, 'SIGKILL')
      }
    }
    syncBuiltinESMExports()
    const result = await rows.updateOne(
      { _id: 1 },
      { $inc: { n: 1 } },
      { writeConcern: { w: 'majority' } },
    )
    assert.equal(result.modifiedCount, 1)
    assert.notEqual(set.primary, old)
    assert.equal(attempts.length, 2)
    assert.equal(attempts[0], attempts[1])
    await old.restart()
    for (const node of set.members) {
      const direct = new MongoClient(node.uri, { serverSelectionTimeoutMS: 5000 })
      try {
        assert.deepEqual(await items(direct, 'shop').findOne(), { _id: 1, n: 1 })
      } finally {
        await direct.close()
      }
    }
    console.log('Retried a lost primary reply once and verified one increment on every member')
  } finally {
    fs.rename = rename
    syncBuiltinESMExports()
    await client.close()
    await set.close()
    await fs.rm(directory, { recursive: true, force: true })
  }
}
if (process.argv[2] === 'writer') await writer(process.argv[3], process.argv[4])
else {
  await lostReply()
  for (const checkpointInterval of [64, 3])
    for (const phase of [
      'partial',
      'prepared',
      'published',
      ...(process.platform === 'win32' ? [] : ['durable']),
      'acknowledged',
    ])
      await verify(phase, checkpointInterval)
}
