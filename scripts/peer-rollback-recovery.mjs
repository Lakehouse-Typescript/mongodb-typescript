import assert from 'node:assert/strict'
import { fork } from 'node:child_process'
import { once } from 'node:events'
import fs from 'node:fs/promises'
import { syncBuiltinESMExports } from 'node:module'
import { join } from 'node:path'
import { fileURLToPath } from 'node:url'
import { MongoClient } from 'mongodb'
import { fixture, until } from './peer-fixture.mjs'
import { readSnapshot, decodeClient } from '../dist/storage/storage.js'
import { startReplicaMember } from '../dist/server.js'

// Stop at each durable boundary of replacing a divergent branch.
function interrupt(phase) {
  const rename = fs.rename
  fs.rename = async (from, to) => {
    await rename(from, to)
    if (phase === 'archived' && to.endsWith('/rollback-2.bson')) {
      process.send(phase)
      await new Promise(() => {})
    }
    if (!to.endsWith('/peer.bson')) return
    const { tail, committed, rbid } = await readSnapshot(await fs.readFile(to))
    const replacing = tail.term > committed.term && tail.index <= committed.index
    if (phase === 'accepted' ? replacing : phase === 'committed' && rbid === 2) {
      process.send(phase)
      await new Promise(() => {})
    }
  }
  syncBuiltinESMExports()
}
async function verify(phase) {
  const f = await fixture(3, 1800)
  f.configs[0].members[2].arbiterOnly = true
  const nodes = [],
    clients = []
  let child
  const admin = (i, cmd) => clients[i].db('admin').command(cmd)
  const rows = (i, db = 'shop') => clients[i].db(db).collection('orders')
  async function open(i) {
    const node = (nodes[i] = await startReplicaMember(f.configs[i]))
    clients[i] = new MongoClient(node.directUri, {
      retryWrites: false,
      serverSelectionTimeoutMS: 5000,
    })
  }
  async function close(i) {
    await clients[i]?.close(true)
    await nodes[i]?.close()
  }
  async function stop() {
    if (!child || child.exitCode !== null || child.signalCode !== null) return
    const exited = once(child, 'exit')
    child.kill('SIGKILL')
    await exited
  }
  const majority = { writeConcern: { w: 'majority', wtimeoutMS: 9000 } }
  const local = { writeConcern: { w: 1 } }
  try {
    await Promise.all([0, 1, 2].map(open))
    await admin(0, { replSetStepUp: 1 })
    await rows(0, 'local').insertOne({ _id: 'private' }, majority)
    await rows(0).insertOne({ _id: 1 }, majority)
    await close(1)
    await rows(0).insertOne({ _id: 2 }, local)
    await rows(0).insertOne({ _id: 3 }, local)
    await close(0)
    await open(1)
    await admin(1, { replSetStepUp: 1 })
    if (phase === 'accepted') await rows(1).insertOne({ _id: 4 }, local)
    const path = join(f.ca.folder, 'returning.json')
    const key = f.keys[0].file
    await fs.writeFile(
      path,
      JSON.stringify({ ...f.configs[0], peerTLS: { key, cert: key, ca: f.ca.caFile } }),
    )
    child = fork(
      fileURLToPath(new URL('../dist/cli.js', import.meta.url)),
      ['--peer-config', path],
      {
        execArgv: ['--import', import.meta.url],
        env: { ...process.env, MDB_ROLLBACK_PAUSE: phase },
        stdio: ['ignore', 'ignore', 'inherit', 'ipc'],
      },
    )
    const [event] = await once(child, 'message', { signal: AbortSignal.timeout(15000) })
    assert.equal(event, phase)
    await stop()
    const archive = join(f.configs[0].directory, 'rollback-2.bson')
    if (phase === 'archived') {
      const old = await readSnapshot(await fs.readFile(join(f.configs[0].directory, 'peer.bson')))
      assert.equal(old.rbid, undefined)
      assert.ok(old.tail.term > old.committed.term)
    }
    await open(0)
    await until(async () => (await admin(0, { replSetGetRBID: 1 })).rbid === 2)
    const offline = await decodeClient(await fs.readFile(archive))
    assert.equal(offline.states.get('shop').get('orders').docs.size, 3)
    assert.equal(offline.states.has('local'), false)
    await rows(1).insertOne({ _id: 5 }, majority)
    const read = { readPreference: 'secondaryPreferred' }
    const expected = phase === 'accepted' ? [1, 4, 5] : [1, 5]
    assert.deepEqual(
      (await rows(0).find({}, read).sort({ _id: 1 }).toArray()).map((d) => d._id),
      expected,
    )
    assert.deepEqual(await rows(0, 'local').findOne({}, read), { _id: 'private' })
    await close(0)
    await open(0)
    assert.equal((await admin(0, { replSetGetRBID: 1 })).rbid, 2)
    assert.equal(await rows(0).countDocuments({}, read), expected.length)
    console.log(
      'Recovered rollback after ' +
        phase +
        ' with one rollback ID increment and private data intact',
    )
  } finally {
    await stop()
    await Promise.all(nodes.map((_, id) => close(id)))
    await f.close()
  }
}
if (process.env.MDB_ROLLBACK_PAUSE) interrupt(process.env.MDB_ROLLBACK_PAUSE)
else for (const phase of ['accepted', 'archived', 'committed']) await verify(phase)
