import assert from 'node:assert/strict'
import { fork } from 'node:child_process'
import { once } from 'node:events'
import fs from 'node:fs/promises'
import { syncBuiltinESMExports } from 'node:module'
import { join } from 'node:path'
import { fileURLToPath } from 'node:url'
import { MongoClient } from 'mongodb'
import { fixture, until } from './peer-fixture.mjs'
import { readSnapshot } from '../dist/storage/storage.js'
import { startReplicaMember } from '../dist/server.js'

// Pause after the atomic rename, while the election queue still owns the
// decision. Killing the process here prevents the next message going out.
function interrupt(phase) {
  const rename = fs.rename
  fs.rename = async (from, to) => {
    await rename(from, to)
    if (!to.endsWith('/peer.bson')) return
    const { tail, committed, forced } = await readSnapshot(await fs.readFile(to))
    if (phase.startsWith('force-')) {
      const label = committed.membership?.recovery
        ? 'force-commit'
        : tail.membership?.recovery
          ? 'force-append'
          : forced
            ? 'force-installed'
            : undefined
      if (label === phase) {
        process.send(label)
        await new Promise(() => {})
      }
      return
    }
    if (tail.membership?.version !== 2) return
    const label =
      (tail.membership.previous ? 'joint' : 'stable') +
      (tail.index === committed.index ? '-commit' : '-append')
    if (label === phase) {
      process.send(label)
      await new Promise(() => {})
    }
  }
  syncBuiltinESMExports()
}
async function verify(phase) {
  const f = await fixture(4, 1150)
  const initialMembers = [0, 1, 2]
  const nodes = [],
    clients = []
  let child
  const command = (c, cmd) => c.db('admin').command(cmd)
  const config = async (c) => (await command(c, { replSetGetConfig: 1 })).config
  const driver = (uri) => {
    const c = new MongoClient(uri, {
      retryWrites: false,
      heartbeatFrequencyMS: 500,
      serverSelectionTimeoutMS: 4000,
    })
    clients.push(c)
    return c
  }
  const rows = (c) => c.db('shop').collection('items')
  const open = async (id) =>
    (nodes[id] = await startReplicaMember({ ...f.configs[id], initialMembers }))
  const stop = async () => {
    if (child && child.exitCode === null && child.signalCode === null) {
      const done = once(child, 'exit')
      child.kill('SIGKILL')
      await done
    }
  }
  try {
    const path = join(f.ca.folder, 'primary.json')
    const key = f.keys[0].file
    await fs.writeFile(
      path,
      JSON.stringify({
        ...f.configs[0],
        initialMembers,
        peerTLS: { key, cert: key, ca: f.ca.caFile },
      }),
    )
    child = fork(
      fileURLToPath(new URL('../dist/cli.js', import.meta.url)),
      ['--peer-config', path],
      {
        execArgv: ['--import', import.meta.url],
        env: { ...process.env, MDB_RECONFIG_PAUSE: phase },
        stdio: ['ignore', 'pipe', 'inherit', 'ipc'],
      },
    )
    await once(child.stdout, 'data', { signal: AbortSignal.timeout(10000) })
    await Promise.all([1, 2, 3].map(open))
    const hosts = f.configs[0].members.map((m) => '127.0.0.1:' + m.port)
    const primary = driver('mongodb://' + hosts[0] + '/test?directConnection=true')
    await command(primary, { replSetStepUp: 1 })
    await rows(primary).insertOne({ _id: 1 }, { writeConcern: { w: 3, wtimeoutMS: 7000 } })
    const next = await config(primary)
    if (phase.startsWith('force-')) {
      await Promise.all([nodes[1].close(), nodes[2].close()])
      next.members = [next.members[0]]
      const pause = once(child, 'message', { signal: AbortSignal.timeout(12000) })
      const reply = command(primary, { replSetReconfig: next, force: true }).catch((e) => e)
      assert.equal((await pause)[0], phase)
      await stop()
      assert.ok((await reply) instanceof Error)
      const survivor = await open(0)
      await until(() => survivor.isPrimary)
      const c = driver(survivor.directUri)
      const active = await config(c)
      assert.ok(active.version > 10000)
      assert.deepEqual(
        active.members.map((m) => m._id),
        [0],
      )
      assert.deepEqual(await rows(c).findOne(), { _id: 1 })
      await rows(c).insertOne({ _id: 2 }, { writeConcern: { w: 'majority', wtimeoutMS: 5000 } })
      await survivor.close()
      const restart = await open(0)
      await until(() => restart.isPrimary)
      const reopened = driver(restart.directUri)
      assert.equal((await config(reopened)).version, active.version)
      assert.equal(await rows(reopened).countDocuments(), 2)
      assert.equal((await command(reopened, { replSetGetRBID: 1 })).rbid, 1)
      console.log('Recovered', phase, 'after SIGKILL with the new single-member configuration')
      return
    }
    next.version++
    next.members.push({ _id: 3, host: hosts[3] })
    for (const member of next.members) member.tags = { rack: 'r' + member._id }
    next.settings.getLastErrorModes.allRacks = { rack: 4 }
    const pause = once(child, 'message', { signal: AbortSignal.timeout(12000) })
    const reply = command(primary, { replSetReconfig: next }).catch((e) => e)
    assert.equal((await pause)[0], phase)
    await stop()
    assert.ok((await reply) instanceof Error)
    const winner = await until(() => nodes.find((n) => n?.isPrimary), 18000)
    const client = driver(winner.directUri)
    const expected = phase === 'joint-append' ? 1 : 2
    const recovered = await config(client)
    assert.equal(recovered.version, expected)
    assert.equal(recovered.members.length, expected + 2)
    assert.deepEqual(
      recovered.settings.getLastErrorModes,
      expected === 1 ? {} : next.settings.getLastErrorModes,
    )
    for (const member of recovered.members)
      assert.deepEqual(member.tags, expected === 1 ? {} : { rack: 'r' + member._id })
    assert.equal(
      (await command(client, { replSetGetConfig: 1, commitmentStatus: true })).commitmentStatus,
      true,
    )
    assert.deepEqual(await rows(client).findOne(), { _id: 1 })
    await rows(client).insertOne({ _id: 2 }, { writeConcern: { w: 'majority' } })
    await open(0)
    await rows(client).insertOne(
      { _id: 3 },
      { writeConcern: { w: expected === 1 ? 3 : 'allRacks', wtimeoutMS: 8000 } },
    )
    const old = driver(nodes[0].directUri)
    assert.equal((await config(old)).version, expected)
    assert.equal(await rows(old).countDocuments({}, { readPreference: 'secondaryPreferred' }), 3)
    console.log(
      'Recovered',
      phase,
      'with',
      recovered.members.length,
      'members and all acknowledged writes',
    )
  } finally {
    await stop()
    await Promise.allSettled(clients.map((c) => c.close(true)))
    await Promise.all(nodes.map((n) => n.close()))
    await f.close()
  }
}
if (process.env.MDB_RECONFIG_PAUSE) interrupt(process.env.MDB_RECONFIG_PAUSE)
else
  for (const phase of [
    'force-installed',
    'force-append',
    'force-commit',
    'joint-append',
    'joint-commit',
    'stable-append',
    'stable-commit',
  ])
    await verify(phase)
