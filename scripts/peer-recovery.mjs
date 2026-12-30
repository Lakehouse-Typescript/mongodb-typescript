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

// Test-only preload. Pause one CLI process after its proposal is durable or
// just before its local commit marker is renamed, following a majority vote.
function pauseWriter() {
  let phase
  process.on('message', (point) => {
    phase = point
    process.send('armed')
  })
  const rename = fs.rename
  fs.rename = async (from, to) => {
    if (phase && to.endsWith('/peer.bson')) {
      const { tail, committed } = await readSnapshot(await fs.readFile(from))
      if (phase === 'accepted' && tail.index > committed.index) {
        await rename(from, to)
        process.send(phase)
        await new Promise(() => {})
      }
      if (phase === 'majority' && tail.index === committed.index) {
        process.send(phase)
        await new Promise(() => {})
      }
    }
    return rename(from, to)
  }
  syncBuiltinESMExports()
}
async function verify() {
  const f = await fixture(3, 1000)
  const nodes = [],
    clients = [],
    pending = []
  const members = f.configs[0].members
  const command = (id, cmd) => direct[id].db('admin').command(cmd)
  const driver = (uri, options = {}) => {
    const c = new MongoClient(uri, {
      serverSelectionTimeoutMS: 10000,
      heartbeatFrequencyMS: 500,
      ...options,
    })
    clients.push(c)
    return c
  }
  const direct = members.map((m) =>
    driver('mongodb://127.0.0.1:' + m.port + '/test?directConnection=true', {
      retryWrites: false,
      serverSelectionTimeoutMS: 900,
      socketTimeoutMS: 3000,
    }),
  )
  const data = (c, db = 'test') => c.db(db).collection('rows')
  const all = { writeConcern: { w: 3, wtimeoutMS: 10000 } }
  async function start(id) {
    const config = join(f.ca.folder, 'peer-' + id + '.json')
    const file = f.keys[id].file
    await fs.writeFile(
      config,
      JSON.stringify({ ...f.configs[id], peerTLS: { key: file, cert: file, ca: f.ca.caFile } }),
    )
    const p = (nodes[id] = fork(
      fileURLToPath(new URL('../dist/cli.js', import.meta.url)),
      ['--peer-config', config],
      {
        execArgv: ['--import', import.meta.url],
        env: { ...process.env, MDB_PEER_TEST: '1' },
        stdio: ['ignore', 'pipe', 'inherit', 'ipc'],
      },
    ))
    return Promise.race([
      once(p.stdout, 'data').then(([line]) => line.toString().trim()),
      once(p, 'exit').then(([code]) => {
        throw Error('Member exited before startup ' + code)
      }),
    ])
  }
  async function kill(id) {
    const p = nodes[id]
    if (!p || p.exitCode !== null || p.signalCode !== null) return
    const exited = once(p, 'exit')
    p.kill('SIGKILL')
    await exited
  }
  async function primary(skip = -1) {
    return (
      await until(async () => {
        const answers = await Promise.all(
          direct.map(
            async (_, i) => i !== skip && (await command(i, { hello: 1 }).catch(() => undefined)),
          ),
        )
        const index = answers.findIndex((h) => h?.isWritablePrimary)
        if (index !== -1 && answers.every((h, i) => i === skip || h?.primary === answers[index].me))
          return { index }
      })
    ).index
  }
  const meta = async (id) =>
    readSnapshot(await fs.readFile(join(f.configs[id].directory, 'peer.bson')))
  try {
    const uris = await Promise.all(members.map((_, id) => start(id)))
    assert.equal(new Set(uris).size, 1)
    const c = driver(uris[0])
    await data(c).insertOne({ _id: 'base' }, all)
    for (const phase of ['accepted', 'majority']) {
      const id = await primary()
      const child = nodes[id]
      const signal = () =>
        once(child, 'message', { signal: AbortSignal.timeout(12000) }).then(([value]) => value)
      const armed = signal()
      child.send(phase)
      assert.equal(await armed, 'armed')
      const paused = signal()
      const result = direct[id]
        .withSession(async (session) => {
          session.startTransaction()
          for (const db of ['test', 'other'])
            await data(direct[id], db).insertOne({ _id: phase }, { session })
          await session.commitTransaction()
        })
        .catch((error) => error)
      pending.push(result)
      assert.equal(await paused, phase)
      const state = await meta(id)
      assert.ok(state.tail.index > state.committed.index)
      await kill(id)
      await primary(id)
      for (const db of ['test', 'other'])
        assert.equal(await data(c, db).countDocuments({ _id: phase }), Number(phase === 'majority'))
      await start(id)
      await data(c).insertOne({ _id: 'after-' + phase }, all)
      assert.equal(
        await data(direct[id]).countDocuments(
          { _id: phase },
          { readPreference: 'secondaryPreferred' },
        ),
        Number(phase === 'majority'),
      )
      console.log('Recovered a cross-database transaction after SIGKILL at ' + phase)
    }
    for (const delayed of [false, true]) {
      const id = await primary()
      const others = members.map((_, i) => i).filter((i) => i !== id)
      const minority = 'minority' + delayed,
        survived = 'survived' + delayed
      if (delayed) others.forEach((i) => nodes[i].kill('SIGSTOP'))
      else await Promise.all(others.map(kill))
      await assert.rejects(
        data(direct[id]).insertOne({ _id: minority }, { writeConcern: { w: 1 } }),
      )
      await until(async () => !(await command(id, { hello: 1 })).isWritablePrimary)
      assert.equal(
        await data(direct[id]).countDocuments(
          { _id: minority },
          { readPreference: 'secondaryPreferred' },
        ),
        0,
      )
      nodes[id].kill('SIGSTOP')
      if (delayed) others.forEach((i) => nodes[i].kill('SIGCONT'))
      else await Promise.all(others.map(start))
      const next = await primary(id)
      await data(direct[next]).insertOne({ _id: survived }, { writeConcern: { w: 'majority' } })
      nodes[id].kill('SIGCONT')
      await primary()
      await data(c).insertOne({ _id: 'healed' + delayed }, all)
      // SIGSTOP can buffer the proposal on both peers even after the sender times out.
      // A lost acknowledgement has an unknown outcome until a new majority is elected.
      const expected = delayed ? await data(c).countDocuments({ _id: minority }) : 0
      for (const d of direct) {
        assert.equal(
          await data(d).countDocuments({ _id: minority }, { readPreference: 'secondaryPreferred' }),
          expected,
        )
        assert.equal(
          await data(d).countDocuments({ _id: survived }, { readPreference: 'secondaryPreferred' }),
          1,
        )
      }
      console.log(
        'An isolated primary refused w:1 and rejoined the new majority with ' +
          (delayed ? 'delayed' : 'disconnected') +
          ' peers',
      )
    }
    for (let i = 0; i < 5; i++) {
      const winner = await primary()
      await data(c).insertOne({ _id: i }, { writeConcern: { w: 'majority' } })
      await kill(winner)
      await primary(winner)
      assert.equal(await data(c).countDocuments({ _id: i }), 1)
      await start(winner)
      await data(c).insertOne({ _id: 'sync' + i }, all)
    }
    console.log('Preserved every majority write across five immediate primary exits')
    const leader = await primary()
    const archive = (leader + 2) % 3
    async function configure(current, seconds) {
      const { config } = await command(current, { replSetGetConfig: 1 })
      config.version++
      Object.assign(config.members[archive], {
        priority: 0,
        secondaryDelaySecs: seconds,
        hidden: true,
      })
      await command(current, { replSetReconfig: config, maxTimeMS: 10000 })
    }
    await configure(leader, 120)
    await until(
      async () => Number((await command(archive, { hello: 1 })).secondaryDelaySecs) === 120,
    )
    const id = 'delayed-transaction'
    await direct[leader].withSession(async (session) => {
      session.startTransaction({ writeConcern: { w: 2, wtimeoutMS: 10000 } })
      for (const db of ['test', 'other'])
        await data(direct[leader], db).insertOne({ _id: id }, { session })
      await session.commitTransaction()
    })
    for (let i = 0; i < 9; i++)
      await data(direct[leader]).insertOne(
        { _id: 'delayed-' + i },
        { writeConcern: { w: 2, wtimeoutMS: 10000 } },
      )
    await until(
      async () => (await meta(archive)).committed.index === (await meta(leader)).committed.index,
    )
    const checkArchive = async (expected) => {
      for (const db of ['test', 'other']) {
        const count = await data(direct[archive], db).countDocuments(
          { _id: id },
          { readPreference: 'secondaryPreferred' },
        )
        assert.equal(count, expected)
      }
    }
    await checkArchive(0)
    await kill(archive)
    await start(archive)
    await primary()
    await checkArchive(0)
    await kill(leader)
    const next = await primary(leader)
    assert.notEqual(next, archive)
    await checkArchive(0)
    for (const db of ['test', 'other'])
      assert.equal(await data(direct[next], db).countDocuments({ _id: id }), 1)
    await start(leader)
    await primary()
    await configure(next, 0)
    await data(direct[next]).insertOne({ _id: 'after-delay' }, all)
    await checkArchive(1)
    assert.equal(
      await data(direct[archive]).countDocuments(
        { _id: /^delayed-[0-9]$/ },
        { readPreference: 'secondaryPreferred' },
      ),
      9,
    )
    console.log(
      'Recovered a delayed cross-database transaction through two SIGKILLs and a primary election',
    )
  } finally {
    await Promise.all(nodes.map((_, i) => kill(i)))
    await Promise.all(clients.map((c) => c.close(true)))
    await Promise.allSettled(pending)
    await f.close()
  }
}
if (process.env.MDB_PEER_TEST) pauseWriter()
else await verify()
