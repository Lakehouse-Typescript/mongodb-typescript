import assert from 'node:assert/strict'
import { fork } from 'node:child_process'
import fs from 'node:fs/promises'
import { syncBuiltinESMExports } from 'node:module'
import { once } from 'node:events'
import { tmpdir } from 'node:os'
import { join, dirname } from 'node:path'
import { readSnapshot } from '../dist/storage/storage.js'
import { MongoDB, EmbeddedClient } from '../dist/index.js'

// Intercept filesystem boundaries in disposable child processes only.
async function writer(path, phase, id) {
  const move = phase.startsWith('move-')
  if (move) phase = 'client-' + phase.slice(5)
  const multi = phase.startsWith('client-')
  if (multi) phase = phase.slice(7)
  const first = phase.startsWith('initial-')
  if (first) phase = phase.slice(8)
  const owner = multi
    ? await EmbeddedClient.open(first ? { path, incremental: true } : path)
    : await MongoDB.open(path)
  const db = multi ? owner.db('shop') : owner
  async function pause(point) {
    if (phase !== point) return
    const resume = once(process, 'message')
    process.send({ point })
    await resume
  }
  let syncFailures = 0
  let publications = 0
  let syncs = 0
  const rename = fs.rename,
    open = fs.open
  fs.rename = async (from, to) => {
    if (to === join(path + '.lock', 'active')) await pause('reserved')
    await rename(from, to)
    if (to === join(path + '.lock', 'active')) await pause('owned')
    if (to === path) {
      publications++
      await pause('published')
    }
  }
  fs.open = async (file, ...args) => {
    const handle = await open(file, ...args)
    const sync = handle.sync.bind(handle)
    if (file.startsWith(join(path + '.lock', 'active'))) {
      if (phase === 'partial') {
        const write = handle.writeFile.bind(handle)
        handle.writeFile = async (bytes) => {
          await write(bytes.subarray(0, Math.floor(bytes.length / 2)))
          await pause('partial')
          await write(bytes.subarray(Math.floor(bytes.length / 2)))
        }
      }
      handle.sync = async () => {
        if (phase === 'fail-sync') throw new Error('Injected file sync failure')
        await sync()
        await pause('synced')
      }
    } else if (dirname(file) === path + '.parts') {
      if (phase === 'segment-partial') {
        const write = handle.writeFile.bind(handle)
        handle.writeFile = async (bytes) => {
          const mid = Math.floor(bytes.length / 2)
          await write(bytes.subarray(0, mid))
          await pause('segment-partial')
          await write(bytes.subarray(mid))
        }
      }
      handle.sync = async () => {
        if (phase === 'fail-segment') throw Error('Injected segment sync failure')
        await sync()
        await pause('segment-synced')
      }
    } else if (file === path + '.parts') {
      handle.sync = async () => {
        if (phase === 'fail-parts') throw Error('Injected segment directory failure')
        await sync()
        await pause('segment-directory')
      }
    } else if (file === dirname(path)) {
      handle.sync = async () => {
        syncs++
        if (phase === 'fail-directory' || syncFailures > 0) {
          syncFailures--
          throw new Error('Injected directory sync failure')
        }
        await sync()
        await pause('durable')
      }
    }
    return handle
  }
  syncBuiltinESMExports()
  if (phase === 'driver-directory') {
    const { startServer } = await import('../dist/server.js')
    const { MongoClient, MongoWriteConcernError } = await import('mongodb')
    const server = await startServer(
      multi ? { client: owner, database: 'shop', transactions: true } : { db, transactions: true },
    )
    const client = new MongoClient(server.uri, { serverSelectionTimeoutMS: 3000 })
    const session = client.startSession()
    try {
      const c = client.db().collection('items')
      const change = async () => {
        await c.updateOne({ _id: 1 }, { $inc: { count: 1 } }, { session })
        if (multi)
          await client
            .db('audit')
            .collection('log')
            .updateOne({ _id: 1 }, { $inc: { count: -1 } }, { session })
      }
      syncFailures = 2
      session.startTransaction()
      await change()
      for (let i = 0; i < 2; i++) {
        await assert.rejects(session.commitTransaction(), (error) => {
          assert(error instanceof MongoWriteConcernError)
          assert.equal(error.code, 64)
          assert.equal(error.errInfo.published, true)
          assert(error.hasErrorLabel('UnknownTransactionCommitResult'))
          return true
        })
        assert.equal((await c.findOne({ _id: 1 })).count, 1)
      }
      await session.commitTransaction()
      await session.commitTransaction()
      assert.equal(publications, 1)
      assert.equal(syncs, 3)
      syncFailures = 1
      let calls = 0
      await session.withTransaction(
        async () => {
          calls++
          await change()
        },
        { timeoutMS: 5000 },
      )
      assert.equal(calls, 1)
      assert.equal(publications, 2)
      assert.equal(syncs, 5)
      assert.equal((await c.findOne({ _id: 1 })).count, 2)
    } finally {
      await session.endSession()
      await client.close()
      await server.close()
      await owner.close()
    }
    process.send({ publications, syncs })
    process.disconnect()
    return
  }
  await pause('race')
  let outcome
  try {
    if (move) await owner.renameCollection('shop.items', 'audit.log', { dropTarget: true })
    else
      await owner.transaction(async (tx) => {
        const c = (multi ? tx.db('shop') : tx).collection('items')
        await c.updateOne({ _id: 1 }, { $inc: { count: 1 } })
        await c.insertOne({ _id: id, name: 'winner' + id })
        if (multi) {
          await tx.db('audit').collection('log').insertOne({ _id: id, count: -1 })
          await tx.db('receipts').collection('new').insertOne({ _id: id })
        } else await c.createIndex({ name: 1 }, { unique: true })
      })
    outcome = { ok: true }
  } catch (e) {
    outcome = { ok: false, code: e.code, message: e.message, published: e.details?.published }
  }
  const inMemory = await db.collection('items').countDocuments()
  await owner.close()
  process.send({ outcome, inMemory })
  process.disconnect()
}

async function exercise() {
  const directory = await fs.mkdtemp(join(tmpdir(), 'mongodb-ts-crash-'))
  const children = new Set()
  const dbpath = (phase) => join(directory, phase + '.db')
  function spawn(path, point, id = 2) {
    const child = fork(new URL(import.meta.url), ['writer', path, point, String(id)], {
      stdio: ['ignore', 'ignore', 'inherit', 'ipc'],
    })
    children.add(child)
    const exit = once(child, 'exit')
    exit.then(() => children.delete(child))
    function read() {
      return Promise.race([
        once(child, 'message').then(([msg]) => msg),
        exit.then(([code, signal]) => {
          throw Error('Child exited before ' + point + ' message ' + [code, signal])
        }),
      ])
    }
    return { child, exit, read, ready: read() }
  }
  async function initialize(path) {
    const db = await MongoDB.open(path)
    const c = db.collection('items')
    await c.insertOne({ _id: 1, count: 0, name: 'base' })
    const token = c.watch().resumeToken
    await db.close()
    return token
  }
  async function verify(path, committed, token) {
    const db = await MongoDB.open(path)
    try {
      const c = db.collection('items')
      const rows = await c.find().sort({ _id: 1 }).toArray()
      assert.deepEqual(rows, [
        { _id: 1, count: Number(committed), name: 'base' },
        ...(committed ? [{ _id: 2, name: 'winner2' }] : []),
      ])
      assert.equal((await c.indexes()).length, committed ? 2 : 1)
      const stream = c.watch([], { resumeAfter: token })
      if (committed) {
        assert.equal((await stream.tryNext()).operationType, 'update')
        assert.equal((await stream.tryNext()).operationType, 'insert')
      }
      assert.equal(await stream.tryNext(), null)
      await stream.close()
      await c.insertOne({ _id: 3, name: 'next' })
      assert.equal((await c.validate()).valid, true)
    } finally {
      await db.close()
    }
    const reopened = await MongoDB.open(path)
    assert.equal(await reopened.collection('items').countDocuments(), committed ? 3 : 2)
    await reopened.close()
    await assert.rejects(fs.stat(path + '.lock'), { code: 'ENOENT' })
  }
  async function initializeClient(path, incremental) {
    const client = await EmbeddedClient.open({ path, incremental })
    await client.transaction(async (tx) => {
      const c = tx.db('shop').collection('items')
      await c.createIndex({ name: 1 }, { unique: true })
      await c.insertOne({ _id: 1, name: 'base', count: 0 })
      await tx.db('audit').collection('log').insertOne({ _id: 1, count: 0 })
    })
    const token = client.watch().resumeToken
    await client.close()
    return token
  }
  async function verifyClient(path, token, winner) {
    const client = await EmbeddedClient.open(path)
    const shop = client.db('shop').collection('items')
    const audit = client.db('audit').collection('log')
    const receipt = client.db('receipts').collection('new')
    try {
      assert.equal((await shop.findOne({ _id: 1 })).count, winner ? 1 : 0)
      assert.deepEqual(
        (await shop.find().toArray()).map((r) => r._id),
        winner ? [1, winner] : [1],
      )
      assert.deepEqual(
        (await audit.find().toArray()).map((r) => r._id),
        winner ? [1, winner] : [1],
      )
      assert.deepEqual(await receipt.find().toArray(), winner ? [{ _id: winner }] : [])
      assert.equal((await shop.indexes()).length, 2)
      assert.equal((await shop.validate()).valid, true)
      const changes = client.watch([], { resumeAfter: token })
      if (winner) {
        let previous
        for (const db of ['shop', 'shop', 'audit', 'receipts']) {
          const event = await changes.tryNext()
          assert.equal(event.ns.db, db)
          if (previous) assert.deepEqual(event.clusterTime, previous.clusterTime)
          previous = event
        }
      }
      assert.equal(await changes.tryNext(), null)
      await changes.close()
      await client.transaction(async (tx) => {
        await tx.db('shop').collection('items').insertOne({ _id: 99, name: 'after recovery' })
        await tx.db('audit').collection('log').insertOne({ _id: 99 })
      })
    } finally {
      await client.close()
    }
    const reopened = await EmbeddedClient.open(path)
    assert.equal(
      (await reopened.db('shop').collection('items').findOne({ _id: 99 })).name,
      'after recovery',
    )
    assert.equal((await reopened.db('audit').collection('log').findOne({ _id: 99 }))._id, 99)
    await reopened.close()
    await assert.rejects(fs.stat(path + '.lock'), { code: 'ENOENT' })
  }
  async function verifyParts(path) {
    const head = await readSnapshot(await fs.readFile(path))
    const expected = head.parts.map((id) => 'mdbts-' + head.scope + '-' + id + '.segment').sort()
    assert.deepEqual((await fs.readdir(path + '.parts')).sort(), expected)
    await fs.rm(path + '.parts', { recursive: true })
  }
  try {
    const phases = ['reserved', 'owned', 'partial', 'synced', 'published']
    if (process.platform !== 'win32') phases.push('durable')
    for (const phase of phases) {
      const path = dbpath(phase)
      const token = await initialize(path)
      const { child, exit, ready } = spawn(path, phase)
      assert.deepEqual(await ready, { point: phase })
      child.kill('SIGKILL')
      await exit
      await verify(path, ['published', 'durable'].includes(phase), token)
      console.log('Recovered after', phase)
    }
    for (const phase of process.platform === 'win32'
      ? ['fail-sync']
      : ['fail-sync', 'fail-directory']) {
      const path = dbpath(phase)
      const token = await initialize(path)
      const { ready, exit } = spawn(path, phase)
      const { outcome, inMemory } = await ready
      assert.equal(outcome.ok, false)
      const committed = phase === 'fail-directory'
      if (committed) {
        assert.equal(outcome.code, 64)
        assert.equal(outcome.published, true)
      } else assert.match(outcome.message, /Injected file sync failure/)
      assert.equal(inMemory, committed ? 2 : 1)
      await exit
      await verify(path, committed, token)
      console.log('Verified', phase)
    }
    if (process.platform !== 'win32') {
      const path = dbpath('driver-directory')
      const token = await initialize(path)
      const { ready, exit } = spawn(path, 'driver-directory')
      assert.deepEqual(await ready, { publications: 2, syncs: 5 })
      await exit
      const db = await MongoDB.open(path)
      const c = db.collection('items')
      assert.equal((await c.findOne({ _id: 1 })).count, 2)
      const stream = c.watch([], { resumeAfter: token })
      for (const count of [1, 2])
        assert.equal((await stream.tryNext()).updateDescription.updatedFields.count, count)
      assert.equal(await stream.tryNext(), null)
      await stream.close()
      await db.close()
      console.log(
        'Manual and automatic driver commit retries synced each transaction once without replay',
      )
    }
    for (const phase of phases) {
      const path = dbpath('move-' + phase)
      const checkpoint = await initializeClient(path)
      const { child, exit, ready } = spawn(path, 'move-' + phase)
      assert.deepEqual(await ready, { point: phase })
      child.kill('SIGKILL')
      await exit
      const moved = ['published', 'durable'].includes(phase)
      const client = await EmbeddedClient.open(path)
      try {
        const from = client.db('shop').collection('items'),
          to = client.db('audit').collection('log')
        assert.deepEqual(await from.findOne(), moved ? null : { _id: 1, name: 'base', count: 0 })
        assert.deepEqual(
          await to.findOne(),
          moved ? { _id: 1, name: 'base', count: 0 } : { _id: 1, count: 0 },
        )
        assert.deepEqual(
          (await (moved ? to : from).indexes()).map((i) => i.name),
          ['_id_', 'name_1'],
        )
        const changes = client.watch([], { resumeAfter: checkpoint, showExpandedEvents: true })
        const operations = []
        for (let event; (event = await changes.tryNext());) operations.push(event.operationType)
        assert.deepEqual(
          operations,
          moved ? ['create', 'createIndexes', 'insert', 'rename', 'drop'] : [],
        )
        await to.insertOne({ _id: 3, name: 'recovered' })
      } finally {
        await client.close()
      }
      const reader = await EmbeddedClient.open(path)
      assert.equal(await reader.db('audit').collection('log').countDocuments(), 2)
      await reader.close()
    }
    console.log(
      'Recovered source, replacement, indexes and rename history across ' +
        phases.length +
        ' crash boundaries',
    )
    for (const phase of phases) {
      const path = dbpath('client-' + phase)
      const token = await initializeClient(path)
      const { child, exit, ready } = spawn(path, 'client-' + phase)
      assert.deepEqual(await ready, { point: phase })
      child.kill('SIGKILL')
      await exit
      await verifyClient(path, token, ['published', 'durable'].includes(phase) ? 2 : undefined)
    }
    for (const phase of process.platform === 'win32'
      ? ['fail-sync']
      : ['fail-sync', 'fail-directory']) {
      const path = dbpath('client-' + phase)
      const token = await initializeClient(path)
      const { ready, exit } = spawn(path, 'client-' + phase)
      const { outcome, inMemory } = await ready
      assert.equal(outcome.ok, false)
      const committed = phase === 'fail-directory'
      if (committed) assert.equal(outcome.published, true)
      else assert.match(outcome.message, /Injected file sync failure/)
      assert.equal(inMemory, committed ? 2 : 1)
      await exit
      await verifyClient(path, token, committed ? 2 : undefined)
    }
    if (process.platform !== 'win32') {
      const path = dbpath('client-driver-directory')
      await initializeClient(path)
      const { ready, exit } = spawn(path, 'client-driver-directory')
      assert.deepEqual(await ready, { publications: 2, syncs: 5 })
      await exit
      const client = await EmbeddedClient.open(path)
      assert.equal((await client.db('shop').collection('items').findOne()).count, 2)
      assert.equal((await client.db('audit').collection('log').findOne()).count, -2)
      await client.close()
    }
    console.log(
      'Recovered three databases and one change history across',
      phases.length,
      'crash boundaries and sync failures',
    )
    const boundaries = ['segment-partial', 'segment-synced', ...phases]
    const failures = ['fail-segment', 'fail-sync']
    if (process.platform !== 'win32') {
      boundaries.push('segment-directory')
      failures.push('fail-parts', 'fail-directory')
    }
    for (const phase of ['segment-partial', 'segment-synced', 'partial', 'synced']) {
      const path = dbpath('initial-' + phase)
      const { child, ready, exit } = spawn(path, 'client-initial-' + phase)
      assert.deepEqual(await ready, { point: phase })
      child.kill('SIGKILL')
      await exit
      await assert.rejects(fs.stat(path), { code: 'ENOENT' })
      const token = await initializeClient(path, true)
      await verifyClient(path, token)
      await verifyParts(path)
    }
    console.log('Reclaimed interrupted first commits before a manifest existed')
    for (const checkpointInterval of [1, 4]) {
      for (const phase of [...boundaries, ...failures]) {
        const path = dbpath('incremental-' + checkpointInterval + '-' + phase)
        const token = await initializeClient(path, { checkpointInterval })
        const { child, ready, exit } = spawn(path, 'client-' + phase)
        const committed = ['published', 'durable', 'fail-directory'].includes(phase)
        if (failures.includes(phase)) {
          const { outcome, inMemory } = await ready
          assert.equal(outcome.ok, false)
          assert.equal(!!outcome.published, committed)
          assert.match(outcome.message, committed ? /published/ : /Injected/)
          assert.equal(inMemory, committed ? 2 : 1)
        } else {
          assert.deepEqual(await ready, { point: phase })
          child.kill('SIGKILL')
        }
        await exit
        await verifyClient(path, token, committed ? 2 : undefined)
        await verifyParts(path)
      }
    }
    console.log(
      'Incremental commits and checkpoints each recovered across',
      boundaries.length,
      'crash points and',
      failures.length,
      'sync failures',
    )
    for (const incremental of [false, true]) {
      const path = dbpath(incremental ? 'incremental-race' : 'client-race')
      const token = await initializeClient(path, incremental)
      const group = Array.from({ length: 6 }, (_, i) => spawn(path, 'client-race', i + 2))
      await Promise.all(group.map((p) => p.ready))
      const results = await Promise.all(
        group.map(async (p) => {
          const response = p.read()
          p.child.send('go')
          const { outcome } = await response
          await p.exit
          return outcome
        }),
      )
      assert.equal(results.filter((r) => r.ok).length, 1)
      assert(results.every((r) => r.ok || r.code === 112))
      await verifyClient(path, token, results.findIndex((r) => r.ok) + 2)
      if (incremental) await verifyParts(path)
      console.log(
        'Exactly one six-process client transaction published all databases',
        incremental ? 'incrementally' : 'in a snapshot',
      )
    }
    const live = dbpath('live')
    const token = await initialize(live)
    const paused = spawn(live, 'synced')
    assert.equal((await paused.ready).point, 'synced')
    const other = await MongoDB.open(live)
    await assert.rejects(other.collection('items').insertOne({ _id: 88 }), { code: 112 })
    await other.close()
    const success = paused.read()
    paused.child.send('go')
    assert.equal((await success).outcome.ok, true)
    await paused.exit
    await verify(live, true, token)
    console.log('Protected active writer')
    if (process.platform !== 'win32') {
      // Model a suspended writer resuming after its reservation has been reclaimed.
      const path = dbpath('delayed')
      await initialize(path)
      const writer = spawn(path, 'synced')
      assert.equal((await writer.ready).point, 'synced')
      const folder = join(path + '.lock', 'active')
      const [token] = await fs.readdir(folder)
      await fs.utimes(join(folder, token), new Date(0), new Date(0))
      const next = await MongoDB.open(path)
      await next.collection('items').insertOne({ _id: 22, name: 'replacement' })
      await next.close()
      const outcome = writer.read()
      writer.child.send('go')
      assert.equal((await outcome).outcome.code, 112)
      await writer.exit
      const check = await MongoDB.open(path)
      assert.deepEqual(
        (await check.collection('items').find().toArray()).map((row) => row._id),
        [1, 22],
      )
      await check.close()
      console.log('Prevented a delayed writer from overwriting a newer commit')
    }
    const race = dbpath('race')
    await initialize(race)
    const group = Array.from({ length: 6 }, (_, i) => spawn(race, 'race', i + 2))
    await Promise.all(group.map((p) => p.ready))
    const results = await Promise.all(
      group.map(async (p) => {
        const response = p.read()
        p.child.send('go')
        const result = await response
        await p.exit
        return result.outcome
      }),
    )
    assert.equal(results.filter((x) => x.ok).length, 1, JSON.stringify(results))
    assert(
      results.every((x) => x.ok || x.code === 112),
      JSON.stringify(results),
    )
    const winner = results.findIndex((x) => x.ok) + 2
    const db = await MongoDB.open(race)
    assert.deepEqual(
      (await db.collection('items').find().sort({ _id: 1 }).toArray()).map((d) => d._id),
      [1, winner],
    )
    assert.equal((await db.collection('items').validate()).valid, true)
    await db.close()
    for (const mode of ['clean', 'legacy-published', 'legacy-before', 'dead', 'empty']) {
      for (let round = 0; round < 12; round++) {
        const path = dbpath(mode + round)
        await initialize(path)
        const handles = await Promise.all(Array.from({ length: 10 }, () => MongoDB.open(path)))
        const lock = path + '.lock'
        if (mode === 'legacy-published') await fs.link(path, lock)
        if (mode === 'legacy-before') {
          const name = path + '.' + crypto.randomUUID() + '.tmp'
          await initialize(name)
          await fs.link(name, lock)
        }
        if (mode === 'dead' || mode === 'empty') {
          const active = join(lock, 'active')
          await fs.mkdir(active, { recursive: true })
          if (mode === 'dead') {
            const token = join(active, 'writer-2147483647-' + crypto.randomUUID())
            await fs.writeFile(token, 'interrupted')
            await fs.utimes(token, new Date(0), new Date(0))
          }
        }
        const results = await Promise.allSettled(
          handles.map((h, i) => h.collection('items').insertOne({ _id: i + 2 })),
        )
        await Promise.all(handles.map((h) => h.close()))
        const commits = results.filter((x) => x.status === 'fulfilled')
        assert.equal(commits.length, 1, mode + ' ' + JSON.stringify(results))
        for (const result of results)
          if (result.status === 'rejected')
            assert.equal(result.reason.code, 112, mode + ' ' + result.reason)
        const fresh = await MongoDB.open(path)
        const rows = await fresh.collection('items').find().sort({ _id: 1 }).toArray()
        assert.deepEqual(
          rows.map((row) => row._id),
          [1, commits[0].value.insertedId],
        )
        await fresh.close()
      }
    }
    console.log('60 ten-writer races recovered with 60 commits and 540 conflicts')
    const leftovers = (await fs.readdir(directory)).filter((name) => !name.endsWith('.db'))
    assert.deepEqual(leftovers, [])
    console.log('One winner and five conflicts in a six-process write race')
  } finally {
    await Promise.all(
      [...children].map(async (child) => {
        const exit = once(child, 'exit')
        child.kill('SIGKILL')
        await exit
      }),
    )
    await fs.rm(directory, { recursive: true, force: true })
  }
}
if (process.argv[2] === 'writer')
  await writer(process.argv[3], process.argv[4], Number(process.argv[5]))
else await exercise()
