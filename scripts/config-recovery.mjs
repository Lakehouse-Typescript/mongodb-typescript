import assert from 'node:assert/strict'
import fs from 'node:fs/promises'
import childProcess from 'node:child_process'
import { syncBuiltinESMExports } from 'node:module'
import { createInterface } from 'node:readline'
import { until } from './peer-fixture.mjs'
import { shardServices } from './shard-fixture.mjs'
import { once } from 'node:events'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { setTimeout as delay } from 'node:timers/promises'
import { MongoClient } from 'mongodb'
import { startShardedCluster } from '../dist/server.js'
import { readSnapshot } from '../dist/storage/storage.js'

// Inject faults only in the forked configuration and shard processes under test.
function preload(directory) {
  const fork = childProcess.fork
  childProcess.fork = (module, args, options) =>
    fork(module, args, {
      ...options,
      env: { ...process.env, MDB_CONFIG_FAULT: directory },
      execArgv: ['--import', import.meta.url],
    })
  syncBuiltinESMExports()
  return () => {
    childProcess.fork = fork
    syncBuiltinESMExports()
  }
}
function interrupt(directory) {
  const rename = fs.rename
  fs.rename = async (from, to) => {
    if (!to.endsWith('/peer.bson') && !to.endsWith('/decision.bson')) return rename(from, to)
    const phase = await fs
      .readFile(join(directory, 'arm-' + process.pid), 'utf8')
      .catch(() => undefined)
    if (!phase) return rename(from, to)
    if (to.endsWith('/peer.bson')) {
      const { tail, committed } = await readSnapshot(await fs.readFile(from))
      if (phase === 'accepted' && tail.index > committed.index) await rename(from, to)
      else if (phase === 'published' && tail.index === committed.index) await rename(from, to)
      else if (phase !== 'majority' || tail.index !== committed.index) return rename(from, to)
      await fs.writeFile(join(directory, 'observed'), phase)
      process.kill(process.pid, 'SIGKILL')
    } else {
      if (phase === 'after') await rename(from, to)
      await fs.writeFile(join(directory, 'reached-' + process.pid), phase)
    }
    await new Promise(() => {})
  }
  syncBuiltinESMExports()
}
const ns = 'shop.items',
  move = { moveChunk: ns, find: { x: 1 }, to: 'shard1' }
async function prepare(directory, networkShards) {
  const cluster = await startShardedCluster({
    directory,
    configServers: 3,
    networkShards,
    replicasPerShard: networkShards ? 1 : 3,
  })
  const client = new MongoClient(cluster.uri, { retryWrites: false, retryReads: false })
  const admin = client.db('admin'),
    items = client.db('shop').collection('items')
  await admin.command({ shardCollection: ns, key: { x: 1 } })
  await admin.command({ split: ns, middle: { x: 0 } })
  const stream = items.watch([], { maxAwaitTimeMS: 30 })
  assert.equal(await stream.tryNext(), null)
  await fs.writeFile(join(directory, 'checkpoint.json'), JSON.stringify(stream.resumeToken))
  await stream.close()
  await items.insertMany([
    { _id: 1, x: -1 },
    { _id: 2, x: 1 },
  ])
  return { cluster, client, admin, items }
}
async function check(directory, counts, networkShards) {
  const cluster = await startShardedCluster({ directory, networkShards })
  const client = new MongoClient(cluster.uri)
  try {
    const rows = await client.db('shop').collection('items').find().sort({ x: 1 }).toArray()
    assert.deepEqual(
      rows.map((r) => r.x),
      counts[0] + counts[1] === 4 ? [-2, -1, 1, 2] : [-1, 1],
    )
    for (const [i, shard] of cluster.shards.entries())
      for (const member of shard.members) {
        assert.equal((await member.stats()).find((t) => t.ns === ns)?.count ?? 0, counts[i])
      }
    const checkpoint = JSON.parse(await fs.readFile(join(directory, 'checkpoint.json'), 'utf8'))
    const replay = client
      .db('shop')
      .collection('items')
      .watch([], { resumeAfter: checkpoint, maxAwaitTimeMS: 30 })
    const events = []
    for (const id of rows.map((row) => row._id).sort()) {
      const event = await replay.tryNext()
      assert.equal(event?.operationType, 'insert')
      assert.deepEqual(event.documentKey, { x: rows.find((row) => row._id === id).x, _id: id })
      events.push(event)
    }
    assert.equal(await replay.tryNext(), null)
    if (events.length === 4) {
      assert.ok(events[2].lsid)
      assert.deepEqual(events[2].lsid, events[3].lsid)
      assert.deepEqual(events[2].txnNumber, events[3].txnNumber)
    }
    await replay.close()
    await client.db('admin').command({ split: ns, middle: { x: 3 } })
  } finally {
    await client.close()
    await cluster.close()
  }
}
async function configFailure(directory, phase, services) {
  const { cluster, client, admin, items } = await prepare(directory, services?.networkShards)
  const counts = phase === 'accepted' ? [2, 0] : [1, 1]
  try {
    const original = cluster.config.primary
    await fs.writeFile(join(directory, 'arm-' + original.pid), phase)
    if (phase === 'accepted') await assert.rejects(admin.command(move))
    else assert.equal((await admin.command(move)).ok, 1)
    assert.equal(await fs.readFile(join(directory, 'observed'), 'utf8'), phase)
    assert.notEqual(cluster.config.primary, original)
    assert.equal(await items.countDocuments(), 2)
    assert.deepEqual(
      await Promise.all(
        cluster.shards.map(async (s) => (await s.stats()).find((t) => t.ns === ns)?.count ?? 0),
      ),
      counts,
    )
    if (services) {
      const f = services.configServices
      const [code, signal] = await f.voters[original.id].exit
      assert.equal(code, null)
      assert.equal(signal, 'SIGKILL')
      await f.start(original.id)
      await until(() => original.online)
      await until(
        async () =>
          (await original.status()).revision === (await cluster.config.primary.status()).revision,
      )
    } else await original.restart()
    const statuses = await Promise.all(cluster.config.members.map((m) => m.status()))
    assert.equal(new Set(statuses.map((s) => s.revision)).size, 1)
  } finally {
    await client.close()
    await cluster.close()
  }
  await check(directory, counts, services?.networkShards)
}
async function networkFailure(directory, phase) {
  const services = await shardServices({ configServers: 3 }, async (f, id) => {
    const file = join(f.ca.folder, 'config-' + id + '.json')
    await fs.writeFile(file, JSON.stringify(f.cli(id)))
    const child = childProcess.spawn(
      process.execPath,
      ['--import', import.meta.url, 'dist/cli.js', '--config-member-config', file],
      {
        env: { ...process.env, MDB_CONFIG_FAULT: directory },
        stdio: ['ignore', 'pipe', 'inherit'],
      },
    )
    const exit = once(child, 'exit')
    f.voters[id] = {
      exit,
      async close() {
        if (child.exitCode === null && child.signalCode === null) child.kill('SIGTERM')
        await exit
      },
    }
    await Promise.race([
      once(createInterface({ input: child.stdout }), 'line', {
        signal: AbortSignal.timeout(15000),
      }),
      exit.then(() => {
        throw Error('Configuration service exited during startup')
      }),
    ])
  })
  try {
    await configFailure(directory, phase, services)
  } finally {
    await services.close()
  }
}
async function writeDuringFailure(directory, phase) {
  preload(directory)
  const { cluster, client, admin, items } = await prepare(directory)
  await admin.command(move)
  const members = cluster.shards[0].members
  for (const m of members) await fs.writeFile(join(directory, 'arm-' + m.pid), phase)
  const pending = client.withSession(async (session) => {
    session.startTransaction()
    await items.insertOne({ _id: 3, x: -2 }, { session })
    await items.insertOne({ _id: 4, x: 2 }, { session })
    await session.commitTransaction()
  })
  await Promise.race([
    pending,
    (async () => {
      for (;;) {
        if (
          (await fs.readdir(directory)).filter((f) => f.startsWith('reached-')).length ===
          members.length
        ) {
          process.send(phase)
          await new Promise(() => {})
        }
        await delay(10)
      }
    })(),
  ])
  throw Error('Unexpected transaction completion')
}
async function dataFailure(directory, phase) {
  const child = childProcess.fork(new URL(import.meta.url), [directory, phase], { execArgv: [] })
  const exited = once(child, 'exit')
  try {
    const [observed] = await Promise.race([
      once(child, 'message', { signal: AbortSignal.timeout(25000) }),
      exited,
    ])
    assert.equal(observed, phase)
  } finally {
    if (!child.exitCode && !child.signalCode) child.kill('SIGKILL')
    await exited
  }
  await check(directory, phase === 'before' ? [1, 1] : [2, 2])
}
if (process.env.MDB_CONFIG_FAULT) interrupt(process.env.MDB_CONFIG_FAULT)
else if (process.send) await writeDuringFailure(process.argv[2], process.argv[3])
else {
  const directory = await fs.mkdtemp(join(tmpdir(), 'config-crash-'))
  try {
    const network = process.argv.includes('--network-shards')
    if (!network)
      for (const phase of ['before', 'after']) await dataFailure(join(directory, phase), phase)
    for (const phase of ['accepted', 'majority', 'published']) {
      const path = join(directory, phase)
      if (network) {
        await networkFailure(path, phase)
        console.log('Recovered network configuration primary at', phase)
        continue
      }
      const undo = preload(path)
      try {
        await configFailure(path, phase)
      } finally {
        undo()
      }
    }
    console.log(
      network
        ? 'Three network configuration primary crashes passed with stream replay'
        : 'Three configuration primary crashes and two cross-shard transaction crashes passed with stream replay',
    )
  } finally {
    await fs.rm(directory, { recursive: true, force: true })
  }
}
