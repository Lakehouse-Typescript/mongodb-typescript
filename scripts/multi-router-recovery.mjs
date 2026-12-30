import { startShardedCluster } from '../dist/server.js'
import assert from 'node:assert/strict'
import { randomBytes } from 'node:crypto'
import { spawn } from 'node:child_process'
import { once } from 'node:events'
import { writeFile, readFile, unlink } from 'node:fs/promises'
import { join } from 'node:path'
import { createInterface } from 'node:readline'
import { MongoClient } from 'mongodb'
import { Channel } from '../dist/replication/replica-channel.js'
import { shardServices } from './shard-fixture.mjs'
import { until } from './peer-fixture.mjs'

// Pause a disposable CLI router on either side of the publication RPC.
// Read through another router while the writer still holds its turn.
function interrupt(folder) {
  const call = Channel.prototype.call
  Channel.prototype.call = async function (request, ...rest) {
    if (request.action !== 'publish') return call.call(this, request, ...rest)
    const phase = await readFile(join(folder, 'arm'), 'utf8').catch(() => undefined)
    if (!phase) return call.call(this, request, ...rest)
    const published = phase === 'committed' || phase === 'cleanup'
    const result = published ? await call.call(this, request, ...rest) : undefined
    await writeFile(join(folder, 'reached'), phase)
    await until(() => readFile(join(folder, 'release'), 'utf8').catch(() => undefined))
    if (published) return result
    return call.call(this, request, ...rest)
  }
}

async function run() {
  const f = await shardServices({
    routerGroup: randomBytes(12).toString('hex'),
    replicasPerShard: 3,
  })
  const { ca, voters } = f.configServices
  const path = (n) => join(ca.folder, n)
  const live = new Set()
  let control
  async function launch(name, inject = false) {
    const child = spawn(
      process.execPath,
      [
        ...(inject ? ['--import', import.meta.url] : []),
        'dist/cli.js',
        '--port',
        '0',
        '--shard-directory',
        path(name),
        '--shard-network',
        path('network.json'),
      ],
      {
        env: { ...process.env, ...(inject ? { MDB_ROUTER_FAULT: ca.folder } : {}) },
        stdio: ['ignore', 'pipe', 'inherit'],
      },
    )
    const exit = once(child, 'exit')
    let client
    async function stop(signal = 'SIGTERM') {
      if (child.exitCode === null && child.signalCode === null) child.kill(signal)
      const [code, reason] = await exit
      await client?.close()
      live.delete(stop)
      if (signal === 'SIGKILL') assert.equal(reason, signal)
      else assert.equal(code, 0)
    }
    live.add(stop)
    const [uri] = await Promise.race([
      once(createInterface({ input: child.stdout }), 'line', {
        signal: AbortSignal.timeout(20000),
      }),
      exit.then(() => {
        throw Error('Router exited before opening its listener')
      }),
    ])
    client = new MongoClient(uri, {
      retryWrites: false,
      retryReads: false,
      serverSelectionTimeoutMS: 3000,
    })
    await client.connect()
    return { items: client.db('shop').collection('items'), admin: client.db('admin'), stop }
  }
  try {
    await writeFile(
      path('network.json'),
      JSON.stringify({
        ...f.networkShards,
        reconnectIntervalMS: 80,
        tls: { cert: ca.writer.file, key: ca.writer.file, ca: ca.caFile },
      }),
    )
    const b = await launch('second')
    control = await startShardedCluster({
      directory: path('control'),
      networkShards: { ...f.networkShards, reconnectIntervalMS: 80 },
      balancerIntervalMS: 600000,
    })
    await b.admin.command({ shardCollection: 'shop.items', key: { x: 1 } })
    await b.admin.command({ split: 'shop.items', middle: { x: 0 } })
    await b.admin.command({ moveChunk: 'shop.items', find: { x: 1 }, to: 'shard1' })
    await b.items.insertMany([
      { _id: 1, x: 1, n: 0 },
      { _id: 2, x: -1, n: 0 },
    ])
    const stream = b.items.watch([], { maxAwaitTimeMS: 150 })
    await stream.tryNext()
    const token = stream.resumeToken
    await stream.close()
    let count = 0
    for (const phase of ['prepared', 'committed', 'superseded', 'revoked', 'cleanup']) {
      const a = await launch('first', true)
      await writeFile(path('arm'), phase)
      const pending = a.items.updateOne({ x: 1 }, { $inc: { n: 100 } }).then(
        () => undefined,
        (e) => e,
      )
      await until(async () => (await readFile(path('reached'), 'utf8').catch(() => null)) === phase)
      await unlink(path('arm'))
      await unlink(path('reached'))
      const visible = phase === 'committed' || phase === 'cleanup' ? count + 100 : count
      assert.equal((await b.items.findOne({ x: 1 })).n, visible)
      if (phase === 'revoked' || phase === 'cleanup') {
        await until(() => control.config.primary && control.config.members.every((m) => m.online))
        await control.config.stepDown()
        await b.items.updateOne({ x: 1 }, { $inc: { n: 1 } })
        count += phase === 'cleanup' ? 101 : 1
        await writeFile(path('release'), 'yes')
        const failed = await pending
        if (phase === 'revoked') assert.equal(failed?.code, 112)
        else assert.equal(failed, undefined)
        await unlink(path('release'))
        assert.equal((await a.items.findOne({ x: 1 })).n, count)
        await a.stop()
      } else if (phase === 'superseded') {
        const old = (await Promise.all(voters.map((v) => v.status()))).findIndex((s) => s.primary)
        assert.ok(old >= 0)
        await voters[old].close()
        await until(async () =>
          (await Promise.all(voters.filter((v) => v.id !== old).map((v) => v.status()))).some(
            (s) => s.primary,
          ),
        )
        await b.items.updateOne({ x: 1 }, { $inc: { n: 1 } })
        count++
        await writeFile(path('release'), 'yes')
        // The connection was lost during the publication RPC. A router can
        // refresh its snapshot, but cannot replay an ambiguous operation.
        assert.equal((await pending)?.code, 64)
        await unlink(path('release'))
        await f.configServices.start(old)
        assert.equal((await a.items.findOne({ x: 1 })).n, count)
        await a.stop()
      } else {
        const waiting = b.items.updateOne({ x: 1 }, { $inc: { n: 1 } })
        await a.stop('SIGKILL')
        assert.ok(await pending)
        assert.equal((await waiting).modifiedCount, 1)
        count += phase === 'committed' ? 101 : 1
      }
      assert.equal((await b.items.findOne({ x: 1 })).n, count)
      console.log('Recovered', phase, 'with counter', count)
    }
    await b.stop()
    await control.close()
    const c = await launch('replacement')
    assert.equal((await c.items.findOne({ x: 1 })).n, 205)
    const replay = c.items.watch([], { resumeAfter: token, maxAwaitTimeMS: 100 })
    const updates = []
    for (let i = 0; i < 7; i++)
      updates.push((await until(() => replay.tryNext())).updateDescription.updatedFields.n)
    assert.deepEqual(updates, [1, 101, 102, 103, 104, 204, 205])
    assert.equal(await replay.tryNext(), null)
    await replay.close()
    await c.admin.command({ moveChunk: 'shop.items', find: { x: 1 }, to: 'shard0' })
    assert.equal((await c.items.findOne({ x: 1 })).n, 205)
    console.log('Two CLI router crashes, stale publication, stream replay and migration passed')
  } finally {
    await Promise.allSettled([...live].map((stop) => stop('SIGKILL')))
    await control?.close()
    await f.close()
  }
}
if (process.env.MDB_ROUTER_FAULT) interrupt(process.env.MDB_ROUTER_FAULT)
else await run()
