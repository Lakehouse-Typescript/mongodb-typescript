import { configEngine } from '../dist/cluster/config-engine.js'
import { createServer } from 'node:net'
import { once } from 'node:events'
import { test } from 'node:test'
import assert from 'node:assert/strict'
import { join } from 'node:path'
import { readFile, readdir, writeFile, rename } from 'node:fs/promises'
import { MongoClient } from 'mongodb'
import { configFixture } from '../scripts/config-fixture.mjs'
import { until } from '../scripts/peer-fixture.mjs'
import { startConfigMember, startShardMember, startShardedCluster } from '../dist/server.js'

const ns = 'shop.items'
async function setup(t, count = 3) {
  const f = await configFixture(count)
  const { ca, clusterId, configServers, voters, settings, start } = f
  const directory = join(ca.folder, 'router')
  const shards = { east: [], west: [] }
  const tls = ({ cert, key }) => ({ cert, key, ca: ca.ca })
  const networkShards = {
    clusterId,
    configServers,
    tls: tls(ca.writer),
    shards,
    reconnectIntervalMS: 100,
  }
  const services = []
  let cluster, client
  async function close() {
    await client?.close()
    await cluster?.close()
  }
  t.after(async () => {
    await close()
    await Promise.all(services.map((s) => s.close()))
    await f.close()
  })
  for (const { id } of settings) await start(id)
  for (const shard of Object.keys(shards)) {
    const key = await ca.issue(shard, '/CN=' + shard, 'serverAuth\nsubjectAltName=IP:127.0.0.1')
    const s = await startShardMember({
      clusterId,
      shard,
      member: 0,
      directory: join(ca.folder, shard),
      routerFingerprint256: settings[0].routerFingerprint256,
      tls: tls(key),
    })
    services.push(s)
    shards[shard].push({ port: s.port, fingerprint256: s.fingerprint256 })
  }
  async function open() {
    cluster = await startShardedCluster({ networkShards, directory, balancerIntervalMS: 600000 })
    client = new MongoClient(cluster.uri, { retryReads: false, serverSelectionTimeoutMS: 3000 })
    const items = client.db('shop').collection('items'),
      admin = client.db('admin')
    const split = async () => {
      await admin.command({ enableSharding: 'shop', primaryShard: 'east' })
      await admin.command({ shardCollection: ns, key: { x: 1 } })
      await admin.command({ split: ns, middle: { x: 0 } })
      await items.insertMany([
        { _id: 1, x: -1 },
        { _id: 2, x: 1 },
      ])
    }
    const move = (to) => admin.command({ moveChunk: ns, find: { x: 1 }, to })
    return { cluster, items, admin, split, move, config: cluster.config }
  }
  async function identical() {
    return until(async () => {
      const states = await Promise.all(voters.map((v) => v.status()))
      if (states[0].revision && states.every((s) => s.revision === states[0].revision))
        return states[0].revision
    })
  }
  return { ...f, networkShards, open, close, directory, identical }
}

test('direct configuration peers elect a new primary without a router and retain the majority catalog', async (t) => {
  const f = await setup(t)
  const { split, config } = await f.open()
  await split()
  const before = await f.identical()
  const primary = config.primary.id,
    term = config.term
  assert.equal(config.members[primary].address, f.voters[primary].address)
  await f.close()
  assert.equal((await f.voters[primary].status()).primary, true)
  await f.voters[primary].close()
  const next = await until(async () => {
    for (const v of f.voters)
      if (v.id !== primary) {
        const s = await v.status()
        if (s.primary && s.term > term) return { id: v.id, ...s }
      }
  })
  assert.equal(next.revision, before)
  const r = await f.open()
  assert.equal(r.config.primary.id, next.id)
  assert.equal(r.config.members[primary].online, false)
  await r.move('west')
  assert.equal(await r.items.countDocuments(), 2)
  await f.start(primary)
  await until(() => r.config.members[primary].online)
  assert.notEqual(await f.identical(), before)
  assert.equal(
    (await readdir(f.directory)).some((n) => n.startsWith('config-') || n === 'catalog.bson'),
    false,
  )
  await r.config.stepDown()
  assert.notEqual(r.config.primary.id, next.id)
  await f.close()
  const recovered = await f.open()
  assert.deepEqual(
    await Promise.all(recovered.cluster.shards.map(async (s) => (await s.stats())[0].count)),
    [1, 1],
  )
})

test('losing the configuration majority fences placement and keeps data and streams available', async (t) => {
  const f = await setup(t)
  const { split, items, move, config } = await f.open()
  await split()
  await f.identical()
  const watch = items.watch([], { maxAwaitTimeMS: 25 })
  assert.equal(await watch.tryNext(), null)
  const secondaries = f.voters.filter((v) => v.id !== config.primary.id)
  await Promise.all(secondaries.map((v) => v.close()))
  await until(() => !config.primary)
  await assert.rejects(move('west'), { code: 133 })
  assert.equal((await items.updateOne({ x: 1 }, { $inc: { n: 1 } })).modifiedCount, 1)
  assert.equal((await watch.tryNext()).updateDescription.updatedFields.n, 1)
  await f.start(secondaries[0].id)
  await until(() => config.primary)
  await move('west')
  await f.start(secondaries[1].id)
  await f.identical()
  await f.close()
  assert.equal((await (await f.open()).items.findOne({ x: 1 })).n, 1)
})

test('a damaged configuration voter is preserved and repaired from a live majority', async (t) => {
  const f = await setup(t)
  const { split, move, config } = await f.open()
  await split()
  await f.identical()
  const id = f.voters.find((v) => v.id !== config.primary.id).id
  await f.voters[id].close()
  const path = f.settings[id].directory
  const data = join(path, 'voter', 'peer.bson')
  const broken = (await readFile(data)).subarray(0, 38)
  await writeFile(data, broken)
  const v = await f.start(id)
  assert.equal(v.needsRepair, true)
  await until(() => !config.members[id].online)
  await move('west')
  await config.members[id].repair()
  assert.equal(v.needsRepair, false)
  const saved = (await readdir(path)).find((n) => n.startsWith('voter.saved-'))
  assert.deepEqual(await readFile(join(path, saved, 'peer.bson')), broken)
  await f.identical()
  await f.close()
  await Promise.all(f.voters.map((v) => v.close()))
  for (const v of f.voters) await f.start(v.id)
  assert.equal(await (await f.open()).items.countDocuments(), 2)
})

test('a lone surviving configuration voter cannot start an empty replacement catalog', async (t) => {
  const f = await setup(t)
  const { split } = await f.open()
  await split()
  await f.identical()
  await f.close()
  for (const id of [0, 1]) {
    await f.voters[id].close()
    const dir = f.settings[id].directory
    await rename(join(dir, 'voter'), join(dir, 'preserved'))
    assert.equal((await f.start(id)).needsRepair, true)
  }
  await assert.rejects(f.open(), { code: 14 })
  for (const id of [0, 1]) {
    await f.voters[id].close()
    const dir = f.settings[id].directory
    await rename(join(dir, 'preserved'), join(dir, 'voter'))
    await f.start(id)
  }
  assert.equal(await (await f.open()).items.countDocuments(), 2)
})

test('a single remote configuration member pins its router, member list and storage identity', async (t) => {
  const f = await setup(t, 1)
  const { split } = await f.open()
  await split()
  await f.close()
  const { networkShards, directory } = f
  await assert.rejects(
    startShardedCluster({
      networkShards: { ...networkShards, configServers: undefined },
      directory,
    }),
    { code: 72 },
  )
  await assert.rejects(
    startShardedCluster({ networkShards, directory: join(f.ca.folder, 'other') }),
    { code: 72 },
  )
  await assert.rejects(startShardedCluster({ networkShards, directory, configServers: 3 }), {
    code: 72,
  })
  await f.voters[0].close()
  await assert.rejects(
    startConfigMember({ ...f.settings[0], clusterId: 'aaaaaaaaaaaaaaaaaaaaaaaa' }),
    { code: 72 },
  )
  await f.start(0)
  assert.equal(await (await f.open()).items.countDocuments(), 2)
})

test('configuration services keep their owner when the identity file is missing', async (t) => {
  const f = await setup(t, 1)
  const { split } = await f.open()
  await split()
  await f.close()
  await f.voters[0].close()
  const marker = join(f.settings[0].directory, 'config-member.bson')
  const bytes = await readFile(marker)
  await rename(marker, join(f.ca.folder, 'preserved.bson'))
  await assert.rejects(f.start(0), { code: 14 })
  await writeFile(marker, bytes)
  await f.start(0)
  assert.equal(await (await f.open()).items.countDocuments(), 2)
})

test('a peer port conflict on first startup allows a retry using the same directory', async (t) => {
  const f = await configFixture(1)
  t.after(f.close)
  const peer = f.settings[0].members[0]
  const blocker = createServer()
  blocker.listen(peer.peerPort, '127.0.0.1')
  await once(blocker, 'listening')
  try {
    await assert.rejects(f.start(0), { code: 'EADDRINUSE' })
  } finally {
    await new Promise((resolve) => blocker.close(resolve))
  }
  const service = await f.start(0)
  assert.equal(service.needsRepair, false)
  assert.equal((await service.status()).revision, '')
})

test('simultaneous candidates reject conflicting votes without waiting for transport timeouts', async (t) => {
  const f = await configFixture(3)
  const engines = []
  const both = Promise.withResolvers()
  let ballots = 0,
    timeouts = 0
  t.after(async () => {
    await Promise.all(engines.map((e) => e.dispatch({ action: 'close' })))
    await f.close()
  })
  // Start just the surviving pair. Hold both requests until each candidate
  // has recorded its own vote for the same term.
  for (const id of [0, 1]) {
    engines.push(
      await configEngine(
        {
          action: 'open',
          directory: f.settings[id].directory,
          id,
          setId: f.clusterId,
          count: 3,
        },
        {
          async call(target, msg) {
            if (target === 2) throw Error('offline')
            if (msg.action !== 'vote' || msg.term !== 1) return engines[target].receive(id, msg)
            if (++ballots === 2) both.resolve()
            await both.promise
            let timer
            try {
              return await Promise.race([
                engines[target].receive(id, msg),
                new Promise((_, reject) => {
                  timer = setTimeout(() => {
                    timeouts++
                    reject(Error('vote timed out'))
                  }, 750)
                }),
              ])
            } finally {
              clearTimeout(timer)
            }
          },
          role() {},
          failed: assert.fail,
        },
      ),
    )
  }
  const results = await Promise.allSettled(engines.map((e) => e.dispatch({ action: 'stepUp' })))
  assert.deepEqual(
    results.map((r) => r.reason?.code),
    [125, 125],
  )
  assert.equal(ballots, 2)
  assert.equal(timeouts, 0)
  await engines[0].dispatch({ action: 'stepUp' })
  assert.equal((await engines[0].dispatch({ action: 'status' })).primary, true)
})
