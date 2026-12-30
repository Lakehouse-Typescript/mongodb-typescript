import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { X509Certificate } from 'node:crypto'
import { once } from 'node:events'
import { writeFile, readFile, readdir } from 'node:fs/promises'
import { join } from 'node:path'
import { createInterface } from 'node:readline'
import { setTimeout as delay } from 'node:timers/promises'
import { MongoClient } from 'mongodb'
import { configFixture } from './config-fixture.mjs'
import { readSnapshot } from '../dist/storage/storage.js'

const f = await configFixture(3, ['127.0.0.4', '127.0.0.5', '127.0.0.6'])
const { ca, clusterId, configServers } = f
const path = (name) => join(ca.folder, name)
const alive = new Set()
async function launch(...args) {
  const child = spawn(process.execPath, [process.argv[2] ?? 'dist/cli.js', ...args], {
    stdio: ['ignore', 'pipe', 'inherit'],
  })
  const exited = once(child, 'exit')
  const stop = async (signal = 'SIGTERM') => {
    if (child.exitCode === null && child.signalCode === null) child.kill(signal)
    const [code, reason] = await exited
    alive.delete(stop)
    if (signal === 'SIGKILL') assert.equal(reason, signal)
    else assert.equal(code, 0)
  }
  alive.add(stop)
  const [address] = await Promise.race([
    once(createInterface({ input: child.stdout }), 'line', { signal: AbortSignal.timeout(20000) }),
    exited.then(() => {
      throw Error('CLI exited before opening its listener')
    }),
  ])
  return { stop, address, pid: child.pid }
}

const pin = (pair) => new X509Certificate(pair.cert).fingerprint256
const tls = (pair) => ({ cert: pair.file, key: pair.file, ca: ca.caFile })
const network = {
  clusterId,
  configServers,
  tls: tls(ca.writer),
  shards: { east: [], west: [] },
  connectTimeoutMS: 2000,
  reconnectIntervalMS: 100,
}
const services = [],
  configs = []
async function startConfig(id) {
  const file = path('config-' + id + '.json')
  await writeFile(file, JSON.stringify(f.cli(id)))
  configs[id] = await launch('--config-member-config', file)
}
async function state(id) {
  return readSnapshot(await readFile(join(f.settings[id].directory, 'voter', 'peer.bson')))
}
async function agreement(ids, after = 0) {
  let result
  await until(async () => {
    const states = await Promise.all(ids.map(state))
    const [first] = states
    if (first.term <= after || first.committed.term !== first.term) return false
    if (
      !states.every(
        (s) =>
          s.term === first.term &&
          s.committed.term === first.term &&
          s.committed.index === first.committed.index,
      )
    )
      return false
    // A returning voter can adopt the committed term without having voted in it.
    const votes = states.map((s) => s.vote)
    const candidate = votes.find((n) => n >= 0 && votes.filter((v) => v === n).length >= 2)
    if (!ids.includes(candidate)) return false
    result = { primary: candidate, term: first.term }
    return true
  })
  return result
}
let router, client
async function startMember(shard, member, host) {
  const name = shard + member
  const pair = await ca.issue(name, '/CN=' + name, 'serverAuth\nsubjectAltName=IP:' + host)
  const settings = {
    clusterId,
    shard,
    member,
    host,
    port: 0,
    directory: path(name),
    tls: tls(pair),
    routerFingerprint256: pin(ca.writer),
  }
  const file = path(name + '.json')
  let processHandle
  async function start() {
    await writeFile(file, JSON.stringify(settings))
    processHandle = await launch('--shard-member-config', file)
    const port = Number(processHandle.address.split(':').at(-1))
    assert.ok(port > 0)
    if (settings.port) assert.equal(port, settings.port)
    settings.port = port
  }
  await start()
  network.shards[shard].push({ host, port: settings.port, fingerprint256: pin(pair) })
  services.push({
    start,
    stop: () => processHandle.stop('SIGKILL'),
    get pid() {
      return processHandle.pid
    },
    directory: settings.directory,
  })
}
async function connect() {
  router = await launch(
    '--port',
    '0',
    '--shard-directory',
    path('router'),
    '--config-servers',
    '3',
    '--shard-network',
    path('network.json'),
  )
  client = new MongoClient(router.address, { retryReads: false, serverSelectionTimeoutMS: 5000 })
  await client.connect()
  return client.db('shop').collection('items')
}
async function until(work) {
  const end = Date.now() + 15000
  while (!(await work())) {
    if (Date.now() > end) throw Error('Member catch-up timed out')
    await delay(50)
  }
}
try {
  for (const id of [0, 1, 2]) await startConfig(id)
  for (const shard of ['east', 'west'])
    for (let i = 0; i < 3; i++)
      await startMember(shard, i, shard === 'east' ? '127.0.0.2' : '127.0.0.3')
  await writeFile(path('network.json'), JSON.stringify(network))
  let items = await connect()
  assert.equal(
    new Set([router.pid, ...services.map((s) => s.pid), ...configs.map((c) => c.pid)]).size,
    10,
  )
  const admin = client.db('admin')
  await admin.command({ enableSharding: 'shop', primaryShard: 'east' })
  await admin.command({ shardCollection: 'shop.items', key: { x: 1 } })
  await admin.command({ split: 'shop.items', middle: { x: 0 } })
  await admin.command({ moveChunk: 'shop.items', find: { x: 1 }, to: 'west' })
  await items.insertMany([
    { _id: 1, x: -1, n: 0 },
    { _id: 2, x: 1, n: 0 },
  ])
  const stream = items.watch([], { maxAwaitTimeMS: 50 })
  assert.equal(await stream.tryNext(), null)
  const checkpoint = stream.resumeToken
  await stream.close()
  await Promise.all([services[0].stop(), services[3].stop()])
  await until(async () => {
    try {
      return (await items.countDocuments()) === 2
    } catch (e) {
      if ([6, 91, 133].includes(e.code)) return false
      throw e
    }
  })
  await client.withSession((session) =>
    session.withTransaction(async () => {
      for (const x of [-1, 1]) await items.updateOne({ x }, { $inc: { n: 1 } }, { session })
    }),
  )
  await Promise.all(
    Array.from({ length: 20 }, (_, i) =>
      items.updateOne(
        { x: i % 2 ? 1 : -1 },
        { $inc: { n: 1 } },
        { writeConcern: { w: 'majority' } },
      ),
    ),
  )
  await client.close()
  await router.stop('SIGKILL')
  const before = await agreement([0, 1, 2])
  await configs[before.primary].stop('SIGKILL')
  const after = await agreement(
    [0, 1, 2].filter((n) => n !== before.primary),
    before.term,
  )
  assert.notEqual(before.primary, after.primary)
  items = await connect()
  assert.deepEqual(
    (await items.find().sort({ x: 1 }).toArray()).map((row) => row.n),
    [11, 11],
  )
  const replay = items.watch([], { resumeAfter: checkpoint, maxAwaitTimeMS: 50 })
  const events = []
  while (true) {
    const row = await replay.tryNext()
    if (!row) break
    events.push(row)
  }
  assert.equal(events.length, 22)
  assert.ok(events[0].lsid)
  assert.deepEqual(events[0].lsid, events[1].lsid)
  for (const x of [-1, 1])
    assert.deepEqual(
      events.filter((e) => e.documentKey.x === x).map((e) => e.updateDescription.updatedFields.n),
      Array.from({ length: 11 }, (_, i) => i + 1),
    )
  await replay.close()
  await startConfig(before.primary)
  await agreement([0, 1, 2])
  await Promise.all([services[0].start(), services[3].start()])
  for (const x of [-1, 1])
    await items.updateOne(
      { x },
      { $set: { recovered: true } },
      { writeConcern: { w: 3, wtimeout: 10000 } },
    )
  for (const base of [0, 3]) {
    const decisions = await Promise.all(
      services.slice(base, base + 3).map((s) => readFile(join(s.directory, 'decision.bson'))),
    )
    assert.ok(decisions.every((data) => data.equals(decisions[0])))
  }
  await client.db('admin').command({ split: 'shop.items', middle: { x: 2 } })
  await agreement([0, 1, 2])
  assert.deepEqual(
    (await readdir(path('router'))).filter(
      (name) => name === 'shards' || name === 'catalog.bson' || name.startsWith('config-'),
    ),
    [],
  )
  await client.close()
  await router.stop()
  items = await connect()
  assert.equal(await items.countDocuments({ recovered: true }), 2)
  console.log(
    'Six data and three configuration services, three voter crashes, router-free election, 22 committed updates, stream replay and full recovery passed',
  )
} finally {
  await client?.close()
  await Promise.allSettled([...alive].map((stop) => stop()))
  await f.close()
}
