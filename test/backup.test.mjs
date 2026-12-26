import { once } from 'node:events'
import { spawn } from 'node:child_process'
import 'fake-indexeddb/auto'
import { randomUUID } from 'node:crypto'
import { test } from 'node:test'
import assert from 'node:assert/strict'
import { mkdtemp, rm, cp, readFile, readdir, utimes, unlink } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { setTimeout as delay } from 'node:timers/promises'
import { MongoClient } from 'mongodb'
import { MongoDB, EmbeddedClient } from '../dist/index.js'
import { startServer } from '../dist/server.js'

async function fixture(t, options = {}) {
  const server = await startServer(options)
  const client = new MongoClient(server.uri, { serverSelectionTimeoutMS: 2500 })
  t.after(async () => {
    await client.close()
    await server.close()
  })
  return { server, client, db: client.db('test'), admin: client.db('admin') }
}
async function waiting(admin, comment) {
  for (let i = 0; i < 200; i++) {
    const row = (
      await admin.command({ currentOp: 1, waitingForLock: true, 'command.comment': comment })
    ).inprog[0]
    if (row) return row
    await delay(5)
  }
  assert.fail('No waiting operation for ' + comment)
}

test('nested locks cover a whole client and allow reads, aborts and unrelated storage', async (t) => {
  const owner = new EmbeddedClient(),
    a = owner.db('alpha'),
    b = owner.db('beta')
  const other = MongoDB.memory()
  t.after(() => owner.close())
  t.after(() => other.close())
  const items = a.collection('items')
  await items.insertOne({ _id: 1 })
  assert.deepEqual(await b.fsync(), { numFiles: 1 })
  assert.equal((await owner.fsync({ lock: true })).lockCount, 1)
  const write = items.insertOne({ _id: 2 })
  const second = b.collection('items').insertOne({ _id: 3 })
  assert.equal((await a.fsync({ lock: true })).lockCount, 2)
  assert.deepEqual(await owner.fsync(), { numFiles: 1 })
  assert.equal((await b.currentOp({ desc: 'fsyncLockWorker' })).inprog.length, 1)
  assert.equal((await a.currentOp({ ns: 'absent' })).fsyncLock, true)
  await other.collection('items').insertOne({ _id: 1 })
  assert.equal((await other.currentOp()).fsyncLock, undefined)
  await assert.rejects(other.fsyncUnlock(), { code: 20 })
  const tx = await owner.beginTransaction()
  assert.equal(await tx.db('alpha').collection('items').countDocuments(), 1)
  await tx.abort()
  assert.equal((await b.fsyncUnlock()).lockCount, 1)
  assert.deepEqual(await items.find().toArray(), [{ _id: 1 }])
  assert.equal(await b.collection('items').countDocuments(), 0)
  assert.equal((await owner.fsyncUnlock()).lockCount, 0)
  await Promise.all([write, second])
  assert.equal(await items.countDocuments(), 2)
  assert.equal(await b.collection('items').countDocuments(), 1)
  assert.equal((await b.currentOp()).fsyncLock, undefined)
  await assert.rejects(owner.fsyncUnlock(), { code: 20 })
  await assert.rejects(a.fsync({ lock: 'true' }), { code: 14 })
  await assert.rejects(a.fsync({ maxTimeMS: -1 }), { code: 2 })
  await assert.rejects(
    a.transaction((tx) => tx.fsync({ lock: true })),
    { code: 263 },
  )
})

test('an in-flight save drains before the first lock and a later write waits for the last unlock', async (t) => {
  let commits = 0
  const started = Promise.withResolvers(),
    release = Promise.withResolvers()
  const db = await MongoDB.open({
    storage: {
      async load() {},
      async save() {
        commits++
        if (commits === 1) {
          started.resolve()
          await release.promise
        }
      },
    },
  })
  t.after(() => db.close())
  const c = db.collection('items')
  const first = c.insertOne({ _id: 1 })
  await started.promise
  let acquired = false
  const lock = db.fsync({ lock: true }).then((r) => {
    acquired = true
    return r
  })
  const later = c.insertOne({ _id: 2 })
  await assert.rejects(db.fsync({ lock: true, maxTimeMS: 15 }), { code: 50 })
  assert.equal(acquired, false)
  release.resolve()
  await first
  assert.equal((await lock).lockCount, 1)
  assert.equal(commits, 1)
  assert.deepEqual(await c.find().toArray(), [{ _id: 1 }])
  await db.fsyncUnlock()
  await later
  assert.equal(commits, 2)
})

test('timed out acquisition releases its reservation even if the previous save rejects', async (t) => {
  const entered = Promise.withResolvers(),
    release = Promise.withResolvers()
  let once = true
  const db = await MongoDB.open({
    storage: {
      async load() {},
      async save() {
        if (once) {
          once = false
          entered.resolve()
          await release.promise
          throw Error('save rejected')
        }
      },
    },
  })
  t.after(() => db.close())
  const c = db.collection('items')
  const first = assert.rejects(c.insertOne({ _id: 1 }), /save rejected/)
  await entered.promise
  const lock = assert.rejects(db.fsync({ lock: true, maxTimeMS: 10 }), { code: 50 })
  const next = c.insertOne({ _id: 2 })
  await lock
  release.resolve()
  await Promise.all([first, next])
  assert.deepEqual(await c.find().toArray(), [{ _id: 2 }])
  await assert.rejects(db.fsyncUnlock(), { code: 20 })
})

for (const incremental of [false, true])
  test(
    'a locked file copy restores the exact pre-commit revision, incremental=' + incremental,
    async (t) => {
      const folder = await mkdtemp(join(tmpdir(), 'mdbts-backup-'))
      t.after(() => rm(folder, { recursive: true, force: true }))
      const path = join(folder, 'live', 'db')
      const client = await EmbeddedClient.open({ path, incremental })
      t.after(() => client.close())
      const a = client.db('test'),
        b = client.db('warehouse')
      await a.collection('items').insertOne({ _id: 1 })
      await b.collection('items').insertOne({ _id: 1 })
      const tx = await client.beginTransaction()
      for (const db of ['test', 'warehouse'])
        await tx.db(db).collection('items').insertOne({ _id: 2 })
      const { admin, db } = await fixture(t, { client, transactions: true })
      const raw = await admin.command({ fsync: 1, lock: true }, { promoteValues: false })
      assert.equal(raw.ok._bsontype, 'Double')
      assert.equal(raw.lockCount._bsontype, 'Long')
      const bytes = await readFile(path)
      const commit = tx.commit()
      const rename = client.renameCollection('warehouse.items', 'archive.items')
      const insert = db.command({ insert: 'items', documents: [{ _id: 3 }], comment: 'backup' })
      const row = await waiting(admin, 'backup')
      assert.equal(row.ns, 'test.items')
      assert.equal(row.locks.Global, 'w')
      assert.equal((await db.command({ validate: 'items', background: true })).nrecords, 1)
      assert.equal(await db.collection('items').countDocuments(), 1)
      assert.equal(await b.collection('items').countDocuments(), 1)
      await cp(join(folder, 'live'), join(folder, 'copy'), {
        recursive: true,
        filter: (path) => !path.endsWith('.lock'),
      })
      assert.deepEqual(await readFile(path), bytes)
      assert.equal((await a.fsyncUnlock()).lockCount, 0)
      await Promise.all([commit, rename, insert])
      assert.equal(await a.collection('items').countDocuments(), 3)
      assert.equal(await client.db('archive').collection('items').countDocuments(), 2)
      const copy = await EmbeddedClient.open({ path: join(folder, 'copy', 'db'), incremental })
      try {
        for (const name of ['test', 'warehouse']) {
          const c = copy.db(name).collection('items')
          assert.deepEqual(await c.find().toArray(), [{ _id: 1 }])
          assert.equal((await c.validate({ full: true })).valid, true)
        }
        assert.equal(await copy.db('archive').collection('items').countDocuments(), 0)
        await copy.db('test').collection('items').insertOne({ _id: 4 })
      } finally {
        await copy.close()
      }
    },
  )

test('killOp and maxTimeMS remove waiting writes before they can execute', async (t) => {
  const { db, admin } = await fixture(t)
  await db.collection('items').insertOne({ _id: 1 })
  await admin.command({ fsync: 1, lock: true })
  const blocked = assert.rejects(
    db.command({ insert: 'items', documents: [{ _id: 2 }], comment: 'kill' }),
    { code: 11601, codeName: 'Interrupted' },
  )
  const op = await waiting(admin, 'kill')
  await admin.command({ killOp: 1, op: op.opid })
  await blocked
  for (const cmd of [
    { insert: 'items', documents: [{ _id: 3 }] },
    { delete: 'items', deletes: [{ q: {}, limit: 1 }] },
    { update: 'items', updates: [{ q: {}, u: { $set: { x: true } } }] },
    { drop: 'items' },
    { validate: 'items', metadata: true },
    { aggregate: 'items', pipeline: [{ $out: 'copy' }], cursor: {} },
  ]) {
    await assert.rejects(db.command({ ...cmd, maxTimeMS: 15 }), {
      code: 50,
      codeName: 'MaxTimeMSExpired',
    })
  }
  assert.equal((await admin.command({ currentOp: 1, waitingForLock: true })).inprog.length, 0)
  await admin.command({ fsyncUnlock: 1 })
  assert.deepEqual(await db.collection('items').find().toArray(), [{ _id: 1 }])
  assert.equal(await db.collection('copy').countDocuments(), 0)
})

test('closing a listener releases its locks while other owners retain theirs', async (t) => {
  const owner = MongoDB.memory()
  t.after(() => owner.close())
  const one = await fixture(t, { db: owner }),
    two = await fixture(t, { db: owner })
  await one.admin.command({ fsync: 1, lock: true })
  await one.client.close()
  assert.equal((await two.admin.command({ currentOp: 1 })).fsyncLock, true)
  assert.equal((await owner.fsync({ lock: true })).lockCount, 2)
  const insert = owner.collection('items').insertOne({ _id: 1 })
  await one.server.close()
  assert.equal((await two.admin.command({ currentOp: 1 })).fsyncLock, true)
  assert.equal(await owner.collection('items').countDocuments(), 0)
  assert.equal((await two.admin.command({ fsyncUnlock: 1 })).lockCount, 0)
  await insert
  assert.equal(await owner.collection('items').countDocuments(), 1)
})

test('database shutdown drains accepted work and releases all backup locks', async () => {
  for (const owner of [new EmbeddedClient(), MongoDB.memory()]) {
    const db = owner instanceof EmbeddedClient ? owner.db('test') : owner
    await owner.fsync({ lock: true })
    const write = db.collection('items').insertOne({ _id: 1 })
    await Promise.all([write, owner.close()])
    await assert.rejects(owner.fsync({ lock: true }), { code: 91 })
  }
})

for (const kind of ['file', 'indexedDB'])
  test(kind + ' reservations exclude independent handles and reject a stale backup', async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'mdb-reserved-'))
    t.after(() => rm(dir, { recursive: true, force: true }))
    const opts = {
      incremental: true,
      ...(kind === 'file' ? { path: join(dir, 'db') } : { indexedDB: randomUUID() }),
    }
    const a = await MongoDB.open(opts)
    t.after(() => a.close())
    await a.collection('items').insertOne({ _id: 1 })
    const b = await MongoDB.open(opts)
    t.after(() => b.close())
    const locks = await Promise.all([a.fsync({ lock: true }), a.fsync({ lock: true })])
    assert.deepEqual(
      locks.map((r) => r.lockCount),
      [1, 2],
    )
    await a.fsyncUnlock()
    await assert.rejects(b.collection('items').insertOne({ _id: 2 }), { code: 112 })
    await assert.rejects(b.fsync({ lock: true }), { code: 112 })
    assert.equal(await b.collection('items').countDocuments(), 1)
    await a.fsyncUnlock()
    await b.collection('items').insertOne({ _id: 3 })
    await assert.rejects(a.fsync({ lock: true }), { code: 112 })
    await assert.rejects(a.fsyncUnlock(), { code: 20 })
    await b.collection('items').insertOne({ _id: 4 })
  })

test('a new lock during adapter release keeps waiting writers behind the new reservation', async (t) => {
  const releasing = Promise.withResolvers(),
    resume = Promise.withResolvers()
  let locks = 0,
    unlocks = 0,
    writes = 0
  const db = await MongoDB.open({
    storage: {
      async load() {},
      async save() {
        writes++
      },
      async acquireBackup() {
        locks++
        return async () => {
          unlocks++
          if (unlocks === 1) {
            releasing.resolve()
            await resume.promise
          }
        }
      },
    },
  })
  t.after(() => db.close())
  await db.fsync({ lock: true })
  const queued = db.collection('items').insertOne({ _id: 1 })
  const unlock = db.fsyncUnlock()
  await releasing.promise
  const next = db.fsync({ lock: true })
  resume.resolve()
  await unlock
  assert.equal((await next).lockCount, 1)
  assert.equal(locks, 2)
  assert.equal(writes, 0)
  await db.fsyncUnlock()
  await queued
  assert.equal(writes, 1)
  assert.equal(unlocks, 2)
})

test(
  'a live backup survives a stale timestamp and a terminated process releases the database',
  { skip: process.platform === 'win32', timeout: 12000 },
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'mdb-locked-'))
    t.after(() => rm(dir, { recursive: true, force: true }))
    const path = join(dir, 'db')
    const db = await MongoDB.open({ path, incremental: true })
    t.after(() => db.close())
    const c = db.collection('items')
    await c.insertOne({ _id: 1 })
    const child = spawn(
      process.execPath,
      [
        '--input-type=module',
        '-e',
        `
   import {MongoDB} from './dist/index.js'
   const db=await MongoDB.open(process.argv[1])
   await db.fsync({lock:true})
   process.send('locked')
   setInterval(()=>{},1000)
 `,
        path,
      ],
      { stdio: ['ignore', 'ignore', 'inherit', 'ipc'] },
    )
    t.after(() => {
      if (child.exitCode === null && !child.signalCode) child.kill('SIGKILL')
    })
    const exit = once(child, 'exit')
    const [message] = await Promise.race([once(child, 'message'), exit])
    assert.equal(message, 'locked')
    const active = join(path + '.lock', 'active')
    const [marker] = await readdir(active)
    assert.match(marker, /^backup-/)
    await utimes(join(active, marker), new Date(0), new Date(0))
    await assert.rejects(c.insertOne({ _id: 2 }), { code: 112 })
    child.kill('SIGKILL')
    await exit
    await c.insertOne({ _id: 3 })
    assert.deepEqual(await c.find().toArray(), [{ _id: 1 }, { _id: 3 }])
  },
)

test('a backup verifies committed incremental segments before granting the lock', async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'mdb-bk-missing-'))
  t.after(() => rm(dir, { recursive: true, force: true }))
  const path = join(dir, 'db')
  const db = await MongoDB.open({ path, incremental: true })
  t.after(() => db.close())
  await db.collection('items').insertOne({ _id: 1 })
  const [segment] = await readdir(path + '.parts')
  await unlink(join(path + '.parts', segment))
  await assert.rejects(db.fsync({ lock: true }), { code: 112 })
  await assert.rejects(db.fsyncUnlock(), { code: 20 })
  assert.equal((await db.currentOp()).fsyncLock, undefined)
})

test('aborting a driver write discards it before the last lock is released', async (t) => {
  const { db, admin } = await fixture(t)
  await admin.command({ fsync: 1, lock: true })
  const controller = new AbortController()
  const done = assert.rejects(
    db.command(
      { insert: 'items', documents: [{ _id: 1 }], comment: 'cancel' },
      { signal: controller.signal },
    ),
    { name: 'AbortError' },
  )
  await waiting(admin, 'cancel')
  controller.abort()
  await done
  for (let i = 0; i < 200; i++) {
    const state = await admin.command({ currentOp: 1, 'command.comment': 'cancel' })
    if (!state.inprog.length) break
    await delay(5)
  }
  assert.deepEqual((await admin.command({ currentOp: 1, 'command.comment': 'cancel' })).inprog, [])
  await assert.rejects(admin.command({ fsyncUnlock: 1, maxTimeMS: null }), { code: 2 })
  assert.equal((await admin.command({ currentOp: 1 })).fsyncLock, true)
  await admin.command({ fsyncUnlock: 1 })
  assert.equal(await db.collection('items').countDocuments(), 0)
})

test('TTL passes and standalone metadata maintenance wait for the backup to finish', async (t) => {
  const db = MongoDB.memory({ ttlMonitorIntervalMS: 0 })
  t.after(() => db.close())
  const c = db.collection('items')
  await c.createIndex({ at: 1 }, { expireAfterSeconds: 0 })
  await c.createIndex({ a: 1 })
  await c.insertMany([
    { _id: 1, at: new Date(0) },
    { _id: 2, a: [1, 2] },
  ])
  await c.deleteOne({ _id: 2 })
  await db.fsync({ lock: true })
  const validation = c.validate()
  const ttl = db.runTTLPass(new Date(10000))
  assert.equal(await c.countDocuments(), 1)
  assert.equal((await c.find().hint('a_1').explain('executionStats')).isMultiKey, true)
  await db.fsyncUnlock()
  assert.equal((await validation).repaired, true)
  assert.equal((await ttl).deletedCount, 1)
  assert.equal(await c.countDocuments(), 0)
})

test('an invalid or rejected adapter reservation leaves the write queue available', async (t) => {
  let mode = 'missing'
  const db = await MongoDB.open({
    storage: {
      async load() {},
      async save() {},
      async acquireBackup() {
        if (mode === 'rejected') return Promise.reject()
        if (mode === 'ready') return async () => {}
      },
    },
  })
  t.after(() => db.close())
  await assert.rejects(db.fsync({ lock: true }), { code: 14 })
  mode = 'rejected'
  await assert.rejects(db.fsync({ lock: true }), { code: 1 })
  await db.collection('items').insertOne({ _id: 1 })
  mode = 'ready'
  assert.equal((await db.fsync({ lock: true })).lockCount, 1)
  assert.equal((await db.fsyncUnlock()).lockCount, 0)
})
