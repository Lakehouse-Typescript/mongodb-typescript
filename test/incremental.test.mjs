import { test } from 'node:test'
import assert from 'node:assert/strict'
import { mkdtemp, readFile, readdir, rm, writeFile, stat, rename } from 'node:fs/promises'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
import 'fake-indexeddb/auto'
import { MongoClient } from 'mongodb'
import { MongoDB, EmbeddedClient, Long, Decimal128 } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { readSnapshot, snapshot } from '../dist/storage/storage.js'
import { TreeMap } from '../dist/storage/tree.js'

async function file(t) {
  const dir = await mkdtemp(join(tmpdir(), 'mdbts-incremental-'))
  t.after(() => rm(dir, { recursive: true, force: true }))
  return join(dir, 'data.db')
}
const head = async (path) => readSnapshot(await readFile(path))
const part = (path, manifest, position) =>
  join(path + '.parts', 'mdbts-' + manifest.scope + '-' + manifest.parts.at(position) + '.segment')
const latest = async (path) => head(part(path, await head(path), -1))
const count = async (path) =>
  (await readdir(path + '.parts')).filter((k) => k.endsWith('.segment')).length

test('persistent tree differences skip unchanged branches through rotations, inserts and deletes', () => {
  let comparisons = 0
  let tree = new TreeMap((a, b) => {
    comparisons++
    return a - b
  })
  for (let i = 0; i < 32768; i++) tree.set(i, i)
  let seed = 31953
  const rand = () => (seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0)
  for (let pass = 0; pass < 250; pass++) {
    const next = tree.fork(),
      expected = new Map()
    for (let i = 0; i < 1 + (pass % 23); i++) {
      const key = rand() % 37000
      if (rand() % 3) next.set(key, rand())
      else next.delete(key)
      if (next.get(key) !== tree.get(key)) expected.set(key, next.get(key))
      else expected.delete(key)
    }
    comparisons = 0
    const changes = []
    next.changes(tree, (k, v) => changes.push([k, v]))
    assert.deepEqual(
      changes,
      [...expected].sort((a, b) => a[0] - b[0]),
    )
    assert(comparisons < 1000, 'Walked unrelated keys')
    tree = next
  }
  const empty = new TreeMap((a, b) => a - b)
  let deleted = 0
  empty.changes(tree, (key, value) => {
    assert.equal(value, undefined)
    deleted++
  })
  assert.equal(deleted, tree.size)
})

test('small commits write just the changed records and new events, including across a rename', async (t) => {
  const path = await file(t)
  const db = await MongoDB.open({
    path,
    incremental: { checkpointInterval: 4 },
    changeHistory: { maxEvents: 7 },
  })
  const data = db.collection('data')
  await data.insertMany(
    Array.from({ length: 1024 }, (_, i) => ({ _id: i, k: i, payload: 'z'.repeat(1024) })),
  )
  const initial = await head(path)
  const original = await readFile(part(path, initial, 0))
  await data.updateOne({ _id: 529 }, { $set: { k: 2 } })
  const h = await head(path)
  assert.equal(h.parts.length, 2)
  const patch = await latest(path)
  assert.deepEqual(
    patch.changes[0].tables[0].records.map(([id, row]) => [id, row._id, row.k]),
    [[530, 529, 2]],
  )
  assert.equal(patch.history.entries.length, 1)
  assert.equal(patch.history.length, 7)
  assert((await stat(part(path, h, 1))).size < original.length / 100)
  assert.deepEqual(await readFile(part(path, initial, 0)), original)
  await data.createIndex({ k: 1 })
  assert.deepEqual((await latest(path)).changes[0].tables[0].records, [])
  await data.rename('moved')
  assert.deepEqual((await latest(path)).changes[0].tables, [{ name: 'moved', from: 'data' }])
  const mark = db.watch().resumeToken
  await db.close()
  const next = await MongoDB.open(path)
  const moved = next.collection('moved')
  assert.equal(await moved.countDocuments({ k: 2 }), 2)
  await moved.deleteOne({ _id: 101 })
  assert.equal((await head(path)).parts.length, 1)
  assert.equal(await count(path), 1)
  await next.close()
  const again = await MongoDB.open(path)
  t.after(() => again.close())
  assert.equal((await again.watch([], { resumeAfter: mark }).tryNext()).documentKey._id, 101)
  assert.equal(await again.collection('moved').countDocuments(), 1023)
  assert.equal(
    (await again.collection('moved').find({ _id: 529 }).showRecordId().next()).$recordId.toNumber(),
    530,
  )
})

for (const kind of ['file', 'indexedDB']) {
  async function options(t) {
    return kind === 'file' ? { path: await file(t) } : { indexedDB: crypto.randomUUID() }
  }
  test(kind + ' upgrades and downgrades only on commit and detects stale writers', async (t) => {
    const opts = await options(t)
    const a = await MongoDB.open(opts)
    await a.collection('c').insertOne({ _id: 1, n: Long.MAX_VALUE })
    const before = await MongoDB.open({ ...opts, incremental: true })
    const b = await MongoDB.open({ ...opts, incremental: { checkpointInterval: 2 } })
    await b.collection('c').insertOne({ _id: 2, n: Decimal128.fromString('12.30') })
    await assert.rejects(
      before.collection('c').insertOne({ _id: 3 }),
      (e) => e.code === 112 && e.details.errInfo.reopenRequired,
    )
    await assert.rejects(a.collection('c').drop(), { code: 112 })
    await before.close()
    await a.close()
    await assert.rejects(EmbeddedClient.open(opts), { code: 14 })
    const stale = await MongoDB.open(opts)
    await b.collection('c').deleteOne({ _id: 2 })
    await b.collection('c').insertOne({ _id: 4 })
    await assert.rejects(stale.collection('c').drop(), { code: 112 })
    await stale.close()
    await b.close()
    const classic = await MongoDB.open({ ...opts, incremental: false })
    assert.deepEqual(await classic.collection('c').find().toArray(), [
      { _id: 1, n: Long.MAX_VALUE },
      { _id: 4 },
    ])
    await classic.collection('c').insertOne({ _id: 5 })
    await classic.close()
    if (opts.path) {
      assert.equal((await head(opts.path)).format, 'mdbts-1')
      await assert.rejects(stat(opts.path + '.parts'), { code: 'ENOENT' })
    }
    const reopened = await MongoDB.open(opts)
    assert.equal(await reopened.collection('c').countDocuments(), 3)
    await reopened.close()
  })

  test(
    kind +
      ' restores cross-database moves, capped records, views, multikey metadata and time-series changes',
    async (t) => {
      const opts = await options(t)
      const client = await EmbeddedClient.open({ ...opts, incremental: true })
      const shop = client.db('shop'),
        audit = client.db('audit')
      await client.transaction(async (tx) => {
        const source = tx.db('shop').collection('source')
        await source.createIndex({ 'tags.n': 1 })
        await source.insertMany([{ _id: 1, tags: [{ n: 1 }, { n: 2 }] }, { _id: 2 }])
        await tx.db('audit').collection('target').insertOne({ _id: 9 })
      })
      const mark = client.watch().resumeToken
      const m = await client.renameCollection('shop.source', 'audit.target', { dropTarget: true })
      await m.deleteOne({ _id: 1 })
      const capped = await shop.createCollection('cap', {
        capped: true,
        size: 4096,
        max: 3,
        validator: { ok: true },
      })
      await capped.insertMany([1, 2, 3].map((_id) => ({ _id, ok: true })))
      await capped.insertOne({ _id: 4, ok: true })
      await shop.createCollection('v', { viewOn: 'cap', pipeline: [{ $match: { _id: 4 } }] })
      await audit.createCollection('weather', {
        timeseries: { timeField: 'at', metaField: 'site' },
      })
      const ts = audit.collection('weather')
      await ts.insertMany(
        Array.from({ length: 20 }, (_, i) => ({ _id: i, site: 's' + i, at: new Date(1000) })),
      )
      await ts.insertOne({ _id: 20, site: 's7', at: new Date(2000) })
      if (opts.path) {
        const delta = (await latest(opts.path)).changes[0].tables.find((x) => x.name === 'weather')
        assert.equal(delta.records.length, 1)
        assert.equal(delta.records[0][1].control.count, 2)
      }
      const buckets = await audit.collection('system.buckets.weather').find().toArray()
      const events = async (client) => {
        const s = client.watch([], { showExpandedEvents: true, resumeAfter: mark }),
          rows = []
        for (let event; (event = await s.tryNext());) rows.push(event)
        await s.close()
        return rows
      }
      const history = await events(client)
      const expected = await capped.find().showRecordId().toArray()
      await client.close()
      await assert.rejects(MongoDB.open(opts), { code: 14 })
      const reader = await EmbeddedClient.open(opts)
      t.after(() => reader.close())
      assert.deepEqual(await events(reader), history)
      assert.deepEqual(
        await reader.db('shop').collection('cap').find().showRecordId().toArray(),
        expected,
      )
      await assert.rejects(reader.db('shop').collection('cap').insertOne({ _id: 5 }), { code: 121 })
      assert.deepEqual(await reader.db('shop').collection('v').findOne(), { _id: 4, ok: true })
      assert.deepEqual(
        await reader.db('audit').collection('system.buckets.weather').find().toArray(),
        buckets,
      )
      const target = reader.db('audit').collection('target')
      assert.deepEqual(await target.find().toArray(), [{ _id: 2 }])
      assert.deepEqual(
        (await target.find({ 'tags.n': 1 }).hint('tags.n_1').explain('executionStats'))
          .multiKeyPaths,
        { 'tags.n': ['tags'] },
      )
      assert.equal(await reader.db('shop').collection('source').countDocuments(), 0)
    },
  )
}

test('segment integrity rejects damage, removal, substitution and unrelated history', async (t) => {
  const path = await file(t)
  const db = await MongoDB.open({ path, incremental: true })
  await db.collection('c').insertOne({ _id: 1 })
  await db.collection('c').insertOne({ _id: 2 })
  await db.close()
  const manifest = await head(path)
  const [a, b] = manifest.parts.map((_, i) => part(path, manifest, i))
  const bytes = await readFile(b)
  await rename(b, b + '.old')
  await assert.rejects(MongoDB.open(path), { code: 14 })
  await writeFile(b, await readFile(a))
  await assert.rejects(MongoDB.open(path), { code: 14 })
  const patch = await readSnapshot(bytes)
  await writeFile(b, await snapshot({ ...patch, parent: crypto.randomUUID() }))
  await assert.rejects(MongoDB.open(path), { code: 14 })
  bytes[bytes.length - 1] ^= 1
  await writeFile(b, bytes)
  await assert.rejects(MongoDB.open(path), /checksum/)
  await writeFile(path, await snapshot({ ...manifest, parts: ['../file'] }))
  await assert.rejects(MongoDB.open(path), { code: 14 })
})

test('the driver publishes one segment per transaction and reopens both databases together', async (t) => {
  const clientPath = await file(t)
  for (const restart of [false, true]) {
    const server = await startServer({
      clientPath,
      transactions: true,
      incremental: restart ? undefined : true,
    })
    const client = new MongoClient(server.uri)
    try {
      const x = client.db('a').collection('c'),
        y = client.db('b').collection('c')
      if (!restart) {
        await x.insertOne({ _id: 0 })
        await client.withSession((session) =>
          session.withTransaction(async () => {
            await x.insertOne({ _id: 1 }, { session })
            await y.insertOne({ _id: 2 }, { session })
          }),
        )
        await assert.rejects(
          client.withSession((session) =>
            session.withTransaction(async () => {
              await y.insertOne({ _id: 3 }, { session })
              throw Error('rollback')
            }),
          ),
          /rollback/,
        )
      }
      assert.equal(await x.countDocuments(), 2)
      assert.deepEqual(await y.find().toArray(), [{ _id: 2 }])
      assert.equal(await count(clientPath), 2)
    } finally {
      await client.close()
      await server.close()
    }
  }
})

test('invalid incremental settings fail before opening storage', async (t) => {
  const path = await file(t)
  for (const incremental of [
    null,
    'auto',
    1,
    [],
    { typo: 1 },
    ...[-1, 0, 1.2, 4097, null, '3'].map((checkpointInterval) => ({ checkpointInterval })),
  ]) {
    await assert.rejects(MongoDB.open({ path, incremental }), { code: 2 })
    await assert.rejects(EmbeddedClient.open({ path, incremental }), { code: 2 })
  }
  await assert.rejects(MongoDB.open({ incremental: true }), { code: 2 })
  await assert.rejects(MongoDB.open({ storage: { load() {}, save() {} }, incremental: true }), {
    code: 2,
  })
  await assert.rejects(stat(path), { code: 'ENOENT' })
})

test('an external segment replacement fences pending commits without changing the published manifest', async (t) => {
  const path = await file(t)
  const db = await MongoDB.open({ path, incremental: true })
  t.after(() => db.close())
  const c = db.collection('c')
  await c.insertOne({ _id: 1 })
  const before = await readFile(path)
  const original = part(path, await head(path), 0)
  const bytes = await readFile(original)
  bytes[55] ^= 1
  await writeFile(original + '.replacement', bytes)
  await rename(original + '.replacement', original)
  await assert.rejects(
    c.insertOne({ _id: 2 }),
    (e) => e.code === 112 && e.details.errInfo.reopenRequired,
  )
  assert.deepEqual(await readFile(path), before)
  assert.deepEqual(await c.find().toArray(), [{ _id: 1 }])
  await assert.rejects(MongoDB.open(path), /checksum/)
})

test('compaction preserves unrelated files and readers retry after the previous segments expire', async (t) => {
  const path = await file(t)
  const db = await MongoDB.open({ path, incremental: { checkpointInterval: 1 } })
  t.after(() => db.close())
  const items = db.collection('items')
  await items.insertOne({ _id: 1 })
  const old = part(path, await head(path), 0)
  const foreign = join(
    path + '.parts',
    'mdbts-' + crypto.randomUUID() + '-' + crypto.randomUUID() + '.segment',
  )
  await writeFile(foreign, 'unrelated')
  const entered = Promise.withResolvers(),
    resume = Promise.withResolvers()
  const digest = crypto.subtle.digest.bind(crypto.subtle)
  t.mock.method(
    crypto.subtle,
    'digest',
    async (...args) => {
      entered.resolve()
      await resume.promise
      return digest(...args)
    },
    { times: 1 },
  )
  const opening = MongoDB.open(path)
  await entered.promise
  try {
    await items.insertOne({ _id: 2 })
    await assert.rejects(stat(old), { code: 'ENOENT' })
    assert.equal(await readFile(foreign, 'utf8'), 'unrelated')
  } finally {
    resume.resolve()
  }
  const reader = await opening
  t.after(() => reader.close())
  assert.deepEqual(await reader.collection('items').find().toArray(), [{ _id: 1 }, { _id: 2 }])
})

test('an IndexedDB publication failure rolls back the segment, checkpoint deletion and history', async (t) => {
  const indexedDB = crypto.randomUUID()
  const db = await MongoDB.open({ indexedDB, incremental: { checkpointInterval: 1 } })
  t.after(() => db.close())
  const items = db.collection('items')
  await items.insertOne({ _id: 1 })
  const stream = db.watch()
  const update = IDBObjectStore.prototype.put
  t.mock.method(
    IDBObjectStore.prototype,
    'put',
    function (...args) {
      if (args[1] === 'state') throw Error('Injected quota failure')
      return update.apply(this, args)
    },
    { times: 1 },
  )
  await assert.rejects(items.insertOne({ _id: 2 }), /quota/)
  assert.equal(await stream.tryNext(), null)
  const reader = await MongoDB.open({ indexedDB })
  t.after(() => reader.close())
  assert.deepEqual(await reader.collection('items').find().toArray(), [{ _id: 1 }])
  await items.insertOne({ _id: 3 })
  assert.equal((await stream.tryNext()).documentKey._id, 3)
  const reopened = await MongoDB.open({ indexedDB })
  t.after(() => reopened.close())
  assert.deepEqual(await reopened.collection('items').find().toArray(), [{ _id: 1 }, { _id: 3 }])
})

test('dropping and recreating all databases, reducing history and changing checkpoint intervals survive reopen', async (t) => {
  const path = await file(t)
  let client = await EmbeddedClient.open({ path, incremental: true })
  const old = client.watch().resumeToken
  await client
    .db('q')
    .collection('t')
    .insertMany(Array.from({ length: 40 }, (_, i) => ({ _id: i })))
  await client.db('q').dropDatabase()
  await client.close()
  client = await EmbeddedClient.open({ path, changeHistory: { maxEvents: 3 } })
  assert.deepEqual((await client.listDatabases()).databases, [])
  const marker = client.watch().resumeToken
  await client.db('q').collection('t').insertOne({ _id: 'new' })
  await client.close()
  client = await EmbeddedClient.open({ path, incremental: { checkpointInterval: 2 } })
  assert.deepEqual((await client.watch([], { resumeAfter: marker }).tryNext()).fullDocument, {
    _id: 'new',
  })
  await assert.rejects(async () => client.watch([], { resumeAfter: old }).tryNext(), { code: 286 })
  await client.db('q').collection('t').insertOne({ _id: 'second' })
  assert.equal((await head(path)).parts.length, 1)
  await client.close()
  const reader = await EmbeddedClient.open(path)
  t.after(() => reader.close())
  assert.deepEqual(await reader.db('q').collection('t').find().toArray(), [
    { _id: 'new' },
    { _id: 'second' },
  ])
})
