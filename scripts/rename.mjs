import assert from 'node:assert/strict'
import { MongoClient, UUID, Long, Binary, BSON } from 'mongodb'
import { EmbeddedClient, UUID as LocalUUID, Long as LocalLong } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'

const referenceServer = await reference({ replicaSet: true })
const settings = {
  changeHistory: { maxEvents: 3500, maxBytes: 40 * 1024 * 1024 },
  ttlMonitorIntervalMS: 0,
}
const local = new EmbeddedClient(settings)
const server = await startServer({ ...settings, transactions: true })
const driver = new MongoClient(server.uri, { retryWrites: false, promoteLongs: false })
const targets = [referenceServer.client, local, driver]
let checked = 0,
  failed = 0,
  errors = 0,
  events = 0,
  cursors = 0
const info = (db, name) => db.listCollections({ name }).next()
function plain(value) {
  if (value instanceof Long || value instanceof LocalLong) return Number(value)
  if (Array.isArray(value)) return value.map(plain)
  if (value && typeof value === 'object' && !(value instanceof Date))
    return Object.fromEntries(Object.entries(value).map(([key, v]) => [key, plain(v)]))
  return value
}
async function check(label, fn, sides = targets) {
  const [expected, ...actual] = await Promise.all(sides.map(fn))
  for (const [i, result] of actual.entries()) {
    try {
      assert.deepEqual(result, expected)
    } catch (e) {
      if (failed++ < 10)
        console.error(label, sides[i + 1] === local ? 'embedded' : 'wire', e.message.slice(0, 660))
    }
  }
  checked++
  if (expected.batches) cursors += expected.batches.length
  if (expected.error) errors++
  if (expected.streams) events += expected.streams.reduce((n, s) => n + s.length, 0)
}
function command(client, from, to, options = {}) {
  if (client === local) return client.renameCollection(from, to, options)
  return client.db('admin').command({ renameCollection: from, to, ...options })
}
async function scenario(
  client,
  { id, same = false, kind = 'indexed', count = 3, replace = false, bytes = 0 },
) {
  const a = client.db('origin'),
    b = same ? a : client.db('archive')
  const from = 'source.' + id,
    to = 'moved.' + id
  const x = a.collection(from),
    y = b.collection(to)
  const options =
    kind === 'capped'
      ? { capped: true, size: 2900, max: 3 }
      : kind === 'collation'
        ? { collation: { locale: 'en', strength: 2 } }
        : kind === 'indexed'
          ? { validator: { n: { $gte: 0 } }, changeStreamPreAndPostImages: { enabled: true } }
          : {}
  await a.createCollection(from, options)
  if (count) {
    const rows = Array.from({ length: count }, (_, i) => ({
      _id: count - i,
      n: i,
      tag: 'item' + i,
    }))
    if (bytes)
      for (const row of rows) {
        row.large = ''
        row.large = 'z'.repeat(bytes - BSON.calculateObjectSize(row))
      }
    if (kind === 'prepared') rows[count - 1].n = rows[count - 2].n
    await x.insertMany(rows)
  }
  if (kind === 'indexed') {
    await x.createIndex({ n: 1 }, { unique: true })
    await x.createIndex({ tag: 1 }, { hidden: true, sparse: true })
  }
  if (kind === 'collation') await x.createIndex({ tag: 1 })
  if (kind === 'prepared' || kind === 'validator') {
    const modification =
      kind === 'prepared'
        ? { index: { name: 'n_1', prepareUnique: true } }
        : { validator: { required: true } }
    if (kind === 'prepared') await x.createIndex({ n: 1 })
    if (client === local) await a.modifyCollection(from, modification)
    else await a.command({ collMod: from, ...modification })
  }
  if (replace) await y.insertOne({ _id: 'old' })
  const ids = new Map()
  function uuid(value) {
    const key = Buffer.from(value.buffer).toString('hex')
    assert.equal(key.length, 32)
    if (!ids.has(key)) ids.set(key, ids.size + 1)
    return ids.get(key)
  }
  const before = uuid((await info(a, from)).info.uuid)
  if (replace) uuid((await info(b, to)).info.uuid)
  const watched = count > 100 || bytes ? [client] : same ? [client, a, x, y] : [client, a, b, x, y]
  const streams = watched.map((owner) =>
    owner.watch([], { showExpandedEvents: true, maxAwaitTimeMS: 80, batchSize: 2200 }),
  )
  try {
    await Promise.all(streams.map(async (s) => assert.equal(await s.tryNext(), null)))
    let error
    try {
      await command(client, 'origin.' + from, (same ? 'origin.' : 'archive.') + to, {
        dropTarget: replace,
      })
    } catch (e) {
      if (!e.code) throw e
      error = e.code
    }
    const after = await info(b, to)
    if (!error) assert.equal(before === uuid(after.info.uuid), same)
    const streamsOutput = []
    let temp
    for (const stream of streams) {
      const out = []
      let last,
        phase = 0
      while (!stream.closed) {
        const row = await stream.tryNext()
        if (!row) break
        const { _id, clusterTime, wallTime, ...event } = row
        assert(_id._data && wallTime instanceof Date)
        if (!last || !clusterTime.equals(last)) {
          if (last) assert(clusterTime.compare(last) > 0)
          phase++
          last = clusterTime
        }
        if (event.ns?.coll?.endsWith('.renameCollection')) {
          temp ??= event.ns.coll
          assert.equal(temp, event.ns.coll)
          event.ns.coll = 'temporary'
        }
        if (event.collectionUUID) event.collectionUUID = uuid(event.collectionUUID)
        const desc = event.operationDescription
        if (desc?.dropTarget) desc.dropTarget = uuid(desc.dropTarget)
        if (event.fullDocument?.large) event.fullDocument.large = event.fullDocument.large.length
        out.push({ phase, ...event })
      }
      streamsOutput.push(out)
    }
    const docs = await y.find().toArray()
    for (const row of docs) if (row.large) row.large = row.large.length
    const indexes = after ? (await y.listIndexes().toArray()).map(({ v, ...fields }) => fields) : []
    if (after) after.info.uuid = uuid(after.info.uuid)
    return plain({
      error,
      streams: streamsOutput,
      remaining: await x.countDocuments(),
      after,
      indexes,
      docs,
    })
  } finally {
    for (const s of streams) await s.close()
    await x.drop()
    await y.drop()
  }
}
async function invalid(client, index, same, src, dst, options) {
  const a = client.db('inputs'),
    b = same ? a : client.db('outputs')
  const from = 'source' + index,
    to = 'target' + index
  async function create(db, name, kind) {
    if (kind === 'absent') return
    if (kind === 'view') return db.createCollection(name, { viewOn: 'plain' })
    if (kind === 'series') return db.createCollection(name, { timeseries: { timeField: 'at' } })
    await db.collection(name).insertOne({ _id: 1 })
  }
  await create(a, from, src)
  await create(b, to, dst)
  const handle = async (val) => {
    if (val === 'source') return (await info(a, from)).info.uuid
    if (val === 'target') return (await info(b, to)).info.uuid
    if (val === 'unknown') return client === local ? new LocalUUID() : new UUID()
    return val
  }
  const opts = {}
  for (const [key, value] of Object.entries(options)) opts[key] = await handle(value)
  let error, details
  try {
    await command(client, 'inputs.' + from, (same ? 'inputs.' : 'outputs.') + to, opts)
  } catch (e) {
    if (!e.code) throw e
    error = e.code
    if (e.code === 361) {
      const { db, expectedCollection, actualCollection, codeName } = e.details ?? e
      details = { db, expectedCollection, actualCollection, codeName }
    }
  }
  return { error, details, from: (await info(a, from))?.type, to: (await info(b, to))?.type }
}
async function cursorScenario(client, action) {
  const a = client.db('reads' + action)
  const b = action === 'cross' ? client.db('moves') : a
  const x = a.collection('source'),
    y = b.collection('target')
  for (const c of [x, y]) {
    await c.insertMany(Array.from({ length: 5 }, (_, n) => ({ _id: n, n })))
    await c.createIndex({ n: 1 })
  }
  await a.createCollection('view', { viewOn: 'source' })
  return client.withSession(async (session) => {
    const open = []
    for (const [db, name] of [
      [a, 'source'],
      [b, 'target'],
    ]) {
      for (const cmd of [
        { find: name, batchSize: 1 },
        { find: name, batchSize: 0, filter: { _id: 1 } },
        { find: name, batchSize: 1, hint: 'n_1' },
        { listIndexes: name, cursor: { batchSize: 1 } },
        { aggregate: name, pipeline: [{ $group: { _id: '$n' } }], cursor: { batchSize: 0 } },
        ...[
          [{ $match: { n: { $gte: 0 } } }],
          [{ $sort: { n: 1 } }, { $project: { n: 1 } }],
          [{ $group: { _id: '$n' } }],
          [{ $unionWith: name }],
          [{ $unwind: '$n' }],
          [{ $indexStats: {} }],
        ].map((pipeline) => ({ aggregate: name, pipeline, cursor: { batchSize: 1 } })),
        ...(name === 'source' ? [{ find: 'view', batchSize: 1 }] : []),
      ]) {
        const { cursor } = await db.command(cmd, { session })
        assert.notEqual(String(cursor.id), '0')
        open.push([db, { getMore: Long.fromValue(cursor.id), collection: cmd.find ?? name }])
      }
    }
    if (action === 'index') {
      await x.dropIndex('n_1')
      await x.createIndex({ n: 1 })
    } else if (action === 'drop') {
      await x.drop()
      await x.insertOne({ _id: 7, n: 7 })
    } else if (action === 'view') {
      await a.command({ collMod: 'view', viewOn: 'target' })
    } else if (action === 'failed') {
      await assert.rejects(command(client, x.namespace, y.namespace), { code: 48 })
    } else {
      await command(client, x.namespace, y.namespace, { dropTarget: true })
      if (action === 'back') await y.rename('source')
      if (action === 'reuse') await x.insertOne({ _id: 8, n: 8 })
    }
    const batches = []
    for (const [db, cmd] of open) {
      const read = async () => {
        try {
          const { cursor } = await db.command(cmd, { session })
          return cursor.nextBatch.length
        } catch (e) {
          if (!e.code) throw e
          return [e.code, e.codeName]
        }
      }
      const row = await read()
      batches.push(Array.isArray(row) ? [row, await read()] : row)
    }
    return { batches }
  })
}
try {
  for (const action of ['same', 'cross', 'back', 'reuse', 'index', 'drop', 'view', 'failed'])
    await check('cursors ' + action, (client) => cursorScenario(client, action), [
      referenceServer.client,
      driver,
    ])
  for (const spec of [
    { same: true },
    { same: true, replace: true },
    {},
    { replace: true },
    { kind: 'empty', count: 0 },
    { kind: 'capped', count: 7, replace: true },
    { kind: 'collation' },
    { kind: 'prepared', replace: true },
    { kind: 'prepared', replace: true, count: 502 },
    { kind: 'validator' },
    { kind: 'many', count: 1005 },
    { kind: 'boundary', count: 2, bytes: 2097152 },
    { kind: 'over', count: 2, bytes: 2097153 },
  ]) {
    const id = checked
    await check(JSON.stringify(spec), (client) => scenario(client, { ...spec, id }))
  }
  for (const same of [true, false]) {
    for (const [src, dst] of [
      ['view', 'absent'],
      ['series', 'absent'],
      ['plain', 'view'],
      ['plain', 'series'],
      ['absent', 'plain'],
      ['plain', 'plain'],
      ['plain', 'absent'],
    ]) {
      for (const dropTarget of [false, true])
        await check([same, src, dst, dropTarget], (client) =>
          invalid(client, checked, same, src, dst, { dropTarget }),
        )
    }
    for (const opts of [
      { collectionUUID: 'unknown' },
      { collectionUUID: 'source', dropTarget: true },
      { collectionUUID: 'target', dropTarget: true },
      { dropTarget: 'unknown' },
      { dropTarget: 'source' },
      { dropTarget: 'target' },
      { collectionUUID: 'source', dropTarget: 'target' },
    ])
      await check([same, opts], (client) => invalid(client, checked, same, 'plain', 'plain', opts))
  }
  const bad = [
    { to: 'inputs.orig' },
    { to: 'bad' },
    { to: '.bad' },
    { to: 'x.' },
    { to: 'beta..a' },
    { to: 'beta.x$y' },
    { to: 'beta.a\0b' },
    { to: 'bad name.col' },
    { to: 'b'.repeat(64) + '.foo' },
    { to: 'beta.' + 'z'.repeat(251) },
    { to: 'beta.system.views' },
    { to: 'beta.system.buckets.x' },
    { to: 'beta.system.other' },
    { to: null },
    { to: 1 },
    { renameCollection: 1 },
    { renameCollection: 'alpha.$foo' },
    { renameCollection: 'alpha.system.views' },
    { dropTarget: 1 },
    { dropTarget: 'no' },
    { dropTarget: null },
    { dropTarget: {} },
    { dropTarget: new Binary(new Uint8Array(16)) },
    { collectionUUID: 'abc' },
    { stayTemp: 1 },
    { unknown: true },
    { apiVersion: '1', apiStrict: true },
    { maxTimeMS: -1 },
    { readConcern: { level: 'majority' } },
  ]
  for (const client of targets) await client.db('inputs').collection('orig').insertOne({ _id: 1 })
  for (const opts of bad)
    await check(
      JSON.stringify(opts),
      async (client) => {
        try {
          await command(client, 'inputs.orig', 'outputs.new', opts)
          return {}
        } catch (e) {
          if (!e.code) throw e
          return { error: e.code }
        }
      },
      [referenceServer.client, driver],
    )
  await check(
    'admin',
    async (client) => {
      try {
        await client.db('inputs').command({ renameCollection: 'inputs.orig', to: 'outputs.new' })
        return {}
      } catch (e) {
        return { error: e.code }
      }
    },
    [referenceServer.client, driver],
  )
  console.log({ checked, errors, events, cursors, failed })
  assert.equal(failed, 0)
} finally {
  await driver.close()
  await server.close()
  await local.close()
  await referenceServer.close()
}
