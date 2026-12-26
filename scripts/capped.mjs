import assert from 'node:assert/strict'
import { isDeepStrictEqual } from 'node:util'
import { MongoClient } from 'mongodb'
import { EmbeddedClient, Long } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'

const { uri, close } = await reference({ replicaSet: true })
const server = await startServer({ transactions: true, ttlMonitorIntervalMS: 0 })
const options = { retryWrites: false, promoteLongs: false, directConnection: true }
const embedded = new EmbeddedClient({ ttlMonitorIntervalMS: 0 })
const clients = [new MongoClient(uri, options), embedded, new MongoClient(server.uri, options)]
const name = 'log',
  cap = { capped: true, size: 1024, max: 3 }
const row = (i) => ({ _id: i, x: i })
const targets = clients.map((client) => {
  const db = client.db('ref'),
    c = db.collection(name),
    local = client === embedded
  // db.command uses its own BSON options. Even small cursor IDs must round-trip as int64.
  const rawCursor = async (command) => {
    const { cursor } = await db.command(command, { promoteLongs: false })
    assert.equal(cursor.id._bsontype, 'Long')
    return cursor
  }
  const create = (opts) =>
    local ? db.createCollection(name, opts) : db.command({ create: name, ...opts })
  return {
    db,
    c,
    local,
    client,
    reset: async (opts = cap, count = 0) => {
      await c.drop().catch((e) => {
        if (e.code !== 26) throw e
      })
      if (opts !== false) await create(opts)
      if (count) await c.insertMany(Array.from({ length: count }, (_, i) => row(i)))
    },
    mod: (opts) =>
      local ? db.modifyCollection(name, opts) : db.command({ collMod: name, ...opts }),
    stats: async (scale = 1) => {
      const { count, size, capped, maxSize, max, nindexes, avgObjSize } = local
        ? await c.stats({ scale })
        : await db.command({ collStats: name, scale }, { promoteLongs: false })
      return { count, size, capped, maxSize, max, nindexes, avgObjSize }
    },
    state: async function () {
      const opts = await c.options()
      return { opts, stats: await this.stats(), rows: await c.find().toArray() }
    },
    find: (opts) => rawCursor({ find: name, tailable: true, ...opts }),
    more: (cursor, opts = {}) => rawCursor({ getMore: cursor.id, collection: name, ...opts }),
  }
})
async function mixedWrites() {
  let seed = 2035
  function random(n) {
    seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0
    return seed % n
  }
  for (let series = 0; series < 8; series++) {
    const spec = { capped: true, size: 250 + random(550), max: 2 + random(12) }
    for (const target of targets) {
      await target.reset(spec)
      await target.c.createIndex({ x: 1 }, { unique: true })
    }
    let counter = 0
    const next = () => ({ _id: ++counter, x: random(40), txt: '🍵'.repeat(random(44)) })
    function operation(which, id) {
      if (which < 4) return ['insertOne', next()]
      if (which < 6) return ['insertMany', [next(), next(), next()], { ordered: false }]
      if (which < 8) return ['updateOne', { _id: id }, { $set: { txt: 'ü'.repeat(random(180)) } }]
      if (which < 9) return ['deleteOne', { _id: id }]
      if (which < 10) return ['resize', { cappedMax: random(9), cappedSize: 50 + random(750) }]
      if (which < 11) return ['replaceOne', { _id: id }, { _id: id, x: random(40), txt: 'abc' }]
      return ['updateOne', { _id: ++counter }, { $set: { x: random(40) } }, { upsert: true }]
    }
    let current = []
    for (let step = 0; step < 200; step++) {
      const which = random(12)
      const id = current[random(current.length || 1)]?._id ?? -1
      const [method, ...args] = operation(which, id)
      await compare(['mixed', series, step, method, args], async (target) => {
        let status = 0
        try {
          if (method === 'resize') await target.mod(args[0])
          else await target.c[method](...args)
        } catch (error) {
          status = error.writeErrors?.[0]?.code ?? error.code
          if (status !== 11000) throw error
        }
        const stats = await target.stats()
        const rows = await target.c.find().toArray()
        if (target === targets[0]) current = rows
        return { status, stats, rows }
      })
      if (errors.length) return
    }
  }
}

const errors = []
let passed = 0
async function compare(label, run, wireOnly = false) {
  const results = []
  for (const target of targets) {
    if (wireOnly && target.local) continue
    try {
      const result = await run(target)
      results.push(
        JSON.parse(
          JSON.stringify(result, (_, v) =>
            v instanceof Long || v?._bsontype === 'Long' ? { $numberLong: String(v) } : v,
          ),
        ),
      )
    } catch (error) {
      if (typeof error.code !== 'number') throw error
      results.push({ error: error.code })
    }
  }
  if (results.every((r) => isDeepStrictEqual(r, results[0]))) passed++
  else errors.push({ label, results })
}
const short = (cur) => [String(cur.id) !== '0', cur.firstBatch ?? cur.nextBatch]
try {
  for (const opts of [
    {},
    { capped: false },
    { capped: 1, size: 20 },
    { capped: 'yes', size: 32 },
    { size: 25 },
    { max: 1 },
    { capped: true },
    ...[
      -1,
      0,
      0.5,
      1,
      21,
      21.7,
      255,
      256,
      257,
      2 ** 40,
      2 ** 50,
      2 ** 50 + 1,
      true,
      '2',
      null,
      NaN,
      Infinity,
    ].map((size) => ({ capped: true, size })),
    ...[-1, 0, 0.5, 1, 1.9, 2 ** 31 - 1, 2 ** 31, true, '1', null, Infinity].map((max) => ({
      ...cap,
      max,
    })),
    { ...cap, validator: { x: { $gte: 0 } } },
    { ...cap, autoIndexId: false },
    { ...cap, timeseries: { timeField: 'at' } },
  ])
    await compare(['create', opts], async (target) => {
      await target.reset(opts)
      return target.state()
    })
  for (const size of [1, 14, 20, 21, 41, 42, 43, 63, 64, 65, 100, 1024])
    for (const batch of [false, true])
      await compare(['bytes', size, batch], async (target) => {
        const { c, reset } = target
        await reset({ capped: true, size })
        const rows = Array.from({ length: 7 }, (_, i) => row(i))
        if (batch) await c.insertMany(rows)
        else for (const doc of rows) await c.insertOne(doc)
        return target.state()
      })
  for (const i of [0, 1, 2])
    await compare(['growth', i], async (target) => {
      await target.reset({ capped: true, size: 65 }, 3)
      await target.c.updateOne({ _id: i }, { $set: { s: '🍵'.repeat(41) } })
      const before = await target.state()
      await target.c.insertOne(row(3))
      return [before, await target.state()]
    })
  for (const opts of [{}, cap])
    for (const change of [
      { cappedSize: 128 },
      { cappedMax: 1 },
      { cappedMax: 0 },
      { cappedMax: -1 },
      { cappedMax: 6.5 },
      { cappedMax: 2 ** 31 },
      { cappedMax: '5' },
      { cappedSize: 0 },
      { cappedSize: -1 },
      { cappedSize: 1 },
      { cappedSize: 1.9 },
      { cappedSize: '1' },
      { cappedSize: 400, cappedMax: 4 },
      { size: 300 },
      { max: 3 },
      { capped: true },
    ])
      await compare(['collMod', opts, change], async (target) => {
        await target.reset(opts, 3)
        await target.mod(change)
        const before = await target.state()
        await target.c.insertOne(row(3))
        return [before, await target.state()]
      })
  for (const scale of [0, -1, 1, 2.5, 10, '3'])
    await compare(['scale', scale], async (target) => {
      await target.reset(cap, 3)
      return target.stats(scale)
    })
  for (const opts of [{}, cap, { validator: { x: { $type: 'number' } } }])
    for (const size of [-1, 0, 32, 42, 256, '3'])
      for (const copy of [true, false])
        await compare(['conversion', opts, size, copy], async ({ db, local, reset, c }) => {
          await reset(opts, 3)
          await c.createIndex({ x: 1 })
          if (copy) {
            await db
              .collection('copy')
              .drop()
              .catch((e) => {
                if (e.code !== 26) throw e
              })
            if (local) await db.cloneCollectionAsCapped(name, 'copy', size)
            else await db.command({ cloneCollectionAsCapped: name, toCollection: 'copy', size })
          } else if (local) await db.convertToCapped(name, size)
          else await db.command({ convertToCapped: name, size })
          const out = copy ? db.collection('copy') : c
          return [
            await out.options(),
            await out.find().toArray(),
            (await out.indexes()).map((x) => x.name),
          ]
        })
  await compare('duplicate before eviction', async (t) => {
    await t.reset(cap, 3)
    await t.c.createIndex({ x: 1 }, { unique: true })
    let code
    try {
      await t.c.insertOne({ _id: 4, x: 0 })
    } catch (e) {
      code = e.code
    }
    return [code, await t.state()]
  })
  for (const stage of ['$out', '$merge'])
    await compare(stage, async (t) => {
      await t.reset(cap, 3)
      await t.db.aggregate([{ $documents: [row(5)] }, { [stage]: name }]).toArray()
      return t.state()
    })
  for (const [opts, n] of [
    [false, 0],
    [{}, 0],
    [cap, 0],
    [cap, 3],
  ])
    for (const query of [
      {},
      { batchSize: 0 },
      { batchSize: 1 },
      { awaitData: true },
      { filter: { x: 9 } },
      { skip: 4 },
      { sort: { $natural: 1 } },
      { sort: { $natural: -1 } },
      { sort: { x: 1 } },
      { hint: { _id: 1 } },
      { hint: { $natural: -1 } },
      { singleBatch: true },
      { limit: 2 },
      { tailable: false, awaitData: true },
      { tailable: 'yes' },
      { batchSize: '2' },
      { limit: -1 },
    ])
      await compare(
        ['open', opts, n, query],
        async ({ reset, find, db }) => {
          await reset(opts, n)
          const cursor = await find(query)
          if (String(cursor.id) !== '0')
            await db.command({ killCursors: name, cursors: [cursor.id] })
          return short(cursor)
        },
        true,
      )
  for (const query of [
    {},
    { filter: { x: 4 } },
    { skip: 4 },
    { limit: 2 },
    { hint: { $natural: -1 } },
    { batchSize: 0 },
    { batchSize: 2 },
    { projection: { _id: 0, x: 1 } },
    { awaitData: true },
  ])
    await compare(
      ['poll', query],
      async ({ reset, find, more, c }) => {
        await reset({ ...cap, max: 9 }, 3)
        const cur = await find(query)
        const batches = [short(cur)]
        for (const i of [4, 5]) {
          await c.insertOne(row(i))
          batches.push(short(await more(cur, { batchSize: 2 })))
        }
        batches.push(short(await more(cur, query.awaitData ? { maxTimeMS: 10 } : {})))
        return batches
      },
      true,
    )
  for (const action of [
    'delete',
    'reuse',
    'roll',
    'partial',
    'drop',
    'rename',
    'resize',
    'update',
    'timeout',
  ])
    await compare(
      ['position', action],
      async ({ db, reset, find, more, c, mod }) => {
        await reset(cap, 3)
        const cur = await find(action === 'partial' ? { batchSize: 1 } : {})
        if (action === 'delete' || action === 'reuse') await c.deleteOne({ _id: 2 })
        if (action === 'reuse') await c.insertOne(row(2))
        if (action === 'roll') await c.insertMany([3, 4, 5].map(row))
        if (action === 'partial') await c.insertOne(row(3))
        if (action === 'drop') await c.drop()
        if (action === 'rename') await c.rename('moved', { dropTarget: true })
        if (action === 'resize') await mod({ cappedMax: 1 })
        if (action === 'update') await c.updateOne({ _id: 2 }, { $set: { x: 3 } })
        if (action === 'timeout') return short(await more(cur, { maxTimeMS: 2 }))
        return short(await more(cur))
      },
      true,
    )
  for (const opts of [{}, cap, { viewOn: 'source' }, false])
    for (const query of [{}, { sort: { $natural: 1 } }, { filter: { _id: 2 } }, { sort: { x: 1 } }])
      await compare(['explain', opts, query], async ({ db, c, local, reset }) => {
        await reset(opts, !opts || opts.viewOn ? 0 : 3)
        if (local) {
          const { stage, totalDocsExamined, nReturned } = await c
            .find(query.filter, { ...query, tailable: true })
            .explain('executionStats')
          return [stage, totalDocsExamined, nReturned]
        }
        const { queryPlanner, executionStats } = await db.command({
          explain: { find: name, tailable: true, ...query },
          verbosity: 'executionStats',
        })
        return [
          queryPlanner.winningPlan.stage,
          executionStats.totalDocsExamined,
          executionStats.nReturned,
        ]
      })
  for (const spec of [{}, cap, { viewOn: 'source' }, { timeseries: { timeField: 't' } }])
    await compare(['transactional creation', spec], async ({ reset, local, db, client, c }) => {
      await reset(false)
      if (local) await db.transaction((tx) => tx.createCollection(name, spec))
      else {
        const session = client.startSession()
        try {
          session.startTransaction()
          await db.command({ create: name, ...spec }, { session })
          await session.commitTransaction()
        } finally {
          await session.endSession()
        }
      }
      return c.options()
    })
  for (const query of [
    { limit: 1 },
    { limit: 2, batchSize: 1 },
    { limit: 2, batchSize: 3 },
    { batchSize: 0 },
  ])
    await compare(['driver batch', query], async ({ reset, c }) => {
      await reset(cap, 3)
      const cursor = c.find({}, { tailable: true, ...query })
      try {
        const rows = []
        for (let i = 0; i < 4; i++) {
          rows.push([await cursor.tryNext(), cursor.closed])
          if (cursor.closed) break
        }
        return rows
      } finally {
        await cursor.close()
      }
    })
  for (const invalid of [
    { maxTimeMS: -1 },
    { batchSize: -1 },
    { batchSize: '1' },
    { maxTimeMS: '5' },
  ])
    await compare(
      ['rejected poll', invalid],
      async ({ reset, find, more }) => {
        await reset(cap, 3)
        const cursor = await find({ awaitData: true })
        let error
        try {
          await more(cursor, invalid)
        } catch (e) {
          error = e.code
        }
        return [error, short(await more(cursor, { maxTimeMS: 1 }))]
      },
      true,
    )
  await compare('driver cursor', async ({ reset, c }) => {
    await reset(cap, 3)
    const cursor = c.find({}, { tailable: true, awaitData: true, maxAwaitTimeMS: 20, batchSize: 2 })
    try {
      const rows = []
      for (let i = 0; i < 4; i++) rows.push(await cursor.tryNext())
      const next = cursor.tryNext()
      await c.insertOne(row(4))
      const result = await next
      rows.push(result ?? (await cursor.tryNext()))
      return rows
    } finally {
      await cursor.close()
    }
  })
  await compare('rollover change stream', async ({ reset, c }) => {
    await reset({ ...cap, changeStreamPreAndPostImages: { enabled: true } }, 3)
    const cursor = c.watch([], { maxAwaitTimeMS: 80, fullDocumentBeforeChange: 'whenAvailable' })
    try {
      await cursor.tryNext()
      await c.insertOne(row(4))
      const rows = []
      for (let i = 0; i < 8 && rows.length < 2; i++) {
        const e = await cursor.tryNext()
        if (e) rows.push([e.operationType, e.documentKey, e.fullDocumentBeforeChange ?? null])
      }
      return rows
    } finally {
      await cursor.close()
    }
  })
  if (!errors.length) await mixedWrites()
  console.log({ passed, failed: errors.length })
  if (errors.length) console.log(JSON.stringify(errors.slice(0, 12)))
  assert.equal(errors.length, 0)
} finally {
  await Promise.all(clients.map((c) => c.close()))
  await server.close()
  await close()
}
