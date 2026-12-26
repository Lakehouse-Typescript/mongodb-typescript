import assert from 'node:assert/strict'
import { MongoClient, Long as DriverLong } from 'mongodb'
import { EmbeddedClient, Long } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'

const oracle = await reference()
const local = new EmbeddedClient()
const server = await startServer({ transactions: true })
const driver = new MongoClient(server.uri, { promoteLongs: false })
const targets = [oracle.client, local, driver]
const dbName = 'catalog_z'
const names = ['catalog_á', dbName, 'catalog_A', 'catalog_a0', 'catalog_中', 'catalog_000']
const scope = { name: { $in: names } }
const sizes = (v) => v instanceof Long || v instanceof DriverLong
let checked = 0,
  errors = 0,
  failed = 0
function plain(value) {
  if (sizes(value)) return Number(value)
  if (Array.isArray(value)) return value.map(plain)
  if (value && typeof value === 'object')
    return Object.fromEntries(Object.entries(value).map(([key, v]) => [key, plain(v)]))
  return value
}
async function compare(label, fn, sides = targets) {
  const results = []
  for (const client of sides) {
    try {
      results.push(plain(await fn(client)))
    } catch (e) {
      if (typeof e.code !== 'number') throw e
      results.push({ error: e.code })
    }
  }
  checked++
  if (results[0]?.error) errors++
  for (const [i, item] of results.slice(1).entries()) {
    try {
      assert.deepEqual(item, results[0])
    } catch (e) {
      failed++
      if (failed <= 12)
        console.error(
          JSON.stringify(label),
          sides[i + 1] === local ? 'embedded' : 'driver',
          e.message.slice(0, 450),
        )
    }
  }
}
function normalize({ operationTime, $clusterTime, ...result }) {
  if (operationTime || $clusterTime) assert(operationTime.equals($clusterTime.clusterTime))
  if (!Object.hasOwn(result, 'totalSize')) {
    for (const row of result.databases) assert.deepEqual(Object.keys(row), ['name'])
    assert(!Object.hasOwn(result, 'totalSizeMb'))
    return result
  }
  let bytes = 0n
  for (const row of result.databases) {
    assert(sizes(row.sizeOnDisk))
    assert(row.sizeOnDisk.toBigInt() >= 0n)
    bytes += row.sizeOnDisk.toBigInt()
    delete row.sizeOnDisk
  }
  assert.equal(result.totalSize.toBigInt(), bytes)
  assert.equal(result.totalSizeMb.toBigInt(), bytes / 1048576n)
  delete result.totalSize
  delete result.totalSizeMb
  return result
}
async function databases(client, options) {
  return normalize(
    await (client === local ? client : client.db().admin()).listDatabases({
      ...options,
      promoteLongs: false,
    }),
  )
}
async function collections(client, filter, options) {
  const rows = await client.db(dbName).listCollections(filter, options).toArray()
  const seen = new Set()
  for (const row of rows)
    if (row.info?.uuid) {
      assert.equal(row.info.uuid.buffer.length, 16)
      const hex = Buffer.from(row.info.uuid.buffer).toString('hex')
      assert(!seen.has(hex))
      seen.add(hex)
      row.info.uuid = 'uuid'
    }
  return rows.sort((a, b) => a.name.localeCompare(b.name))
}
const fixtures = [
  ['plain', {}],
  ['simple', { collation: { locale: 'simple' } }],
  [
    'validated',
    {
      validator: { x: { $type: 'string' } },
      validationAction: 'warn',
      validationLevel: 'moderate',
    },
  ],
  ['capped', { capped: true, size: 12500, max: 12 }],
  ['words', { collation: { locale: 'en', strength: 2, numericOrdering: true } }],
  ['v', { viewOn: 'plain' }],
  ['recent', { viewOn: 'plain', pipeline: [{ $match: { n: 1 } }] }],
  ['vwords', { viewOn: 'words', collation: { locale: 'en', strength: 2, numericOrdering: true } }],
  ['ticks', { timeseries: { timeField: 'clock', metaField: 'sensor' }, expireAfterSeconds: 120 }],
  ['hourly', { timeseries: { timeField: 'at', granularity: 'hours' } }],
  [
    'custom',
    { timeseries: { timeField: 't', bucketMaxSpanSeconds: 30, bucketRoundingSeconds: 30 } },
  ],
]
const conditions = [
  {},
  { name: 'catalog_z' },
  { name: { $eq: 'catalog_z' } },
  { name: { $ne: 'catalog_z' } },
  { name: { $lt: 'catalog_z' } },
  { name: { $regex: '^CATALOG_[a-z]', $options: 'i' } },
  { name: /_A/ },
  { name: { $in: [/_[a-z]/, 'catalog_A'] } },
  { name: { $not: /_a/ } },
  { name: { $exists: false } },
  { name: { $type: 'string' } },
  { missing: null },
  { empty: false },
  { empty: true },
  { empty: null },
  { empty: { $exists: true } },
  { sizeOnDisk: { $type: 'long' } },
  { sizeOnDisk: { $gte: 0 } },
  { sizeOnDisk: { $lt: 0 } },
  { sizeOnDisk: { $exists: false } },
  { $or: [{ empty: false }, { name: 'catalog_z' }] },
  { $nor: [{ name: /_z/ }, { name: /_A/ }] },
  { $expr: { $eq: [{ $type: '$sizeOnDisk' }, 'long'] } },
  { $expr: { $gt: [{ $strLenCP: '$name' }, 9] } },
  { $expr: { $eq: ['$name', 'catalog_z'] } },
  { $expr: { $eq: ['$$ROOT.name', '$name'] } },
  { $jsonSchema: { required: ['name', 'empty'] } },
  { $sampleRate: 1 },
  { $sampleRate: 0 },
  { $comment: 'catalog' },
]
const badFilters = [
  { $where: 'true' },
  { $text: { $search: 'foo' } },
  { name: { $near: [1, 2] } },
  { name: { $in: 3 } },
  { name: { $bad: 1 } },
  { $bogus: 1 },
  { $and: [] },
  { $or: [1] },
  { $nor: 1 },
  { name: { $options: 'i' } },
  { name: { $regex: '[' } },
  { $expr: '$$NOW' },
  { $expr: '$$USER_ROLES' },
  { $expr: '$$CLUSTER_TIME' },
  { $expr: '$$missing' },
  { $expr: { $unknown: 1 } },
  { $expr: { $divide: [1, 0] } },
]
try {
  for (const client of targets) {
    for (const name of names) if (name !== dbName) await client.db(name).createCollection('empty')
    for (const [name, options] of fixtures) await client.db(dbName).createCollection(name, options)
    await client.db(dbName).collection('plain').insertOne({ _id: 1, n: 1 })
  }
  const full = { tracked: true, shards: true, balancingConfiguration: true }
  for (const database of [dbName, 'admin', 'missing']) {
    for (const spec of [
      {},
      { tracked: true },
      { shards: true },
      { balancingConfiguration: true },
      full,
      { shards: false, tracked: false },
      { shards: 1 },
      { tracked: null },
      { balancingConfiguration: 'yes' },
      { bad: true },
      1,
      [],
    ]) {
      await compare({ database, spec }, async (client) => {
        const rows = await client
          .db(database)
          .aggregate(
            [
              { $listClusterCatalog: spec },
              { $match: { db: { $in: names } } },
              { $sort: { ns: 1 } },
            ],
            { batchSize: 2 },
          )
          .toArray()
        for (const row of rows) {
          assert.equal(row.info.uuid?.sub_type, row.type === 'collection' ? 4 : undefined)
          delete row.info.uuid
        }
        return rows
      })
    }
  }
  for (const spec of [
    {},
    full,
    { tracked: true },
    { shards: true },
    { balancingConfiguration: true },
  ]) {
    await compare(
      { plan: spec },
      async (client) => {
        const { stages } = await client.db(dbName).command({
          explain: { aggregate: 1, pipeline: [{ $listClusterCatalog: spec }], cursor: {} },
          verbosity: 'queryPlanner',
        })
        return stages
      },
      [oracle.client, driver],
    )
  }
  for (const command of [
    { aggregate: 'plain', pipeline: [{ $listClusterCatalog: {} }] },
    { aggregate: 1, pipeline: [{ $listClusterCatalog: {} }], apiVersion: '1', apiStrict: true },
    { aggregate: 1, pipeline: [{ $documents: [] }, { $listClusterCatalog: {} }] },
    { aggregate: 1, pipeline: [{ $match: {} }, { $listClusterCatalog: {} }] },
    { aggregate: 1, pipeline: [{ $listClusterCatalog: {} }, { $listClusterCatalog: {} }] },
    {
      aggregate: 1,
      pipeline: [{ $documents: [] }, { $facet: { nested: [{ $listClusterCatalog: {} }] } }],
    },
  ])
    await compare(command, (client) => client.db(dbName).command({ ...command, cursor: {} }), [
      oracle.client,
      driver,
    ])
  for (const nameOnly of [true, false]) {
    for (const filter of conditions) {
      const opts = { nameOnly, filter: { $and: [scope, filter] } }
      await compare(opts, (c) => databases(c, opts))
    }
    for (const authorizedDatabases of [true, false]) {
      const opts = { nameOnly, authorizedDatabases, filter: scope, comment: 'catalog' }
      await compare(opts, (c) => databases(c, opts))
    }
    const filters = [
      {},
      { name: /^system\./ },
      { name: 'plain' },
      { name: { $in: ['v', 'plain', 'ticks'] } },
      { type: 'view' },
      { type: 'collection' },
      { type: 'timeseries' },
      { 'info.readOnly': true },
      { 'info.uuid': { $type: 'binData' } },
      { 'options.capped': true },
      { 'options.timeseries.timeField': 'clock' },
      { 'options.viewOn': { $exists: true } },
      { 'options.validator': { $exists: true } },
      { 'options.collation.locale': 'en' },
      { 'idIndex.name': '_id_' },
      { 'idIndex.v': 2 },
      { 'idIndex.key._id': 1 },
      { 'options.pipeline': { $size: 0 } },
      { $expr: { $eq: ['$type', 'timeseries'] } },
      { $jsonSchema: { required: ['type', 'options'] } },
    ]
    for (const [i, filter] of filters.entries()) {
      const opts = { nameOnly, batchSize: (i % 3) + 1, authorizedCollections: i % 2 === 0 }
      await compare([filter, opts], (c) => collections(c, filter, opts))
    }
  }
  for (const filter of badFilters) {
    await compare(filter, (c) => databases(c, { filter }))
    await compare(filter, (c) => collections(c, filter, {}))
  }
  const definitions = (c) =>
    c.db(dbName).collection('system.views').find().sort({ _id: 1 }).toArray()
  await compare('definitions', definitions)
  for (const client of targets) {
    const db = client.db(dbName)
    if (client === local)
      await db.modifyCollection('v', { viewOn: 'recent', pipeline: [{ $limit: 1 }] })
    else await db.command({ collMod: 'v', viewOn: 'recent', pipeline: [{ $limit: 1 }] })
    await db.collection('hourly').drop()
  }
  await compare('updated definitions', definitions)
  await compare('updated metadata', (c) => collections(c, {}, {}))
  for (const listDB of [true, false]) {
    const args = [
      { foo: true },
      { nameOnly: 'yes' },
      { filter: 1 },
      { filter: null },
      { filter: [] },
      { maxTimeMS: -1 },
      { maxTimeMS: 1.5 },
      { maxTimeMS: '1' },
      { collation: { locale: 'en' } },
      { writeConcern: { w: 1 } },
      { readConcern: { level: 'majority' } },
      { readConcern: { level: 'available' } },
      { readConcern: { level: 'bad' } },
      { readConcern: 1 },
      { readConcern: { bad: 1 } },
      { apiVersion: '999' },
      { apiStrict: true },
      { apiVersion: 1 },
    ]
    if (listDB)
      args.push(
        { cursor: {} },
        { authorizedDatabases: 1 },
        { authorizedDatabases: 'x' },
        ...[null, 1, 0, 0.5, -1, 2].map((nameOnly) => ({ nameOnly, filter: scope })),
      )
    else
      args.push(
        { nameOnly: 1 },
        { authorizedCollections: 1 },
        { includePendingDrops: 'x' },
        { cursor: { other: 1 } },
        { cursor: 1 },
        { cursor: { batchSize: -1 } },
        { cursor: { batchSize: '2' } },
      )
    for (const v of args)
      await compare(
        [listDB, v],
        async (client) => {
          const result = await client
            .db(listDB ? 'admin' : dbName)
            .command(listDB ? { listDatabases: 1, ...v } : { listCollections: 1, ...v }, {
              promoteLongs: false,
            })
          if (v.filter === null) return result.ok
          return listDB ? normalize(result) : result.cursor.firstBatch.length
        },
        [oracle.client, driver],
      )
  }
  await compare('non-admin', (c) => c.db(dbName).command({ listDatabases: 1 }), [
    oracle.client,
    driver,
  ])
  for (const client of targets) {
    const db = client.db(dbName)
    for (const name of ['ticks', 'custom', 'v', 'vwords', 'recent'])
      await db.collection(name).drop()
  }
  await compare('empty view catalog', (c) => collections(c, { name: 'system.views' }, {}))
  await compare('drop catalog', (c) => c.db(dbName).collection('system.views').drop(), [
    oracle.client,
    driver,
  ])

  // listCollections defaults to a complete first batch when the response
  // fits, even when there are more than 101 namespaces.
  const large = 'catalog_many'
  for (const client of targets) {
    const db = client.db(large)
    for (let start = 0; start < 128; start += 8)
      await Promise.all(
        Array.from({ length: 8 }, (_, i) => db.createCollection('entry_' + (start + i))),
      )
  }
  await compare('all 128 names', async (client) => {
    const entries = await client
      .db(large)
      .listCollections({}, { nameOnly: true, batchSize: 13 })
      .toArray()
    assert.equal(entries.length, 128)
    return entries.map((x) => x.name).sort()
  })
  for (const cursor of [
    {},
    { batchSize: 0 },
    { batchSize: 2.9 },
    { batchSize: -0.1 },
    { batchSize: 3 },
    { batchSize: DriverLong.fromNumber(23) },
  ])
    for (const filter of [{}, { name: 'unmatched' }])
      await compare(
        { cursor, filter },
        async (client) => {
          const db = client.db(large)
          let { cursor: page } = await db.command(
            { listCollections: 1, cursor, nameOnly: true, filter },
            { promoteLongs: false },
          )
          const sizes = [page.firstBatch.length]
          const names = page.firstBatch.map((item) => item.name)
          assert.equal(page.ns, large + '.$cmd.listCollections')
          while (!page.id.isZero()) {
            assert(sizes.length < 24)
            page = (
              await db.command(
                { getMore: page.id, collection: '$cmd.listCollections', batchSize: 11 },
                { promoteLongs: false },
              )
            ).cursor
            sizes.push(page.nextBatch.length)
            names.push(...page.nextBatch.map((item) => item.name))
          }
          return { sizes, names: names.sort() }
        },
        [oracle.client, driver],
      )
  console.log({ checked, errors, failed })
  assert.equal(failed, 0)
} finally {
  await driver.close()
  await server.close()
  await local.close()
  await oracle.close()
}
