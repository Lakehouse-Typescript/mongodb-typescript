import assert from 'node:assert/strict'
import { createHash } from 'node:crypto'
import { MongoClient, BSON } from 'mongodb'
import { MongoDB, deserialize, serialize } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'

const stats = { wire: 0, embedded: 0, errors: 0, differences: 0 }
const databaseName = 'checks'
const hash = (chunks) => {
  const h = createHash('md5')
  for (const chunk of chunks) h.update(chunk)
  return h.digest('hex')
}
const numeric = { promoteLongs: false, preserveDoubles: 'integral' }
const rows = [
  { _id: 4, v: new BSON.Double(1), a: new BSON.Double(-0), b: new BSON.Double(1.25) },
  {
    _id: 2,
    long: BSON.Long.MAX_VALUE,
    decimal: BSON.Decimal128.fromString('15.5500'),
    nested: { z: 1, a: 2 },
  },
  {
    _id: 'abc',
    bin: new BSON.Binary(Buffer.from([0, 7, 0, 250]), 128),
    date: new Date(1637890000000),
  },
  {
    _id: new BSON.ObjectId('123456789abcdef012345678'),
    pattern: new BSON.BSONRegExp('abc', 'im'),
    v: new BSON.Timestamp({ t: 1623, i: 9 }),
  },
  {
    _id: { a: 'abc', b: 3 },
    min: new BSON.MinKey(),
    max: new BSON.MaxKey(),
    code: new BSON.Code('x+1', { x: 23 }),
  },
  { _id: null, v: [null, false, '東京 🐫', true, 3.14, {}, []] },
  { _id: BSON.Long.fromString('-9007199254740995'), n: NaN, p: Infinity, m: -Infinity },
]
async function suite(replicaSet) {
  const oracle = await reference({ replicaSet }),
    server = await startServer({ transactions: replicaSet })
  const client = new MongoClient(server.uri)
  const local = MongoDB.memory({ databaseName })
  const ref = oracle.client.db(databaseName),
    wire = client.db(databaseName)
  const dbs = [ref, wire, local]
  const adapt = (db, doc) => (db === local ? deserialize(BSON.serialize(doc), numeric) : doc)
  async function seed(db) {
    const items = db.collection('items')
    await items.insertMany(rows.map((r) => adapt(db, r)))
    await items.createIndex({ v: 1 })
    await db.createCollection('empty')
    const log = await db.createCollection('log', { capped: true, size: 32768, max: 7 })
    await log.insertMany(Array.from({ length: 15 }, (_, i) => ({ _id: 14 - i, x: i })))
    await db.createCollection('view', {
      viewOn: 'items',
      pipeline: [{ $match: { v: { $exists: true } } }],
    })
    await db.createCollection('events', { timeseries: { timeField: 'ts', metaField: 'meta' } })
    const en = await db.createCollection('en', {
      collation: { locale: 'en', strength: 2, numericOrdering: true },
    })
    await en.insertMany(['b', 'A', 'a5', 'a22', 'a11', 'c'].map((_id) => ({ _id })))
    for (const name of [
      'constructor',
      '__proto__',
      '12',
      '2',
      'dept.parts',
      'tmp.mr.work',
      'tmp.mr',
      'alpha',
      '東京',
      '😀',
      '\ue000',
    ]) {
      await db.collection(name).insertOne({ _id: 2, name })
    }
    await db
      .collection('blocks')
      .insertMany(
        Array.from({ length: 192 }, (_, i) => ({ _id: (i * 73) % 193, pad: 'x'.repeat(i) })),
      )
  }
  let catalogs
  async function refresh() {
    catalogs = await Promise.all(
      dbs.map(
        async (db) =>
          new Map(
            (await db.listCollections().toArray())
              .filter((r) => r.type === 'collection')
              .map((r) => [r.name, String(r.info.uuid)]),
          ),
      ),
    )
  }
  async function run(db, cmd) {
    const embedded = db === local
    try {
      const result = embedded
        ? await db.dbHash(adapt(db, cmd))
        : await db.command(cmd, { promoteValues: false })
      const { host, collections, uuids, capped, md5, timeMillis, ok } = result
      if (embedded) assert.equal(host, 'embedded')
      else {
        assert.match(host, /:\d+$/)
        assert.equal(ok._bsontype, 'Double')
        assert.equal(timeMillis._bsontype, 'Int32')
      }
      assert(Number.isSafeInteger(Number(timeMillis)) && Number(timeMillis) >= 0)
      assert.deepEqual(Object.keys(collections), Object.keys(uuids))
      for (const [name, id] of Object.entries(uuids)) {
        assert.equal(id.sub_type, 4)
        assert.equal(String(id), catalogs[dbs.indexOf(db)].get(name), name)
      }
      const names = Object.keys(collections).sort((a, b) =>
        Buffer.compare(Buffer.from(a), Buffer.from(b)),
      )
      assert.equal(md5, hash(names.map((k) => collections[k])))
      return { collections, capped, md5 }
    } catch (e) {
      if (e.code == null || e instanceof assert.AssertionError) throw e
      return { code: Number(e.code), codeName: e.codeName }
    }
  }
  async function both(options = {}, wireOnly = false, alias = 'dbHash') {
    const cmd = { [alias]: 1, ...options }
    const expected = await run(ref, cmd)
    if (expected.code) stats.errors++
    for (const db of wireOnly ? [wire] : [wire, local]) {
      const actual = await run(db, cmd)
      const kind = db === wire ? 'wire' : 'embedded'
      stats[kind]++
      try {
        assert.deepEqual(
          actual,
          db === local && expected.code ? { code: expected.code, codeName: undefined } : expected,
        )
      } catch (e) {
        if (++stats.differences <= 8)
          console.error(kind, JSON.stringify(cmd), e.message.slice(0, 540))
      }
    }
  }
  try {
    await refresh()
    await both()
    await Promise.all(dbs.map(seed))
    await refresh()
    await both()
    await both({}, true, 'dbhash')
    const names = [...catalogs[0].keys(), 'view', 'events', 'missing', '']
    for (const name of names) await both({ collections: [name] })
    for (let i = 0; i < 79; i++) {
      const filter = Array.from(
        { length: i % 9 },
        (_, j) => names[(i * 7 + j * j + 3 * j) % names.length],
      )
      await both({ collections: filter })
    }
    for (const collections of [
      [],
      ['items', 'items'],
      ['view', 'events'],
      ['checks.items'],
      [1],
      ['items', null],
      [{}],
      [false],
      ['bad\\0'],
      null,
      'items',
      1,
      {},
    ])
      await both({ collections })
    for (const options of [
      { unknown: true },
      { excludeRecordIds: true },
      { skipTempCollections: true },
      { comment: 'check' },
      { maxTimeMS: -1 },
      { maxTimeMS: 0 },
      { maxTimeMS: 5000 },
    ])
      await both(options)
    for (const options of [
      { dbHash: '' },
      { dbHash: null },
      { dbHash: 0 },
      { dbHash: 'items' },
      { dbHash: {} },
      { apiVersion: '1', apiStrict: true },
      { apiStrict: true },
      { apiVersion: '2' },
      { writeConcern: { w: 1 } },
      { readConcern: { level: 'local' } },
      { readConcern: { level: 'majority' } },
      { readConcern: { level: 'snapshot' } },
      { $_internalReadAtClusterTime: 1 },
    ])
      await both(options, true)
    await Promise.all(
      dbs.map(async (db) => {
        await db.collection('blocks').updateMany({ _id: { $gt: 91 } }, { $set: { changed: 'é' } })
        await db.collection('blocks').deleteMany({ _id: { $in: [0, 4, 10, 100] } })
        await db.collection('blocks').rename('after')
        await db.collection('empty').drop()
      }),
    )
    await refresh()
    for (const collections of [[], ['after'], ['blocks'], ['empty'], ['after', 'items', 'log']])
      await both({ collections })
    // Each database creates its own bucket IDs. Compare against the physical
    // bytes stored in that database, including generated ObjectIds.
    for (const db of dbs) {
      await db.collection('events').insertMany(
        Array.from({ length: 23 }, (_, i) => ({
          _id: i,
          ts: new Date(i * 1000),
          meta: i % 5,
          value: i,
        })),
      )
      const name = 'system.buckets.events'
      const docs = await db
        .collection(name)
        .find({}, db === local ? {} : { raw: true })
        .sort({ _id: 1 })
        .toArray()
      const result = await run(db, { dbHash: 1, collections: [name] })
      assert.equal(
        result.collections[name],
        hash(docs.map((doc) => (db === local ? serialize(doc) : doc))),
      )
    }
  } finally {
    await client.close()
    await server.close()
    await local.close()
    await oracle.close()
  }
}
await suite(false)
await suite(true)
console.log(stats)
assert.equal(stats.differences, 0)
