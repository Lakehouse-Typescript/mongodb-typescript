import assert from 'node:assert/strict'
import {
  MongoClient,
  Binary as DriverBinary,
  Code as DriverCode,
  BSONSymbol as DriverSymbol,
} from 'mongodb'
import { EmbeddedClient, Binary, Code, BSONSymbol } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'

const stats = { wire: 0, embedded: 0, errors: 0, differences: 0 }
const flags = [
  'full',
  'background',
  'repair',
  'metadata',
  'checkBSONConformance',
  'enforceFastCount',
]
function compare(actual, expected, label, kind) {
  stats[kind]++
  try {
    assert.deepEqual(actual, expected)
  } catch (e) {
    stats.differences++
    if (stats.differences <= 12) console.error(label, kind, e.message.slice(0, 430))
  }
}
function normalize(result, replicaSet) {
  const { uuid, ok, operationTime, $clusterTime, readTimestamp, ...rest } = result
  assert.equal(uuid.sub_type, 4)
  assert.equal(uuid.buffer.length, 16)
  if (replicaSet && 'nrecords' in rest) assert.equal(readTimestamp?._bsontype, 'Timestamp')
  else assert.equal(readTimestamp, undefined)
  // The reference storage engine can be busy when a full scan starts.
  // Ignore only its transient table names and verify the logical result.
  for (const o of [rest, ...Object.values(rest.indexDetails ?? {})]) {
    if (!o.warnings) continue
    o.warnings = o.warnings
      .filter((s) => !s.startsWith('Could not complete validation of table:'))
      .sort()
    if (o !== rest && !o.warnings.length) delete o.warnings
  }
  return rest
}
async function suite(replicaSet) {
  const oracle = await reference({ replicaSet })
  const embedded = new EmbeddedClient()
  const server = await startServer({ transactions: replicaSet })
  const driver = new MongoClient(server.uri, { serverSelectionTimeoutMS: 4000 })
  const ref = oracle.client.db('checks'),
    local = driver.db('checks'),
    direct = embedded.db('checks')
  const connections = replicaSet ? [ref, local] : [ref, local, direct]
  async function both(name, options = {}, onlyWire = false) {
    const results = await Promise.all(
      connections
        .filter((db) => db !== direct || !onlyWire)
        .map(async (db) => {
          try {
            const report =
              db === direct
                ? await db.collection(name).validate(options)
                : await db.command({ validate: name, ...options })
            return normalize(report, replicaSet)
          } catch (e) {
            if (!Number.isInteger(e.code) || e instanceof assert.AssertionError) throw e
            return { code: e.code, name: e.codeName }
          }
        }),
    )
    const [expected, actual, api] = results
    const label = (replicaSet ? 'rs ' : 'standalone ') + name + ' ' + JSON.stringify(options)
    if (expected.code) stats.errors++
    compare(actual, expected, label, 'wire')
    if (api)
      compare(
        api,
        expected.code ? { code: expected.code, name: undefined } : expected,
        label,
        'embedded',
      )
  }
  const flush = async () => {
    for (const db of [ref, local])
      assert.equal((await db.client.db('admin').command({ fsync: 1 })).numFiles, 1)
  }
  try {
    for (const db of connections) {
      await db.createCollection('empty')
      const c = db.collection('items')
      await c.insertMany([
        { _id: 1, k: [1, 1, 2], x: 'x' },
        { _id: 2, k: 2, x: 'y' },
        { _id: 3, k: null },
        { _id: 4 },
      ])
      await c.createIndex({ x: 1 }, { sparse: true, hidden: true })
      await c.createIndex({ k: 1 })
      await c.createIndex({ x: 1, _id: 1 }, { partialFilterExpression: { x: 'x' } })
      await c.createIndex({ x: 'hashed' })
      const places = db.collection('places')
      await places.insertMany([
        {
          _id: 1,
          label: 'Red fox jumps',
          p: [1, 2],
          loc: { type: 'Point', coordinates: [10, 30] },
          tags: ['Hello', 'HELLO', 'World'],
        },
        {
          _id: 2,
          label: ['red fox', 'blue whales'],
          p: [
            [0, 1],
            [3, 4],
          ],
          loc: [0, 0],
          tags: 'hello',
        },
        { _id: 3 },
      ])
      await places.createIndex({ label: 'text' })
      await places.createIndex({ p: '2d' })
      await places.createIndex({ loc: '2dsphere' })
      await places.createIndex({ tags: 1 }, { collation: { locale: 'en', strength: 1 } })
      await db.createCollection('v', { viewOn: 'items', pipeline: [] })
      const capped = await db.createCollection('capped', { capped: true, size: 65536, max: 2 })
      await capped.insertMany([{ _id: 1 }, { _id: 2 }, { _id: 3 }])
      const ts = await db.createCollection('ts', {
        timeseries: { timeField: 'time', metaField: 'tag' },
      })
      const time = new Date('2024-03-01T12:00:00Z')
      await ts.insertMany([1, 1, 2, 2].map((tag, i) => ({ _id: i, time, tag, value: i })))
      await ts.createIndex({ value: 1 })
      for (const level of ['strict', 'moderate', 'off']) {
        const c = await db.createCollection('rules' + level, {
          validator: { x: { $type: 'number' } },
          validationLevel: level,
        })
        await c.insertMany([{ _id: 1, x: 'old' }, { _id: 2, x: 4 }, { _id: 3 }], {
          bypassDocumentValidation: true,
        })
      }
      for (const [name, key] of [
        ['multi', { a: 1, b: 1 }],
        ['wild', { '$**': 1 }],
        ['nested', { 'a.b': 1 }],
      ]) {
        const stale = db.collection(name)
        await stale.createIndex(key, { name: 'index' })
        await stale.insertMany([
          { _id: 1, a: [{ b: 1 }, { b: 2 }] },
          { _id: 2, b: [3, 4], a: { b: [3, 4] } },
        ])
        await stale.deleteOne({ _id: 1 })
      }
      const B = db === direct ? Binary : DriverBinary,
        C = db === direct ? Code : DriverCode,
        S = db === direct ? BSONSymbol : DriverSymbol
      const docs = [new C('x'), new C('x', { a: 1 }), new S('x')]
      for (const sub of [0, 1, 2, 3, 4, 5, 6, 8, 9, 10, 127, 128, 129, 255]) {
        for (const n of [2, 16]) docs.push(new B(new Uint8Array(n), sub))
      }
      await db.collection('types').insertMany(docs.map((v, i) => ({ _id: i, outer: [{ v }] })))
    }
    if (replicaSet) await flush()
    for (const name of [
      'empty',
      'places',
      'items',
      'v',
      'missing',
      'capped',
      'ts',
      'system.buckets.ts',
      'rulesstrict',
      'rulesmoderate',
      'rulesoff',
      'types',
    ]) {
      for (const options of [
        {},
        { metadata: true },
        { full: true },
        { background: true },
        { checkBSONConformance: true },
        { repair: true },
        { enforceFastCount: true },
      ])
        await both(name, options)
    }
    for (let mask = 0; mask < 1 << flags.length; mask++) {
      await both(
        'items',
        Object.fromEntries(flags.filter((_, i) => mask & (1 << i)).map((key) => [key, true])),
      )
    }
    for (const opt of [
      { checkBSONConformance: false, full: true },
      { checkBSONConformance: false, enforceFastCount: true },
      { metadata: 0 },
      { metadata: '' },
      { metadata: null },
      { background: 1 },
      { repair: 'false' },
      { full: true, unknown: true },
      { readConcern: { level: 'majority' } },
      { writeConcern: { w: 1 } },
      { apiVersion: '1', apiStrict: true },
    ])
      await both('items', opt, true)
    for (const db of connections)
      await db.collection('wildHistory').createIndex({ '$**': 1 }, { name: 'paths' })
    for (const field of ['a', 'b', 'a']) {
      for (const db of connections) {
        const history = db.collection('wildHistory')
        await history.insertOne({ _id: 1, [field]: [1, 2] })
      }
      await both('wildHistory')
      for (const db of connections) await db.collection('wildHistory').deleteMany({})
      await both('wildHistory')
      await both('wildHistory', { full: true })
    }
    for (const name of ['multi', 'wild', 'nested']) {
      for (const options of [{ metadata: true }, { enforceFastCount: true }, {}, {}])
        await both(name, options)
      for (const db of connections) await db.collection(name).deleteMany({})
      for (const options of [{ full: true }, {}, { repair: true }]) await both(name, options)
    }
    if (replicaSet) {
      await flush()
      for (const db of connections) {
        await db.collection('items').insertOne({ _id: 99, x: 'late' })
        await db.collection('items').createIndex({ 'k.x': 1 })
      }
      await both('items', { background: true })
      await both('items')
      await flush()
      await both('items', { background: true, checkBSONConformance: true })
      for (const db of connections) await db.collection('items').drop()
      await both('items', { background: true })
      await both('items')
      await flush()
      await both('items', { background: true })
    }
  } finally {
    await driver.close()
    await server.close()
    await embedded.close()
    await oracle.close()
  }
}
await suite(false)
await suite(true)
console.log(stats)
assert.equal(stats.differences, 0)
