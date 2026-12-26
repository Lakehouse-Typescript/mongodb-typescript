import assert from 'node:assert/strict'
import { MongoClient, Code as DriverCode } from 'mongodb'
import { EmbeddedClient, Code } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'

const stats = { wire: 0, embedded: 0, differences: 0 }
function nest(n, kind = 'object', leaf = 1) {
  while (n > 0) {
    leaf = kind === 'array' || (kind === 'mixed' && n % 2) ? [leaf] : { x: leaf }
    n--
  }
  return leaf
}
const path = (n) => Array(n).fill('x').join('.')
async function run(work) {
  try {
    return await work()
  } catch (e) {
    if (!Number.isInteger(e.code)) throw e
    return { code: e.code, name: e.codeName }
  }
}
function compare(label, actual, expected, kind) {
  stats[kind]++
  try {
    assert.deepEqual(actual, expected)
  } catch {
    stats.differences++
    if (stats.differences <= 20)
      console.error(
        label,
        kind,
        JSON.stringify(actual).slice(0, 160),
        'expected',
        JSON.stringify(expected).slice(0, 160),
      )
  }
}

async function suite(maxBSONDepth) {
  const cap = maxBSONDepth ?? 200,
    limit = cap - 20
  const oracle = await reference({ maxBSONDepth })
  const owner = new EmbeddedClient({ maxBSONDepth })
  const server = await startServer({ client: owner })
  const driver = new MongoClient(server.uri, { maxPoolSize: 1, serverSelectionTimeoutMS: 4000 })
  const local = driver.db('wire'),
    ref = oracle.client.db('wire'),
    embedded = owner.db('embedded')
  const both = async (label, work, includeEmbedded = true) => {
    const [expected, actual] = await Promise.all([
      run(() => work(ref, DriverCode)),
      run(() => work(local, DriverCode)),
    ])
    compare(cap + ' ' + label, actual, expected, 'wire')
    if (includeEmbedded) {
      const direct = await run(() => work(embedded, Code))
      compare(
        cap + ' ' + label,
        direct,
        expected?.code ? { ...expected, name: undefined } : expected,
        'embedded',
      )
    }
  }
  const read = (label, work) =>
    both(label, async (db) => {
      const r = await work(db.collection('items'))
      return r
    })
  const write = (label, work) =>
    read(label, async (c) => {
      await work(c)
      return 'ok'
    })
  const pipeline = (label, p) => read(label, (c) => c.aggregate(p).toArray())
  try {
    for (const cmd of [
      { getParameter: 1, maxBSONDepth: 1 },
      { setParameter: 1, maxBSONDepth: 30 },
    ]) {
      await both(
        'parameter',
        async (db) => (await db.client.db('admin').command(cmd)).maxBSONDepth,
        false,
      )
    }
    await write('seed', (c) => c.insertOne({ _id: 1 }))
    let id = 2
    for (const n of [limit - 1, limit]) {
      for (const kind of ['array', 'object', 'mixed']) {
        for (const leaf of [1, {}, []]) {
          const doc = { _id: id++, v: nest(n, kind, leaf) }
          await write('insert ' + n + ' ' + kind + ' ' + JSON.stringify(leaf), (c) =>
            c.insertOne(doc, { bypassDocumentValidation: true }),
          )
        }
      }
      const v = nest(n)
      await write('set ' + n, (c) => c.updateOne({ _id: 1 }, { $set: { v } }))
      await write('replace ' + n, (c) => c.replaceOne({ _id: 1 }, { v }))
      await write('pipeline update ' + n, (c) =>
        c.updateOne({ _id: 1 }, [{ $set: { v: { $literal: v } } }]),
      )
      await write('upsert ' + n, (c) =>
        c.updateOne({ _id: 'upsert' + n }, { $set: { v } }, { upsert: true }),
      )
      await write('dotted upsert ' + n, (c) =>
        c.updateOne({ _id: 'path' + n }, { $set: { [path(n + 1)]: 1 } }, { upsert: true }),
      )
      await read('find ' + n, (c) => c.find({ [path(n + 1)]: 2 }).toArray())
      await pipeline('match ' + n, [{ $match: { [path(n + 1)]: 2 } }])
      await pipeline('out ' + n, [
        { $match: { _id: 1 } },
        { $project: { [path(n + 1)]: { $literal: 1 } } },
        { $out: 'saved' },
      ])
      await pipeline('merge ' + n, [
        { $match: { _id: 1 } },
        { $project: { [path(n + 1)]: { $literal: 1 } } },
        { $merge: 'saved' },
      ])
    }
    await read('persisted rows', (c) => c.find().sort({ _id: 1 }).toArray())
    for (const n of [cap - 3, cap - 2, cap - 1, cap]) {
      await both(
        'scope ' + n,
        async (db, Type) => {
          await db.collection('scope').insertOne({ _id: n, v: new Type('return x', nest(n)) })
          return 'ok'
        },
        n <= cap - 3,
      )
      for (const ordered of [false, true]) {
        const docs = [{ _id: 1 }, { _id: 2, v: nest(n) }, { _id: 3 }]
        await both(
          'command ' + n + ' ' + ordered,
          async (db) => {
            const r = await db.command({ insert: 'raw' + n + ordered, documents: docs, ordered })
            return {
              n: r.n,
              errors: r.writeErrors?.map(({ index, code, errmsg }) => ({ index, code, errmsg })),
            }
          },
          false,
        )
      }
      await both(
        'filter envelope ' + n,
        async (db) =>
          db
            .collection('empty')
            .find({ v: nest(n) })
            .toArray(),
        false,
      )
    }
    // OP_MSG document sequences give each entry a separate BSON root.
    for (const n of [cap - 1, cap, cap + 1]) {
      await both(
        'sequence ' + n,
        async (db) => {
          const c = db.collection('sequence' + n)
          let failure
          try {
            await c.insertMany([{ _id: 1 }, { _id: 2, v: nest(n) }, { _id: 3 }], { ordered: false })
          } catch (e) {
            if (!Number.isInteger(e.code)) throw e
            failure = { code: e.code, name: e.codeName, index: e.writeErrors?.[0]?.index }
          }
          return { failure, stored: await c.find().sort({ _id: 1 }).toArray() }
        },
        false,
      )
    }
    await both('ping', async (db) => (await db.command({ ping: 1 })).ok, false)
    await write('restore seed', (c) => c.replaceOne({ _id: 1 }, { _id: 1 }))
    for (const n of [cap - 1, cap, cap + 1]) {
      const p = path(n),
        selection = { [p]: 1 },
        start = [{ $match: { _id: 1 } }]
      await read('find projection ' + n, (c) =>
        c.find({ _id: 1 }, { projection: selection }).toArray(),
      )
      await read('find sort ' + n, (c) => c.find({ _id: 1 }, { sort: selection }).toArray())
      await pipeline('expr ' + n, [...start, { $project: { v: '$' + p } }])
      await pipeline('variable ' + n, [...start, { $project: { v: '$$ROOT.' + p } }])
      await pipeline('project ' + n, [...start, { $project: selection }])
      await pipeline('constant ' + n, [...start, { $project: { [p]: { $literal: 1 } } }])
      await pipeline('set path ' + n, [...start, { $set: selection }])
      await pipeline('unwind ' + n, [...start, { $unwind: '$' + p }])
      await pipeline('unwind index ' + n, [
        ...start,
        { $unwind: { path: '$missing', preserveNullAndEmptyArrays: true, includeArrayIndex: p } },
      ])
      await pipeline('window sort ' + n, [
        ...start,
        { $setWindowFields: { sortBy: selection, output: { x: { $sum: 1 } } } },
      ])
      await pipeline('window output ' + n, [
        ...start,
        { $setWindowFields: { output: { [p]: { $sum: 1 } } } },
      ])
      await pipeline('window partition ' + n, [
        ...start,
        { $setWindowFields: { partitionBy: '$' + p, output: { n: { $sum: 1 } } } },
      ])
      await pipeline('fill ' + n, [...start, { $fill: { output: { [p]: { value: 1 } } } }])
      await pipeline('densify ' + n, [
        ...start,
        { $densify: { field: p, range: { step: 1, bounds: 'full' } } },
      ])
      await pipeline('lookup ' + n, [...start, { $lookup: { from: 'empty', as: p, pipeline: [] } }])
      await pipeline('merge key ' + n, [...start, { $merge: { into: 'keyed', on: p } }])
      const graph = {
        from: 'items',
        startWith: 1,
        connectToField: '_id',
        connectFromField: 'next',
        as: 'edges',
      }
      for (const key of ['as', 'depthField', 'connectFromField', 'connectToField']) {
        await pipeline('graph ' + key + ' ' + n, [
          ...start,
          { $graphLookup: { ...graph, [key]: p } },
        ])
      }
      await read('find and modify sort ' + n, (c) =>
        c.findOneAndUpdate({ _id: 1 }, { $set: { _id: 1 } }, { sort: selection }),
      )
      await read('hinted modification ' + n, (c) =>
        c.findOneAndUpdate({ _id: 1 }, { $set: { _id: 1 } }, { sort: selection, hint: '_id_' }),
      )
      await read('projected modification ' + n, (c) =>
        c.findOneAndUpdate(
          { _id: 1 },
          { $set: { _id: 1 } },
          { sort: selection, projection: { _id: 1 } },
        ),
      )
      await both('unindexed distinct ' + n, async (db) => {
        const c = db.collection('distinct' + n)
        await c.insertOne({ _id: 1 })
        return c.distinct(p)
      })
      await both('indexed distinct ' + n, async (db) => {
        const c = db.collection('distinct' + n)
        await c.createIndex(selection)
        return c.distinct(p)
      })
      await pipeline('computed result ' + n, [
        ...start,
        ...Array(n).fill({ $replaceWith: { v: '$$ROOT' } }),
      ])
    }
  } finally {
    await driver.close()
    await server.close()
    await owner.close()
    await oracle.close()
  }
}
for (const max of [24, undefined, 21, 250]) await suite(max)
console.log(stats)
assert.equal(stats.differences, 0)
