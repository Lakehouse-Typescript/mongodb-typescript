import assert from 'node:assert/strict'
import { MongoClient, BSON } from 'mongodb'
import { MongoDB, serialize, deserialize } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'

const oracle = await reference({ replicaSet: true })
const local = MongoDB.memory({ databaseName: 'streams' })
const server = await startServer({ database: 'streams' })
const client = new MongoClient(server.uri, { promoteLongs: false, retryWrites: false })
const dbs = [oracle.client.db('streams'), local, client.db()]
const sides = []
let checked = 0,
  updates = 0,
  replacements = 0,
  errors = 0,
  unchanged = 0,
  failed = 0
const filter = { $match: { operationType: { $in: ['update', 'replace'] } } }
const pad = 'x'.repeat(150)
async function open(db) {
  const c = await db.createCollection('docs', { changeStreamPreAndPostImages: { enabled: true } })
  const streams = []
  for (const showRawUpdateDescription of [false, true]) {
    const options = {
      showRawUpdateDescription,
      showExpandedEvents: true,
      fullDocument: 'required',
      fullDocumentBeforeChange: 'required',
    }
    const stream =
      db === local
        ? c.watch([filter], options)
        : c.aggregate([{ $changeStream: options }, filter], {
            maxAwaitTimeMS: 100,
            promoteValues: false,
          })
    assert.equal(await stream.tryNext(), null)
    streams.push(stream)
  }
  return { c, streams, encode: db === local ? serialize : BSON.serialize }
}
async function run({ c, streams, encode }, input) {
  const { _id, base, query, update, options } = input
  await c.insertOne({ _id, ...base })
  try {
    const result = await c.updateOne({ _id, ...query }, update, options)
    if (!result.modifiedCount) return { type: 'unchanged' }
  } catch (e) {
    const code = e.writeErrors?.[0]?.code ?? e.code
    if (typeof code !== 'number') throw e
    return { type: 'error', code }
  }
  const events = []
  for (const stream of streams) {
    const event = await stream.tryNext()
    if (!event) return { type: 'missing' }
    assert.equal(Number(event.documentKey._id), Number(_id))
    // Each database generates its own identity and commit timestamps.
    const { _id: token, clusterTime, wallTime, collectionUUID, ...rest } = event
    events.push(rest)
  }
  return { type: events[0].operationType, events, bytes: Buffer.from(encode({ events })) }
}
async function check(label, base, update, options = {}, query = {}) {
  const _id = ++checked
  // Feed exactly the same BSON types into both APIs, including integral doubles.
  const input = BSON.serialize({ _id, base, query, update, options })
  const result = await Promise.all(
    sides.map((side, i) =>
      run(
        side,
        i === 1
          ? deserialize(input, { promoteLongs: false, preserveDoubles: 'integral' })
          : BSON.deserialize(input, { promoteValues: false }),
      ),
    ),
  )
  const expected = result[0]
  if (expected.type === 'update') updates++
  else if (expected.type === 'replace') replacements++
  else if (expected.type === 'error') errors++
  else if (expected.type === 'unchanged') unchanged++
  else throw Error('Missing reference event ' + label)
  for (const [i, value] of result.slice(1).entries()) {
    if (
      expected.type === value.type &&
      expected.code === value.code &&
      (!expected.bytes || expected.bytes.equals(value.bytes))
    )
      continue
    if (failed++ < 40) {
      const offset = expected.bytes?.findIndex((v, k) => v !== value.bytes?.[k])
      const detail = (r) =>
        r.events?.map((e) => e.rawUpdateDescription ?? e.updateDescription ?? e.fullDocument) ??
        r.code
      console.error({
        side: i ? 'driver' : 'embedded',
        _id,
        label,
        offset,
        expected: expected.type,
        actual: value.type,
      })
      console.error(JSON.stringify([detail(expected), detail(value)]).slice(0, 680))
    }
  }
}
try {
  for (const db of dbs) sides.push(await open(db))
  // Modifier updates and the effect of an empty array on appends
  {
    const d = { a: 1, b: 2, c: { y: 2, z: 3 }, arr: [1, 2, 3], t: [{ x: 1 }, { x: 2 }] }
    for (const [label, u] of Object.entries({
      set: { $set: { a: 2 } },
      mixed: {
        $set: { p: 6, 'c.y': 5, z: 2, a: 3, 'c.w': 4, 'arr.2': 5 },
        $unset: { b: '', 'c.z': '' },
      },
      rename: { $rename: { a: 'd', b: 'c.g' } },
      overwrite: { $rename: { a: 'b' } },
      inc: { $inc: { x: 1, b: 1, 'c.k': 2 } },
      create: { $set: { 'x.y.z': 1, 'x.y.a': 2, 'x.b': 3 } },
      emptyArr: { $set: { 'arr.6.z': 1 } },
      unset: { $unset: { 'arr.1': 1 } },
      nested: { $set: { 't.$[].x': 3 } },
      whole: { $set: { 't.$[]': { y: 3 } } },
      newdoc: { $set: { 't.4.y': 2 } },
      min: { $max: { c: { z: 4 } } },
      unsetmany: { $unset: { 'c.y': 1, 'c.z': 1 } },
      sort: { $set: { b: 3, a: 9, aa: 1, zz: 2, 't.1.x': 0, 'arr.0': 8, 'c.x': 1 } },
    }))
      await check(label, d, u)
    for (const mod of [
      { $push: { arr: 4 } },
      { $push: { arr: { $each: [4, 5] } } },
      { $push: { arr: { $each: [4], $position: 0 } } },
      { $push: { arr: { $each: [4], $slice: -3 } } },
      { $push: { arr: { $each: [4], $sort: 1 } } },
      { $push: { arr: { $each: [4], $sort: -1 } } },
      { $pop: { arr: 1 } },
      { $pull: { arr: 2 } },
      { $addToSet: { arr: 4 } },
      { $addToSet: { arr: { $each: [4, 5, 1] } } },
    ])
      for (const val of [null, [], [1, 2, 3]])
        await check(JSON.stringify([mod, val]), val ? { arr: val } : {}, mod)
    for (const size of [
      0, 1, 2, 3, 5, 10, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 30, 31,
      32, 34, 40, 100,
    ])
      await check('pad' + size, { x: 1, p: 'a'.repeat(size) }, [{ $set: { x: 2 } }])
  }
  // Pipeline changes, nested thresholds and numeric path components
  {
    const base = { pad, k: 1, o: { a: 1, b: 2, c: 3 }, arr: [1, 2, 3] }
    for (const [label, u] of Object.entries({
      plain: [{ $set: { k: 2 } }],
      add: [{ $set: { v: 2 } }],
      rm: [{ $unset: 'k' }],
      edit: [{ $set: { 'o.a': 3 } }],
      array: [{ $set: { arr: [1, 2, 4] } }],
      short: [{ $set: { arr: [1, 2] } }],
      empty: [{ $set: { arr: [] } }],
      grow: [{ $set: { arr: [1, 2, 3, 4, 5] } }],
      reorder: [{ $set: { o: { b: 2, a: 1, c: 3 } } }],
      reorder2: [{ $unset: 'k' }, { $set: { k: 1 } }],
      id: [{ $project: { _id: 0 } }],
      key: [{ $replaceWith: { $setField: { input: '$$ROOT', field: 'x.y', value: 12 } } }],
      multi: [{ $set: { k: 3, foo: 1, bar: 2, arr: [1, 4, 3], 'o.y': 3 } }, { $unset: 'o.b' }],
    }))
      await check(label, base, u)
    for (const size of [
      0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 25, 30,
    ])
      await check('sub' + size, { pad, o: { x: 1, p: 'a'.repeat(size) } }, [{ $set: { 'o.x': 2 } }])
    for (const k of [0, 1, 2, 3, 4, 5, 6, 7, 8, 10, 20])
      await check('array' + k, { pad, a: Array(k).fill(1) }, [
        { $set: { a: [...Array(k).fill(1), 2] } },
      ])
    for (const field of [
      'a.0.0',
      'a.0.01',
      'a.0.4294967296',
      'a.0.9223372036854775808',
      'a.0.1.2',
      'a.0.123456789012345678901234',
      '11.foo',
      '0',
      'obj.0',
      'arr.2.3',
      'arr.0',
      'a.0.001.b',
    ])
      await check(field, { a: [{}], arr: [], obj: {} }, { $set: { [field]: 2 } })
  }
  // Array filters, sparse extension and modifier ordering
  {
    for (const size of [4, 5, 6, 7, 8, 9, 10])
      await check('size' + size, { x: 1, p: 'p'.repeat(size) }, [{ $set: { x: 2 } }])
    for (const [label, expr] of Object.entries({
      nested: { $set: { 'a.$[i].b': 3 } },
      flag: { $set: { 'a.$[i]': { x: 1 } } },
      inside: { $set: { 'a.$[i].o.z': 1 } },
      rm: { $unset: { 'a.$[i].b': '' } },
    }))
      for (const [j, a] of [
        [{ b: 1 }],
        [{ b: 1 }, { b: 1 }],
        [{ b: 1 }, { b: 2 }],
        [{ b: 3 }, { b: 1 }],
        [{ b: 3 }, { b: 3 }],
      ].entries())
        await check(label + j, { a }, expr, { arrayFilters: [{ 'i.b': { $lte: 3 } }] })
    for (const [j, a] of [[1, 2], [2], []].entries()) {
      await check('pos' + j, { a }, { $set: { 'a.$': 4 } }, {}, { a: 2 })
      await check('push' + j, { a }, { $push: { a: { $each: [5], $slice: 20 } } })
      await check('pushat' + j, { a }, { $push: { a: { $each: [6], $position: 9 } } })
      await check('extend' + j, { a }, { $set: { 'a.5': 3, 'a.7': 5 } })
    }
    for (const [j, fields] of [
      { 12: 'a', 2: 'b', x: 1, 'z.2': 1, 'z.10': 2, 'a.x': 2, 'a.1': 4, m: 2 },
      { 'x.z': 1, 'x.y': 2, 'm.b': 3, 'a.x': 2, z: 2, '12foo': 1, '2foo': 2 },
      { '0.b': 1, 'a.c': 1, 'a.b': 2, 'k.2': true, 'k.10': true },
    ].entries())
      await check('order' + j, { a: {}, k: {} }, { $set: fields })
  }
  // Source and destination paths in renames
  {
    for (const [label, u] of Object.entries({
      rename1: { $rename: { z: 'a', m: 'b' } },
      rename2: { $rename: { z: 'k', a: 'w' } },
      rename3: { $rename: { 'o.x': 'o.m', 'o.b': 'k' } },
      rename4: { $rename: { x: 'y', a: 'b' }, $unset: { m: '', z: '' } },
      mixed: { $rename: { a: 'z', m: 'b' }, $set: { i: 1, d: 3, n: 3 } },
      nested: { $rename: { 'o.x': 'v.m', 'o.b': 'v.x' } },
      overwrite: { $rename: { o: 'q' } },
      unset1: { $unset: { z: '', x: '', a: '', m: '' } },
      renumer: { $rename: { z: '2', x: '10' } },
    }))
      await check(label, { a: 1, o: { x: 1, b: 2 }, q: { a: 3 }, m: 3, x: 4, z: 5 }, u)
    for (const [i, expr] of [
      { $set: { 'a.1.b.2': 9 } },
      { $set: { 'a.$[].b.$[]': 9 } },
      { $set: { 'a.0.b.$[]': 9 } },
      { $push: { 'a.$[].b': 9 } },
      { $inc: { 'a.$[].k': 1 } },
      { $inc: { 'a.$[i].k': 1 } },
      { $unset: { 'a.$[]': '' } },
    ].entries())
      await check(
        'nested' + i,
        {
          a: [
            { b: [1, 2], k: 0 },
            { b: [4], k: 1 },
          ],
        },
        expr,
        i === 5 ? { arrayFilters: [{ 'i.k': 0 }] } : {},
      )
    for (const u of [
      { $set: { 'a.0.b': 8, 'a.2': 1 } },
      { $unset: { 'a.1.x': 1 } },
      { $unset: { 'a.0': 1 } },
      { $set: { 'a.10': 1, 'a.3': 2 } },
    ])
      await check(JSON.stringify(u), { a: [{ b: 1 }, { x: 1 }] }, u)
    for (const [i, expr] of [
      { $set: { 'a.x': 3 } },
      { $set: { 'a.b': 3 } },
      { $set: { 'a.0.b': 3 } },
      { $set: { 'c.z': 4, 'c.b': 6 } },
      { $inc: { 'c.z': 1 } },
      { $unset: { 'c.x': 1 } },
    ].entries())
      await check('path' + i, { a: [], c: { x: 3 } }, expr)
  }
  // Overlapping filters and literal field names
  {
    for (const [i, expr] of [
      { $set: { 'a.0.x': 3, 'a.$[k].y': 8 } },
      { $set: { 'a.$[k].x': 1, 'a.$[l].y': 8 } },
      { $set: { 'a.0.x': 3, 'a.$[].y': 8 } },
      { $set: { 'a.$[k].x': 3, 'a.$[l].x': 8 } },
    ].entries())
      await check(
        'arrayfilter' + i,
        { a: [{ x: 1 }, { x: 2 }] },
        expr,
        i === 2 ? {} : { arrayFilters: i === 0 ? [{ 'k.x': 1 }] : [{ 'k.x': 1 }, { 'l.x': 2 }] },
      )
    for (const [label, u] of Object.entries({
      same: { $rename: { a: 'b' } },
      mixed: { $rename: { 'o.x': 'z', m: 'o.y' } },
      rm: { $unset: { 'o.x': '', 'arr.0.x': '', 'arr.1': '', m: '', z: '' } },
      foo: { $set: { 'q.1.a': 1, 'q.0': 2, 'p.010': 4 } },
      zeros: {
        $set: {
          a1: 1,
          a01: 2,
          b0: 3,
          a10: 10,
          a3: 4,
          a2: 2,
          a01b: 1,
          'q.x10': 1,
          'q.x2': 3,
          abc: 1,
          数字: 1,
          '3yo': 1,
          'q.01x': 4,
        },
      },
      empty: { $set: { 'arr.6': null } },
      pad: { $set: { 'arr.8.k': 1, 'arr.5.q': 2 } },
    }))
      await check(label, { a: 3, b: 3, o: { a: 2, x: 3 }, arr: [{ x: 1 }, 5], m: 1, z: 5 }, u)
    for (const n of [1, 2, 3, 4, 5, 6])
      await check('trunc' + n, { pad, arr: Array(8).fill(1) }, [
        { $set: { arr: Array(n).fill(1) } },
      ])
    for (const [i, v] of [
      [0, 1],
      [2, 4],
      [1, 3],
      [1, 4],
      [2, 3],
      [3, 1],
    ])
      await check('combine' + i + v, { pad, a: { x: 1, n: 2, arr: [1, 2, 3, 4, 5], fill: pad } }, [
        { $set: { 'a.arr': [1, i, v] } },
      ])
    await check(
      'sel',
      { pad, arr: [{ n: 1 }, { n: 2 }] },
      { $set: { 'arr.$.n': 8 } },
      {},
      { 'arr.n': 2 },
    )
    await check('tricky', { pad, obj: { 'a.b': [1, 2, 3, 4, 5], pad } }, [
      { $set: { obj: { $literal: { 'a.b': [1, 2], pad } } } },
    ])
  }
  // Identifier restoration and numeric object keys
  {
    const cases = [
      { x: 1 },
      { x: 1, p: pad },
      { x: 1, p: 'a' },
      { o: { a: 1 }, p: pad },
      { a: [1, 2, 3], p: pad },
    ]
    for (const [i, d] of cases.entries())
      for (const [j, ops] of [
        [{ $unset: '_id' }],
        [{ $unset: '_id' }, { $set: { z: 1 } }],
        [{ $set: { x: 9 } }],
        [{ $replaceWith: '$$ROOT' }],
        [{ $project: { _id: 0, x: 1 } }],
      ].entries())
        await check('p' + i + '-' + j, d, ops)
    for (const [i, op] of [
      { $set: { 'a.1.0': 3 } },
      { $set: { 'a.3.0': 5 } },
      { $unset: { 'a.0.0': 1 } },
    ].entries()) {
      await check('numeric' + i, { a: [{ 0: 2 }, {}] }, op)
    }
  }
  // Conflicts after resolving positional operators
  {
    for (const names of [
      ['2foo', '12foo', '0bar', '01x', '2bar', '3foo', 'b', 'a', 'a2', 'a12'],
      ['a3', 'a10', 'a2', 'b2', 'b12', 'abc12', 'abc2', '3abc', '21abc'],
      ['a', 'b', 'm', '2a', '10a', 'z2a', 'a01', 'a20', 'a4b', 'a12b'],
      ['2a', '2c', '2b', '02b', '02a', '012a', '12a', '0aa', '0b', '0a'],
      [
        'root.x2',
        'root.x11',
        'root.x1',
        'root.foo',
        'root.b3',
        'root.b20',
        'root.20abc',
        'root.1b',
        'root.2a',
      ],
      ['text12', 'text2', 'text1', '0zzz', '10zzz', '2zzz', '1a', '3b', '2b'],
    ])
      await check(
        'sort',
        { root: {} },
        { $set: Object.fromEntries(names.map((name) => [name, 1])) },
      )
    for (const [i, u] of [
      { $set: { 'a.$[k].x': 3, 'a.$[l].x': 4 } },
      { $set: { 'a.$[k].x': 3, 'a.$[l].y': 3 } },
      { $set: { 'a.$[k].x.y': 3, 'a.$[l].x': 4 } },
      { $set: { 'a.$[k]': 2, 'a.$[l].x': 4 } },
      { $set: { 'a.$[k].x': 3, 'a.$[].x': 4 } },
      { $set: { 'a.0.y': 3, 'a.$.x': 4 } },
      { $set: { 'a.0.x': 3, 'a.$.x': 4 } },
      { $set: { 'a.$.y': 3, 'a.$[k].x': 4 } },
    ].entries())
      await check(
        'multi' + i,
        { a: [{ x: 1 }, { x: 2 }] },
        u,
        i === 5 || i === 6
          ? {}
          : { arrayFilters: i === 4 || i === 7 ? [{ 'k.x': 1 }] : [{ 'k.x': 1 }, { 'l.x': 1 }] },
        { 'a.x': 1 },
      )
    for (const u of [
      { $set: { 'a.5': true, 'a.2.z': true } },
      { $push: { arr: { $each: [1, 2], $slice: 4 } } },
      { $push: { arr: { $each: [7], $position: -1 } } },
      { $rename: { 'a.0': 'q' } },
      { $rename: { b: 'a.0' } },
      { $rename: { 'o.q': 'q' } },
    ])
      await check(JSON.stringify(u), { a: [1], o: 3, b: 1, arr: [1, 2, 3] }, u)
  }
  // Nested container types and field order
  {
    for (const [i, o] of Object.entries([
      { a: [0, 1, 2], pad },
      { a: { k: 1 }, pad },
      { a: [1, 2, 3, 4, 5], pad },
      { a: { pad, k: 1 }, pad },
      {
        a: [
          { pad, k: 1 },
          { pad, k: 2 },
        ],
        pad,
      },
    ])) {
      for (const [j, op] of [
        { $set: { 'a.1': 4 } },
        { $unset: { 'a.2': 1 } },
        { $rename: { a: 'z' } },
        { $set: { 'a.k': 4 } },
        { $min: { a: { k: 0 } } },
        { $set: { 'a.0.k': 3 } },
      ].entries())
        await check('k' + i + j, o, op)
    }
    for (const [i, post] of [
      { a: 1, b: 2, pad },
      { b: 2, a: 1, pad },
      { pad, x: 1, a: 1, b: 2 },
      { pad, a: 1, c: 3, b: 2 },
      { pad, a: 1, b: 2 },
      { pad, c: 3, a: 1 },
      { pad, foo: 2 },
      { a: 1, pad },
    ].entries())
      await check('fields' + i, { pad, a: 1, b: 2 }, [
        { $replaceWith: { $mergeObjects: [{ _id: '$_id' }, { $literal: post }] } },
      ])
  }
  // Component ordering, invalid renames and filtered paths
  {
    for (const names of [
      ['100z', '20aa', '5aaaa', '04', 'z', '00a', '9abc', 'ab', '1', '12', '10', '010', '2'],
      [
        '1foo',
        '3b',
        '2foo',
        '2a',
        '000a',
        '9foo',
        '12222xxxx',
        '0boo',
        '10foo',
        '11foo',
        '11z',
        '02z',
        '0z',
        '01b',
      ],
      ['q.a', 'r.a', 'q.a12', 'q.a2', 's.k', 'm.1', 'm.2', 'm.10'],
    ])
      await check(
        'sort',
        { q: {}, m: {}, r: {} },
        { $set: Object.fromEntries(names.map((name) => [name, 1])) },
      )
    for (const [j, expr] of [
      { $rename: { a: 'a' } },
      { $rename: { a: 'a.x' } },
      { $rename: { 'a.x': 'a' } },
      { $rename: { a: 1 } },
      { $rename: { 'a.$[].b': 'new' } },
      { $rename: { 'a.$': 'new' } },
      { $rename: { x: 'a.$[]' } },
      { $rename: { 'a.missing': 'z' } },
      { $rename: { missing: 'a.0' } },
      { $rename: { x: 'a.b' } },
      { $rename: { x: 'y.q' } },
      { $rename: { 'y.q': 'z' } },
      { $rename: { 'missing.q': 'z' } },
      { $rename: { x: '' } },
      { $set: { 'missing.$[]': 1 } },
      { $set: { 'y.$[]': 1 } },
      { $set: { 'a.$[k]': 1 } },
      { $set: { 'a.$.z': 1 } },
      { $set: { 'a.0.k': 1, 'a.$[].h': 1 } },
      { $set: { 'a.0.k': 1, 'a.$[].k': 1 } },
    ].entries())
      await check('op' + j, { a: [{ b: 1 }], x: 1, y: 3 }, expr)
    for (const f of [
      { 'f.1': 2, 'f.2': 3 },
      { 'f.9.4': true, 'f.10.12': true },
    ])
      await check('num', { f: [] }, { $set: f })
  }
  await check('move child', { o: { x: 1, y: 1, pad }, pad }, [
    { $unset: 'o.x' },
    { $set: { 'o.x': 1 } },
  ])
  await check('move id', { id: checked + 1, pad }, [{ $unset: '_id' }, { $set: { _id: '$id' } }])
  for (const k of [1, 2]) {
    await check('insert after reordering ' + k, { pad, k: 1, a: 1, b: 2 }, [
      { $replaceWith: { _id: '$_id', pad, k, c: 3, a: 9, b: 2 } },
    ])
  }
  for (const value of [
    BSON.Long.ONE,
    new BSON.Double(1),
    BSON.Decimal128.fromString('1.000'),
    new BSON.Binary(Buffer.from([2, 3, 4])),
    new Date(0),
    new BSON.Timestamp({ t: 4, i: 9 }),
    new BSON.ObjectId(),
    new BSON.BSONRegExp('foo', 'i'),
  ]) {
    await check(value._bsontype ?? 'date', { x: 1 }, { $set: { x: value } })
    await check('pipeline ' + value._bsontype, { pad, x: 1 }, [
      { $set: { x: { $literal: value } } },
    ])
  }
  // Sweep truncation and growth across nested document sizes.
  for (let length = 0; length < 35; length++) {
    const a = Array.from({ length }, (_, i) => ({ v: i, pad: 'x'.repeat(i % 7) }))
    const base = { pad, a, n: length }
    for (const size of [
      0,
      1,
      Math.floor(length / 2),
      Math.max(0, length - 1),
      length,
      length + 1,
    ]) {
      const b = Array.from({ length: size }, (_, i) => ({
        v: i === size - 1 ? -1 : i,
        pad: 'x'.repeat(i % 7),
      }))
      await check('array ' + length + ' to ' + size, base, [{ $set: { a: { $literal: b } } }])
    }
    await check(
      'filtered ' + length,
      base,
      { $inc: { 'a.$[item].v': 1 } },
      { arrayFilters: [{ 'item.v': { $gte: Math.floor(length / 2) } }] },
    )
  }
  // Reorder, remove and add several keys in the same pipeline.
  let seed = 7331
  const random = (n) => (seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0) % n
  function row(names) {
    const out = {}
    while (names.length) {
      const [name] = names.splice(random(names.length), 1)
      if (random(9) > 1) out[name] = random(5)
    }
    return out
  }
  for (let i = 0; i < 128; i++) {
    const base = { pad, ...row(['a', 'b', 'c', 'd', 'e', 'f']) }
    const next = { pad, ...row(['a', 'b', 'c', 'd', 'g', 'h']) }
    await check('shuffle ' + i, base, [{ $replaceWith: { _id: '$_id', ...next } }])
  }
  for (const initial of [[], [1], [1, 2, 3]]) {
    for (const each of [[], [5], [5, 3]])
      for (const position of [-6, -1, 0, 1, 2, 3, 7, undefined]) {
        for (const slice of [undefined, -2, 0, 1, 4]) {
          const spec = { $each: each }
          if (position !== undefined) spec.$position = position
          if (slice !== undefined) spec.$slice = slice
          await check(
            'push ' + JSON.stringify([initial, spec]),
            { a: initial },
            { $push: { a: spec } },
          )
        }
      }
  }
  for (const arr of [[1], [1, 2], [1, 2, 3], []])
    for (const op of [
      { $push: { a: { $each: [], $sort: 1 } } },
      { $push: { a: { $each: [3], $slice: -1 } } },
      { $addToSet: { a: { $each: [] } } },
      { $push: { a: { $each: [1], $slice: 1 } } },
    ])
      await check('extra ' + JSON.stringify([arr, op]), { a: arr }, op)

  await check('unset a null array slot', { a: [null] }, { $unset: { 'a.0': 1 } })
  await check(
    'trim all filtered pushes',
    { q: [{ a: [1] }, { a: [2] }] },
    { $push: { 'q.$[].a': { $each: [2], $slice: 1 } } },
  )
  await check(
    'sort empty alongside insert',
    { a: [] },
    { $push: { a: { $each: [], $sort: 1 } }, $set: { n: 1 } },
  )
  // Matching an outer element affects the logged delta even when all
  // its inner elements are skipped or its update only applies on insert.
  for (const [i, b] of [
    [[], [1]],
    [[1], []],
    [[2], [1]],
    [[2], [1, 2]],
    [[1], [1]],
    [[2], []],
    [[], []],
    [[1, 1], [2]],
    [[], [1], []],
    [[1], [], [1]],
  ].entries()) {
    const a = b.map((values) => ({ b: values }))
    for (const [j, [path, arrayFilters]] of [
      ['a.$[].b.$[k]', [{ k: 1 }]],
      ['a.$[].b.$[]', []],
      ['a.$[i].b.$[k]', [{ i: { $exists: true } }, { k: 1 }]],
      ['a.$[i].b.$[k]', [{ 'i.b': 1 }, { k: 1 }]],
    ].entries()) {
      await check('nested ' + i + '-' + j, { a }, { $set: { [path]: 8 } }, { arrayFilters })
    }
  }
  for (const [i, a] of [
    [{ k: 0 }, { k: 2 }],
    [{ k: 1 }, { k: 2 }],
    [{ k: 1 }, { k: 1 }],
    [{ k: 0 }, { k: 0 }],
  ].entries()) {
    await check(
      'nested sibling ' + i,
      { a },
      { $set: { 'a.$[i].f': 1 }, $unset: { 'a.$[j].empty': 1 } },
      { arrayFilters: [{ 'i.k': 1 }, { 'j.k': 2 }] },
    )
    await check(
      'nested insert ' + i,
      { a },
      { $set: { 'a.$[i].f': 1 }, $setOnInsert: { 'a.$[j].insert': 1 } },
      { arrayFilters: [{ 'i.k': 1 }, { 'j.k': 2 }] },
    )
  }
  for (const initial of [
    [],
    [1, 2],
    [1, 2, 3],
    [[1, 2], 1, [1], 2],
    ['a', 'A', 'b', { a: 1 }, { a: [1] }],
  ]) {
    const commands = [
      { $pop: { a: BSON.Long.ONE } },
      { $pop: { a: new BSON.Double(-1) } },
      { $pull: { a: 1 } },
      { $pull: { a: { $eq: 1 } } },
      { $pull: { a: [1, 2] } },
      { $pull: { a: {} } },
      { $pull: { a: { $in: [1, 'a'] } } },
      { $pullAll: { a: ['A', 1, [1]] } },
      {
        $addToSet: {
          a: { $each: ['a', 'A', 'b', 1, 2, BSON.Long.ONE, [1], [1], { a: 1 }, { a: 1 }] },
        },
      },
      { $addToSet: { a: { name: 'doc', $each: [3] } } },
      { $push: { a: { $each: [4, 5], $position: BSON.Long.fromInt(3) } } },
      { $push: { a: { $each: [6, 5], $slice: BSON.Decimal128.fromString('-3') } } },
      { $push: { a: { $each: [], $sort: { 0: 1 } } } },
      { $push: { a: { $each: [5], $position: new BSON.Double(-2), $sort: -1, $slice: -2 } } },
    ]
    for (const [i, update] of commands.entries())
      await check('modifier ' + initial.length + '-' + i, { a: initial }, update, {
        collation: { locale: 'en', strength: 2 },
      })
  }
  for (const a of [
    [[1, 2], [], [2, 3]],
    [[], [1], []],
    [
      [1, 2],
      [2, 1],
    ],
    [[1, 1], [1], [1, 1, 1]],
  ])
    for (const [op, arg] of [
      ['$pop', 1],
      ['$pull', 1],
      ['$push', { $each: [1], $slice: 1 }],
      ['$push', { $each: [], $sort: 1 }],
      ['$addToSet', 1],
      ['$pullAll', [2]],
    ])
      await check('nested modifier ' + op, { a }, { [op]: { 'a.$[]': arg } })

  // Numeric array positions and paths that encounter scalars.
  {
    const d = { q: 5, x: null, a: ['abc', { m: 1 }, [4]], z: 'abc', m: false }
    for (const op of ['$unset', '$pull', '$pop', '$pullAll'])
      for (const path of [
        'q.n',
        'x.x',
        'a.b',
        'a.0.k',
        'a.0.1',
        'a.2.n',
        'a.7.y',
        'z.0',
        'a.length',
        'a.-1',
        'a.01',
        'a.01.m',
        'm.x',
        'z.length',
      ])
        await check(op + '-' + path, d, { [op]: { [path]: op === '$pullAll' ? [1] : 1 } })
    for (const [label, op] of Object.entries({
      set: { $set: { 'a.01.m': 7 } },
      inc: { $inc: { 'a.01.x': 1 } },
      rename: { $rename: { 'a.7': 'q' } },
      rename2: { $rename: { 'a.8.n': 'q' } },
      rename3: { $rename: { 'a.k': 'n' } },
      append: { $push: { 'a.04': 4 } },
      drop: { $unset: { 'a.$[].k': 1 } },
    }))
      await check(label, d, op)
    for (const [label, u] of Object.entries({
      missing: { $rename: { 'a.0.missing': 'foo' } },
      missing2: { $rename: { 'a.01.m': 'foo' } },
      missing3: { $rename: { 'a.0.x': 'foo' } },
      missing4: { $rename: { 'a.0': 'foo' } },
      missing5: { $rename: { 'a.01.none': 'foo' } },
      dest: { $rename: { q: 'a.88' } },
      source: { $rename: { 'a.88': 'q' } },
      s: { $set: { 'a.0002.x': 5 } },
      x: { $set: { 'z.0': 1 } },
      add: { $addToSet: { 'a.0': 3 } },
      pop: { $pop: { 'a.1': 1 } },
      min: { $min: { 'z.0': 3 } },
      inc: { $inc: { 'z.0': 3 } },
      nested: { $set: { 'a.01.q.$[]': 5 } },
      mix: { $unset: { 'q.z': 1 }, $set: { p: 1 } },
    }))
      await check(label, { q: 1, a: [2, { m: 1, q: [0] }], z: 'abc' }, u)
  }
  console.log({ checked, updates, replacements, errors, unchanged, failed })
  assert.equal(failed, 0)
} finally {
  for (const { streams } of sides) for (const stream of streams) await stream.close()
  await client.close()
  await server.close()
  await local.close()
  await oracle.close()
}
