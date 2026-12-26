import assert from 'node:assert/strict'
import { test } from 'node:test'
import { MongoClient } from 'mongodb'
import { MongoDB, Decimal128, Long, Double } from '../dist/index.js'
import { startServer } from '../dist/server.js'

async function fixture(t) {
  const db = MongoDB.memory()
  t.after(() => db.close())
  const c = db.collection('arrays')
  await c.insertOne({
    _id: 1,
    x: [3, 1, 3, 0],
    y: [4, 1],
    empty: [],
    name: 'A',
    pairs: [
      ['a', 2],
      ['b', 3],
    ],
  })
  return c
}

const project = (c, spec, opts = {}) =>
  c.aggregate([{ $project: { _id: 0, ...spec } }], opts).next()

test('set operations compare whole nested values and keep the first unmatched left value', async (t) => {
  const c = await fixture(t)
  assert.deepEqual(
    await project(c, {
      union: { $setUnion: ['$x', '$y'] },
      common: { $setIntersection: ['$x', '$y'] },
      diff: { $setDifference: ['$x', '$y'] },
      equals: { $setEquals: ['$x', [0, 1, 3], [3, 1, 0, 0]] },
      nested: { $setIsSubset: [[[1, 2]], [1, 2]] },
      objects: { $setEquals: [[{ a: 1, b: 2 }], [{ b: 2, a: 1 }]] },
      empty: { $setUnion: [] },
      missing: { $setDifference: ['$missing', '$x'] },
      some: { $anyElementTrue: [[0, false, null, []]] },
      all: { $allElementsTrue: '$empty' },
    }),
    {
      union: [0, 1, 3, 4],
      common: [1],
      diff: [3, 0],
      equals: true,
      nested: false,
      objects: false,
      empty: [],
      missing: null,
      some: true,
      all: true,
    },
  )
  const opts = { collation: { locale: 'en', strength: 1 } }
  const left = ['b', 'A', 'c', 'a', 'B']
  assert.deepEqual(
    await project(
      c,
      {
        small: { $setIntersection: [left, ['a', 'b']] },
        same: { $setIntersection: [left, ['a', 'b', 'z']] },
        literal: { $setUnion: [['a'], ['$name']] },
        index: { $indexOfArray: [left, 'a', 2] },
        exact: { $in: [['A'], [['a']]] },
      },
      opts,
    ),
    { small: ['a', 'b'], same: ['A', 'b'], literal: ['a'], index: 3, exact: true },
  )
})

test('double, decimal and int64 comparisons preserve distinct values in sets and unique indexes', async (t) => {
  const c = await fixture(t)
  const decimal = Decimal128.fromString('0.1'),
    max = new Long(9223372036854775807n)
  const { values } = await project(c, {
    values: {
      $setUnion: [
        { $literal: [0.1, decimal, max, new Double(2 ** 63), Decimal128.fromString('0.50'), 0.5] },
      ],
    },
  })
  assert.equal(values.length, 5)
  assert.equal(values[0].toString(), '0.1')
  assert.ok(values[0] instanceof Decimal128)
  assert.equal(values[1], 0.1)
  assert.equal(values[2].toString(), '0.50')
  assert.equal(values[3].toString(), max.toString())
  assert.equal(Number(values[4]), 2 ** 63)
  await c.createIndex({ n: 1 }, { unique: true })
  await c.insertMany([{ n: 0.1 }, { n: decimal }, { n: max }, { n: 2 ** 63 }, { n: 0.5 }])
  assert.equal(await c.countDocuments({ n: decimal }), 1)
  await assert.rejects(c.insertOne({ n: Decimal128.fromString('0.50') }), { code: 11000 })
})

test('scoped variables and short-circuit evaluation survive nested array operations', async (t) => {
  const c = await fixture(t)
  assert.deepEqual(
    await project(c, {
      stop: { $filter: { input: '$x', limit: 2, cond: { $divide: [1, '$$this'] } } },
      skip: { $filter: { input: '$empty', limit: 0, cond: true } },
      total: { $reduce: { input: '$x', initialValue: 1, in: { $add: ['$$this', '$$value'] } } },
      nested: {
        $map: {
          input: '$pairs',
          as: 'pair',
          in: { $map: { input: '$$pair', in: { $first: '$$pair' } } },
        },
      },
      current: {
        $map: {
          input: [{ name: 'a' }, { name: 'b' }],
          as: 'CURRENT',
          in: ['$name', '$$CURRENT.name', '$$ROOT.name'],
        },
      },
      absent: { $map: { input: '$y', in: '$$this.missing' } },
      original: {
        $let: { vars: { a: 1 }, in: { $let: { vars: { a: 3, b: '$$a' }, in: ['$$a', '$$b'] } } },
      },
    }),
    {
      stop: [3, 1],
      skip: [],
      total: 8,
      nested: [
        ['a', 'a'],
        ['b', 'b'],
      ],
      current: [
        ['a', 'a', 'A'],
        ['b', 'b', 'A'],
      ],
      absent: [null, null],
      original: [3, 1],
    },
  )
  await assert.rejects(
    project(c, { fail: { $filter: { input: '$x', limit: 4, cond: { $divide: [1, '$$this'] } } } }),
    { code: 2 },
  )
})

test('zip preserves explicit nulls, evaluates padding lazily and serializes missing cells', async (t) => {
  const c = await fixture(t)
  await assert.rejects(
    project(c, {
      equal: {
        $zip: { inputs: ['$y', '$y'], useLongestLength: true, defaults: [{ $divide: [1, 0] }, 1] },
      },
    }),
    { code: 2 },
  )
  const zipped = {
    $zip: { inputs: ['$empty', '$y'], useLongestLength: true, defaults: ['$missing', 0] },
  }
  assert.deepEqual(
    await project(c, {
      short: { $zip: { inputs: ['$x', '$y'] } },
      long: { $zip: { inputs: [[null], '$y'], useLongestLength: true, defaults: ['$name', 0] } },
      equal: {
        $zip: {
          inputs: ['$y', '$y'],
          useLongestLength: true,
          defaults: [{ $divide: ['$_id', 0] }, 1],
        },
      },
      rows: zipped,
      shape: {
        $map: { input: zipped, in: [{ $size: '$$this' }, { $type: { $first: '$$this' } }] },
      },
    }),
    {
      short: [
        [3, 4],
        [1, 1],
      ],
      long: [
        [null, 4],
        ['A', 1],
      ],
      equal: [
        [4, 4],
        [1, 1],
      ],
      rows: [[4], [1]],
      shape: [
        [2, 'missing'],
        [2, 'missing'],
      ],
    },
  )
})

test('object conversion supports duplicate keys, literal dot and dollar names and own properties', async (t) => {
  const c = await fixture(t)
  const input = {
    $arrayToObject: {
      $literal: [
        ['__proto__', 1],
        ['a.b', 2],
        ['$name', 3],
        ['a.b', 4],
      ],
    },
  }
  assert.deepEqual(
    await project(c, {
      pairs: { $objectToArray: input },
      dotted: { $getField: { input, field: 'a.b' } },
      removed: { $unsetField: { input, field: { $literal: '$name' } } },
      changed: { $setField: { input, field: '__proto__', value: 8 } },
      original: { $arrayToObject: '$pairs' },
    }),
    {
      pairs: [
        { k: '__proto__', v: 1 },
        { k: 'a.b', v: 4 },
        { k: '$name', v: 3 },
      ],
      dotted: 4,
      removed: { ['__proto__']: 1, 'a.b': 4 },
      changed: { ['__proto__']: 8, 'a.b': 4, $name: 3 },
      original: { a: 2, b: 3 },
    },
  )
})

test('array bounds use exact int32 checks, enforce memory limits and distinguish absent results', async (t) => {
  const c = await fixture(t)
  assert.deepEqual(
    await project(c, {
      fromEnd: { $arrayElemAt: ['$x', -2] },
      absent: { $arrayElemAt: ['$x', 4] },
      null: { $first: '$missing' },
      bounded: { $indexOfArray: ['$x', 3, 1, 2] },
      slice: { $slice: ['$x', -10, 2] },
      range: { $range: [5, -1, new Long(-2n)] },
      large: { $size: { $range: [0, 1000001] } },
    }),
    { fromEnd: 3, null: null, bounded: -1, slice: [3, 1], range: [5, 3, 1], large: 1000001 },
  )
  for (const [v, code] of [
    [{ $arrayElemAt: ['$x', Decimal128.fromString('1.00000000000000000001')] }, 28691],
    [{ $filter: { input: '$x', limit: 0, cond: true } }, 327392],
    [{ $range: [0, 2147483647] }, 146],
    [{ $range: [0, 10, 0] }, 34449],
    [{ $indexOfArray: ['$x', 1, -1] }, 40097],
    [{ $arrayToObject: { $literal: [['a', 1], { k: 'b', v: 2 }] } }, 40396],
    [{ $setIsSubset: ['$x', 1] }, 17311],
    [{ $setEquals: ['$x', null] }, 5887502],
  ])
    await assert.rejects(project(c, { v }), { code })
})

test('expression validation runs before matching rows, including in group and find', async (t) => {
  const c = await fixture(t)
  const empty = { $match: { _id: 99 } }
  for (const [stage, code] of [
    [{ $project: { v: { $zip: { inputs: [] } } } }, 34465],
    [{ $set: { v: { $filter: { input: [], cond: '$$undefined' } } } }, 17276],
    [{ $group: { _id: null, x: { $push: { $map: { input: [] } } } } }, 16882],
    [{ $match: { $expr: { $setEquals: ['$x'] } } }, 17045],
  ])
    await assert.rejects(c.aggregate([empty, stage]).toArray(), { code })
  await assert.rejects(
    c.find({ _id: 99 }, { projection: { v: { $anyElementTrue: [] } } }).toArray(),
    { code: 16020 },
  )
  assert.deepEqual(await project(c, { v: { $literal: { $map: { input: '$$undefined' } } } }), {
    v: { $map: { input: '$$undefined' } },
  })
})

test('official driver supports set predicates, array pipeline updates and error codes', async (t) => {
  const server = await startServer()
  const client = new MongoClient(server.uri, { serverSelectionTimeoutMS: 10000 })
  t.after(async () => {
    await client.close()
    await server.close()
  })
  const c = client.db().collection('rows')
  await c.insertOne({ _id: 1, tags: ['b', 'a', 'b'], values: [3, 5] })
  await c.updateOne({ $expr: { $setIsSubset: [['a'], '$tags'] } }, [
    { $set: { tags: { $setUnion: ['$tags', ['c']] } } },
  ])
  assert.deepEqual(
    await project(c, { rows: { $zip: { inputs: ['$tags', '$values'], useLongestLength: true } } }),
    {
      rows: [
        ['a', 3],
        ['b', 5],
        ['c', null],
      ],
    },
  )
  await assert.rejects(project(c, { v: { $indexOfArray: ['$tags', 'a', 0.5] } }), { code: 40096 })
})

test('constant set operands determine evaluation order before row expressions', async (t) => {
  const c = await fixture(t)
  const bad = { $divide: ['$_id', 0] }
  assert.deepEqual(await project(c, { mismatch: { $setEquals: ['$x', bad, []] } }), {
    mismatch: false,
  })
  await assert.rejects(project(c, { v: { $setIsSubset: [bad, null] } }), { code: 17311 })
  await assert.rejects(project(c, { v: { $setEquals: ['$_id', [], [1]] } }), { code: 17044 })
})
