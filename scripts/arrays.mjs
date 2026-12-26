import assert from 'node:assert/strict'
import { MongoClient, Long, Double, Decimal128 } from 'mongodb'
import { serialize as encode, deserialize as decode, EJSON } from 'bson'
import { MongoDB, deserialize, serialize } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'
const { client, close } = await reference()
const embedded = MongoDB.memory()
const server = await startServer()
const driver = new MongoClient(server.uri, { serverSelectionTimeoutMS: 15000 })
const sources = [client.db('arrays'), embedded, driver.db()].map((db) => db.collection('rows'))
const local = (v) =>
  deserialize(encode({ v }), { promoteLongs: false, preserveDoubles: 'integral' }).v
let passed = 0,
  failed = 0,
  errors = 0
async function expr(op, arg, options = {}, empty = false) {
  const pipeline = [
    ...(empty ? [{ $match: { _id: -1 } }] : []),
    { $project: { _id: 0, v: { [op]: arg } } },
  ]
  const results = await Promise.all(
    sources.map(async (c, i) => {
      try {
        const rows = await c
          .aggregate(i === 1 ? local(pipeline) : pipeline, { ...options, promoteValues: false })
          .toArray()
        return rows.map((row) =>
          Buffer.from(i === 1 ? serialize(row) : encode(row)).toString('hex'),
        )
      } catch (error) {
        if (!Number.isInteger(Number(error.code))) throw error
        return { error: Number(error.code) }
      }
    }),
  )
  try {
    assert.deepEqual(results[1], results[0])
    assert.deepEqual(results[2], results[0])
    passed++
    if (results[0].error) errors++
  } catch {
    failed++
    if (failed <= 30) {
      const sample = (r) =>
        r.error ??
        (r.length
          ? EJSON.stringify(decode(Buffer.from(r[0], 'hex'), { promoteValues: false }), {
              relaxed: false,
            }).slice(0, 450)
          : 'empty')
      console.error(op, JSON.stringify(arg).slice(0, 250), ...results.map(sample))
    }
  }
}
async function many(op, cases) {
  for (const v of cases) await expr(op, v)
}
const bad = { $divide: ['$n', 0] }
try {
  for (const c of sources)
    await c.insertOne({
      _id: 0,
      x: [3, 1, 7, 7, 1, 4],
      y: [9, 1, 3, 2, 2],
      n: 3,
      z: null,
      empty: [],
      str: 'k',
      obj: { a: 2, b: 5 },
      pairs: [
        ['a', 1],
        ['b', 2],
      ],
      v: 0,
    })
  for (const op of [
    '$setUnion',
    '$setIntersection',
    '$setEquals',
    '$setDifference',
    '$setIsSubset',
  ]) {
    await many(op, [
      [],
      ['$x'],
      ['$x', '$y'],
      ['$x', '$y', '$empty'],
      ['$x', null],
      [1, 2],
      [null, 1],
      ['$n', '$y'],
      ['$x', '$n'],
      ['$x', 1],
      [1, '$x'],
      ['$missing', '$x'],
      ['$x', '$missing'],
      ['$empty', bad],
      ['$x', '$y', true],
      ['$x', []],
    ])
    for (const v of [
      [
        ['b', 'A', 'c', 'a', 'B'],
        ['a', 'b', 'z'],
      ],
      [
        ['b', 'A', 'c', 'a', 'B'],
        ['a', 'b'],
      ],
      [
        ['b', 'A', 'c', 'a', 'B'],
        ['b', 'a', 'z', 'y', 'v', 'u'],
      ],
    ])
      await expr(op, v, { collation: { locale: 'en', strength: 1 } })
  }
  for (const op of [
    '$allElementsTrue',
    '$anyElementTrue',
    '$reverseArray',
    '$first',
    '$last',
    '$size',
    '$isArray',
    '$arrayToObject',
    '$objectToArray',
  ])
    await many(op, [[], ['$x', '$y'], '$n', '$missing', null, '$empty', '$x'])
  for (const op of ['$in', '$concatArrays', '$arrayElemAt', '$indexOfArray'])
    await many(op, [
      [],
      ['$x'],
      ['$x', '$y'],
      ['$x', 1],
      ['$n', 1],
      ['$n', null],
      [null, '$n'],
      ['$missing', 1],
      ['$empty', bad],
      ['$x', -1],
      ['$x', 1.5],
      ['$x', 2147483648],
    ])

  await many('$zip', [
    null,
    {},
    [],
    { inputs: 1 },
    { inputs: ['$x'], a: 1 },
    { inputs: [] },
    { inputs: ['$n'] },
    { inputs: ['$x', null] },
    { inputs: ['$x', '$empty'], useLongestLength: true },
    { inputs: ['$x'], useLongestLength: 1 },
    { inputs: ['$x'], defaults: '$x' },
    { inputs: ['$x'], defaults: [] },
    { inputs: ['$x'], defaults: [null] },
    { inputs: ['$x'], defaults: [1, 2], useLongestLength: true },
    { inputs: ['$x', '$x'], useLongestLength: true, defaults: [bad, 1] },
    { inputs: ['$x', '$y'], useLongestLength: true, defaults: ['$missing', 1] },
    { inputs: ['$x', '$y'], useLongestLength: true, defaults: [bad, 1] },
  ])
  for (const op of ['$map', '$filter', '$reduce']) {
    const valid =
      op === '$map'
        ? { input: '$x', in: '$$this' }
        : op === '$filter'
          ? { input: '$x', cond: '$$this' }
          : { input: '$x', initialValue: 0, in: '$$this' }
    for (const v of [
      null,
      [],
      {},
      { input: '$x' },
      { in: '$x' },
      { ...valid, z: 1 },
      { ...valid, input: '$n' },
      { ...valid, input: null },
      { ...valid, as: 'USER' },
      { ...valid, as: 'a.b' },
      { ...valid, as: 2 },
      { ...valid, as: '' },
      { ...valid, as: '$hi' },
      { ...valid, as: 'thing' },
      { ...valid, as: 'CURRENT' },
      { ...valid, as: 'π' },
    ])
      await expr(op, v)
  }
  for (const limit of [0, -1, 1.5, 'a', null, '$missing', 2147483648, Long.fromNumber(2)])
    for (const input of ['$x', '$empty']) await expr('$filter', { input, cond: true, limit })
  await many('$indexOfArray', [
    ['$x', 1, -1],
    ['$x', 1, 0, -1],
    ['$x', 1, 0, 'a'],
    ['$x', 1, 'a'],
    ['$x', 1, 0, 2.1],
    ['$x', 1, 2147483648],
    ['$x', 1, 2, 2],
    ['$x', 1, 3, 1],
    ['$x', 1, 0, 4, 1],
    ['$x', 1, null],
    ['$x', 1, '$missing'],
    [null, bad],
    [null, 1, -1],
    ['$x', '$missing'],
  ])
  await many('$range', [
    [],
    [1],
    [1, 2, 3, 4],
    ['a', 2],
    [1.5, 2],
    [0, null],
    [0, 1.5],
    [0, 3, null],
    [0, 5, 1.5],
    [0, 2, 0],
    [0, 2147483648],
    [0, 2147483647],
    [1, 6, Long.fromNumber(2)],
    [0, 9, Decimal128.fromString('2')],
  ])

  for (const a of [
    [],
    [1],
    [null],
    [['a', 1], 2],
    [['a', 1], { k: 'b', v: 2 }],
    [['a']],
    [['a', 1, 3]],
    [[1, 3]],
    [['a\0', 1]],
    [{ k: 'a', v: 1 }, [1, 2]],
    [{ k: 'a', v: 1 }, 2],
    [{}],
    [{ k: 'a' }],
    [{ k: 1, v: 1 }],
    [{ k: 'a', x: 2 }],
    [{ k: 'a', v: 1, x: 3 }],
    [{ k: 'x\0y', v: 1 }],
    [['$x', 1]],
    [
      ['a', 1],
      ['b', 2],
      ['a', 3],
    ],
    [
      ['__proto__', 1],
      ['a.b', 2],
      ['$x', 3],
    ],
  ])
    await expr('$arrayToObject', { $literal: a })
  for (const op of ['$getField', '$setField', '$unsetField'])
    await many(op, [
      null,
      [],
      {},
      'x',
      '$str',
      { $literal: 'x' },
      { $concat: ['x', ''] },
      { input: '$obj', field: 'a' },
      { input: '$obj' },
      { field: 'a' },
      { input: '$obj', field: 'a', value: '$n' },
      { input: null, field: 'a', value: 0 },
      { input: '$missing', field: 'a', value: 0 },
      { input: '$n', field: 'a', value: 0 },
      { input: '$n', field: 'a' },
      { input: '$obj', field: '$str', value: 5 },
      { input: '$obj', field: '$str' },
      { input: '$obj', field: 1, value: 1 },
      { input: '$obj', field: 1 },
      { input: '$obj', field: 'a\0b', value: 1 },
      { input: '$obj', field: 'a\0b' },
      { other: 'x' },
    ])
  await many('$let', [
    1,
    {},
    { vars: {} },
    { in: '$x' },
    { vars: [], in: 1 },
    { vars: {}, in: 1, foo: 1 },
    { vars: { A: 1 }, in: '$$A' },
    { vars: { CURRENT: { a: 42 } }, in: ['$a', '$$CURRENT', '$$ROOT.x'] },
    { vars: { a: 1, b: '$$a' }, in: '$$b' },
  ])
  await many('$reduce', [
    { input: '$x', initialValue: 1 },
    { input: '$x', in: 0 },
    { input: '$empty', initialValue: 4, in: '$$value' },
  ])
  for (const op of [
    '$setUnion',
    '$setIntersection',
    '$setDifference',
    '$setEquals',
    '$setIsSubset',
  ])
    await many(op, [
      [1, null],
      ['$n', null],
      ['$missing', '$n'],
      [null, bad],
      ['$x', '$y', '$n'],
      ['$x', [], '$n'],
      [[], 1],
      [null, 2],
      ['$missing', 2],
      [[], null],
    ])

  for (const v of [null, 1, 'abc', [1], { a: 1 }]) await expr('$let', { vars: v, in: 1 })
  for (const field of [
    { $concat: ['a', ''] },
    { $concat: ['$str', ''] },
    '$$CURRENT.a',
    { $literal: '$z' },
  ])
    await expr('$setField', { field, input: '$obj', value: 4 })
  for (const op of [
    '$concatArrays',
    '$setUnion',
    '$setIntersection',
    '$indexOfArray',
    '$setIsSubset',
  ])
    for (const v of [
      [null, bad],
      ['$missing', bad],
      ['$n', bad],
    ])
      await expr(op, v)
  for (const v of [
    Decimal128.fromString('1.00000000000000000001'),
    Decimal128.fromString('1E-1000'),
  ])
    await expr('$arrayElemAt', ['$x', v])
  await many('$slice', [
    ['$x', null, 2],
    ['$x', 1, null],
    ['$n', 'a', null],
    ['$x', 1.1, null],
  ])
  await many('$indexOfArray', [
    [1, '$n'],
    ['$n', '$x'],
    ['$x', '$missing'],
    [[null], '$missing'],
  ])
  await many('$range', [
    [2147483647, -2147483648, 1],
    [-2147483648, 2147483647, -1],
  ])

  const collation = { collation: { locale: 'en', strength: 1, numericOrdering: true } }
  const D = Decimal128.fromString.bind(Decimal128)
  const pool = [
    null,
    false,
    true,
    1,
    0,
    2,
    -1,
    3,
    Long.fromNumber(1),
    Long.fromString('9223372036854775807'),
    new Double(1),
    D('1.0'),
    D('0.1'),
    0.1,
    Number.NaN,
    Infinity,
    'A',
    'a',
    'B',
    'b',
    '10',
    '2',
    'é',
    'e',
    [1],
    ['A'],
    ['a'],
    [],
    { a: 1 },
    { a: 2 },
    { b: 0 },
    { a: 'a' },
    { a: 'A' },
    new Date(0),
  ]
  let seed = 54824
  function draw(n) {
    seed = (Math.imul(1664525, seed) + 1013904223) >>> 0
    return seed % n
  }
  const sample = () => Array.from({ length: draw(14) }, () => pool[draw(pool.length)])
  const literal = (v) => ({ $literal: v })
  for (let i = 0; i < 66; i++) {
    const a = sample(),
      b = sample(),
      left = i % 3 === 0 ? '$x' : literal(a),
      right = i % 3 === 1 ? '$y' : literal(b),
      opts = i % 2 ? collation : {}
    for (const op of [
      '$setUnion',
      '$setIntersection',
      '$setDifference',
      '$setEquals',
      '$setIsSubset',
    ])
      await expr(op, [left, right], opts)
    for (const op of ['$setUnion', '$setIntersection', '$setEquals'])
      await expr(op, [left, right, literal(sample())], opts)
    await expr('$indexOfArray', [left, literal(pool[draw(pool.length)]), draw(5), draw(15)], opts)
    await expr('$in', [literal(pool[draw(pool.length)]), left], opts)
    await expr(
      '$zip',
      { inputs: [left, right], useLongestLength: true, defaults: ['$n', '$str'] },
      opts,
    )
  }
  for (const op of [
    '$allElementsTrue',
    '$anyElementTrue',
    '$isArray',
    '$size',
    '$first',
    '$last',
    '$reverseArray',
  ])
    for (const a of [
      [],
      [0, false, null],
      [null, [], 0],
      [[0], true],
      [D('0'), Long.fromNumber(0), new Double(0)],
    ])
      await expr(op, literal(a))
  for (const op of [
    '$setUnion',
    '$setIntersection',
    '$setDifference',
    '$setEquals',
    '$setIsSubset',
  ]) {
    for (const a of [
      [D('0.1'), 0.1],
      [new Double(1), D('1'), Long.fromNumber(1)],
      [Long.fromString('9223372036854775807'), new Double(2 ** 63)],
      [D('0.5'), 0.5],
      [
        { a: 1, b: 2 },
        { b: 2, a: 1 },
      ],
      [1, 2, [1, 2]],
    ])
      await expr(op, [literal(a), literal(a.slice().reverse())])
  }
  for (const op of ['$arrayElemAt', '$slice'])
    for (const n of [
      -2147483648,
      -1,
      0,
      1,
      7,
      2147483647,
      2147483648,
      '1',
      null,
      '$missing',
      new Double(2),
      Long.fromNumber(-2),
      D('2'),
      D('2.0000000000000000001'),
    ])
      await expr(op, ['$x', n])
  for (const limit of [1, 2, 3])
    await expr('$filter', { input: [2, 1, 0], cond: { $divide: [1, '$$this'] }, limit })
  await expr('$map', { input: '$x', in: '$$this.missing' })
  await expr('$map', {
    input: '$pairs',
    as: 'row',
    in: { $map: { input: '$$row', in: ['$$this', '$$row', '$$ROOT.str'] } },
  })
  await expr('$map', {
    input: [{ a: 44 }, { a: 3 }],
    as: 'CURRENT',
    in: ['$a', '$$CURRENT.a', '$$ROOT.n'],
  })
  await expr('$filter', { input: '$x', as: 'item', cond: { $gt: ['$$item', 2] }, limit: '$n' })
  await expr('$reduce', { input: '$x', initialValue: 1, in: { $add: ['$$value', '$$this'] } })
  await expr('$zip', {
    inputs: ['$x', '$empty'],
    useLongestLength: true,
    defaults: [0, '$missing'],
  })
  await expr('$arrayToObject', { $objectToArray: '$obj' })
  for (const [op, arg] of [
    ['$range', []],
    ['$zip', {}],
    ['$indexOfArray', [1]],
    ['$filter', { input: '$empty' }],
    ['$map', null],
    ['$reduce', {}],
    ['$setUnion', []],
    ['$setEquals', ['$x']],
    ['$anyElementTrue', []],
    ['$setField', { input: '$obj', value: 2 }],
    ['$getField', {}],
  ])
    await expr(op, arg, {}, true)

  for (const empty of [false, true])
    for (const [op, arg] of [
      ['$map', { input: '$empty', in: '$$nope' }],
      ['$filter', { input: '$empty', cond: true, limit: '$$this' }],
      ['$let', { vars: { x: '$$undef' }, in: 2 }],
      ['$reduce', { input: '$empty', initialValue: '$$value', in: '$$this' }],
      ['$setField', { field: 'abc', value: 4 }],
      ['$setField', { field: '$$nonexistent', input: {}, value: 3 }],
      ['$map', { input: '$x', as: 'n', in: { $let: { vars: { outer: '$$n' }, in: '$$outer' } } }],
      ['$literal', { $map: { input: '$$nope' } }],
    ])
      await expr(op, arg, {}, empty)
  const zip = {
    $zip: {
      inputs: ['$empty', '$x', '$empty'],
      useLongestLength: true,
      defaults: ['$missing', null, 'x'],
    },
  }
  await expr('$map', { input: zip, in: [{ $size: '$$this' }, { $type: { $first: '$$this' } }] })
  for (const field of ['a', 'x', 'b'])
    for (const input of ['$missing', '$n', null, '$obj']) await expr('$getField', { field, input })
  for (const op of ['$setUnion', '$setIntersection'])
    for (const a of [
      [null, '$n'],
      [null, '$x'],
      ['$z', bad],
      [null, '$n', bad],
      [null, '$n', '$x'],
      [1, '$missing'],
      [null, 1, '$x'],
      ['$missing', 1, 2],
      ['$x', null, bad],
      [null, bad, '$x'],
      ['$n', null, 1],
    ])
      await expr(op, a)
  for (const op of ['$divide', '$mod'])
    await many(op, [
      [1, 0],
      ['$n', 0],
      [1, '$v'],
      [Decimal128.fromString('1'), 0],
    ])
  for (const opt of [{}, { collation: { locale: 'en', strength: 1 } }]) {
    for (const op of ['$setUnion', '$setIntersection'])
      for (const val of [
        [{ $literal: [Decimal128.fromString('1.0')] }, '$y'],
        [[Decimal128.fromString('1.0')], '$x'],
        ['$y', [Decimal128.fromString('1.0')]],
        [null, '$n'],
        [1, '$missing'],
        ['$missing', 1, 2],
      ])
        await expr(op, val, opt)
  }
  await many('$setEquals', [
    ['$x', '$n', [2]],
    ['$x', '$n', []],
    ['$n', [2], [1]],
    ['$x', '$y', bad],
    ['$n', [], [1]],
    [[1], '$n', false],
  ])
  await many('$setIsSubset', [
    [bad, null],
    [bad, '$n'],
    ['$n', bad],
  ])
  await many('$zip', [
    { inputs: [null, bad] },
    { inputs: ['$x', '$y'], useLongestLength: true, defaults: [] },
  ])
  await many('$reduce', [
    { input: '$missing', in: bad, initialValue: bad },
    { input: '$n', in: bad, initialValue: bad },
  ])
  await expr('$let', { vars: { unused: bad }, in: '$x' })
  await expr('$arrayElemAt', [null, bad])
  await expr('$map', { input: '$x', as: 'CURRENT', in: '$n' })
  console.log({ passed, failed, errors })
  if (failed) process.exitCode = 1
} finally {
  await driver.close()
  await server.close()
  await embedded.close()
  await close()
}
