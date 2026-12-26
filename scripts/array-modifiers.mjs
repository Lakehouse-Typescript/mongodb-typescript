import { BSON } from 'mongodb'
import { compareModifiers } from './modifier-check.mjs'

const { Double, Decimal128, Int32, Long } = BSON

async function operands(check) {
  const vals = [
    0,
    1,
    -1,
    2,
    1.1,
    NaN,
    Infinity,
    -Infinity,
    '1',
    null,
    true,
    {},
    [],
    new Double(1),
    new Int32(-1),
    Long.fromInt(1),
    Long.fromInt(-2),
    Long.MAX_VALUE,
    Long.MIN_VALUE,
    Decimal128.fromString('1.0'),
    Decimal128.fromString('1.01'),
    Decimal128.fromString('9223372036854775808'),
    Decimal128.fromString('1.00000000000000000000000000000001'),
  ]
  const specs = [
    ...vals.map((v) => ['$pop', v]),
    ...['$position', '$slice', '$sort'].flatMap((k) =>
      vals.map((v) => ['$push', { $each: [7, 8], [k]: v }]),
    ),
    ...[
      { $slice: 1 },
      { $position: 1 },
      { $sort: 1 },
      { $foo: 2 },
      { $each: 1 },
      { $each: null },
      { $each: {} },
      { $each: [1], x: 1 },
      { x: 1, $each: [1] },
      { $each: [1], $bad: 2 },
      { $each: [1], $slice: 1 },
      { $slice: 1, $each: [7] },
      { $each: [], $sort: { a: 1 } },
      { $each: [1], $sort: { '': 1 } },
      { $each: [1], $sort: { 'b.': 1 } },
      { $each: [1], $sort: { a: '1' } },
      { $each: [1], $sort: { a: true } },
      { $each: [1], $sort: { a: 0 } },
      { $each: [1], $sort: { $bad: 1 } },
      { $each: [1], $sort: { a: 1.1 } },
      { $each: [1], $sort: { a: 2 } },
      { $each: [1], $sort: { 'a..b': -1 } },
      { $each: [1], $sort: { a: 1, b: -1 } },
      { $each: [1], $position: -1, $sort: 1, $slice: -3 },
    ].flatMap((v) => [
      ['$push', v],
      ['$addToSet', v],
    ]),
    ...[2, 'abc', null, {}, { $eq: 2 }, [1, 2], []].map((v) => ['$pullAll', v]),
    ...[
      { $bad: 1 },
      { $where: 'true' },
      { $expr: true },
      { $text: { $search: 'x' } },
      { $jsonSchema: {} },
      { $and: [] },
      { $or: [] },
      { $in: 1 },
      { $elemMatch: 1 },
      { $size: -1 },
      { $not: 1 },
      { $all: 1 },
      { x: { $bad: 1 } },
      { a: 1, $eq: 2 },
      { $eq: 1, a: 2 },
      { $options: 'i' },
      { $regex: '[' },
      { $gt: 1, $lt: 3 },
      { $sampleRate: 1 },
      { $comment: 'hi' },
      { $exists: true },
    ].map((v) => ['$pull', v]),
  ]

  for (const [op, arg] of specs) {
    for (const _id of [1, 2]) await check({ a: [1, 2, 3] }, { [op]: { a: arg } }, { _id })
  }
}

async function paths(check) {
  for (const [op, arg] of [
    ['$pop', 1],
    ['$pull', 1],
    ['$pullAll', [1]],
    ['$push', { $each: [] }],
    ['$push', { $each: [1], $slice: 0 }],
    ['$addToSet', { $each: [] }],
  ])
    for (const a of [
      undefined,
      null,
      2,
      'x',
      {},
      [],
      [1, 2],
      [[1, 2]],
      { b: [1, 2] },
      [{ b: [] }, {}],
    ])
      for (const path of ['a', 'a.b', 'a.0', 'a.$[]', 'a.$[].b'])
        await check(a === undefined ? {} : { a }, { [op]: { [path]: arg } })
}

async function pull(check) {
  const a = [
    1,
    2,
    [1, 2],
    [1],
    [2],
    [[1, 2]],
    [],
    [{}],
    [{ x: 1 }],
    { x: 1 },
    { x: [1, 2] },
    { x: 2, y: 1 },
    { x: null },
    { 0: 1 },
    {},
    null,
    'ab',
    'abc',
    ['ab'],
    /ab/,
    true,
  ]
  for (const arg of [
    1,
    null,
    2,
    [1],
    [1, 2],
    [],
    [[1, 2]],
    {},
    { x: 1 },
    { 0: 1 },
    { x: null },
    { x: { $exists: false } },
    { $eq: 1 },
    { $eq: [1, 2] },
    { $in: [1, 2] },
    { $in: [null] },
    { $nin: [1, 2] },
    { $ne: 1 },
    { $gt: 1 },
    { $type: 'array' },
    { $type: 'object' },
    { $type: 'int' },
    { $type: 'null' },
    { $type: 'string' },
    { $type: 'number' },
    { $all: [1, 2] },
    { $size: 2 },
    { $elemMatch: { $gt: 1 } },
    { $elemMatch: { x: 1 } },
    { $and: [{ x: 1 }] },
    { $or: [{ x: 2 }, { x: 1 }] },
    { $nor: [{ x: 2 }] },
    { $not: { $eq: 1 } },
    /ab/,
    { $regex: 'ab' },
    { $in: [/ab/] },
    { $eq: /ab/ },
    { $comment: 'hi' },
    { $jsonSchema: { required: ['x'] } },
    { $exists: true },
    { $mod: [2, 0] },
    { $bitsAllSet: 1 },
  ])
    await check({ a }, { $pull: { a: arg } })
  for (const arg of [
    { $or: [{ x: 1 }, { $expr: true }] },
    { $or: [{ x: 1 }, { $jsonSchema: {} }] },
    { $not: /ab/ },
    { $regex: 'ab', $options: 'i' },
    { $exists: false },
    { $gt: 1, $lt: 2 },
    { x: { $not: { $eq: 1 } } },
    { x: { $elemMatch: { $gt: 0 } } },
    { $not: { $eq: 1 } },
    { $ne: 1, $not: { $eq: 2 } },
    { $in: [/a/] },
    { $sampleRate: 1 },
    { '': 1 },
    { 'x.': 1 },
    { x: { $type: 'array' } },
    { $near: [1, 2] },
    { $and: [{ $where: 'true' }] },
    { $and: [{ $expr: true }] },
    { $elemMatch: { $expr: true } },
    { $elemMatch: { $jsonSchema: {} } },
    { $elemMatch: { x: 1 } },
    { $type: 'regex' },
    { $all: [{ $elemMatch: { x: 1 } }] },
    { $all: [1, 2] },
    /a/,
    'ab',
    { x: null },
    { $eq: null },
  ])
    await check({ a }, { $pull: { a: arg } })
}

async function ordering(check) {
  const arrays = [
    [
      { k: 1 },
      { k: 0 },
      { k: 3 },
      {},
      1,
      null,
      'a',
      true,
      [2],
      { k: null },
      { k: 's' },
      { k: [0, 3] },
      { k: [1, 2] },
    ],
    [
      { k: { v: 3 } },
      { k: [{ v: 1 }] },
      { k: { v: 2 } },
      { k: 1 },
      { k: { v: null } },
      { k: { v: 4 } },
    ],
    [{ k: [1, 5] }, { k: [2, 1] }, { k: [3, 3] }, { k: { 0: 4, 1: 6 } }, { k: [] }, { k: [4, 2] }],
    [[1, 2], [2, 1], [3, 0], [4, 3], { 0: 0, 1: -1 }, 'test'],
    Array.from({ length: 31 }, (_, i) => ({ k: i % 3, v: i })),
    Array.from({ length: 51 }, (_, i) => ({ k: { v: i % 4 }, s: i })),
    ['b', 'A', 'a', 'B', 'é', 'E', 'e', 'É'],
  ]

  for (const a of arrays)
    for (const order of [
      1,
      -1,
      { k: 1 },
      { k: -1 },
      { 'k.1': 1 },
      { 'k.v': 1 },
      { 0: 1 },
      { 1: -1 },
      { 'k.v': -1, s: -1 },
      { '0.k': 1 },
    ]) {
      await check(
        { a },
        { $push: { a: { $each: [], $sort: order } } },
        {},
        { collation: { locale: 'en', strength: 1 } },
      )
    }
}

async function membership(check) {
  const values = [
    'A',
    'a',
    'B',
    'b',
    Long.ONE,
    new Double(1),
    Decimal128.fromString('1'),
    1,
    2,
    3,
    null,
    [1],
    [2],
    { x: 1, y: 2 },
    { y: 2, x: 1 },
    /ab/,
    'ab',
    'AB',
    { x: 'AB' },
    { x: 'ab' },
  ]
  for (const collation of [{ locale: 'simple' }, { locale: 'en', strength: 2 }])
    for (const a of [[], [1, 1, 'a', 'a'], ['AB', Long.ONE, { x: 'Ab' }, [1]], values])
      for (const count of [1, 8, 16, 17, 20]) {
        const items = values.slice(0, count)
        await check({ a }, { $addToSet: { a: { $each: items } } }, {}, { collation })
        await check({ a }, { $pullAll: { a: items } }, {}, { collation })
      }
}

await compareModifiers(async (check) => {
  await operands(check)
  await paths(check)
  await pull(check)
  await ordering(check)
  await membership(check)
})
