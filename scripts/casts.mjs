import assert from 'node:assert/strict'
import { isDeepStrictEqual } from 'node:util'
import { MongoClient } from 'mongodb'
import {
  Binary,
  UUID,
  Long,
  Timestamp,
  Double,
  Decimal128,
  ObjectId,
  MinKey,
  MaxKey,
  BSONRegExp,
  Code,
  serialize as encode,
  deserialize as decode,
  EJSON,
} from 'bson'
import { MongoDB, serialize, deserialize } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'

const bin = new Binary(Uint8Array.of(254, 255, 1))
const uuid = new UUID('00112233-4455-6677-8899-aabbccddeeff')
const oid = new ObjectId('0123456789abcdef01234567')
const text = [
  '',
  ' ',
  ' 1',
  '1 ',
  '-1.0',
  '1.',
  '+.2',
  '+001',
  '-0',
  '01',
  '1e3',
  '4e-320',
  '1e-324',
  '1E309',
  '-inf',
  'INF',
  '+NaN',
  'nan',
  '-Infinity',
  'NaN(123)',
  '0x10',
  '0X10',
  '-0x10',
  '+0x10',
  '0xffp3',
  '0o11',
  '0b01',
  '1\u0000a',
  '1_2',
  '+',
  '-',
  '.',
  '1.2.3',
  '1e',
  '1e-',
  '01.000',
  '-2147483648',
  '-2147483649',
  '2147483647',
  '2147483648',
  '9007199254740993',
  '-9223372036854775808',
  '-9223372036854775809',
  '9223372036854775807',
  '9223372036854775808',
  '12345678901234567890123456789012349',
  '1.23456789012345678901234567890123456',
  '1e-6176',
  '1e-6177',
  '1e6144',
  '1e6145',
  '1.00e-6176',
  '0e-8000',
  '2024-02-29',
  '2024-02-29T10:11:12Z',
  'hello',
  'false',
  'true',
  uuid.toString(),
  oid.toString(),
]
const doubles = [
  -0,
  0,
  1,
  -1,
  2.55,
  -2.55,
  NaN,
  Infinity,
  -Infinity,
  1e-5,
  1e-7,
  1e14,
  1e15,
  1e16,
  1.2345678912345678,
  Number.MIN_VALUE,
  Number.MAX_VALUE,
  -2147483648.99,
  2147483647.99,
  1234567890123445,
  1234567890123455,
  999999999999999.5,
]
const decimals = [
  '0',
  '-0.00',
  '-0.1',
  '99.9900',
  '-2.999999999999999999',
  '1E-6176',
  '1.1E-310',
  '1E+5000',
  'NaN',
  'Infinity',
  '-Infinity',
  '-2147483648.99',
  '2147483647.99',
  '-9223372036854775808.99',
  '9223372036854775807.99',
  '9223372036854775808',
]
const inputs = [
  null,
  0,
  1,
  2,
  -1,
  -2147483648,
  2147483647,
  ...doubles.map((x) => new Double(x)),
  Long.MAX_VALUE,
  Long.MIN_VALUE,
  Long.ONE,
  ...decimals.map((x) => Decimal128.fromString(x)),
  oid,
  new Timestamp({ t: 123, i: 8 }),
  new Date(0),
  new Date(-1),
  new Date('2024-02-29'),
  true,
  false,
  ...text,
  [],
  [1],
  {},
  { toString: 'data' },
  new BSONRegExp('a', 'i'),
  new Code('x'),
  new MinKey(),
  new MaxKey(),
  bin,
  uuid,
  new Binary(Uint8Array.of(0x61, 0, 0x62), 128),
]
const docs = inputs.map((v, _id) => ({ _id, v }))
docs.push({ _id: inputs.length })
const types = [
  'string',
  'double',
  'decimal',
  'int',
  'long',
  'bool',
  'objectId',
  'date',
  'array',
  'object',
  'timestamp',
  'regex',
  'minKey',
  'maxKey',
  'binData',
  'javascript',
  'symbol',
  'missing',
  'null',
  'undefined',
  'javascriptWithScope',
  'dbPointer',
]
const expressions = []
function add(expr, code = 0) {
  expressions.push({ expr, code })
}
for (const arg of [
  null,
  [],
  {},
  1,
  { input: 1 },
  { to: 1 },
  { input: 1, to: 'int', extra: 1 },
  { input: 1, to: 5, byteOrder: 'little' },
])
  add({ $convert: arg }, 9)
for (const to of [true, [], {}, { type: null }, 1.1, 42, -2])
  add({ $convert: { input: 1, to, onError: 'err' } }, 9)
for (const to of ['bad', 'number', 'int32', 'constructor', '__proto__'])
  add({ $convert: { input: null, to, onError: 'err' } }, 2)
for (const to of [
  0,
  1,
  2,
  3,
  4,
  5,
  6,
  7,
  8,
  9,
  10,
  11,
  12,
  13,
  14,
  15,
  16,
  17,
  18,
  19,
  127,
  -1,
  null,
  { type: 'int', unknown: 1 },
  { type: 'int', subtype: 'unused' },
])
  add({ $convert: { input: '12', to, format: 'hex', onError: 'err' } })
for (const v of [bin, uuid, 'abc', null, 1])
  for (const to of ['binData', 'string']) {
    const missingFormat =
      (v instanceof Binary && to === 'string') || (typeof v === 'string' && to === 'binData')
    add({ $convert: { input: v, to, onError: 'err' } }, missingFormat ? 4341115 : 0)
    for (const [format, code] of [
      ['bad', 4341125],
      [2, 4341114],
    ])
      add({ $convert: { input: v, to, format, onError: 'err' } }, v === null ? 0 : code)
  }
for (const format of ['auto', 'hex', 'utf8', 'uuid', 'base64', 'base64url']) {
  for (const input of [
    bin,
    uuid,
    new Binary(Uint8Array.of(0xef, 0xbb, 0xbf, 0x61)),
    new Binary(Uint8Array.of(0x61, 0, 0x62)),
  ])
    add({ $convert: { input, to: 'string', format, onError: 'err' } })
  for (const input of [
    '',
    'YQ',
    'YQ=',
    'YQ==',
    '====',
    'YQ====',
    'Zh==',
    'AA=A',
    'ab+/',
    'ab-_',
    'AA\nA',
    'YWJj',
    'abc==',
    'ABCDEF',
    '00ff',
    'é🕊️',
    uuid.toString(),
    uuid.toString().toUpperCase(),
    uuid.toString().replaceAll('-', ''),
  ])
    for (const subtype of [0, 4])
      add({ $convert: { input, to: { type: 5, subtype }, format, onError: 'err' } })
}
for (const [code, values] of [
  [0, [0, 1, 3, 4, 5, 6, 7, 8, 9, 128, 129, 255]],
  [4341107, [-1, 10, 127, 256]],
  [4341106, [1.2]],
  [4341108, [null, '4', {}, false]],
])
  for (const subtype of values)
    for (const input of ['61', uuid])
      add(
        { $convert: { input, to: { type: 'binData', subtype }, format: 'hex', onError: 'err' } },
        code,
      )
for (const op of [
  '$toString',
  '$toLong',
  '$toDouble',
  '$toDecimal',
  '$toInt',
  '$toUUID',
  '$toDate',
  '$toBool',
  '$toObjectId',
]) {
  for (const arg of [[], [1, 2]]) add({ [op]: arg }, 50723)
  for (const arg of [null, '$missing']) add({ [op]: arg })
  if (op !== '$toBool') add({ [op]: { $literal: { a: 2 } } }, 241)
}
for (const v of [bin, uuid, uuid.toString()])
  for (const op of ['$toString', '$toUUID']) add({ [op]: v })
for (const arg of [
  { input: 'bad', to: 'double', onError: '$$REMOVE' },
  { input: null, to: null, onNull: '$missing' },
  { input: '$missing', to: 16, onNull: 'nil' },
  { input: '47', to: 'long', onError: { $toInt: '$missing' }, onNull: { $toInt: '$missing' } },
])
  add({ $convert: arg })
add({ $toString: new Date(253402300800000) }, 18537)
for (const ms of [
  Long.MIN_VALUE,
  Long.MAX_VALUE,
  Long.fromString('8640000000000001'),
  Long.fromString('-8640000000000001'),
]) {
  const date = { $toDate: ms }
  for (const op of ['$toLong', '$toDecimal', '$toDouble', '$year', '$isoWeekYear', '$dayOfWeek'])
    add({ [op]: date })
  add({ $dateToParts: { date } })
  add({ $dateToParts: { date, timezone: '+05:45', iso8601: true } })
  add({ $toString: date }, 18537)
  const start = ms.equals(Long.MIN_VALUE),
    end = ms.equals(Long.MAX_VALUE)
  for (const unit of ['millisecond', 'second', 'day', 'month', 'year']) {
    add({ $dateDiff: { startDate: new Date(0), endDate: date, unit } })
    add(
      { $toLong: { $dateTrunc: { date, unit } } },
      start ? (['millisecond', 'second'].includes(unit) ? 5439000 : 5166406) : 0,
    )
    for (const amount of [-1, 1]) {
      const overflow = (start && (amount < 0 || unit === 'second')) || (end && amount > 0)
      add(
        { $toLong: { $dateAdd: { startDate: date, amount, unit } } },
        overflow ? (unit === 'millisecond' ? 159 : 5166406) : 0,
      )
    }
  }
}
for (const op of ['$add', '$subtract']) {
  for (const v of [
    1,
    -1,
    -1.5,
    -0.5,
    0.5,
    0.9,
    1.5,
    2.5,
    Decimal128.fromString('2.5'),
    Decimal128.fromString('-1.7'),
    null,
    '1',
    {},
    NaN,
    Infinity,
  ]) {
    const expected =
      typeof v === 'string' || v?.constructor === Object
        ? 14
        : typeof v === 'number' && !Number.isFinite(v)
          ? 15
          : 0
    add({ $toLong: { [op]: [new Date(0), v] } }, expected)
  }
  add(
    { [op]: [{ $toDate: Long.MIN_VALUE }, { $toDate: Long.MAX_VALUE }] },
    op === '$add' ? 16612 : 0,
  )
}
for (const input of [
  [1.2, 1.3, new Date(0)],
  [new Date(0), 1.2, 1.3],
  [1.2, new Date(0), 1.3],
  [new Date(0), 0.5, -0.5],
])
  add({ $toLong: { $add: input } })
add(
  {
    $dateDiff: {
      startDate: { $toDate: Long.MIN_VALUE },
      endDate: { $toDate: Long.MAX_VALUE },
      unit: 'millisecond',
    },
  },
  5166308,
)
const { client, close } = await reference()
const embedded = MongoDB.memory()
const server = await startServer()
const driver = new MongoClient(server.uri, { promoteLongs: false, serverSelectionTimeoutMS: 10000 })
const dbs = [client.db('casts'), embedded, driver.db()]
const toLocal = (v) =>
  deserialize(encode({ v }), { promoteLongs: false, preserveDoubles: 'integral' }).v
let passed = 0,
  failed = 0,
  errors = 0
function compare(label, expected, actual) {
  if (!isDeepStrictEqual(expected, actual)) {
    failed++
    if (failed <= 18)
      console.error(
        label,
        JSON.stringify(expected)?.slice(0, 160),
        JSON.stringify(actual)?.slice(0, 160),
      )
  } else passed++
}
async function execute(collection, pipeline) {
  return Promise.all(
    dbs.map(async (db) => {
      try {
        let rows = await db
          .collection(collection)
          .aggregate(db === embedded ? toLocal(pipeline) : pipeline)
          .toArray()
        if (db === embedded) rows = decode(serialize({ rows }), { promoteLongs: false }).rows
        return EJSON.serialize(rows, { relaxed: false })
      } catch (e) {
        if (!Number.isInteger(e.code)) throw e
        return { error: e.code }
      }
    }),
  )
}
async function matrix(name, rows, output) {
  for (const db of dbs) await db.collection(name).insertMany(db === embedded ? toLocal(rows) : rows)
  const keys = Object.keys(output)
  const annotations = Object.fromEntries(keys.map((k) => [k + 'Type', { $type: '$' + k }]))
  if (name === 'samples') {
    annotations.milliseconds = { $convert: { input: '$as_date', to: 'long', onError: null } }
    keys.push('milliseconds')
  }
  const results = await execute(name, [
    { $project: output },
    { $set: annotations },
    { $sort: { _id: 1 } },
  ])
  for (const r of results) assert.equal(r.length, rows.length, JSON.stringify(r.error))
  for (let i = 0; i < rows.length; i++)
    for (const k of keys)
      for (const api of [1, 2]) {
        const pair = (r) => [r[i][k], r[i][k + 'Type']]
        compare(
          [name, i, k, api === 1 ? 'embedded' : 'driver'],
          pair(results[0]),
          pair(results[api]),
        )
      }
}
try {
  const cast = (to) => ({
    $convert: { input: '$v', to, format: 'auto', onError: 'error', onNull: 'nullish' },
  })
  await matrix('samples', docs, Object.fromEntries(types.map((t) => ['as_' + t, cast(t)])))
  for (const { expr, code } of expressions) {
    const out = await execute('samples', [
      { $limit: 1 },
      { $project: { v: expr } },
      { $set: { kind: { $type: '$v' } } },
    ])
    assert.equal(out[0].error ?? 0, code, JSON.stringify(expr))
    if (code) errors++
    for (const api of [1, 2])
      compare([JSON.stringify(expr), api === 1 ? 'embedded' : 'driver'], out[0], out[api])
  }
  let seed = 479034
  const rand = () => (seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0)
  const view = new DataView(new ArrayBuffer(8))
  const generated = Array.from({ length: 2000 }, (_, i) => {
    view.setUint32(0, rand())
    view.setUint32(4, rand())
    const x = view.getFloat64(0)
    return { _id: i, v: new Double(x), to: i % 2 ? 'decimal' : 2 }
  })
  await matrix('generated', generated, {
    s: { $toString: '$v' },
    d: { $toDecimal: '$v' },
    dynamic: cast('$to'),
    long: cast('long'),
    int: cast('int'),
  })
  // Generate decimals from digits so the fixtures retain precision beyond
  // Number.MAX_SAFE_INTEGER and span both sides of the 34-digit limit.
  seed = 56283
  const exact = []
  for (let i = 0; i < 800; i++) {
    const digits =
      String(rand()) +
      String(rand()).padStart(10, '0') +
      String(rand()).padStart(10, '0') +
      String(rand()).padStart(10, '0')
    const length = (rand() % 40) + 1
    const text =
      (rand() % 3 === 0 ? '-' : '') + digits.slice(0, length) + 'E' + ((rand() % 92) - 60)
    exact.push(text)
    if (length <= 34) exact.push(Decimal128.fromString(text))
  }
  for (let i = 0; i < 500; i++) {
    const v = Long.fromBits(rand() | 0, rand() | 0)
    exact.push(v, v.toString(), Decimal128.fromString(v.toString() + '.99999999999'))
  }
  const targets = ['int', 'long', 'double', 'decimal', 'string', 'bool']
  await matrix(
    'precise',
    exact.map((v, _id) => ({ _id, v })),
    Object.fromEntries(targets.map((k) => [k, cast(k)])),
  )
  console.log({
    passed,
    failed,
    errors,
    inputs: docs.length,
    expressions: expressions.length,
    generated: generated.length + exact.length,
  })
  if (failed) process.exitCode = 1
} finally {
  await driver.close()
  await server.close()
  await embedded.close()
  await close()
}
