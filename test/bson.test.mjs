import { test } from 'node:test'
import assert from 'node:assert/strict'
import {
  serialize as encodeReference,
  deserialize as decodeReference,
  EJSON as referenceJSON,
} from 'bson'
import {
  MongoDB,
  calculateObjectSize,
  serialize,
  deserialize,
  BSONError,
  Decimal128,
  Long,
  Int32,
  Double,
  Timestamp,
  MaxKey,
  MinKey,
  Code,
  Binary,
  UUID,
  ObjectId,
  BSONRegExp,
  EJSON,
} from '../dist/index.js'

test('binary interoperability and canonical JSON preserve explicit BSON types', () => {
  const doc = {
    a: new Int32(5),
    b: new Double(5),
    c: Long.MIN_VALUE,
    d: Decimal128.fromString('9.999999999999999999999999999999999E+6144'),
    t: new Timestamp({ t: 4294967295, i: 10 }),
    id: new ObjectId(),
    date: new Date(-7),
    bytes: new Binary(Uint8Array.of(0, 1, 127, 255), 2),
    uuid: new UUID(),
    aMin: new MinKey(),
    zMax: new MaxKey(),
    code: new Code('x', { x: new Int32(3) }),
    pattern: new BSONRegExp('café', 'mi'),
    nested: [{ name: '🪿\0é' }],
  }
  const bytes = serialize(doc)
  assert.equal(calculateObjectSize(doc), bytes.length)
  const options = { promoteValues: false, bsonRegExp: true }
  assert.deepEqual(deserialize(bytes, options), doc)
  const reference = decodeReference(bytes, options)
  assert.deepEqual(new Uint8Array(encodeReference(reference)), bytes)
  const canonical = EJSON.serialize(doc, { relaxed: false })
  assert.deepEqual(referenceJSON.serialize(reference, { relaxed: false }), canonical)
  assert.deepEqual(EJSON.parse(JSON.stringify(canonical), { relaxed: false }), doc)
})
test('BSON sizing follows encoding for UTF-8 boundaries, arrays, scoped code and binary data', () => {
  const text = [
    '',
    'x'.repeat(65),
    'x'.repeat(8192) + 'é',
    '\x00',
    '\x7f',
    '\u0080',
    '\u07ff',
    '\u0800',
    '\ud7ff',
    '\ud800',
    '\udc00',
    '\udfff\ud800',
    '\ud800\ud800\udc00',
    '\uffff',
    '\u{10000}',
    '\u{10ffff}',
    '🍵'.repeat(1234),
  ]
  const nested = { 東京: [undefined, null, -0, Number.NaN, 1n, 2.5, /🍉/iu] }
  const data = new Uint8Array(1024).subarray(30, 990)
  const docs = [
    ...text.map((value) => ({ [value.replaceAll('\x00', '')]: value })),
    { x: undefined, code: new Code('🚀', nested), binary: new Binary(data, 2), data, nested },
    { array: Array.from({ length: 1001 }, (_, i) => i) },
    { dates: [new Date(-1), new Date(8640000000000000)] },
  ]
  for (const doc of docs)
    for (const ignoreUndefined of [true, false]) {
      const options = { ignoreUndefined }
      assert.equal(calculateObjectSize(doc, options), serialize(doc, options).byteLength)
    }
  const cycle = {}
  cycle.self = cycle
  for (const doc of [cycle, { 'a\0b': 1 }, { time: new Date(NaN) }, { value: () => 0 }, []]) {
    assert.throws(() => calculateObjectSize(doc), BSONError)
    assert.throws(() => serialize(doc), BSONError)
  }
})
test('ObjectId timestamps and ordering', () => {
  const a = new ObjectId(),
    b = new ObjectId()
  assert.ok(a.toHexString() < b.toHexString())
  assert.ok(new ObjectId(a.toHexString()).equals(a))
  assert.equal(+ObjectId.createFromTime(123).getTimestamp(), 123000)
  assert.equal(ObjectId.isValid('xyz'), false)
})
test('invalid BSON, cycles and malformed Extended JSON report errors', () => {
  const encoded = serialize({ x: [1, 2, 'é'] })
  for (let n = 0; n < encoded.length; n++)
    assert.throws(() => deserialize(encoded.slice(0, n)), BSONError)
  for (const hex of [
    '0800000008620002',
    '0c0000000261000000000000',
    '0800000008610002',
    '050000000001',
  ])
    assert.throws(() => deserialize(Buffer.from(hex, 'hex')), BSONError)
  const cyclic = {}
  cyclic.x = cyclic
  assert.throws(() => serialize(cyclic), BSONError)
  assert.throws(() => serialize({ 'a\0b': 1 }), BSONError)
  for (const x of [
    { $oid: 42 },
    { $minKey: true },
    { $numberLong: '9223372036854775808' },
    { $date: 42 },
    { $uuid: 'oops' },
  ])
    assert.throws(() => EJSON.deserialize(x), BSONError)
})
test('Decimal128 preserves precision and clamps exact powers of ten', () => {
  for (const text of [
    '0.00',
    '-0',
    'NaN',
    'Infinity',
    '-Infinity',
    '1E-6176',
    '1.20E+6144',
    '0.000001',
    '1000000000000000000000000000000000',
  ]) {
    const value = Decimal128.fromString(text)
    assert.deepEqual(Decimal128.fromString(value.toString()), value)
  }
  for (const x of ['1E-6177', '1E+6145', '1.1111111111111111111111111111111111', '1.2.3'])
    assert.throws(() => Decimal128.fromString(x), BSONError)
})
test('BSON numeric equality and type metadata survive a database round trip', async () => {
  const c = (await MongoDB.open()).collection('numbers')
  await c.insertMany([
    { _id: 1, v: new Double(3) },
    { _id: 2, v: new Int32(3) },
    { _id: 3, v: Long.fromNumber(3) },
    { _id: 4, v: Decimal128.fromString('3.00') },
  ])
  await c.createIndex({ v: 1 })
  assert.equal(await c.countDocuments({ v: 3 }), 4)
  for (const [i, type] of ['double', 'int', 'long', 'decimal'].entries()) {
    assert.equal((await c.findOne({ v: { $type: type } }))?._id, i + 1)
  }
})
test('updates and aggregation promote integers and retain decimal precision', async () => {
  const c = MongoDB.memory().collection('numbers')
  await c.insertOne({
    _id: 1,
    price: Decimal128.fromString('7.61'),
    big: Long.fromString('9007199254740993'),
    small: 2147483647,
  })
  await c.updateOne({}, { $inc: { small: 1, big: 1, price: 2 } })
  const [row] = await c
    .aggregate([
      {
        $set: {
          half: { $divide: ['$price', 2] },
          third: { $divide: [{ $toDecimal: 1 }, 3] },
          total: { $multiply: ['$big', 3] },
        },
      },
    ])
    .toArray()
  assert.ok(row.small instanceof Long)
  assert.equal(String(row.small), '2147483648')
  assert.equal(String(row.total), '27021597764222982')
  assert.equal(String(row.price), '9.61')
  assert.equal(String(row.half), '4.805')
  assert.equal(String(row.third), '0.3333333333333333333333333333333333')
  await assert.rejects(c.updateOne({}, { $inc: { big: Long.MAX_VALUE } }), { code: 2 })
  assert.equal(String((await c.findOne()).big), '9007199254740994')
})

test('direct UTF-8 encoding matches BSON across buffer growth and surrogate boundaries', () => {
  for (const length of [4095, 4096, 4097, 32768]) {
    for (const suffix of ['plain', '世界', '🍵', '\ud800', '\udc00', '\ud800🍵\udfff']) {
      const key = 'x'.repeat(length) + suffix
      const value = 'é'.repeat(length) + suffix + '\0'
      const doc = { head: 1, nested: [{ [key]: value }], tail: 'end' }
      const actual = serialize(doc)
      assert.equal(calculateObjectSize(doc), actual.length)
      assert.deepEqual(actual, new Uint8Array(encodeReference(doc)))
    }
  }
})

test('short UTF-8 writes preserve long field names, values and following elements', (t) => {
  const key = 'x'.repeat(8190) + 'עיר'
  const value = key + '\0' + '💡'.repeat(3)
  const doc = { nested: [{ [key]: value }], tail: 'next' }
  const expected = new Uint8Array(encodeReference(doc))
  const encode = TextEncoder.prototype.encodeInto
  for (const maxBytes of [Infinity, 0, 8193, 8200]) {
    const mock = t.mock.method(TextEncoder.prototype, 'encodeInto', function (text, output) {
      return encode.call(this, text, output.subarray(0, maxBytes))
    })
    const bytes = serialize(doc)
    mock.mock.restore()
    assert.equal(bytes.length, calculateObjectSize(doc))
    assert.equal(Buffer.compare(bytes, expected), 0)
    assert.deepEqual(deserialize(bytes), doc)
    assert.deepEqual(decodeReference(bytes), doc)
  }
})
