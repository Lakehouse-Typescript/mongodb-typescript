import { test } from 'node:test'
import assert from 'node:assert/strict'
import * as bson from 'bson'
import {
  BSONError,
  EJSON,
  Long,
  MongoDB,
  calculateObjectSize,
  deserialize,
  serialize,
} from 'mongodb-typescript'

const canonical = { relaxed: false }
const exact = { useBigInt64: true }

test('driver BSON values keep their wire tags, logical byte lengths and canonical JSON', () => {
  const id = new bson.ObjectId()
  const growing = new bson.Binary(undefined, 2)
  growing.put(0)
  growing.put(255)
  const row = {
    _id: bson.Long.fromString('9007199254740993'),
    values: [
      bson.Long.MIN_VALUE,
      bson.Long.MAX_VALUE,
      new bson.Int32(3),
      new bson.Double(3),
      bson.Decimal128.fromString('123456789012345678901234567890.1230'),
      new bson.Binary(Buffer.from([9, 1, 2, 9]).subarray(1, 3), 128),
      growing,
      new bson.UUID(),
      new Date(-17),
      id,
      new bson.Timestamp({ t: 0xffffffff, i: 0xfffffffe }),
      new bson.MinKey(),
      new bson.MaxKey(),
      new bson.BSONRegExp('apple', 'i'),
      new bson.BSONSymbol('name'),
      new bson.Code('price', { price: bson.Long.MAX_VALUE }),
      new bson.DBRef('items', id, 'store', { revision: bson.Long.MIN_VALUE }),
    ],
  }
  const bytes = new Uint8Array(bson.serialize(row))
  assert.deepEqual(serialize(row), bytes)
  assert.equal(calculateObjectSize(row), bytes.length)
  const json = EJSON.serialize(row, canonical)
  const decoded = bson.deserialize(bytes, { promoteValues: false, bsonRegExp: true })
  assert.deepEqual(json, bson.EJSON.serialize(decoded, canonical))
  assert.deepEqual(serialize(EJSON.deserialize(json, canonical)), bytes)
  assert.equal(bson.deserialize(serialize(row), exact)._id, 9007199254740993n)
})

test('ordinary documents can have driver-like field names', () => {
  const row = { v: { _bsontype: 'Long', low: 10, high: 0, unsigned: false } }
  assert.deepEqual(deserialize(serialize(row)), row)
  assert.deepEqual(EJSON.deserialize(EJSON.serialize(row)), row)
})

test('canonical Extended JSON can return exact bigint IDs while preserving dates', () => {
  const ids = [
    -9223372036854775808n,
    -9007199254740993n,
    0n,
    9007199254740993n,
    9223372036854775807n,
  ]
  const json = bson.EJSON.serialize({ ids, at: new Date(-17) }, canonical)
  for (const relaxed of [false, true]) {
    const options = { ...exact, relaxed }
    assert.deepEqual(EJSON.deserialize(json, options), { ids, at: new Date(-17) })
    assert.deepEqual(EJSON.parse(JSON.stringify(json), options), { ids, at: new Date(-17) })
  }
  assert.ok(EJSON.deserialize(json, canonical).ids[0] instanceof Long)
  assert.equal(typeof EJSON.deserialize(json).ids[0], 'number')
  for (const value of ['9223372036854775808', '-9223372036854775809', '', '1.2', 12])
    assert.throws(() => EJSON.deserialize({ $numberLong: value }, exact), BSONError)
})

test('embedded collections read driver IDs and indexed values across BSON implementations', async (t) => {
  const db = MongoDB.memory()
  t.after(() => db.close())
  const orders = db.collection('orders')
  const row = {
    _id: bson.Long.fromString('9007199254740993'),
    amount: bson.Decimal128.fromString('123.450'),
    customer: new bson.ObjectId(),
    payload: new bson.Binary(Buffer.from([9, 1, 2, 9]).subarray(1, 3), 128),
    at: new Date(-17),
    position: new bson.Timestamp({ t: 0xffffffff, i: 7 }),
    discount: new bson.Double(0.1),
    quantity: new bson.Int32(42),
  }
  await orders.insertMany([{ _id: bson.Long.fromString('9007199254740992') }, row])
  const stored = await orders.findOne({ _id: row._id })
  assert.deepEqual(serialize(stored), new Uint8Array(bson.serialize(row)))
  assert.equal((await orders.findOne({ _id: 9007199254740993n })).amount.toString(), '123.450')
  for (const [name, value] of Object.entries(row)) {
    if (name === '_id') continue
    const filter = { [name]: value }
    assert.equal((await orders.findOne(filter))._id.toBigInt(), 9007199254740993n)
    await orders.createIndex({ [name]: 1 })
    assert.equal(
      (await orders.findOne(filter, { hint: { [name]: 1 } }))._id.toBigInt(),
      9007199254740993n,
    )
  }
  assert.equal(
    await orders.countDocuments({ _id: { $gt: bson.Long.fromString('9007199254740992') } }),
    1,
  )
  assert.equal(await orders.findOne({ payload: new bson.Binary(row.payload.value()) }), null)
})
