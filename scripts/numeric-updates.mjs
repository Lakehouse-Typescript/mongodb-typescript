import assert from 'node:assert/strict'
import { BSON } from 'mongodb'
import { Timestamp } from '../dist/index.js'
import { compareModifiers } from './modifier-check.mjs'

const { Double, Long, Decimal128 } = BSON
const numbers = [
  0,
  1,
  -1,
  2147483647,
  -2147483648,
  Long.ZERO,
  Long.MAX_VALUE,
  Long.MIN_VALUE,
  ...[0, -0, 0.1, 1, -2, Infinity, -Infinity, NaN, 1e308, Number.MIN_VALUE].map(
    (n) => new Double(n),
  ),
  ...[
    '0',
    '-0.00',
    '1.0',
    '1.00',
    '-1',
    '0.1',
    '9.999999999999999999999999999999999E+6144',
    '1E-6176',
    '-1E-6176',
    'Infinity',
    '-Infinity',
    'NaN',
  ].map((s) => Decimal128.fromString(s)),
]
const tick = { $type: 'timestamp' }

async function dates(c) {
  const update = {
    $currentDate: { z: tick, a: false, b: true, c: { $type: 'date' }, 'rows.$[].t': tick },
  }
  await c.deleteMany({})
  await c.insertMany([1, 2].map((_id) => ({ _id, rows: [{}, {}] })))
  let previous
  // Compare the ordering and types because wall time differs on each server.
  for (let pass = 0; pass < 2; pass++) {
    assert.equal((await c.updateMany({}, update)).modifiedCount, 2)
    for (const doc of await c.find().sort({ _id: 1 }).toArray()) {
      for (const d of [doc.a, doc.b, doc.c]) assert.ok(d instanceof Date && Number.isFinite(+d))
      for (const value of [doc.rows[0].t, doc.rows[1].t, doc.z]) {
        assert.ok(value instanceof Timestamp || value instanceof BSON.Timestamp)
        if (previous) assert.ok(previous.compare(value) < 0)
        previous = value
      }
    }
  }
}

await compareModifiers(async (check, collections) => {
  for (const op of ['$inc', '$mul', '$min', '$max']) {
    for (const arg of numbers)
      for (const value of [undefined, ...numbers])
        await check(value === undefined ? {} : { v: value }, { [op]: { v: arg } })
    for (const arg of [
      null,
      false,
      true,
      '3',
      [1],
      { n: 1 },
      new Date(1234),
      new BSON.Timestamp({ t: 42, i: 7 }),
    ]) {
      await check({ v: arg }, { [op]: { v: 1 } })
      for (const _id of [1, 2]) await check({ v: 1 }, { [op]: { v: arg } }, { _id })
    }
  }
  for (const arg of [
    null,
    0,
    1,
    'date',
    [],
    {},
    { $type: 'Date' },
    { $type: true },
    { ...tick, extra: 1 },
  ])
    for (const _id of [1, 2]) await check({}, { $currentDate: { v: arg } }, { _id })
  await Promise.all(collections.map(dates))
})
