import assert from 'node:assert/strict'
import { MongoClient } from 'mongodb'
import { serialize as encode, deserialize as decode, EJSON } from 'bson'
import { MongoDB, serialize } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'

const { client, close } = await reference()
const embedded = MongoDB.memory()
const server = await startServer()
const driver = new MongoClient(server.uri, { serverSelectionTimeoutMS: 15000 })
const sources = [client.db('projection'), embedded, driver.db()].map((db) => db.collection('rows'))
let passed = 0,
  failed = 0,
  errors = 0,
  rowsChecked = 0
async function check(projection, find = false, filter = {}) {
  const results = await Promise.all(
    sources.map(async (c, i) => {
      try {
        const options = { promoteValues: false }
        const rows = await (
          find
            ? c.find(filter, { ...options, projection })
            : c.aggregate([{ $match: filter }, { $project: projection }], options)
        ).toArray()
        // Compare BSON bytes, including key order, integral doubles and nested fields.
        return rows.map((row) =>
          Buffer.from(i === 1 ? serialize(row) : encode(row)).toString('hex'),
        )
      } catch (e) {
        if (!Number.isInteger(Number(e.code))) throw e
        return { error: Number(e.code) }
      }
    }),
  )
  try {
    assert.deepEqual(results[1], results[0])
    assert.deepEqual(results[2], results[0])
    passed++
    if (results[0].error) errors++
    else rowsChecked += results[0].length
  } catch {
    failed++
    if (failed <= 16) {
      const n = Array.isArray(results[0])
        ? results[0].findIndex((v, i) => results[1][i] !== v || results[2][i] !== v)
        : 0
      const sample = (r) =>
        r.error ??
        (r[n] ? EJSON.stringify(decode(Buffer.from(r[n], 'hex'))).slice(0, 220) : 'missing')
      console.error(JSON.stringify({ find, projection, filter }), ...results.map(sample))
    }
  }
}
async function both(spec) {
  await check(spec)
  await check(spec, true)
}
try {
  const rows = [
    {
      _id: 1,
      z: 9,
      b: 3,
      x: 1,
      y: 2,
      box: { z: 1, a: 2, b: 4 },
      a: 7,
      arr: [{ z: 2, a: 1, b: 3 }, 42, null, [{ b: 4, a: 1 }, 9], { b: 1 }],
      end: 99,
    },
    {
      _id: 2,
      a: 3,
      b: 7,
      arr: [{ a: 4, b: 6 }, 'k', 2, { a: 3 }],
      end: 88,
      box: { a: 7, z: 4 },
      y: 3,
      x: 2,
      z: 0,
    },
    { _id: 3, end: 77, arr: [], box: null, z: 2, x: 5 },
    { _id: 4, box: 1, end: 66, a: 2, x: 3, z: 1 },
    { _id: 5, box: [{ a: 3 }, null, 5, { a: 1, b: 2 }], end: 55, x: 5, z: 3 },
  ]
  await Promise.all(sources.map((c) => c.insertMany(rows)))
  const names = ['z', 'b', 'x', 'y', 'box.a', 'box.z', 'a', 'arr.a', 'arr.z', 'end']
  for (const i of [0, 1, 2, 3, 4, 5, 6, 7, 8, 9])
    for (let j = 0; j < names.length; j++) {
      if (i === j) continue
      const fields = { [names[i]]: 1, [names[j]]: 1 }
      await both(fields)
      await both({ _id: 0, k: '$x', ...fields, t: { $literal: 'computed' } })
      await both({ [names[i]]: 0, [names[j]]: false })
    }
  for (const s of [
    { _id: 0 },
    { _id: 1 },
    { _id: 1, a: 0 },
    { _id: 0, a: 1 },
    { _id: 0, a: 0 },
    { t: '$end', b: 1, z: 1, a: 1, _id: 1 },
    { a: 1, _id: { $add: ['$x', 1] }, z: 1, k: '$x' },
    { a: 1, _id: 0, x: 1, 'box.a': 1, 'box.z': 1 },
    { a: 1, box: { a: 1, z: true } },
    { a: 1, box: { a: '$z', z: true } },
    { 'box.new': '$z', a: 1 },
    { 'arr.a': 1, 'arr.z': 1, end: 1 },
    { 'arr.new': '$z', end: 1 },
    { 'arr.z': 1, 'arr.new': '$z', end: 1 },
    { 'arr.b': 0 },
    { 'a.a': 1, end: 1 },
    { 'a.a': '$x', end: 1 },
    { 'missing.x': '$x', end: 1 },
    { 'missing.a': 1, end: 1 },
    { 'missing.a': '$gone', end: 1 },
    { 'arr.missing': '$gone', end: 1 },
    { 'box.missing': '$gone', end: 1 },
    { 'box.nested.a': '$x', end: 1 },
    { 'arr.a': { $literal: 1 }, 'arr.b': 1 },
    { box: {} },
    { x: 2, a: 1 },
    { x: -1, a: 1 },
    { a: 1, z: 0 },
    { a: 0, z: 1 },
    { a: 0, z: '$x' },
    { _id: { a: 1 } },
    { box: { a: 0 }, end: 0 },
    { a: 1, box: { a: 0 } },
    { 'box.a': 0, box: 0 },
    { box: 0, 'box.a': 0 },
    { a: 1, 'a.b': 1 },
    { 'a.b': 1, a: 1 },
    { 'arr.a': 1, arr: { b: 1 } },
    { arr: { a: 1 }, 'arr.b': 1 },
    { arr: { a: 1 }, 'arr.a': 1 },
    { arr: { 'x.y': 1 } },
    { box: { $literal: {} }, end: 1 },
    { 'a.b': 1, c: '$y', 'a.d': '$z', end: 1 },
    { a: 0, _id: '$x' },
    { a: '$x', b: 0 },
    { a: 0, 'box.b': '$x' },
    { a: 1, 'box.a': 0 },
    { _id: '$x', a: 0 },
    { z: { $literal: true }, a: 1, y: 1 },
    { z: 2.3, b: 0 },
    { 'a.': 1 },
    { 'a..b': 1 },
    { $a: 1 },
    { '': 1 },
  ])
    await both(s)
  for (const arg of [
    1,
    [],
    [1, 2],
    ['$arr', 1.5],
    ['$arr', '1'],
    ['$arr', 1, '2'],
    ['$arr', 0, 0],
    ['$arr', 1, -1],
    ['$arr', 1, 2.5],
    ['$arr', null],
    ['$arr', -10, 3],
    ['$arr', -2],
    ['$arr', 1, 2],
  ])
    await check({ r: { $slice: arg } })
  for (const s of [
    { arr: { $slice: 1 } },
    { arr: { $slice: 1 }, _id: 1 },
    { arr: { $slice: 1 }, _id: 0 },
    { arr: { $slice: 1 }, end: 1 },
    { end: 1, arr: { $slice: [-2, 1] } },
    { end: 1, arr: { $elemMatch: { b: 3 } } },
    { end: 1, arr: { $elemMatch: { b: 4 } } },
    { _id: 0, arr: { $elemMatch: { b: 3 } } },
    { arr: { $elemMatch: { b: 3 } }, a: 0 },
    { x: { $slice: 1 }, b: 1 },
    { x: { $slice: 1 } },
    { arr: { $slice: [0, 0] } },
    { arr: { $slice: '1' } },
    { arr: { $slice: 1.5 } },
    { arr: { $slice: 0 } },
    { arr: { $slice: [] } },
    { arr: { $slice: ['$arr', 2] }, end: 1 },
    { 'box.a': { $elemMatch: { b: 3 } } },
    { 'arr.a': { $slice: 1 }, end: 1 },
    { _id: 0, x: 0, arr: { $elemMatch: { b: -1 } } },
    { _id: 0, arr: { $elemMatch: { b: -1 } } },
    { _id: 0, arr: { $elemMatch: 1 } },
    { arr: { $elemMatch: { b: 3 } }, x: '$a', end: 1 },
    { arr: { $slice: 1 }, x: '$a', end: 1 },
    { 'a.$': 1 },
    { _id: 0, arr: { $slice: [1, 1.5] } },
  ])
    await check(s, true)
  for (const filter of [
    { 'arr.b': 1 },
    { arr: { $elemMatch: { a: 1 } } },
    { 'arr.b': 3, 'arr.a': 1 },
    { arr: { $size: 5 } },
    { $and: [{ 'arr.b': 1 }] },
    { 'arr.b': 4 },
    { 'arr.0.b': 3 },
    { 'arr.b': { $exists: true } },
    { 'arr.a': { $ne: 82 } },
    {},
  ])
    await check({ 'arr.$': 1, end: 1 }, true, filter)
  for (const s of [
    { 'arr.$': 0 },
    { 'arr.$.b': 1 },
    { 'arr.$': 1, 'other.$': 1 },
    { 'arr.$': 1, v: { $elemMatch: { a: 1 } } },
    { 'arr.$': { $slice: 1 } },
  ])
    await check(s, true)
  console.log({ passed, failed, errors, rowsChecked })
  if (failed) process.exitCode = 1
} finally {
  await driver.close()
  await server.close()
  await embedded.close()
  await close()
}
