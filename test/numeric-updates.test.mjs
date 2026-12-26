import assert from 'node:assert/strict'
import { test } from 'node:test'
import { Decimal128, Double, EmbeddedClient, Long, MongoDB, Timestamp } from '../dist/index.js'

const D = (s) => Decimal128.fromString(s)
const tick = { $type: 'timestamp' }
const after = { returnDocument: 'after' }

async function items(t, doc) {
  const db = MongoDB.memory()
  t.after(() => db.close())
  const c = db.collection('items')
  await c.insertOne({ _id: 1, ...doc })
  return c
}

test('arithmetic no-ops preserve decimal scale and signed zeros even in a mixed update', async (t) => {
  const c = await items(t, { a: D('1.0'), b: D('-0.00'), c: -0, d: new Double(0) })
  const stream = c.watch([], { showRawUpdateDescription: true })
  const update = { $inc: { a: D('0.000'), b: 0, c: 0 }, $mul: { d: -1 } }
  assert.equal((await c.updateOne({}, update)).modifiedCount, 0)
  assert.equal(await stream.tryNext(), null)
  const row = await c.findOneAndUpdate({}, { ...update, $set: { x: 1 } }, after)
  assert.equal(String(row.a), '1.0')
  assert.equal(String(row.b), '-0.00')
  assert.ok(Object.is(Number(row.c), -0))
  assert.ok(row.d instanceof Double && Object.is(Number(row.d), 0))
  assert.deepEqual((await stream.tryNext()).rawUpdateDescription.diff, { i: { x: 1 } })
})

test('$inc and $mul preserve promotions, handle overflow atomically and assign missing fields', async (t) => {
  const c = await items(t, { a: 2147483647, b: 0, c: Long.MIN_VALUE, d: 1 })
  const update = { $inc: { a: 1, b: Long.ZERO }, $mul: { c: -1, d: new Double(1) } }
  await assert.rejects(c.updateOne({}, update), { code: 2 })
  assert.equal((await c.findOne()).a, 2147483647)
  delete update.$mul.c
  update.$mul.zero = D('-1.00')
  update.$inc.newField = D('1.00')
  const row = await c.findOneAndUpdate({}, update, after)
  assert.deepEqual(row.a, Long.fromString('2147483648'))
  assert.deepEqual(row.b, Long.ZERO)
  assert.ok(row.d instanceof Double)
  assert.equal(String(row.zero), '-0.00')
  assert.equal(String(row.newField), '1.00')
  assert.equal((await c.updateOne({}, { $min: { d: 1 }, $max: { newField: 1 } })).modifiedCount, 0)
})

test('decimal arithmetic distinguishes extreme finite values from zero and infinity', async (t) => {
  const c = await items(t, { big: D('1E+6144'), tiny: D('1E-6176'), neg: D('-1E-6176'), z: D('0') })
  const row = await c.findOneAndUpdate(
    {},
    {
      $inc: { big: -Infinity },
      $mul: { tiny: Infinity, neg: Infinity, z: Infinity, missing: D('-0.00') },
    },
    after,
  )
  assert.deepEqual([row.big, row.tiny, row.neg, row.z, row.missing].map(String), [
    '-Infinity',
    'Infinity',
    '-Infinity',
    'NaN',
    '-0.00',
  ])
})

test('NaN arithmetic counts and logs a write even for equal BSON images', async (t) => {
  const c = await items(t, { a: NaN, b: D('NaN'), other: D('1.0') })
  const stream = c.watch([], { showRawUpdateDescription: true })
  for (const op of ['$inc', '$mul']) {
    const update = { [op]: { a: 1, b: 1, other: D(op === '$inc' ? '0.00' : '1.00') } }
    const preview = await c.explainUpdate({ _id: 1 }, update)
    assert.equal(preview.nWouldModify, 1)
    assert.equal(await stream.tryNext(), null)
    assert.equal((await c.updateOne({ _id: 1 }, update)).modifiedCount, 1)
    const event = await stream.tryNext()
    assert.deepEqual(event.rawUpdateDescription.diff, { u: { a: NaN, b: D('NaN') } })
  }
})

test('$currentDate validates its operand before matching a document or an array element', async (t) => {
  const c = await items(t, { a: [{ n: 1 }] })
  for (const v of [null, 0, 'date', [], {}, { $type: 'Date' }, { ...tick, extra: 1 }]) {
    await assert.rejects(c.updateOne({ _id: 2 }, { $currentDate: { d: v } }), { code: 2 })
    await assert.rejects(
      c.updateOne({}, { $currentDate: { 'a.$[i].d': v } }, { arrayFilters: [{ 'i.n': 2 }] }),
      { code: 2 },
    )
  }
  const row = await c.findOneAndUpdate(
    {},
    { $currentDate: { a: false, b: true, c: { $type: 'date' } } },
    after,
  )
  for (const value of [row.a, row.b, row.c])
    assert.ok(value instanceof Date && Number.isFinite(+value))
})

function ordered(...values) {
  for (const [i, v] of values.entries()) {
    assert.ok(v instanceof Timestamp)
    if (i) assert.ok(values[i - 1].compare(v) < 0)
  }
}

test('each timestamp advances in path and document order before its change event', async (t) => {
  const c = await items(t, { a: [{}, {}] })
  await c.insertOne({ _id: 2, a: [{}, {}] })
  const stream = c.watch()
  const update = { $currentDate: { z: tick, 'a.$[].t': tick, b: tick } }
  assert.equal((await c.updateMany({}, update)).modifiedCount, 2)
  const rows = await c.find().sort({ _id: 1 }).toArray()
  const clocks = rows.flatMap(({ a, b, z }) => [a[0].t, a[1].t, b, z])
  ordered(...clocks)
  for (const row of rows) {
    const change = await stream.tryNext()
    assert.deepEqual(change.updateDescription.updatedFields.z, row.z)
    ordered(row.z, change.clusterTime)
  }
  const next = await c.findOneAndUpdate(
    { _id: 3 },
    { $currentDate: { t: tick } },
    { ...after, upsert: true },
  )
  ordered(clocks.at(-1), next.t)
})

test('a shared client orders timestamps across databases, transaction snapshots and aborts', async (t) => {
  const client = new EmbeddedClient()
  t.after(() => client.close())
  const write = async (owner, db) =>
    (
      await owner
        .db(db)
        .collection('items')
        .findOneAndUpdate({ _id: 1 }, { $currentDate: { t: tick } }, { ...after, upsert: true })
    ).t
  const first = await write(client, 'one')
  const tx = await client.beginTransaction()
  const aborted = await write(tx, 'one')
  await tx.abort()
  const stream = client.watch()
  const times = await client.transaction(async (session) => [
    await write(session, 'one'),
    await write(session, 'two'),
    await write(session, 'one'),
  ])
  const event = await stream.tryNext()
  ordered(first, aborted, ...times, event.clusterTime, await write(client, 'two'))
})
