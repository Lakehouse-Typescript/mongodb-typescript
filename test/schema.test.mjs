import { test } from 'node:test'
import assert from 'node:assert/strict'
import { MongoClient } from 'mongodb'
import { MongoDB, EmbeddedClient, Decimal128, Long } from '../dist/index.js'
import { startServer } from '../dist/server.js'

function database(t) {
  const db = MongoDB.memory()
  t.after(() => db.close())
  return db
}
const D = Decimal128.fromString
const schema = {
  title: 'Invoice',
  required: ['lines', 'customer'],
  properties: {
    lines: {
      title: 'Lines',
      type: 'array',
      minItems: 1,
      items: {
        items: [
          { type: 'string', pattern: '(?i)^sku' },
          { bsonType: 'int', minimum: 1 },
        ],
        minItems: 2,
        additionalItems: false,
      },
    },
    customer: { type: 'string', minLength: 2 },
    total: { bsonType: 'decimal', multipleOf: D('0.01') },
  },
  dependencies: { total: ['currency'], currency: { required: ['total'] } },
}
const validator = { $jsonSchema: schema }
const good = { customer: 'A🚀', lines: [['SKU-7', 2]], total: D('0.30'), currency: 'USD' }
const positive = {
  validator: {
    $jsonSchema: { required: ['n'], properties: { n: { bsonType: 'int', minimum: 1 } } },
  },
}
const bypass = { bypassDocumentValidation: true }

test('nested failures identify tuple positions, extra values, missing names and dependencies', async (t) => {
  const db = database(t)
  const c = await db.createCollection('invoices', { validator })
  await c.insertOne({ _id: 1, ...good })
  const watch = c.watch()
  await assert.rejects(
    c.insertOne({ _id: 2, lines: [['other', -2, 3]], total: D('0.011') }),
    (e) => {
      assert.equal(e.code, 121)
      const { failingDocumentId, details } = e.details.errInfo
      assert.equal(failingDocumentId, 2)
      assert.equal(details.title, 'Invoice')
      const [props, required, deps] = details.schemaRulesNotSatisfied
      assert.deepEqual(
        props.propertiesNotSatisfied.map((p) => p.propertyName),
        ['lines', 'total'],
      )
      const item = props.propertiesNotSatisfied[0].details[0]
      assert.equal(item.itemIndex, 0)
      assert.deepEqual(
        item.details[0].details.map((d) => [d.itemIndex.toBigInt(), d.details[0].operatorName]),
        [
          [0n, 'pattern'],
          [1n, 'minimum'],
        ],
      )
      assert.deepEqual(item.details[1].additionalItems, [3])
      assert.equal(props.propertiesNotSatisfied[1].details[0].operatorName, 'multipleOf')
      assert.deepEqual(required.missingProperties, ['customer'])
      assert.deepEqual(deps.failingDependencies, [
        { conditionalProperty: 'total', missingProperties: ['currency'] },
      ])
      required.specifiedAs.required.length = 0
      return true
    },
  )
  await assert.rejects(c.insertOne({ _id: 3 }), { code: 121 })
  assert.equal(await watch.tryNext(), null)
  assert.equal(await c.countDocuments(), 1)
  assert.deepEqual((await db.listCollections().next()).options.validator, validator)
})

test('schema equality ignores object key order while preserving array order and exact numbers', async (t) => {
  const c = database(t).collection('pairs')
  const a = { a: 1, b: { p: 2, q: 3 } },
    b = { b: { q: 3, p: 2 }, a: Long.ONE }
  let nested1 = a,
    nested2 = b
  for (let i = 0; i < 55; i++) {
    nested1 = { x: nested1 }
    nested2 = { x: nested2 }
  }
  await c.insertMany([
    { _id: 1, x: [a, b] },
    {
      _id: 2,
      x: [
        [1, 2],
        [2, 1],
      ],
    },
    { _id: 3, x: [1, Long.ONE] },
    { _id: 4, x: [nested1, nested2] },
    { _id: 5, x: ['A', 'a'] },
  ])
  const ids = async (rule) =>
    (
      await c
        .find({ $jsonSchema: { properties: { x: rule } } })
        .collation({ locale: 'en', strength: 1 })
        .toArray()
    ).map((d) => d._id)
  assert.deepEqual(await ids({ uniqueItems: true }), [2, 5])
  assert.deepEqual(await ids({ enum: [[b, a]] }), [1])
  await assert.rejects(ids({ enum: [a, b] }), { code: 9 })
  assert.equal(await c.countDocuments({ 'x.0': b }), 0)
})

test('bounds preserve 64-bit differences and decimal multiples through find and aggregation', async (t) => {
  const c = database(t).collection('numbers')
  const n = Long.fromString('9007199254740993')
  await c.insertMany(
    [
      Long.fromString('9007199254740992'),
      n,
      Long.MAX_VALUE,
      D('0.3'),
      0.3,
      D('0.30000000000000004'),
      NaN,
      Infinity,
      D('1E+4000'),
    ].map((x, _id) => ({ _id, x })),
  )
  const ids = async (s) =>
    (await c.aggregate([{ $match: { $jsonSchema: { properties: { x: s } } } }]).toArray()).map(
      (d) => d._id,
    )
  assert.deepEqual(await ids({ minimum: n }), [1, 2, 7, 8])
  assert.deepEqual(await ids({ maximum: n, exclusiveMaximum: true }), [0, 3, 4, 5])
  assert.deepEqual(await ids({ multipleOf: D('0.1') }), [0, 1, 2, 3, 4, 8])
  assert.deepEqual(await ids({ bsonType: 'long', multipleOf: 3 }), [1])
})

test('schema parsing runs on empty queries and collMod rejection leaves previous rules intact', async (t) => {
  const db = database(t)
  const c = await db.createCollection('items', positive)
  const token = c.watch([], { showExpandedEvents: true })
  for (const [s, code] of [
    [{ required: [] }, 9],
    [{ dependencies: { x: ['a', 'a'] } }, 9],
    [{ additionalItems: [] }, 14],
    [{ items: [{}, false] }, 14],
    [{ patternProperties: { '[': {} } }, 2],
    [{ properties: { a: { pattern: '[' } } }, 51091],
    [{ type: 'bool' }, 2],
    [{ bsonType: 'integer' }, 9],
    [{ oneOf: [] }, 2],
    [{ enum: [Long.ONE, 1] }, 9],
    [{ exclusiveMaximum: false }, 9],
    [{ minLength: 1.5 }, 9],
    [{ unknown: 1 }, 9],
  ]) {
    const filter = { $jsonSchema: s }
    await assert.rejects(async () => c.find(filter).toArray(), { code })
    await assert.rejects(db.modifyCollection('items', { validator: filter }), { code })
    await assert.rejects(db.createCollection('invalid', { validator: filter }), { code })
  }
  assert.equal((await db.listCollections().toArray()).length, 1)
  assert.equal(await token.tryNext(), null)
  await assert.rejects(c.insertOne({ _id: 1 }), { code: 121 })
  await assert.rejects(db.modifyCollection('items', { validator: { $expr: { $rand: {} } } }), {
    code: 3040500,
  })
  await db.modifyCollection('items', { validator: {} })
  await c.insertOne({ _id: 1 })
})

test('moderate validation allows repairing existing documents and enforces later edits', async (t) => {
  const db = database(t)
  const c = await db.createCollection('records', { ...positive, validationLevel: 'moderate' })
  await c.insertOne({ _id: 1, n: 0 }, bypass)
  await c.updateOne({ _id: 1 }, { $set: { n: -1 } })
  await assert.rejects(c.insertOne({ _id: 2, n: -2 }), { code: 121 })
  await c.updateOne({ _id: 1 }, { $set: { n: 1 } })
  await assert.rejects(c.findOneAndUpdate({ _id: 1 }, [{ $set: { n: 0 } }]), { code: 121 })
  await assert.rejects(c.replaceOne({ _id: 1 }, { n: 'x' }), { code: 121 })
  await assert.rejects(c.updateOne({ _id: 2 }, { $set: { n: 0 } }, { upsert: true }), { code: 121 })
  await db.modifyCollection('records', { validationAction: 'warn' })
  await c.insertOne({ _id: 2, n: 0 })
  await db.modifyCollection('records', { validationAction: 'error', validationLevel: 'off' })
  await c.insertOne({ _id: 3, n: 0 })
  await db.modifyCollection('records', { validationLevel: 'strict' })
  await assert.rejects(c.updateOne({ _id: 2 }, { $set: { touched: true } }), { code: 121 })
  await assert.rejects(
    db.transaction(async (tx) => {
      await tx.collection('records').insertOne({ _id: 4, n: 2 })
      await tx.collection('records').insertOne({ _id: 5, n: 0 })
    }),
    { code: 121 },
  )
  assert.equal(await c.countDocuments(), 3)
  assert.equal((await c.findOne({ _id: 1 })).n, 1)
})

test('validator output writes enforce constraints unless bypass is explicitly enabled', async (t) => {
  const db = database(t)
  const c = await db.createCollection('target', positive)
  await c.insertOne({ _id: 1, n: 1 })
  const source = db.collection('source')
  await source.insertOne({ _id: 1, n: 0 })
  for (const whenMatched of ['replace', 'merge', [{ $set: { n: '$$new.n' } }]]) {
    const stages = [{ $merge: { into: 'target', whenMatched } }]
    await assert.rejects(source.aggregate(stages).toArray(), { code: 121 })
    assert.equal((await c.findOne()).n, 1)
    await source.aggregate(stages, bypass).toArray()
    assert.equal((await c.findOne()).n, 0)
    await c.updateOne({}, { $set: { n: 1 } })
  }
  const out = [{ $documents: [{ _id: 2, n: 0 }] }, { $out: 'target' }]
  await assert.rejects(db.aggregate(out).toArray(), { code: 121 })
  assert.equal((await c.findOne())._id, 1)
  await db.aggregate(out, bypass).toArray()
  assert.equal((await c.findOne())._id, 2)
  await assert.rejects(c.insertOne({ _id: 3, n: 0 }), { code: 121 })
})

test('mixed validators return indexed failures and expression evaluation errors', async (t) => {
  const db = database(t)
  const c = await db.createCollection('items', {
    validator: { $and: [positive.validator, { $expr: { $gt: [{ $divide: [1, '$n'] }, 0] } }] },
  })
  await assert.rejects(
    c.insertMany(
      [
        { _id: 1, n: 1 },
        { _id: 2, n: 0 },
        { _id: 3, n: 2 },
      ],
      { ordered: false },
    ),
    (e) => {
      assert.equal(e.result.insertedCount, 2)
      assert.equal(e.writeErrors[0].index, 1)
      const clauses = e.writeErrors[0].details.errInfo.details.clausesNotSatisfied
      assert.equal(clauses[0].details.operatorName, '$jsonSchema')
      assert.equal(clauses[1].details.details.code, 2)
      return true
    },
  )
  assert.equal(await c.countDocuments(), 2)
})

test('client bulk writes and the driver forward validation flags with error details', async (t) => {
  const embedded = new EmbeddedClient()
  const server = await startServer()
  const driver = new MongoClient(server.uri)
  t.after(async () => {
    await embedded.close()
    await driver.close()
    await server.close()
  })
  for (const client of [embedded, driver]) {
    const db = client.db('checks')
    const c = await db.createCollection('items', positive)
    const namespace = 'checks.items'
    const models = [
      { name: 'insertOne', namespace, document: { _id: 1, n: 0 } },
      { name: 'updateOne', namespace, filter: { _id: 1 }, update: { $set: { n: -1 } } },
    ]
    const r = await client.bulkWrite(models, bypass)
    assert.equal(r.insertedCount, 1)
    assert.equal(r.modifiedCount, 1)
    await assert.rejects(c.insertOne({ _id: 2, n: -2 }), (e) => {
      assert.equal(e.code, 121)
      const info = e.errInfo ?? e.details.errInfo
      assert.equal(info.failingDocumentId, 2)
      assert.equal(
        info.details.schemaRulesNotSatisfied[0].propertiesNotSatisfied[0].details[0].operatorName,
        'minimum',
      )
      return true
    })
    assert.equal((await c.findOne()).n, -1)
  }
})
