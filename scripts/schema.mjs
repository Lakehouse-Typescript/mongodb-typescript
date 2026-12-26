import assert from 'node:assert/strict'
import { MongoClient } from 'mongodb'
import {
  serialize as encode,
  deserialize as decode,
  EJSON,
  Decimal128,
  Long,
  Double,
  BSONRegExp,
  ObjectId,
  Binary,
  Timestamp,
  MinKey,
  MaxKey,
} from 'bson'
import { MongoDB, serialize, deserialize } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'

const { client, close } = await reference()
const embedded = MongoDB.memory()
const server = await startServer()
const driver = new MongoClient(server.uri, { serverSelectionTimeoutMS: 10000 })
const dbs = [client.db('schema'), embedded, driver.db()]
const options = { promoteValues: false, bsonRegExp: true }
const local = (v) =>
  deserialize(encode({ v }), { promoteLongs: false, preserveDoubles: 'integral', bsonRegExp: true })
    .v
const bytes = (db, v) => Buffer.from(db === embedded ? serialize(v) : encode(v)).toString('hex')
const str = (x) => EJSON.stringify(x, { relaxed: false })
const D = Decimal128.fromString,
  L = (x) => Long.fromString(String(x))
const pair = { a: 1, b: { p: 2, q: 3 } },
  reversed = { b: { q: 3, p: 2 }, a: 1 }
const values = [
  undefined,
  null,
  false,
  true,
  0,
  1,
  -1,
  2,
  3,
  10,
  -0,
  0.1,
  0.3,
  0.30000000000000004,
  1.5,
  -0.7,
  Long.ZERO,
  Long.ONE,
  L('9007199254740992'),
  L('9007199254740993'),
  Long.MAX_VALUE,
  Long.MIN_VALUE,
  new Double(1),
  NaN,
  Infinity,
  -Infinity,
  D('0.10'),
  D('0.3'),
  D('0.30000000000000004'),
  D('1E+4000'),
  D('1E-6176'),
  D('NaN'),
  D('-Infinity'),
  '',
  'abc',
  'A',
  'a',
  'Z',
  '🚀',
  'É🚀z',
  'a\nb',
  'ABC',
  'ZZZZZ',
  new Date(0),
  new Binary(Uint8Array.of(1, 2)),
  new BSONRegExp('abc', 'i'),
  new ObjectId('6456a155a4015a55c1a70004'),
  new Timestamp({ t: 1, i: 3 }),
  new MinKey(),
  new MaxKey(),
  [],
  [1],
  [null],
  ['A', 'a'],
  ['a', 1, true],
  ['a', 'b', 'c'],
  [1, 2, 3, 2, 1],
  [1, Long.ONE],
  [0, D('0')],
  [pair, reversed],
  [[pair], [reversed]],
  [
    [1, 2],
    [2, 1],
  ],
  {},
  pair,
  reversed,
  { a: 1 },
  { b: 1 },
  { a: 'a', b: 3, c: 4 },
  { a: 0, ax: false, b: 't', x: 3 },
  { a: 3, b: 'x' },
  { a: null, c: 2 },
  { 'a.b': 3 },
  { a: { b: 2 } },
  { a: [{ b: 'x' }] },
  { '': 5 },
  JSON.parse('{"__proto__":"ok","constructor":1}'),
]
const docs = values.map((x, _id) => ({ _id, ...(x === undefined ? {} : { x }) }))
let passed = 0,
  failed = 0,
  errors = 0,
  decisions = 0,
  diagnostics = 0,
  seq = 0
async function compare(label, fn) {
  const results = await Promise.all(
    dbs.map(async (db) => {
      try {
        return await fn(db, db === embedded ? local : (x) => x)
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
    decisions += results[0].count ?? 0
    diagnostics += results[0].rejected?.length ?? 0
  } catch {
    if (++failed > 35) return
    const j = results[0].rejected?.findIndex(
      (r, i) => results[1].rejected?.[i] !== r || results[2].rejected?.[i] !== r,
    )
    console.error(
      'DIFF',
      label,
      ...results.map((r) => {
        if (r.error) return 'code ' + r.error
        if (j >= 0 && r.rejected?.[j])
          return str(decode(Buffer.from(r.rejected[j], 'hex'), options)).slice(0, 960)
        return JSON.stringify(r.ids ?? r).slice(0, 290)
      }),
    )
  }
}
async function matches(schema, aggregate = false, collation) {
  await compare((aggregate ? 'aggregate ' : 'find ') + str(schema), async (db, cast) => {
    const c = db.collection('source')
    const filter = cast({ $jsonSchema: schema })
    const opts = collation ? { collation } : {}
    const rows = await (
      aggregate
        ? c.aggregate([{ $match: filter }, { $sort: { _id: 1 } }], opts)
        : c.find(filter, opts).sort({ _id: 1 })
    ).toArray()
    return { ids: rows.map((r) => Number(r._id)), count: docs.length }
  })
}
async function validate(validator, documents = docs, opts = {}) {
  const name = 'test' + ++seq
  await compare('validate ' + str(validator), async (db, cast) => {
    const target = await db.createCollection(name, cast({ validator, ...opts }))
    const rejected = []
    if (db === embedded) {
      try {
        await target.insertMany(cast(documents), { ordered: false })
      } catch (e) {
        if (!e.writeErrors) throw e
        for (const err of e.writeErrors)
          rejected.push(
            bytes(db, { index: err.index, code: err.code, errInfo: err.details.errInfo }),
          )
      }
    } else {
      const response = await db.command({ insert: name, documents, ordered: false }, options)
      for (const err of response.writeErrors ?? [])
        rejected.push(bytes(db, { index: err.index, code: err.code, errInfo: err.errInfo }))
    }
    const ids = (await target.find({}).sort({ _id: 1 }).toArray()).map((r) => Number(r._id))
    assert.equal(ids.length + rejected.length, documents.length)
    return { ids, rejected, count: documents.length }
  })
}
const objectSpec = {
  title: 'Contact',
  description: 'A person',
  bsonType: 'object',
  properties: {
    a: {
      title: 'Age',
      description: 'yrs',
      bsonType: 'int',
      minimum: 5,
      exclusiveMinimum: true,
      maximum: 10,
      multipleOf: 2,
      enum: [5, 8, 10],
    },
    b: { type: 'string', minLength: 4, maxLength: 8, pattern: '^A' },
  },
  required: ['z', 'b', 'a', 'u'],
  additionalProperties: false,
  minProperties: 4,
  maxProperties: 5,
}
const nested = [
  {},
  { type: 'boolean' },
  { type: ['string', 'null'] },
  { bsonType: ['int', 'long'] },
  { bsonType: 'number' },
  { type: 'string', pattern: '(?i)^a', minLength: 2, maxLength: 4 },
  { minLength: 3, maxLength: 1, pattern: 'Z' },
  { multipleOf: 0.1 },
  { multipleOf: D('0.1') },
  { multipleOf: 3 },
  { multipleOf: D('1E-6176') },
  { minimum: L('9007199254740993') },
  { maximum: L('9007199254740992') },
  { minimum: 0, exclusiveMinimum: true, maximum: 5, exclusiveMaximum: true },
  { minimum: 3, maximum: 1, exclusiveMinimum: false, exclusiveMaximum: true, multipleOf: 2 },
  { minimum: D('0.3') },
  { maximum: D('0.1') },
  { minimum: NaN },
  { maximum: Infinity },
  { enum: [pair, [pair], null, 'a', 3, D('0.3')] },
  { enum: [NaN, 0.1] },
  { uniqueItems: true },
  {
    items: { title: 'Number', type: 'number', minimum: 2 },
    uniqueItems: true,
    minItems: 2,
    maxItems: 4,
  },
  {
    items: [
      { title: 'Name', type: 'string' },
      { minimum: 1, bsonType: 'int' },
    ],
    additionalItems: false,
  },
  { items: [{}, {}], additionalItems: { title: 'Extra', type: 'string' } },
  { items: [], additionalItems: false },
  { additionalItems: false },
  { items: { type: 'number' }, additionalItems: false },
  objectSpec,
  {
    properties: { a: { type: 'string' }, b: { minimum: 2 } },
    required: ['a', 'b'],
    dependencies: {
      a: ['d', 'c', 'b'],
      b: { required: ['e'] },
      t: { properties: { a: { minimum: 9 } } },
    },
  },
  {
    patternProperties: { '^a': { type: 'number' }, x$: { type: 'string' } },
    additionalProperties: { type: 'boolean' },
  },
  {
    patternProperties: { '^a': { title: 't', type: 'string' }, '.': { type: 'boolean' } },
    additionalProperties: false,
  },
  { properties: { 'a.b': { type: 'boolean' } }, required: ['a.b'] },
  { properties: JSON.parse('{"__proto__":{"type":"string"},"constructor":{"type":"boolean"}}') },
  {
    allOf: [{ type: 'string', title: 's' }, { minimum: 20 }],
    anyOf: [{ type: 'object' }, { enum: [3] }],
    oneOf: [{ minimum: 1 }, { maximum: 5 }],
    not: { type: 'number' },
  },
  { oneOf: [{ type: 'array' }, { type: 'boolean' }] },
  { type: 'object', not: { required: ['c'] } },
]
try {
  for (const db of dbs)
    await db.collection('source').insertMany(db === embedded ? local(docs) : docs)
  for (const x of nested) {
    const schema = { properties: { x } }
    await matches(schema)
    await matches(schema, true, { locale: 'en', strength: 1 })
    await validate({ $jsonSchema: schema })
  }
  for (const type of [
    'array',
    'number',
    'decimal',
    'bool',
    'int',
    'long',
    'double',
    'string',
    'date',
    'objectId',
    'binData',
    'regex',
    'timestamp',
    'null',
    'minKey',
    'maxKey',
    'object',
    'symbol',
    'undefined',
    'javascript',
    'javascriptWithScope',
    'dbPointer',
  ]) {
    await matches({ properties: { x: { bsonType: type } } })
  }
  for (const s of [
    { type: 'array' },
    { title: 'Records', type: 'number' },
    objectSpec,
    { enum: [{ x: 0, _id: 4 }] },
    { not: { type: 'object' } },
    { anyOf: [{ type: 'string' }, { type: 'number' }] },
    { oneOf: [{ required: ['x'] }, { required: ['_id'] }] },
    {
      properties: { x: { minimum: 1 } },
      additionalProperties: false,
      required: ['x', 'z'],
      dependencies: { x: ['b', 'a'] },
    },
  ])
    await validate({ $jsonSchema: s }, docs.slice(0, 9))
  const bad = [null, false, 0, -1, 1.5, 'x', [], {}, [1], ['x', 'x']]
  for (const keyword of [
    'bsonType',
    'type',
    'required',
    'items',
    'additionalItems',
    'additionalProperties',
    'properties',
    'patternProperties',
    'dependencies',
    'enum',
    'allOf',
    'anyOf',
    'oneOf',
    'not',
    'title',
    'description',
    'minimum',
    'maximum',
    'exclusiveMinimum',
    'exclusiveMaximum',
    'minLength',
    'maxLength',
    'minProperties',
    'maxProperties',
    'minItems',
    'maxItems',
    'multipleOf',
    'uniqueItems',
    'pattern',
  ]) {
    for (const v of bad) await matches({ [keyword]: v })
  }
  const invalid = [
    null,
    false,
    [],
    3,
    { type: 'string', bsonType: 'int' },
    { type: 'integer' },
    { type: 'int' },
    { type: 'bool' },
    { bsonType: 'boolean' },
    { type: ['string', 'string'] },
    { extra: 1 },
    { format: 'x' },
    { $ref: 'x' },
    { patternProperties: { '[': {} } },
    { properties: { x: { pattern: '[' } } },
    { properties: { x: false } },
    { dependencies: { x: [] } },
    { dependencies: { x: ['k', 'k'] } },
    { dependencies: { x: [1] } },
    { dependencies: { x: true } },
    { enum: [1, Long.ONE] },
    { enum: [pair, reversed] },
    { minItems: Long.MAX_VALUE },
    { minItems: D('3.30') },
    { minimum: 0, exclusiveMinimum: 1 },
    { properties: { x: { multipleOf: Infinity } } },
    { properties: { x: { multipleOf: NaN } } },
  ]
  for (const s of invalid) {
    await matches(s)
    await validate({ $jsonSchema: s }, docs.slice(0, 2))
  }
  const paths = [
    [0, 12],
    [0, 2],
    [-1, 12],
    ['a', 0],
    [true, 'z'],
    ['z', 2],
    [3, false],
    [11, D('2')],
    ['a', 'Z'],
    [null, null],
    [2, 1],
    [],
    [-1, -2],
    ['x', true],
  ]
  for (const sub of [
    { bsonType: 'int', minimum: 1, maximum: 5 },
    { minimum: 1, maximum: 5 },
    { type: 'string', minLength: 2, pattern: 'Z' },
    { bsonType: 'int', minimum: 1 },
    { allOf: [{ minimum: 1 }, { maximum: 5 }] },
    { not: { bsonType: 'int' } },
    { enum: [1] },
    { bsonType: 'int', enum: [D('2')] },
  ]) {
    await validate(
      { $jsonSchema: { properties: { 'x.b': sub } } },
      paths.map((xs, _id) => ({ _id, x: xs.map((b) => ({ b })) })),
    )
  }
  let deepSchema = { type: 'string' },
    deep = 3
  for (let i = 1; i <= 49; i++) {
    deepSchema = { properties: { x: deepSchema } }
    deep = { x: deep }
    if (i >= 45) await validate({ $jsonSchema: deepSchema }, [{ _id: 1, ...deep }])
  }
  await validate({ $jsonSchema: { properties: { x: { maxLength: 1 } } } }, [
    { _id: 1, x: 'x'.repeat(13 * 1024 * 1024) },
  ])
  const mixed = [
    {},
    { x: 2 },
    { x: 'abc' },
    { x: [1, 2, 3] },
    { x: [] },
    { x: null },
    { x: [false, null, 'str'] },
    { x: Array.from({ length: 20 }, (_, i) => i) },
  ].map((d, _id) => ({ _id, ...d }))
  for (const validator of [
    { x: { $gte: 3 } },
    { x: { $lte: 3, $type: 'string' } },
    { x: { $exists: true } },
    { x: { $exists: false } },
    { x: { $regex: 'a', $options: 'i' } },
    { x: { $size: 2 } },
    { x: { $elemMatch: { y: 1 } } },
    { x: { $all: [1, 2] } },
    { x: { $ne: 2 } },
    { x: { $nin: [1, 2] } },
    { x: { $in: ['a'] } },
    { x: { $not: { $gt: 1 } } },
    { $nor: [{ x: 2 }, { x: 'a' }] },
    { $or: [{ x: 1 }, { y: 2 }] },
    { $expr: { $gt: ['$x', 2] } },
    { $jsonSchema: { properties: { x: { type: 'string', minLength: 5 } } }, a: { $gt: 5 } },
    { $and: [{ $jsonSchema: { required: ['a'] } }, { x: { $type: 'int', $lte: 5 } }] },
    { $expr: { $rand: {} } },
    { $sampleRate: 0.5 },
  ])
    await validate(validator, mixed)
  for (const opts of [
    { validationLevel: 'off' },
    { validationLevel: 'moderate' },
    { validationAction: 'warn' },
    { validationLevel: 'bad' },
    { validationAction: 1 },
  ])
    await validate({ $jsonSchema: { required: ['n'] } }, mixed, opts)
  for (const validator of [
    { $sampleRate: 0 },
    { $sampleRate: 1 },
    { $sampleRate: -1 },
    { $sampleRate: Long.ONE },
    { $sampleRate: D('0.4') },
    { x: { $near: [1, 2] } },
    { x: { $nearSphere: [1, 2] } },
  ])
    await validate(validator, mixed)
  await compare('validator changes and write results', async (db, cast) => {
    const name = 'lifecycle'
    const c = await db.createCollection(name)
    const metadata = [],
      outcomes = []
    const rules = {
      validator: {
        $jsonSchema: { required: ['n'], properties: { n: { bsonType: 'int', minimum: 1 } } },
      },
    }
    const change = async (opts) => {
      try {
        if (db === embedded) await db.modifyCollection(name, cast(opts))
        else await db.command({ collMod: name, ...opts })
        outcomes.push('ok')
      } catch (e) {
        outcomes.push(Number(e.code))
      }
      const info =
        db === embedded
          ? (await db.listCollections().toArray()).find((t) => t.name === name)
          : await db.listCollections({ name }).next()
      metadata.push(bytes(db, info.options))
    }
    const write = async (fn) => {
      try {
        await fn()
        outcomes.push('ok')
      } catch (e) {
        if (!Number.isInteger(Number(e.code))) throw e
        outcomes.push(Number(e.code))
      }
    }
    await c.insertOne({ _id: 1, n: -1 })
    await change(rules)
    await write(() => c.insertOne({ _id: 2, n: 0 }))
    await change({ validationLevel: 'moderate' })
    await write(() => c.updateOne({ _id: 1 }, { $set: { n: 0 } }))
    await write(() => c.updateOne({ _id: 1 }, { $set: { n: 3 } }))
    await write(() => c.updateOne({ _id: 1 }, { $set: { n: 0 } }))
    await change({ validator: null })
    await change({ validator: { $jsonSchema: { required: [] } } })
    await write(() => c.insertOne({ _id: 3, n: 0 }))
    await write(() => c.insertOne({ _id: 4, n: 0 }, { bypassDocumentValidation: true }))
    await change({ validationAction: 'warn' })
    await write(() => c.insertOne({ _id: 5, n: 0 }))
    await change({ validationAction: 'error', validationLevel: 'strict' })
    await write(() => c.updateOne({ _id: 4 }, { $set: { n: -1 } }))
    await change({ validator: {} })
    await write(() => c.insertOne({ _id: 6, n: 0 }))
    const rows = (await c.find({}).sort({ _id: 1 }).toArray()).map((d) => bytes(db, d))
    return { metadata, outcomes, rows }
  })
  console.log({ passed, failed, errors, decisions, diagnostics })
  if (failed) process.exitCode = 1
} finally {
  await driver.close()
  await server.close()
  await embedded.close()
  await close()
}
