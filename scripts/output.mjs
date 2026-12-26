import assert from 'node:assert/strict'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { isDeepStrictEqual } from 'node:util'
import { MongoClient } from 'mongodb'
import { serialize as encode, Long, Double, Decimal128, Binary, ObjectId } from 'bson'
import {
  EmbeddedClient,
  MongoDB,
  calculateObjectSize,
  serialize,
  deserialize,
} from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'

const { client, close } = await reference()
const embedded = new EmbeddedClient()
const server = await startServer()
const driver = new MongoClient(server.uri, { promoteLongs: false })
const clients = [client, embedded, driver]
const base = [{ _id: 2, k: 'B', old: 7, n: 1 }]
const input = [
  { _id: 1, k: 'A', n: 11 },
  { _id: 2, k: 'B', n: 22 },
  { _id: 3, k: 'C', n: 33 },
]
const merge = (options = {}) => ({ $merge: { into: 'sink', ...options } })
const collation = { locale: 'en', strength: 2 }
const cast = (v) =>
  deserialize(encode({ v }), { promoteLongs: false, preserveDoubles: 'integral', bsonRegExp: true })
    .v
let passed = 0,
  failed = 0,
  errors = 0
async function compare(
  stage,
  rows = input,
  {
    initial = base,
    options = {},
    index,
    create,
    dbName = 'output',
    name = 'sink',
    after = [],
    before = [],
    projection,
    self = false,
  } = {},
) {
  const results = await Promise.all(
    clients.map(async (connection) => {
      const local = connection === embedded
      const db = connection.db('output')
      const dest = connection.db(dbName)
      const c = dest.collection(name)
      const convert = local ? cast : (x) => x
      if (index || create || initial === null || name !== 'sink') {
        await dest.dropCollection(name).catch((e) => {
          if (e.code !== 26) throw e
        })
        if (create) await dest.createCollection(name, convert(create))
        if (index) await c.createIndex(index[0], convert(index[1] ?? { unique: true }))
      } else await c.deleteMany({})
      if (initial?.length) await c.insertMany(convert(initial.map((row) => ({ ...row }))))
      let code = 0
      const stages = self
        ? [...rows, stage, ...after]
        : [{ $documents: rows }, ...before, stage, ...after]
      try {
        const result = await (self ? c : db).aggregate(convert(stages), convert(options)).toArray()
        if (result.length) throw Error('Writer returned documents')
      } catch (e) {
        code = Number(e.code)
        if (!Number.isInteger(code)) throw e
      }
      const docs = await c
        .find({}, { promoteValues: false, bsonRegExp: true, projection })
        .sort({ _id: 1 })
        .toArray()
      const exists = (await dest.listCollections().toArray()).some((info) => info.name === name)
      const bytes = docs.map((d) => Buffer.from(local ? serialize(d) : encode(d)).toString('hex'))
      if (index || create || name !== 'sink')
        await dest.dropCollection(name).catch((e) => {
          if (e.code !== 26) throw e
        })
      return { code, exists, bytes }
    }),
  )
  if (results[0].code) errors++
  if (results.slice(1).every((r) => isDeepStrictEqual(r, results[0]))) passed++
  else if (++failed <= 25)
    console.error(
      JSON.stringify({ stage, rows, options, results }, (_, v) =>
        typeof v === 'string' && v.length > 150 ? v.slice(0, 150) + '…' : v,
      ).slice(0, 1250),
    )
}

// Keep the command small while producing exact BSON sizes in the pipeline.
const limit = 2 ** 24
const chunk = 'x'.repeat(2 ** 20 - 2048)
const pieces = Array(8).fill('$p')
function sized(delta, generated = false) {
  const doc = generated ? { k: 1 } : { _id: 1, k: 1 }
  const padding =
    limit + delta - encode({ ...doc, payload: '', other: '' }).length - 16 * chunk.length
  return {
    rows: [{ ...doc, p: chunk }],
    before: [
      {
        $project: {
          k: 1,
          payload: { $concat: [...pieces, 'y'.repeat(padding)] },
          other: { $concat: pieces },
        },
      },
    ],
    projection: { _id: generated ? 0 : 1, payload: 0, other: 0 },
  }
}

async function largeWrites() {
  const out = { $out: 'sink' }
  for (const [stage, maxDelta] of [
    [out, 16384],
    [merge({ whenMatched: 'fail' }), 16384],
    [merge(), 16314],
    [merge({ whenMatched: 'replace' }), 16325],
    [merge({ whenMatched: 'keepExisting' }), 16306],
    [merge({ whenMatched: [] }), 16307],
    [merge({ whenMatched: [{ $set: { n: 1 } }] }), 16281],
  ]) {
    for (const delta of [0, 1, maxDelta, maxDelta + 1]) {
      const { rows, before, projection } = sized(delta)
      await compare(stage, rows, { before, projection, initial: [{ _id: 2, k: 2 }] })
    }
    const { rows, before, projection } = sized(1)
    await compare(stage, rows, { before, projection, initial: [{ _id: 1, k: 2 }] })
  }
  // Updates that discard unmatched rows omit the upsert-supplied flag.
  for (const [whenMatched, maxDelta] of [
    ['merge', 16331],
    ['replace', 16342],
    [[], 16324],
    [[{ $set: { x: 1 } }], 16298],
  ]) {
    for (const delta of [maxDelta, maxDelta + 1]) {
      const { rows, before, projection } = sized(delta)
      await compare(merge({ whenMatched, whenNotMatched: 'discard' }), rows, {
        before,
        projection,
        initial: [],
      })
    }
  }
  for (const stage of [out, merge(), merge({ on: 'k' })]) {
    for (const delta of [-17, -16, 0, 1]) {
      const { rows, before, projection } = sized(delta, true)
      await compare(stage, rows, { before, projection, initial: [], index: [{ k: 1 }] })
    }
  }
  for (const v of [
    { $replaceAll: { input: 'a'.repeat(16), find: 'a', replacement: '$p' } },
    { $replaceAll: { input: 'a'.repeat(15), find: '', replacement: '$p' } },
    { $concat: [...pieces, ...pieces, '$p', null] },
    { $concat: [...pieces, ...pieces, '$p', 1] },
  ]) {
    const before = [{ $project: { n: { $strLenBytes: v } } }]
    await compare(merge(), [{ _id: 1, p: 'x'.repeat(2 ** 20) }], { before })
  }
  for (const chars of ['x', 'é', '🚀']) {
    const piece = chars.repeat(2 ** 20 / Buffer.byteLength(chars) - 1)
    for (const delta of [-1, 0]) {
      const padding = 'x'.repeat(16 * Buffer.byteLength(chars) + delta)
      const before = [
        { $set: { v: { $concat: [...pieces, ...pieces, padding] } } },
        { $project: { n: { $strLenBytes: '$v' } } },
      ]
      await compare(merge(), [{ _id: 1, p: piece }], { before })
    }
  }
}

async function reopenLargeInsert() {
  const dir = await mkdtemp(join(tmpdir(), 'mdb-size-'))
  const file = join(dir, 'data')
  let db
  try {
    db = await MongoDB.open({ path: file, changeHistory: { maxEvents: 1 } })
    const { rows, before } = sized(0, true)
    await db.aggregate([{ $documents: rows }, ...before, { $out: 'max' }]).toArray()
    await db.close()
    db = await MongoDB.open(file)
    const max = db.collection('max')
    const row = await max.findOne()
    assert.equal(calculateObjectSize(row), limit + 17)
    assert.equal(row.k, 1)
    assert.equal(await max.countDocuments({ _id: row._id }), 1)
    await assert.rejects(max.insertOne(row), { code: 2 })
    await assert.rejects(max.updateOne({ _id: row._id }, { $set: { k: 2 } }), { code: 17419 })
    await assert.rejects(max.replaceOne({ _id: row._id }, row), { code: 17419 })
    const inserted = { ...row, _id: 2, more: 'exceeds the limit' }
    await assert.rejects(max.replaceOne({ _id: 2 }, inserted, { upsert: true }), { code: 17420 })
    await max.updateOne({ _id: row._id }, { $unset: { other: 1 } })
    assert.equal((await max.findOne()).other, undefined)
    console.log('Generated ObjectId and maximum-sized document survived reopen')
  } finally {
    await db?.close()
    await rm(dir, { recursive: true, force: true })
  }
}

try {
  for (const matched of [
    'merge',
    'keepExisting',
    'replace',
    'fail',
    [],
    [{ $set: { n: { $add: ['$n', '$$new.n'] } } }],
    [{ $replaceWith: '$$new' }],
  ]) {
    for (const unmatched of ['insert', 'discard', 'fail']) {
      const stage = merge({ whenMatched: matched, whenNotMatched: unmatched })
      for (const rows of [input, [], [input[0], input[0], input[2]], [input[1], input[1]]])
        await compare(stage, rows)
    }
  }
  for (const value of [
    null,
    true,
    5,
    [],
    {},
    '',
    'sink',
    '..',
    'system.foo',
    { db: 'output', coll: 'sink' },
    { coll: 'sink' },
    { db: 'output' },
    { db: 'output', coll: 1 },
    { db: 'output', coll: 'sink', other: 1 },
  ]) {
    await compare({ $merge: value }, [])
    await compare({ $out: value }, [])
    await compare(merge({ into: value }), [])
  }
  for (const key of ['on', 'whenMatched', 'whenNotMatched', 'let', 'unexpected'])
    for (const value of [
      null,
      false,
      5,
      {},
      [],
      '',
      'k',
      '_id',
      ['k', 1],
      ['k', 'k'],
      ['a..b'],
      ['$k'],
    ])
      await compare(merge({ [key]: value }), [])
  for (const stage of [merge(), { $out: 'sink' }]) {
    await compare(stage, [], { after: [{ $project: { n: 1 } }] })
    await compare({ ...stage, extra: 1 }, [])
    await compare(stage, [], { initial: null })
    await compare(stage, [{ $set: { n: { $add: ['$n', 1] } } }], { self: true, initial: input })
    await compare(stage, [input[0], input[1], { _id: 3, k: 'B' }, input[2]], { index: [{ k: 1 }] })
    await compare(stage, [input[0], { _id: 2, n: 0 }, input[2]], {
      create: { validator: { n: { $gt: 0 } } },
    })
    await compare(stage, [input[0], { _id: 2, n: 0 }, input[2]], {
      create: { validator: { n: { $gt: 0 } } },
      options: { bypassDocumentValidation: true },
    })
    await compare(stage, input, { create: { viewOn: 'source', pipeline: [] }, initial: [] })
    await compare(stage, [], { create: { viewOn: 'source', pipeline: [] }, initial: [] })
    await compare(stage, [
      {
        _id: 1,
        x: Long.MAX_VALUE,
        a: Decimal128.fromString('23.00'),
        b: new Double(4),
        y: new Binary(Uint8Array.of(3)),
        o: new ObjectId(),
      },
    ])
  }
  for (const step of [
    null,
    1,
    {},
    { $bad: 1 },
    { $set: 1 },
    { $match: {} },
    { $merge: 'other' },
    { $sort: { k: 1 } },
    { $unset: '_id' },
    { $replaceWith: null },
    { $set: { x: '$$bad' } },
    { $set: { x: { $divide: [1, 0] } } },
    { $set: { _id: 9 } },
  ]) {
    for (const rows of [[], input, [input[0]]]) await compare(merge({ whenMatched: [step] }), rows)
  }
  for (const bindings of [
    undefined,
    {},
    null,
    { new: '$$ROOT' },
    { new: '$$CURRENT' },
    { Bad: 1 },
    { p: '$n' },
    { p: '$missing' },
    { p: '$$unknown' },
    { p: { $divide: [10, { $subtract: ['$n', 22] }] } },
    { p: { $add: ['$n', '$$outer'] } },
  ]) {
    for (const v of ['$$p', '$$new.n', '$$outer'])
      for (const unmatched of ['discard', 'insert', 'fail']) {
        const opts = { whenMatched: [{ $set: { v } }], whenNotMatched: unmatched }
        if (bindings !== undefined) opts.let = bindings
        await compare(merge(opts), input, { options: { let: { outer: 8 } } })
      }
  }
  for (const on of ['k', 'a.b', '_id']) {
    const index = on === '_id' ? undefined : [{ [on]: 1 }]
    const make = (id, v) =>
      on === 'k' ? { _id: id, k: v } : on === 'a.b' ? { _id: id, a: { b: v } } : { _id: v }
    for (const v of [null, [], ['B'], 0, false, '', 'B', { y: 2 }])
      await compare(merge({ on }), [make(1, 'A'), make(2, v), make(3, 'C')], {
        index,
        initial: [make(2, 'B')],
      })
    if (index)
      await compare(merge({ on }), [make(1, 'A'), { _id: 2 }, make(3, 'C')], {
        index,
        initial: [make(2, 'B')],
      })
  }
  for (const mode of [
    'merge',
    'replace',
    'keepExisting',
    'fail',
    [],
    [{ $set: { old: '$$new.n' } }],
  ]) {
    const stage = merge({ on: 'k', whenMatched: mode })
    for (const rows of [
      [{ k: 'B', n: 2 }],
      [{ _id: 3, k: 'B', n: 3 }],
      [
        { _id: 1, k: 'B', n: 2 },
        { _id: 2, k: 'C' },
      ],
      [{ _id: 1, k: 'C', 'a.b': 1, z: 2 }],
    ])
      await compare(stage, rows, { index: [{ k: 1 }] })
  }
  for (const idx of [
    {},
    { unique: true },
    { unique: true, sparse: true },
    { unique: true, hidden: true },
    { unique: true, partialFilterExpression: { k: { $exists: true } } },
    { unique: true, collation },
  ]) {
    for (const opts of [{}, { collation }])
      await compare(merge({ on: 'k' }), input, { index: [{ k: -1 }, idx], options: opts })
  }
  for (const stage of [merge(), merge({ on: '_id' }), merge({ whenMatched: 'keepExisting' })]) {
    for (const create of [{}, { collation }])
      for (const options of [{}, { collation }])
        await compare(stage, [{ _id: 'A', v: 1 }], { create, options, initial: [{ _id: 'a' }] })
  }
  for (const db of ['output', 'other']) {
    const into = { db, coll: 'cross' }
    for (const stage of [merge({ into }), { $out: into }])
      await compare(stage, input, { dbName: db, name: 'cross' })
  }
  for (const whenNotMatched of ['discard', 'fail', 'insert'])
    await compare(merge({ whenNotMatched }), input, { initial: null })
  await compare(merge({ on: ['k', 'n'] }), [input[1]], {
    index: [{ n: 1, k: -1 }],
    initial: [{ ...input[1], old: true }],
  })
  // Maximum combined ASCII payloads measured with this document shape on 8.0.12.
  // The last document fails during preparation. One extra byte on the second
  // document dispatches the first write before that failure.
  for (const [stage, available] of [
    [merge(), 16777124],
    [merge({ whenMatched: 'replace' }), 16777146],
    [merge({ whenMatched: 'fail' }), 16777146],
    [merge({ whenMatched: 'keepExisting' }), 16777108],
    [merge({ whenMatched: [] }), 16777112],
    [
      merge({
        whenMatched: [{ $set: { v: '$$new.n' } }, { $unset: 'obsolete' }],
        let: { x: '$n' },
      }),
      16776956,
    ],
    [{ $out: 'sink' }, 16777145],
  ]) {
    const out = !!stage.$out
    const half = Math.floor(available / 2)
    for (const offset of [0, 1]) {
      const docs = [
        { _id: out ? [] : 1, n: 1, suffix: '' },
        { _id: 2, n: 1, suffix: 'y'.repeat(available - 2 * half + offset) },
        { _id: out ? 3 : null, n: 0, suffix: '' },
      ]
      const before = [
        {
          $project: {
            n: 1,
            payload: {
              $cond: [
                { $eq: ['$n', 0] },
                out ? { $divide: [1, '$n'] } : '',
                { $concat: ['x'.repeat(half), '$suffix'] },
              ],
            },
          },
        },
      ]
      await compare(stage, docs, { before, initial: [], projection: { payload: 0 } })
    }
  }
  // The next key is prepared before dispatching a full 100,000-row batch.
  for (const count of [100001, 100002]) {
    const before = [
      { $unwind: '$i' },
      { $project: { _id: { $cond: [{ $eq: ['$i', count - 1] }, null, 1] } } },
    ]
    await compare(merge({ whenMatched: 'keepExisting' }), [{ i: { $range: [0, count] } }], {
      initial: [],
      before,
    })
  }
  // Three rows fit per write batch. The seventh row fails during preparation,
  // before the second batch can flush. A write error ends the first batch.
  for (const issue of ['key', 'upstream', 'write', 'let']) {
    const docs = Array.from({ length: 7 }, (_, i) => ({ _id: i + 1, n: i === 6 ? 0 : 1 }))
    if (issue === 'key') docs[6]._id = null
    const divide = { $divide: [1, '$n'] }
    const stage = merge(
      issue === 'write'
        ? { whenMatched: 'fail' }
        : issue === 'let'
          ? { let: { v: divide }, whenMatched: [] }
          : {},
    )
    const before = [
      {
        $set: { payload: { $literal: 'x'.repeat(5100000) }, v: issue === 'upstream' ? divide : 1 },
      },
    ]
    await compare(stage, docs, {
      before,
      initial: issue === 'write' ? [{ _id: 2 }] : [],
      projection: { payload: 0 },
    })
  }
  await largeWrites()
  await reopenLargeInsert()
  console.log({ passed, failed, errors })
  if (failed) process.exitCode = 1
} finally {
  await driver.close()
  await server.close()
  await embedded.close()
  await close()
}
