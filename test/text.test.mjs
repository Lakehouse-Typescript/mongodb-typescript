import assert from 'node:assert/strict'
import { test } from 'node:test'
import { MongoClient } from 'mongodb'
import { Double, MongoDB } from '../dist/index.js'
import { startServer } from '../dist/server.js'

const score = { $meta: 'textScore' }
const search = ($search, opts = {}) => ({ $text: { $search, ...opts } })
const ranking = { score, _id: 1 }
const ids = async (cursor) => (await cursor.toArray()).map((row) => row._id)
const matching = (c, phrase, opts) => ids(c.find(search(phrase, opts)).sort({ _id: 1 }))
function memory(t) {
  const db = MongoDB.memory({ ttlMonitorIntervalMS: 0 })
  t.after(() => db.close())
  return db
}

test('weighted text search combines distinct terms, repeated tokens and independent array elements', async (t) => {
  const c = memory(t).collection('articles')
  await c.createIndex({ title: 'text', body: 'text' }, { weights: { title: 4 } })
  await c.insertMany([
    { _id: 1, title: 'fox', body: 'dog fox' },
    { _id: 2, title: 'the fox fox', body: ['dog', 'fox'] },
    { _id: 3, title: 'foxes', body: 'fox fox fox' },
    { _id: 4, title: 'the', body: ['and', 'or'] },
    { _id: 5 },
  ])
  const ranked = await c.find(search('fox fox')).sort(ranking).project({ _id: 1, score }).toArray()
  assert.deepEqual(
    ranked.map((r) => r._id),
    [2, 3, 1],
  )
  assert.deepEqual(
    ranked.map((r) => Number(r.score)),
    [7.1, 5.75, 5.15],
  )
  assert.equal(await c.countDocuments(search('the')), 0)
  assert.deepEqual(await matching(c, 'fox -dog'), [3])
  const page = await c
    .find(search('fox dog'))
    .sort(ranking)
    .skip(1)
    .limit(1)
    .project({ _id: 1, score, key: { $meta: 'sortKey' } })
    .next()
  assert.equal(page._id, 1)
  assert.deepEqual(page.key, [page.score, 1])
  const stats = await c.validate()
  assert(stats.valid)
  assert.equal(stats.keysPerIndex.title_text_body_text, 5)
})

test('quoted phrases keep punctuation and spacing while stemming and language overrides control the candidates', async (t) => {
  const c = memory(t).collection('copy')
  await c.createIndex({ a: 'text' }, { language_override: 'lang' })
  await c.insertMany(
    [
      'red fox',
      'red foxes',
      'RED FOX',
      'red-fox',
      'red  fox',
      'red fox and dog',
      'Café',
      'cafe',
      'running',
      'run',
    ].map((a, _id) => ({ _id, a })),
  )
  await c.insertOne({ _id: 10, a: 'running', lang: 'none' })
  assert.deepEqual(await matching(c, '"red fox" -dog'), [0, 1, 2])
  assert.deepEqual(await matching(c, '"red fox" -dog', { $caseSensitive: true }), [0, 1])
  assert.deepEqual(await matching(c, 'fox -"red fox"'), [3, 4])
  assert.deepEqual(await matching(c, 'cafe'), [6, 7])
  assert.deepEqual(await matching(c, 'cafe', { $diacriticSensitive: true }), [7])
  assert.deepEqual(await matching(c, 'run'), [8, 9])
  assert.deepEqual(await matching(c, 'running', { $language: 'none' }), [10])
  assert.deepEqual(await matching(c, '-fox'), [])
})

test('text index field traversal distinguishes explicit paths, nested overrides and wildcard strings', async (t) => {
  const db = memory(t)
  for (const [name, key] of [
    ['specific', { 'items.text': 'text' }],
    ['all', { '$**': 'text' }],
  ]) {
    const c = db.collection(name)
    await c.createIndex(key)
    await c.insertMany([
      { _id: 1, items: [{ text: 'running' }, { text: ['dogs', 'cat'] }] },
      { _id: 2, items: [{ text: 'running', language: 'none' }] },
      { _id: 3, note: { a: [['run']] } },
      { _id: 4, items: { text: 'the', language: 'none' } },
    ])
    assert.deepEqual(await matching(c, 'run'), name === 'all' ? [1, 3] : [1])
    assert.deepEqual(await matching(c, 'dog'), [1])
    assert.deepEqual(await matching(c, 'the', { $language: 'none' }), [4])
    await assert.rejects(c.insertOne({ items: { text: 'run', language: 'unknown' } }), {
      code: 17262,
    })
    assert.equal(await c.countDocuments(), 4)
    assert((await c.validate()).valid)
  }
})

test('compound prefix bounds restrict term reads, explain avoids usage and hidden indexes stay current', async (t) => {
  const db = memory(t),
    c = db.collection('events')
  await c.insertMany(
    Array.from({ length: 900 }, (_, i) => ({
      _id: i,
      tenant: i % 10,
      body: i % 9 === 0 ? 'rare signal' : 'noise',
      live: i % 2 === 0,
    })),
  )
  await c.createIndex(
    { tenant: -1, body: 'text' },
    { name: 'byTenant', partialFilterExpression: { live: true } },
  )
  const filter = { tenant: 2, live: true, ...search('signals') }
  const stats = async () =>
    Number(
      (await c.aggregate([{ $indexStats: {} }, { $match: { name: 'byTenant' } }]).next()).accesses
        .ops,
    )
  const plan = await c.find(filter).explain('executionStats')
  assert.equal(plan.stage, 'TEXT_MATCH')
  assert.deepEqual(plan.indexPrefix, { tenant: 2 })
  assert.deepEqual(plan.parsedTextQuery.terms, ['signal'])
  assert.equal(plan.totalDocsExamined, 10)
  assert.equal(plan.totalKeysExamined, 10)
  assert.equal(await stats(), 0)
  assert.equal(await c.countDocuments(filter), 10)
  assert.equal(await stats(), 1)
  await assert.rejects(c.find({ live: true, ...search('rare') }).toArray(), { code: 291 })
  await assert.rejects(c.find({ tenant: 2, ...search('rare') }).toArray(), { code: 291 })
  await db.modifyCollection('events', { index: { name: 'byTenant', hidden: true } })
  await c.insertOne({ _id: 1000, tenant: 2, live: true, body: 'signal' })
  await assert.rejects(c.find(filter).toArray(), { code: 291 })
  await db.modifyCollection('events', { index: { name: 'byTenant', hidden: false } })
  assert.equal(await c.countDocuments(filter), 11)
  assert((await c.validate()).valid)
})

test('index build errors and failed writes preserve existing data and postings', async (t) => {
  const c = memory(t).collection('articles')
  await c.insertMany([
    { _id: 1, a: 'valid' },
    { _id: 2, a: 'hello', language: 4 },
  ])
  await assert.rejects(c.createIndex({ a: 'text' }), { code: 17261 })
  assert.equal((await c.indexes()).length, 1)
  await c.updateOne({ _id: 2 }, { $unset: { language: 1 } })
  await c.createIndex({ a: 'text' })
  await assert.rejects(c.updateOne({ _id: 1 }, { $set: { a: 'lost', language: 'missing' } }), {
    code: 17262,
  })
  assert.deepEqual(await matching(c, 'valid'), [1])
  assert.deepEqual(await matching(c, 'lost'), [])
  await assert.rejects(c.createIndex({ b: 'text' }), { code: 85 })
  await assert.rejects(c.find(search('hello')).hint('a_text').toArray(), { code: 2 })
  await assert.rejects(c.find({ $or: [search('hello'), { unknown: true }] }).toArray(), {
    code: 291,
  })
  assert.deepEqual(await ids(c.find({ $or: [search('hello'), { _id: 1 }] }).sort(ranking)), [2, 1])
  assert((await c.validate()).valid)
})

test('projected scores survive row-wise changes, fan-out and replacements while groups discard them', async (t) => {
  const c = memory(t).collection('posts')
  await c.createIndex({ body: 'text' })
  await c.insertMany([
    { _id: 1, body: 'running', tags: ['a', 'b'] },
    { _id: 2, body: 'run', tags: ['c'] },
  ])
  const match = { $match: search('run') }
  const results = await c
    .aggregate([
      match,
      { $unwind: '$tags' },
      { $set: { v: 1 } },
      { $replaceWith: { tag: '$tags' } },
      { $sort: { score, tag: 1 } },
      { $project: { score, tag: 1, kind: { $type: score } } },
    ])
    .toArray()
  assert.deepEqual(
    results.map((d) => d.tag),
    ['c', 'a', 'b'],
  )
  assert.deepEqual(
    results.map((d) => d.kind),
    ['double', 'double', 'double'],
  )
  assert(results[1].score instanceof Double)
  assert.deepEqual(
    await c
      .aggregate([
        match,
        { $group: { _id: null, sum: { $sum: score } } },
        { $project: { sum: 1, score } },
      ])
      .toArray(),
    [{ _id: null, sum: 2.1 }],
  )
  await assert.rejects(c.aggregate([{ $limit: 1 }, match]).toArray(), { code: 17313 })
  await assert.rejects(c.find().sort(ranking).toArray(), { code: 40218 })
})

test('text changes and index definitions survive transactions and reopening a saved snapshot', async (t) => {
  let image
  const storage = {
    async load() {
      return image
    },
    async save(data) {
      image = data
    },
  }
  const open = () => MongoDB.open({ storage, ttlMonitorIntervalMS: 0 })
  const db = await open(),
    c = db.collection('articles')
  await c.createIndex(
    { a: 'text', b: 'text' },
    { default_language: 'french', language_override: 'locale', weights: { b: 3 } },
  )
  await c.insertMany([
    { _id: 1, a: 'maisons' },
    { _id: 2, b: 'maison' },
  ])
  const specs = await c.indexes()
  for (const commit of [false, true]) {
    const tx = await db.beginTransaction(),
      changes = tx.db.collection('articles')
    await changes.updateOne({ _id: 1 }, { $set: { a: 'voiture' } })
    await changes.deleteOne({ _id: 2 })
    await changes.insertOne({ _id: 3, b: 'maisons' })
    assert.deepEqual(await matching(changes, 'maison'), [3])
    assert.deepEqual(await matching(c, 'maison'), [1, 2])
    if (commit) await tx.commit()
    else await tx.abort()
  }
  await db.close()
  const reopened = await open()
  t.after(() => reopened.close())
  const loaded = reopened.collection('articles')
  assert.deepEqual(await loaded.indexes(), specs)
  assert.deepEqual(await matching(loaded, 'maison'), [3])
  assert.deepEqual(await matching(loaded, 'voitures'), [1])
  assert((await loaded.validate()).valid)
})

test('official driver batches ranked hits, isolates lookup scores and returns the pre-update score', async (t) => {
  const db = memory(t),
    server = await startServer({ database: 'articles', db }),
    client = new MongoClient(server.uri)
  try {
    const c = client.db().collection('copy')
    await c.createIndex({ a: 'text' })
    await c.insertMany([
      { _id: 1, a: 'red red' },
      { _id: 2, a: 'blue red' },
      { _id: 3, a: 'red' },
    ])
    assert.deepEqual(await ids(c.find(search('red')).sort(ranking).batchSize(1)), [1, 3, 2])
    const grouped = await c
      .aggregate([
        { $match: search('red') },
        {
          $lookup: {
            from: 'copy',
            as: 'hits',
            pipeline: [{ $match: search('blue') }, { $project: { score } }],
          },
        },
        { $sort: ranking },
        { $project: { score, hits: 1 } },
      ])
      .toArray()
    assert.deepEqual(grouped[0], { _id: 1, score: 1.5, hits: [{ _id: 2, score: 0.75 }] })
    const change = await c.findOneAndUpdate(
      search('red'),
      { $set: { a: 'blue' } },
      { sort: ranking, projection: { _id: 1, score }, returnDocument: 'after' },
    )
    assert.deepEqual(change, { _id: 1, score: 1.5 })
    assert.deepEqual(await matching(c, 'red'), [2, 3])
    assert.equal(await c.countDocuments(search('blue')), 2)
    const plan = await c.find(search('blue')).explain('executionStats')
    assert.equal(plan.executionStats.totalDocsExamined, 2)
    assert.equal(plan.queryPlanner.winningPlan.stage, 'TEXT_MATCH')
  } finally {
    await client.close()
    await server.close()
  }
})

test('unordered pages stop after enough hits and score consumers see later term contributions', async (t) => {
  const c = memory(t).collection('paged')
  await c.insertMany(
    Array.from({ length: 180 }, (_, i) => ({ _id: i, a: i % 3 ? 'fox' : 'fox red' })),
  )
  await c.createIndex({ a: 'text' })
  const filter = search('fox red')
  const page = () => c.find(filter).skip(2).limit(2)
  const early = await page().explain('executionStats')
  assert.equal(early.totalDocsExamined, 4)
  assert.equal(early.totalKeysExamined, 4)
  const ranked = await page().project({ score }).explain('executionStats')
  assert.equal(ranked.totalDocsExamined, 180)
  assert.equal(ranked.totalKeysExamined, 240)
  const items = await c
    .aggregate([
      { $match: filter },
      { $limit: 180 },
      { $set: { s: score } },
      { $sort: { s: -1, _id: 1 } },
      { $limit: 1 },
    ])
    .toArray()
  assert.equal(items[0].s, 1.5)
  assert.equal(items[0]._id, 0)
})
