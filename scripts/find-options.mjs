import assert from 'node:assert/strict'
import { BSON, MongoClient, MinKey, MaxKey, Long } from 'mongodb'
import { MongoDB, serialize, deserialize } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'

const oracle = await reference()
const server = await startServer({ database: 'find_options' })
const client = new MongoClient(server.uri)
const local = MongoDB.memory()
const dbs = [oracle.client.db('find_options'), local, client.db()]
let checked = 0,
  failed = 0,
  errors = 0,
  covered = 0
const adapt = (db, doc) =>
  db === local
    ? deserialize(BSON.serialize(doc), { promoteLongs: false, preserveDoubles: 'integral' })
    : doc
const docs = [1, 2, 3, 4, 5, 6].map((x, i) => ({
  _id: 10 - i,
  g: i % 2,
  x,
  k: { z: 9 - i },
  arr: [x, 7 - x],
  p: 'abc' + x,
}))
async function setup(name, rows, keys) {
  for (const db of dbs) {
    const c = db.collection(name)
    await c.insertMany(adapt(db, { rows }).rows)
    for (const [name, key, opts] of keys) await c.createIndex(key, { name, ...opts })
  }
}
async function read(db, name, raw) {
  try {
    const { filter = {}, ...options } = adapt(db, raw)
    const cmd = { find: name, filter, ...options }
    const cursor = db === local ? db.collection(name).find(filter, options) : null
    const rows = cursor
      ? await cursor.toArray()
      : (await db.command(cmd, { promoteLongs: false })).cursor.firstBatch
    const e = cursor
      ? await cursor.explain('executionStats')
      : await db.command({ explain: cmd, verbosity: 'executionStats' })
    const stats = e.executionStats ?? e
    let p = e.queryPlanner?.winningPlan ?? e
    p = p.queryPlan ?? p
    const chain = []
    while (p.inputStage) {
      chain.push(p.stage)
      p = p.inputStage
    }
    const bytes = (db === local ? serialize : BSON.serialize)({ rows }, { ignoreUndefined: true })
    return {
      bytes: Buffer.from(bytes).toString('base64'),
      stage: p.stage,
      dir: p.direction,
      name: p.indexName,
      docs: Number(stats.totalDocsExamined),
      keys: Number(stats.totalKeysExamined),
      n: Number(stats.nReturned),
      ...(!cursor && { chain }),
    }
  } catch (e) {
    if (!Number.isInteger(e.code)) throw e
    return { code: e.code }
  }
}
async function query(name, raw) {
  const [ref, embedded, driver] = await Promise.all(dbs.map((db) => read(db, name, raw)))
  checked++
  if (ref.code) errors++
  if (ref.docs === 0 && ref.n) covered++
  try {
    const localExpected = { ...ref }
    delete localExpected.chain
    assert.deepEqual(embedded, localExpected)
    assert.deepEqual(driver, ref)
  } catch {
    const different = {}
    for (const k of new Set([
      ...Object.keys(ref),
      ...Object.keys(embedded),
      ...Object.keys(driver),
    ])) {
      const values = [ref[k], embedded[k], driver[k]]
      if (k === 'chain') values[1] = values[0]
      if (values.every((v) => JSON.stringify(v) === JSON.stringify(values[0]))) continue
      different[k] =
        k === 'bytes'
          ? values.map((v) => (v ? BSON.deserialize(Buffer.from(v, 'base64')).rows : undefined))
          : values
    }
    if (++failed <= 8 || process.env.FIND_DETAILS)
      console.log(JSON.stringify([name, raw, different]))
  }
}
async function limits() {
  const asc = { x: 1 },
    desc = { x: -1 },
    gx = { g: 1, x: -1 }
  await setup('items', docs, [
    ['x', asc],
    ['d', desc],
    ['gx', gx],
    ['k', { 'k.z': 1 }],
    ['arr', { arr: 1 }],
    ['h', { x: 'hashed' }],
    ['wc', { 'k.$**': 1 }],
    ['p', { p: 1 }, { collation: { locale: 'en', strength: 2 } }],
  ])
  for (const [hint, min, max] of [
    ['x', { x: 2 }, { x: 5 }],
    [desc, { x: 5 }, { x: 2 }],
    ['gx', { g: 0, x: 4 }, { g: 1, x: 4 }],
    [gx, { g: 0, x: 5 }, { g: 0, x: 1 }],
    ['_id_', { _id: 6 }, { _id: 10 }],
    ['arr', { arr: 2 }, { arr: 6 }],
    ['k', { 'k.z': 5 }, { 'k.z': 8 }],
    ['h', { x: Long.fromNumber(-1) }, { x: Long.MAX_VALUE }],
  ])
    for (const bounds of [{ min }, { max }, { min, max }])
      for (const options of [
        {},
        { filter: { g: 0 } },
        { filter: { x: { $gte: 3 } } },
        { sort: { x: 1 } },
        { sort: { x: -1 } },
        { projection: { _id: 0, x: 1 } },
        { projection: { _id: 1 } },
        { returnKey: true },
        { returnKey: true, filter: { x: 3 } },
        { showRecordId: true, projection: { _id: 1 } },
        { skip: 1, limit: 2 },
        { skip: 1, limit: 2, filter: { x: { $gte: 3 } } },
        { sort: { g: 1, x: -1 }, returnKey: true },
        { sort: { x: -1 }, showRecordId: true, skip: 1, limit: 2 },
      ])
        await query('items', { hint, ...bounds, ...options })
  for (const options of [
    { min: {} },
    { max: {} },
    { min: {}, max: { x: 4 }, hint: 'x' },
    { min: { x: 1 }, max: {}, hint: 'x' },
    { min: { x: 2 } },
    { max: { x: 2 }, filter: { _id: 9 } },
    { hint: 'x', min: { x: 5 }, max: { x: 5 } },
    { hint: 'x', min: { x: 4 }, max: { x: 2 } },
    { hint: 'd', min: { x: 2 }, max: { x: 4 } },
    { hint: 'x', min: { x: 2 }, max: { g: 1 } },
    { hint: 'nosuch', min: { x: 2 } },
    { min: { x: 2 }, hint: { $natural: 1 } },
    { hint: 'gx', min: { x: 1 } },
    { hint: 'gx', max: { g: 1 } },
    { hint: 'gx', min: { x: 3, g: 0 } },
    { hint: 'gx', min: { g: 0, x: 1 }, max: { x: 2, g: 1 } },
    { hint: 'wc', min: { 'k.z': 1 } },
    { hint: 'wc', min: { 'k.$**': 1 } },
    { hint: 'x', min: 2 },
    { hint: 'x', max: null },
    { hint: 'x', min: [] },
    { hint: 'x', min: { x: [] } },
    { hint: 'x', min: { x: 2 }, sort: { $natural: 1 } },
    { hint: 'p', min: { p: 'abc3' } },
    { hint: 'p', min: { p: 2 } },
    { hint: 'p', min: { p: 'ABC3' }, collation: { locale: 'en', strength: 2 } },
    { returnKey: 'invalid' },
    { returnKey: 1 },
    { showRecordId: 1 },
    { showRecordId: null },
    { returnKey: true, projection: { x: 1, g: 0 } },
    { projection: { s: { $meta: 'sortKey' } } },
    { projection: { s: { $meta: 'bogus' } } },
    { projection: { s: { $meta: 1 } } },
  ])
    await query('items', options)
  for (const hint of ['x', 'd'])
    for (const key of ['min', 'max'])
      for (const v of [new MinKey(), new MaxKey()]) await query('items', { hint, [key]: { x: v } })
  for (const options of [
    { min: { x: 1 } },
    { hint: 'x', min: { x: 1 } },
    { min: 3 },
    { min: { x: 2 }, max: { g: 1 } },
  ])
    await query('absent', options)
}
async function metadata() {
  for (const options of [
    {},
    { hint: 'x' },
    { hint: 'gx' },
    { hint: 'k' },
    { hint: 'arr' },
    { hint: 'h' },
    { filter: { x: 2 } },
    { filter: { _id: 9 } },
    { hint: 'wc', filter: { 'k.z': 6 } },
    { hint: 'arr', filter: { arr: 4 } },
    { hint: 'x', filter: { g: 0 } },
    { hint: 'x', sort: { g: 1, x: -1 } },
    { hint: 'x', sort: { x: -1 }, skip: 1, limit: 3 },
    { hint: 'gx', filter: { g: { $in: [0, 1] } }, sort: { x: -1 } },
  ]) {
    for (const flags of [
      { returnKey: true },
      { returnKey: true, showRecordId: true, projection: { g: 1 } },
      { showRecordId: true },
      { showRecordId: true, projection: { _id: 1 } },
      { showRecordId: true, projection: { _id: 0, x: 1 } },
      { showRecordId: true, projection: { x: 0 } },
      { projection: { rid: { $meta: 'recordId' }, ix: { $meta: 'indexKey' }, _id: 1 } },
      { projection: { rid: { $meta: 'recordId' }, ix: { $meta: 'indexKey' }, _id: 0, x: 1 } },
      { projection: { k: { $meta: 'indexKey' } } },
      { projection: { _id: 0, k: { $meta: 'recordId' } } },
      ...(options.sort
        ? [
            { projection: { pos: { $meta: 'sortKey' }, _id: 1 } },
            { projection: { pos: { $meta: 'sortKey' } }, returnKey: true },
          ]
        : []),
    ])
      await query('items', { ...options, ...flags })
  }
  for (const filter of [
    { $or: [{ x: 1 }, { g: 1 }] },
    { $or: [{ x: 1 }, { x: 3 }] },
    { arr: { $gte: 3 } },
  ]) {
    for (const sort of [null, filter.arr ? { arr: -1 } : { x: 1 }]) {
      const base = { filter, ...(sort && { sort }), ...(filter.arr && { hint: 'arr' }) }
      await query('items', { ...base, returnKey: true })
      await query('items', {
        ...base,
        projection: { _id: 1, k: { $meta: 'indexKey' }, ...(sort && { s: { $meta: 'sortKey' } }) },
      })
    }
  }
  for (const m of [
    'textScore',
    'geoNearDistance',
    'geoNearPoint',
    'searchHighlights',
    'searchScore',
    'searchScoreDetails',
    'searchSequenceToken',
    'vectorSearchScore',
    'searchSortValues',
    'timeseriesBucketMinTime',
    'timeseriesBucketMaxTime',
    'randVal',
    'unknown',
  ]) {
    await query('items', { projection: { _id: 1, value: { $meta: m } }, limit: 2 })
  }
  for (const options of [
    { showRecordId: true },
    { hint: 'missing', returnKey: true },
    { projection: { ix: { $meta: 'indexKey' } } },
  ])
    await query('absent', options)
  for (const projection of [
    { $recordId: 0 },
    { $recordId: 1 },
    { $recordId: { $meta: 'recordId' } },
    { rid: { $meta: 'recordId' } },
  ])
    await query('items', { showRecordId: true, projection })
  await setup(
    'edges',
    [new MinKey(), null, 1, 2, 3, 4, new MaxKey()].map((x, _id) => ({ _id, x })),
    [
      ['x', { x: 1 }],
      ['d', { x: -1 }],
    ],
  )
  for (const hint of ['x', 'd'])
    for (const bound of [{ min: { x: 2 } }, { max: { x: 3 } }])
      for (const flags of [{}, { returnKey: true }, { showRecordId: true }])
        await query('edges', { hint, ...bound, ...flags })
  await setup(
    'mixed',
    [null, 1, 'z', 2, 3, false, true, [], [1, 3], {}, new Date(0), [2, 4], { a: 1 }]
      .map((x, i) => ({ _id: i, x }))
      .concat({ _id: 13 }),
    [
      ['x', { x: 1 }],
      ['d', { x: -1 }],
    ],
  )
  for (const hint of ['x', 'd'])
    for (const opts of [
      {},
      { min: { x: 2 } },
      { max: { x: 'z' } },
      { min: { x: null }, max: { x: 'z' } },
      { min: { x: [] }, max: { x: true } },
      { min: { x: true }, max: { x: 1 } },
      { filter: { x: null } },
      { filter: { x: 2 } },
    ])
      for (const extra of [
        { returnKey: true },
        { showRecordId: true, projection: { ix: { $meta: 'indexKey' }, _id: 1 } },
        { sort: { x: 1 }, projection: { _id: 1 } },
      ])
        await query('mixed', { hint, ...opts, ...extra })
}
async function projections() {
  const r = { $meta: 'recordId' },
    i = { $meta: 'indexKey' },
    s = { $meta: 'sortKey' }
  let matched = 0
  for (const options of [{}, { hint: 'x' }])
    for (const prefix of [
      [],
      [{ $match: { x: 3 } }],
      [{ $match: { _id: 9 } }],
      [{ $sort: { x: -1 } }],
      [{ $skip: 1 }],
      [{ $limit: 2 }],
      [{ $sort: { g: 1, x: -1 } }, { $limit: 2 }],
    ]) {
      for (const projection of [
        { r, i },
        { _id: 1, x: 1, r, i },
        { _id: 0, x: 1, r, i },
        { _id: 1, s, r, i },
        { _id: 0, r },
        { x: 0, r },
        { i },
        { r: { $add: [r, 1] } },
      ]) {
        const pipeline = [...prefix, { $project: projection }]
        const results = await Promise.all(
          dbs.map(async (db) => {
            try {
              const rows = await db
                .collection('items')
                .aggregate(pipeline, { ...options, promoteLongs: false })
                .toArray()
              return Buffer.from((db === local ? serialize : BSON.serialize)({ rows })).toString(
                'base64',
              )
            } catch (e) {
              if (!Number.isInteger(e.code)) throw e
              return e.code
            }
          }),
        )
        if (results.every((v) => v === results[0])) matched++
        else {
          failed++
          console.log(
            JSON.stringify([
              'agg',
              { options, pipeline },
              {
                results: results.map((v) =>
                  typeof v === 'string'
                    ? BSON.deserialize(Buffer.from(v, 'base64')).rows.slice(0, 1)
                    : v,
                ),
              },
            ]),
          )
        }
      }
    }
  console.log(matched, 'aggregation metadata projections matched MongoDB')
}
async function pages() {
  let tested = 0
  const data = Array.from({ length: 125 }, (_, i) => ({
    _id: 300 - i,
    g: i % 5,
    x: [i % 17, (i + 1) % 17, (i + 7) % 17],
    active: i % 3 === 0,
  }))
  for (const g of [1, -1])
    for (const x of [1, -1]) {
      const c = local.collection('pages_' + g + '_' + x)
      await c.insertMany(data)
      const key = { g, x }
      await c.createIndex(key)
      const compare = (a, b) => (a.g - b.g) * g || (a.x - b.x) * x
      const entries = data
        .flatMap((row, id) => row.x.map((v) => ({ g: row.g, x: v, row, id })))
        .sort((a, b) => compare(a, b) || a.id - b.id)
      const edges = [
        { g: 0, x: 6 },
        { g: 1, x: 14 },
        { g: 1, x: 4 },
        { g: 4, x: 7 },
      ].sort(compare)
      for (const [i, min] of [undefined, ...edges].entries())
        for (const max of [...edges.slice(i), undefined]) {
          if (!min && !max) continue
          for (const filter of [{}, { active: true }, { x: { $gte: 12 } }]) {
            const seen = new Set()
            const selected = entries.filter((entry) => {
              if (
                (min && compare(entry, min) < 0) ||
                (max && compare(entry, max) >= 0) ||
                seen.has(entry.id)
              )
                return false
              seen.add(entry.id)
              return (
                (!filter.active || entry.row.active) &&
                (!filter.x || entry.row.x.some((v) => v >= 12))
              )
            })
            for (const [skip, limit] of [
              [0, 0],
              [2, 5],
              [15, 2],
              [110, 4],
            ]) {
              const cursor = () => {
                const cur = c.find(filter).hint(key).skip(skip).limit(limit)
                if (min) cur.min(min)
                if (max) cur.max(max)
                return cur
              }
              const page = selected.slice(skip, limit ? skip + limit : undefined)
              assert.deepEqual(
                await cursor().returnKey().toArray(),
                page.map(({ g, x }) => ({ g, x })),
              )
              const ids = await cursor().showRecordId().project({ _id: 1 }).toArray()
              assert.deepEqual(
                ids.map((d) => [d._id, Number(d.$recordId)]),
                page.map(({ row, id }) => [row._id, id + 1]),
              )
              tested += 2
            }
          }
        }
    }
  console.log(tested, 'bounded pages matched independently sorted multikey entries')
}
try {
  await limits()
  await metadata()
  await projections()
  console.log({ checked, failed, errors, covered })
  assert.equal(failed, 0)
  await pages()
} finally {
  await client.close()
  await server.close()
  await oracle.close()
  await local.close()
}
