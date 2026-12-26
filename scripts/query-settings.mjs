import assert from 'node:assert/strict'
import { MongoClient, BSON } from 'mongodb'
import { reference } from './reference.mjs'
import { startServer } from '../dist/server.js'

async function exercise(client, replicaSet) {
  const a = client.db('alpha'),
    admin = client.db('admin'),
    x = a.collection('source')
  const results = []
  const log = (...args) => results.push(JSON.parse(BSON.EJSON.stringify(args, { relaxed: true })))
  const prep = async (n = 300) => {
    await x.insertMany(
      Array.from({ length: n }, (_, i) => ({ _id: i, p: i % 3, q: i % 15, r: i % 2, s: i })),
    )
    await x.createIndex({ p: 1 })
    await x.createIndex({ q: 1 })
  }
  const q = { p: 1, q: 1 },
    findCmd = { find: 'source', filter: q, $db: 'alpha' },
    settings = { indexHints: { ns: { db: 'alpha', coll: 'source' }, allowedIndexes: ['p_1'] } },
    set = (s = settings, query = findCmd) => ({ setQuerySettings: query, settings: s }),
    get = (opt = {}, tail = []) => ({
      aggregate: 1,
      pipeline: [{ $querySettings: opt }, ...tail],
      cursor: {},
    }),
    rm = (q = findCmd) => ({ removeQuerySettings: q })
  async function run(doc, db = admin) {
    try {
      const result = await db.command(doc)
      for (const field of ['ok', 'operationTime', '$clusterTime']) delete result[field]
      let data = result.cursor?.firstBatch ?? result
      if (result.cursor && doc.pipeline?.[0]?.$querySettings)
        data.sort((a, b) => a.queryShapeHash.localeCompare(b.queryShapeHash))
      if (result.stages) data = result.stages.map(({ executionTimeMillisEstimate, ...v }) => v)
      log(doc, data)
      return result
    } catch (e) {
      if (!Number.isInteger(e.code)) throw e
      log(doc, e.code, e.codeName)
    }
  }
  if (!replicaSet) {
    for (const doc of [get(), set(), rm(), get({ showDebugQueryShape: true })]) await run(doc)
    return results
  }
  async function reset() {
    for (const row of await admin.aggregate([{ $querySettings: {} }]).toArray())
      await admin.command(rm(row.queryShapeHash))
    await a.command({ planCacheClearFilters: 'source' })
    await a.command({ planCacheClear: 'source' })
  }
  await prep()
  {
    await reset()

    const numeric = [
      new BSON.Int32(5),
      new BSON.Long(3),
      new BSON.Double(6.5),
      BSON.Decimal128.fromString('1.1'),
    ]
    const special = [
      ...numeric,
      null,
      false,
      new Date(432),
      new BSON.ObjectId('7e6c892de25d49999a45d4f2'),
      new BSON.Binary(new Uint8Array([1, 2])),
      new BSON.Timestamp({ t: 1, i: 2 }),
      new BSON.MinKey(),
      new BSON.MaxKey(),
      new BSON.BSONRegExp('ab', 'i'),
      new BSON.Code('true'),
      [1, new BSON.Long(4)],
      ['x', 'y'],
      [{}],
      [null],
      [false],
      [new BSON.ObjectId('7e6c892de25d49999a45d4f2')],
      [[4, 3]],
    ]
    const predicates = [
      { $ne: null },
      { $nin: [1, 2, 3] },
      { $in: [/a/i] },
      { $in: [/a/, /b/] },
      { $in: [1, 1] },
      { $mod: [5, 3] },
      { $all: [] },
      { $all: [{ $elemMatch: { a: 1 } }] },
      { $type: 'number' },
      { $type: ['date', 'string', 'number'] },
      { $bitsAllSet: [3, 4] },
      { $bitsAnyClear: 5 },
      { $not: /abc/ },
      { $not: { $gte: 1, $lte: 5 } },
      { $elemMatch: { $in: [1, 2] } },
    ]

    const filters = [
      ...special.map((p) => ({ p })),
      ...predicates.map((p) => ({ p })),
      { $or: [{ p: 1 }, { q: 2 }] },
      { $and: [{ p: 1 }] },
      { $and: [{ p: 1, q: 2 }, { r: 3 }] },
      { $or: [{ p: 1 }] },
      { $nor: [{ p: 1 }] },
      { $comment: 'abc', p: 1 },
      { $text: { $search: 'foo' } },
      { $expr: { $gt: [{ $add: ['$foo', 1] }, 4] } },
      { p: { $all: [1] } },
      { p: { $all: [1, 2] }, q: 3 },
      { p: { $all: [1, 2] } },
      { p: { $all: [1], $lt: 2 } },
      { p: { $all: [] }, q: 3 },
      { p: { $bitsAllSet: 0 } },
      { p: { $bitsAnySet: new BSON.Binary(new Uint8Array([0])) } },
      { p: { $type: ['string', 2, 1, 'number', 16] } },
      { p: new BSON.BSONSymbol('wow') },
      { p: new BSON.Code('q+1', { q: 2 }) },
      { p: { $not: { $gt: 3, $lt: 5 }, $exists: true } },
      { p: { $gt: 3, $lt: 5 }, q: 5 },
      { p: { $eq: 1 }, q: { $gt: 1, $lt: 3 } },
      { $text: { $search: 'foo', $caseSensitive: true, $language: 'english' } },
      { p: { $bitsAllClear: 2 } },
      { p: { $all: [/hello/] } },
      { p: { $type: [127, -1, 8, 6] } },
      { p: { $type: 'minKey' } },
      { p: { $all: [{ x: 1 }, { y: 2 }] } },
      { p: { $all: [1, 2] }, s: 4 },
      { p: { $not: { $regex: 'foo', $options: 'i' } } },
      { $text: { $search: 'x' } },
      { p: { $all: [{ $elemMatch: { b: 2 } }, { $elemMatch: { q: 3 } }] } },
    ]
    const forms = [
      ...filters.map((filter) => ({ filter })),
      {},
      { filter: { p: 1 } },
      { filter: { p: { $gt: 5, $lt: 9 } } },
      { filter: { $and: [{ p: 1 }, { q: 'b' }] } },
      { filter: { p: { $in: [1, 2, 3] } } },
      { filter: { p: { $in: [1, 'x'] } } },
      { filter: { p: { $in: [] } } },
      { filter: { p: { $all: [1, 2] } } },
      { filter: { p: { $not: { $gt: 1 } } } },
      { filter: { p: { $exists: false } } },
      { filter: { p: { $type: 'string' } } },
      { filter: { p: { $size: 3 } } },
      { filter: { p: { $elemMatch: { x: 1, y: 2 } } } },
      { filter: { p: { $elemMatch: { $gte: 1, $lte: 4 } } } },
      { filter: { p: /abc/i } },
      { filter: { p: { $regex: 'abc' } } },
      { filter: { $expr: { $gt: ['$p', 1] } } },
      { filter: { p: { foo: 1 } } },
      { filter: { p: [1, 2] } },
      { projection: { _id: 0, p: 1 } },
      { projection: { a: 0 } },
      { projection: { 'a.b': 1, p: 1 } },
      { projection: { f: '$p', a: { $add: ['$q', 2] } } },
      { skip: 0, limit: 0 },
      { skip: 1 },
      { limit: 1 },
      { sort: { p: -1, q: 1 } },
      { allowDiskUse: false },
      { singleBatch: false },
      { returnKey: false },
      { collation: { locale: 'en' } },
      { let: { n: 2 }, filter: { $expr: { $lt: ['$p', '$$n'] } } },
      { hint: 'a' },
      { hint: 'a', min: { a: 1 }, max: { a: 2 } },
    ]
    for (const cmd of [
      ...forms.map((f) => ({ find: 'source', ...f })),
      { distinct: 'source', key: 'p' },
      ...[
        [],
        [{ $match: q }],
        [{ $project: { _id: 0, q: 1 } }],
        [{ $match: { p: 1 } }, { $group: { _id: '$q', total: { $sum: 1 } } }],
        [{ $count: 'n' }],
        [{ $sort: { p: -1 } }, { $skip: 2 }, { $limit: 3 }],
        [{ $addFields: { x: { $add: ['$q', 2] } } }],
        [{ $lookup: { from: 'y', localField: 'p', foreignField: 'q', as: 'items' } }],
        [{ $unwind: '$q' }],
        [{ $unset: 'p' }],
        [{ $match: q }, { $group: { _id: 1, n: { $sum: 1 } } }],
        [{ $match: q }, { $count: 'total' }],
        [{ $unwind: { path: '$a', includeArrayIndex: 'idx', preserveNullAndEmptyArrays: true } }],
        [{ $set: { x: 4 } }],
        [{ $replaceWith: '$p' }],
        [{ $replaceRoot: { newRoot: '$p' } }],
        [{ $sortByCount: '$p' }],
        [{ $unionWith: 'another' }],
        [{ $facet: { a: [{ $match: q }], b: [{ $count: 'x' }] } }],
        [{ $lookup: { from: 'z', pipeline: [{ $match: { q: 1 } }], as: 'list' } }],
        [{ $group: { _id: '$p', count: { $count: {} } } }],
        [{ $sample: { size: 3 } }],
        [{ $unwind: { path: '$a', preserveNullAndEmptyArrays: false } }],
        [{ $unwind: { path: '$a', includeArrayIndex: 'index' } }],
        [
          {
            $lookup: {
              from: 'x',
              localField: 'key',
              foreignField: 'fk',
              pipeline: [],
              as: 'items',
            },
          },
        ],
        [
          {
            $lookup: {
              from: 'x',
              let: { n: '$p' },
              pipeline: [{ $match: { $expr: { $eq: ['$id', '$$n'] } } }],
              as: 'items',
            },
          },
        ],
        [{ $sortByCount: { $add: ['$a', 2] } }],
        [{ $group: { _id: '$p', n: { $sum: 1 } } }],
        [{ $group: { _id: '$p', n: { $sum: 4 }, k: { $avg: '$p' } } }],
        [{ $lookup: { from: 'x', as: 'result', pipeline: [] } }],
        [
          {
            $lookup: {
              from: 'x',
              as: 'result',
              pipeline: [{ $match: { a: 1 } }],
              localField: 'p',
              foreignField: 'q',
            },
          },
        ],
        [{ $lookup: { from: 'x', as: 'result', let: {}, pipeline: [] } }],
        [
          {
            $lookup: {
              from: 'x',
              as: 'result',
              let: { x: '$x' },
              pipeline: [],
              localField: 'p',
              foreignField: 'q',
            },
          },
        ],
        [{ $match: { $text: { $search: 'abc' } } }],
        [{ $group: { n: { $count: {} }, _id: '$p' } }],
        [{ $unwind: { path: '$p', preserveNullAndEmptyArrays: true } }],
      ].map((pipeline) => ({ aggregate: 'source', pipeline, cursor: {} })),
    ]) {
      const res = await admin.command(set({ queryFramework: 'classic' }, { ...cmd, $db: 'alpha' })),
        dbg = await a.command(
          get({ showDebugQueryShape: true }, [{ $match: { queryShapeHash: res.queryShapeHash } }]),
        )
      log(cmd, res.queryShapeHash, dbg.cursor.firstBatch[0].debugQueryShape)
      await admin.command(rm(res.queryShapeHash))
    }
  }
  {
    await reset()

    const indexHints = settings.indexHints,
      ns = indexHints.ns
    for (const opt of [
      undefined,
      {},
      null,
      1,
      { fake: 1 },
      { comment: 'only' },
      { reject: false },
      { reject: true },
      { queryFramework: 'foo' },
      { queryFramework: 'sbe' },
      { queryFramework: 'classic' },
      { queryFramework: 'trySbeEngine' },
      { queryFramework: 2 },
      { reject: 1 },
      { comment: 1, reject: true },
      { indexHints: [] },
      { indexHints: {} },
      { indexHints: 1 },
      { indexHints: [null] },
      { indexHints: { ns } },
      { indexHints: { allowedIndexes: [] } },
      { indexHints: { ns, allowedIndexes: [] } },
      { indexHints: { ns, allowedIndexes: 'p_1' } },
      { indexHints: { ns, allowedIndexes: [null] } },
      { indexHints: { ns, allowedIndexes: [{}] } },
      { indexHints: { ns, allowedIndexes: [{ $natural: 2 }] } },
      { indexHints: [indexHints, indexHints] },
      { indexHints: { ...indexHints, ns: { db: 'other', coll: 'other' } } },
    ]) {
      let v = await run({ setQuerySettings: findCmd, settings: opt })
      if (v) await admin.command(rm())
    }
    for (const arg of [
      undefined,
      [],
      null,
      1,
      'bad',
      'A'.repeat(64),
      '0'.repeat(64),
      {},
      { find: 'source' },
      { count: 'source', $db: 'alpha' },
      { delete: 'source', $db: 'alpha' },
      { find: 'source', filter: { _id: 1 }, $db: 'alpha' },
      { find: 'source', filter: { x: { $bad: 1 } }, $db: 'alpha' },
      { ...findCmd, foo: 1 },
      { ...findCmd, $db: 'admin' },
      { ...findCmd, find: 'system.views' },
      { ...findCmd, find: 'missing' },
      { ...findCmd, $db: 'local' },
      { aggregate: 1, pipeline: [{ $querySettings: {} }], $db: 'admin' },
    ]) {
      await run(set({ reject: true }, arg))
    }
    for (const d of [set(), rm(), get()]) await run(d, a)
    for (const opt of [1, null, [], { foo: 1 }, { showDebugQueryShape: 1 }]) await run(get(opt))
    for (const d of [
      rm(),
      rm('0'.repeat(64)),
      { ...set(), apiVersion: '1', apiStrict: true },
      { ...set(), writeConcern: { w: 1 } },
      { ...set(), other: 1 },
      { ...get(), apiVersion: '1', apiStrict: true },
      { ...get(), aggregate: 'source' },
      { ...get(), pipeline: [{ $match: {} }, { $querySettings: {} }] },
    ])
      await run(d)
  }
  {
    await reset()

    const old = await run(set())
    await run(set({ reject: true }, { ...findCmd, filter: { p: 2, q: 3 } }))
    await run(set({ reject: false }, old.queryShapeHash))
    await run(set({ indexHints: [], queryFramework: 'sbe' }))
    await run(set({ comment: 'ok' }))
    await run(rm())
    await run(set({ reject: true }, old.queryShapeHash))
    await run(set({ queryFramework: 'classic' }))
    await run(rm())
    for (const arg of [
      { aggregate: 'source', pipeline: [{ $match: q }], $db: 'alpha' },
      { distinct: 'source', $db: 'alpha' },
      { ...findCmd, filter: { _id: 1 }, sort: { p: 1 } },
      { ...findCmd, filter: { _id: 1 }, hint: 'p_1' },
      { ...findCmd, filter: { _id: 1 }, skip: 1 },
      { ...findCmd, filter: { _id: 1 }, projection: { p: 1 } },
      { ...findCmd, filter: { _id: { $eq: 1 } } },
      { ...findCmd, filter: { _id: 1 }, collation: { locale: 'en' } },
      { ...findCmd, find: '' },
      { aggregate: 'source', pipeline: [{ $bad: {} }], cursor: {}, $db: 'alpha' },
    ])
      await run(set({ reject: true }, arg))
    for (const allowedIndexes of [[''], [null], [{ $natural: 1, p: 1 }], ['a', 'a'], [{ p: 0 }]])
      await run(set({ indexHints: { ...settings.indexHints, allowedIndexes } }))
    await run({ explain: get(), verbosity: 'queryPlanner' })
  }
  {
    await reset()

    const query = { find: 'source', filter: q },
      dc = { distinct: 'source', key: 'r', query: q },
      ag = { aggregate: 'source', pipeline: [{ $match: q }], cursor: {} }
    async function explain(body) {
      try {
        let e = await a.command({ explain: body, verbosity: 'executionStats' }),
          qp = e.queryPlanner ?? e.stages?.[0]?.$cursor?.queryPlanner
        let path = []
        for (let s = qp?.winningPlan?.queryPlan ?? qp?.winningPlan; s; s = s.inputStage)
          path.push([s.stage, s.indexName, s.direction])
        log(
          'e',
          e.queryShapeHash,
          qp?.querySettings ?? '',
          qp?.indexFilterSet,
          qp?.planCacheKey,
          path,
        )
      } catch (e) {
        if (!e.code) throw e
        log('e', e.code)
      }
    }
    await explain(query)
    await explain({ ...query, hint: 'p_1' })
    await explain({ find: 'source', filter: { _id: 1 } })
    for (const allowedIndexes of [
      ['p_1'],
      ['missing'],
      [{ r: 1 }],
      [{ $natural: -1 }],
      [{ $natural: 1 }, 'p_1'],
      ['q_1', 'p_1'],
    ]) {
      await run(set({ indexHints: { ...settings.indexHints, allowedIndexes } }))
      for (const hint of [undefined, 'q_1', 'bad'])
        await explain({ ...query, ...(hint && { hint }) })
    }
    await run(rm())
    await a.command({ planCacheSetFilter: 'source', query: q, indexes: ['p_1'] })
    await run(set({ indexHints: { ...settings.indexHints, allowedIndexes: ['q_1'] } }))
    await explain(query)
    await run(rm())
    await run(set({ reject: true }))
    await explain(query)
    for (const f of [
      q,
      { q: 1, p: 1 },
      { p: 2, q: 2 },
      { $and: [{ p: 1 }, { q: 1 }] },
      { p: '1', q: 2 },
    ]) {
      try {
        log('res', f, (await x.find(f).toArray()).length)
      } catch (e) {
        log('res', f, e.code)
      }
    }
    await run(set({ reject: false }))
    await run(rm())
    for (const command of [dc, ag]) {
      const arg = { ...command, $db: 'alpha' }
      await run(set(settings, arg))
      await explain(command)
      await run(set({ reject: true }, arg))
      await run(command, a)
      await explain(command)
      await run(rm(arg))
    }
    for (const v of [
      set({ reject: true }, 'aa'.repeat(32)),
      set({ reject: true }, 'aa'),
      set({ reject: true }, 'b'.repeat(66)),
      rm('ee'.repeat(32)),
      { ...set(), settings: { reject: true, foo: 2 } },
    ])
      await run(v)
    await run(get({ showDebugQueryShape: true }))
    await run({ explain: get({ showDebugQueryShape: true }), verbosity: 'executionStats' })
  }
  {
    await reset()

    const z = a.collection('foreign')
    await z.insertMany([
      { _id: 1, v: 1 },
      { _id: 2, v: 1 },
      { _id: 3, v: 5 },
    ])
    await z.createIndex({ v: 1 })
    await z.createIndex({ v: 1, _id: -1 })
    const pipe = [
        { $match: q },
        { $lookup: { from: 'foreign', localField: 'p', foreignField: 'v', as: 'items' } },
      ],
      ag = { aggregate: 'source', pipeline: pipe, cursor: {} },
      rep = { ...ag, $db: 'alpha' }
    for (const f of ['sbe', 'classic'])
      for (const allowedIndexes of [['v_1'], ['v_1__id_-1'], [{ $natural: 1 }], ['not_there']]) {
        const opt = {
          queryFramework: f,
          indexHints: [
            { ns: { db: 'alpha', coll: 'foreign' }, allowedIndexes },
            settings.indexHints,
          ],
        }
        await admin.command(set(opt, rep))
        const e = await a.command({ explain: ag, verbosity: 'executionStats' })
        const planner = e.queryPlanner ?? e.stages?.[0].$cursor.queryPlanner
        let tr = planner.winningPlan.queryPlan ?? planner.winningPlan,
          steps = []
        for (; tr; tr = tr.inputStage) steps.push([tr.stage, tr.indexName, tr.strategy])
        log(
          f,
          allowedIndexes,
          e.queryShapeHash,
          planner.planCacheKey,
          steps,
          e.stages?.[1]?.indexesUsed,
          e.stages?.[1]?.collectionScans,
          (await x.aggregate(pipe).next()).items.map((d) => d._id),
        )
      }
    for (const s of [{ $indexStats: {} }, { $planCacheStats: {} }, { $collStats: { count: {} } }])
      await run(set({ reject: true }, { ...rep, pipeline: [s] }))
    for (const ns of [
      {},
      { db: 'alpha' },
      { coll: 'source' },
      { db: '', coll: '' },
      { db: 1, coll: 'x' },
      { db: 'alpha', coll: 'source', xx: 1 },
    ]) {
      await run(set({ indexHints: { ns, allowedIndexes: ['p_1'] } }))
    }
    for (const settings of [
      { queryFramework: 'sbe' },
      { queryFramework: 'classic' },
      { reject: true },
      { indexHints: { ns: { db: 'alpha', coll: 'source' }, allowedIndexes: [{ p: 1 }] } },
    ]) {
      await admin.command(rm())
      await run(set(settings))
      const e = await a.command({ explain: { find: 'source', filter: q } })
      log('framework', e.queryPlanner.planCacheKey, e.explainVersion, e.queryShapeHash)
    }
    await admin.command(rm())
    await run(set({ reject: true }, { ...findCmd, filter: { p: 1 } }))
    for (const doc of [
      { find: 'source', filter: { p: 1 } },
      { aggregate: 'source', pipeline: [{ $match: { p: 1 } }], cursor: {} },
      { distinct: 'source', key: 'p', query: { p: 1 } },
    ]) {
      try {
        await a.command(doc)
        log('ok', Object.keys(doc)[0])
      } catch (e) {
        log('fail', e.code)
      }
    }
  }
  await reset()
  for (const pipeline of [
    [{ $documents: [{ a: 1 }] }],
    [{ $documents: [] }],
    [{ $documents: [{ a: 2 }, { a: 3 }] }, { $match: { a: 1 } }],
    [{ $querySettings: {} }],
  ]) {
    const doc = { aggregate: 1, pipeline, cursor: {} }
    const rec = await run(set({ reject: true }, { ...doc, $db: 'alpha' }))
    await run(get({ showDebugQueryShape: true }))
    await run(doc, a)
    if (rec) await run(rm(rec.queryShapeHash))
  }
  return results
}
for (const replicaSet of [false, true]) {
  const oracle = await reference({ replicaSet })
  const server = await startServer({ transactions: replicaSet })
  const client = new MongoClient(server.uri, { promoteLongs: false })
  try {
    const [expected, actual] = await Promise.all(
      [oracle.client, client].map((c) => exercise(c, replicaSet)),
    )
    assert.equal(actual.length, expected.length)
    for (let i = 0; i < expected.length; i++) {
      try {
        assert.deepEqual(actual[i], expected[i])
      } catch (e) {
        console.error('Comparison', i)
        throw e
      }
    }
    console.log(
      replicaSet ? 'Replica set' : 'Standalone',
      actual.length,
      'query setting responses matched',
    )
  } finally {
    await client.close()
    await server.close()
    await oracle.close()
  }
}
