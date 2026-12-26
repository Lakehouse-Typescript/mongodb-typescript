import assert from 'node:assert/strict'
import { BSON, MongoClient } from 'mongodb'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'

const oracle = await reference()
const server = await startServer()
const client = new MongoClient(server.uri, { promoteLongs: false })

async function scenario(a, kind) {
  const x = a.collection('source')
  const checks = []
  const log = (...args) => checks.push(JSON.parse(BSON.EJSON.stringify(args, { relaxed: true })))
  const cmd = async (doc) => {
    try {
      const result = await a.command(doc)
      // MongoDB stores filters and allowed indexes in unordered containers.
      const compare = (a, b) => JSON.stringify(a).localeCompare(JSON.stringify(b))
      for (const f of result.filters ?? []) f.indexes.sort(compare)
      log(doc, result.filters?.sort(compare) ?? result.ok)
    } catch (error) {
      if (!Number.isInteger(error.code)) throw error
      log(doc, error.code)
    }
  }
  const pc = (opts = {}, extra = []) => x.aggregate([{ $planCacheStats: opts }, ...extra]).toArray()
  const prep = async (n = 300) => {
    await x.insertMany(
      Array.from({ length: n }, (_, i) => ({ _id: i, p: i % 3, q: i % 15, r: i % 2, s: i })),
    )
    await x.createIndex({ p: 1 })
    await x.createIndex({ q: 1 })
  }
  const find = (query, opts = {}) => x.find(query, opts)
  const infoPlan = (e) => {
    const qp = e.queryPlanner
    const path = []
    for (let s = qp?.winningPlan; s; s = s.inputStage) path.push([s.stage, s.indexName, s.isCached])
    return [
      qp?.planCacheShapeHash,
      qp?.planCacheKey,
      qp?.indexFilterSet,
      path,
      qp?.rejectedPlans.map((p) => p.isCached),
      e.executionStats?.totalDocsExamined,
      e.executionStats?.totalKeysExamined,
    ]
  }
  const stats = async () =>
    log(
      'stats',
      (await pc()).map((v) => [
        v.planCacheShapeHash,
        v.planCacheKey,
        v.isActive,
        v.works,
        v.indexFilterSet,
        v.cachedPlan?.inputStage?.indexName,
        v.createdFromQuery,
      ]),
    )

  await prep()
  switch (kind) {
    case 'shapes': {
      for (const f of [
        { p: { $type: 'number' } },
        { p: { $not: { $lt: 2 } } },
        { p: { $exists: false } },
        { p: { $exists: true } },
        { p: { $lt: null } },
        { p: { $gt: null } },
        { p: { $in: [1, 2, null] } },
        { p: { $nin: [1, 2] } },
        { p: { $not: /a/i } },
        { p: { $mod: [3, 1] } },
        { p: { $elemMatch: { $gt: 1, $lt: 3 } } },
        { p: { $elemMatch: { x: 1, y: 2 } } },
        { p: { $all: [1, 2] } },
        { p: { $all: [] } },
        { p: { $size: 2 } },
        { p: { $regex: 'a', $options: 'i' } },
        { p: { $in: [/a/i, 2] } },
        { p: { $in: [] } },
        { p: { $bitsAnySet: 1 } },
        { $nor: [{ p: 1 }, { q: 2 }] },
        { $or: [{ p: 1 }, { p: 2 }] },
        { $expr: { $gt: ['$p', 2] } },
        { p: 1, $expr: { $eq: ['$q', 3] } },
        { $expr: { $eq: ['$r', 3] } },
        { 'a.b': 1, p: 1 },
        { p: { $not: { $eq: null } } },
        { p: { $not: { $gte: null } } },
        { p: { $eq: [1, 2] } },
        { p: { $ne: [1, 2] } },
        { p: { $lte: new BSON.MaxKey() } },
        { p: { $gte: new BSON.MinKey() } },
        { p: { $lt: new BSON.MaxKey() } },
        { p: { $gt: new BSON.MinKey() } },
        { p: { $eq: /a/i } },
        { p: 1, $comment: 'ok' },
        { $and: [{ p: { $gt: 2 } }, { p: { $lt: 5 } }] },
        {
          $or: [
            { p: 1, q: 2 },
            { p: 2, q: 3 },
          ],
        },
        { p: 1, $or: [{ r: 1 }, { q: 1 }] },
      ]) {
        try {
          const v = infoPlan(await find(f).explain('queryPlanner'))
          log(f, v.slice(0, 2))
        } catch (e) {
          if (!Number.isInteger(e.code)) throw e
          log(f, e.code)
        }
      }
      for (const projection of [
        { p: 0, _id: 0 },
        { _id: 1 },
        { p: 1, _id: 0 },
        { p: 1, q: 0 },
        { i: '$r', _id: 0 },
        { s: { $literal: 42 } },
        { s: { $add: ['$r', '$q'] } },
        { _id: 0, a: { $slice: 2 } },
        { 'p.x': 1 },
        { 'p.x': 1, 'p.y': 1 },
        { _id: 0 },
      ]) {
        try {
          const v = infoPlan(await find({ p: 1, q: 1 }, { projection }).explain('queryPlanner'))
          log(projection, v.slice(0, 2))
        } catch (e) {
          if (!Number.isInteger(e.code)) throw e
          log(projection, e.code)
        }
      }

      break
    }
    case 'hidden': {
      const query = { p: 1, q: 1 }
      await cmd({ planCacheSetFilter: 'source', query, indexes: ['q_1', 'p_1'] })
      for (let n = 0; n < 2; n++) await x.find(query).toArray()
      await stats()
      const opened = x.find(query, { batchSize: 2 })
      log('first', (await opened.next())._id)
      await cmd({ planCacheClear: 'source' })
      log(
        'remaining',
        (await opened.toArray()).map((d) => d._id),
      )
      for (let n = 0; n < 2; n++) await x.find(query).toArray()
      await cmd({ collMod: 'source', index: { name: 'q_1', hidden: true } })
      await stats()
      log(infoPlan(await x.find(query).explain()))
      await cmd({ collMod: 'source', index: { name: 'q_1', hidden: false } })
      log(infoPlan(await x.find(query).explain()))
      for (let n = 0; n < 2; n++) await x.find(query).toArray()
      await stats()
      await cmd({ planCacheClearFilters: 'source' })
      await stats()

      break
    }
    case 'queries': {
      const q = { p: 1, q: 1 }
      for (const opt of [
        {},
        { projection: { _id: 0, p: 1, q: 1 } },
        { projection: { p: 0 } },
        { projection: { p: 1 } },
        { projection: { q: 1, p: 1 } },
        { projection: { q: 1, p: 1, _id: 0 } },
        { sort: { p: 1 } },
        { sort: { q: -1, p: 1 } },
        { collation: { locale: 'en', strength: 2 } },
        { collation: { locale: 'en' } },
      ]) {
        log(opt, infoPlan(await find(q, opt).explain()))
      }
      for (const filter of [
        {},
        { p: 1 },
        { p: { $in: [1] } },
        { p: { $in: [1, 2] } },
        { p: { $ne: null } },
        { p: { $ne: 2 } },
        { p: /y/i },
        { p: { $gte: 1, $lte: 5 } },
        { p: { $gt: 1 }, q: 2 },
        { q: { $gt: 1 }, p: 2 },
        { $or: [{ q: 1 }, { p: 1 }] },
      ])
        log(filter, infoPlan(await find(filter).explain()))
      for (const op of ['find', 'count', 'aggregate', 'distinct', 'update']) {
        await cmd({ planCacheClear: 'source' })
        for (let i = 0; i < 2; i++) {
          if (op === 'find') await x.find(q).toArray()
          if (op === 'count') await a.command({ count: 'source', query: q })
          if (op === 'aggregate') await x.aggregate([{ $match: q }]).toArray()
          if (op === 'distinct') await x.distinct('s', q)
          if (op === 'update') await x.updateMany(q, { $set: { foo: 1 } })
        }
        log(op)
        await stats()
      }
      await cmd({
        planCacheSetFilter: 'source',
        query: q,
        indexes: [{ q: 1 }, 'nonexistent', 'q_1', { q: 1 }],
      })
      await cmd({ planCacheListFilters: 'source' })
      await cmd({ planCacheSetFilter: 'source', query: q, indexes: ['missing'] })
      for (const spec of [
        { find: 'source', filter: q },
        { aggregate: 'source', pipeline: [{ $match: q }], cursor: {} },
        { count: 'source', query: q },
        { distinct: 'source', key: 's', query: q },
        { update: 'source', updates: [{ q, u: { $set: { s: 1 } }, multi: true }] },
      ]) {
        const e = await a.command({ explain: spec, verbosity: 'executionStats' })
        log(Object.keys(spec)[0], infoPlan(e))
      }
      await x.createIndex({ r: 1 })
      await cmd({ planCacheListFilters: 'source' })
      await x.dropIndexes()
      await cmd({ planCacheListFilters: 'source' })
      break
    }
    case 'trials': {
      for (const [f, opt] of [
        [{ p: 1, q: 1 }, {}],
        [{ p: 1, q: 1 }, { limit: 1 }],
        [{ p: 0, q: 0 }, {}],
        [{ p: 1, q: 1 }, { hint: 'q_1' }],
        [{ p: 1, q: 1 }, { collation: { locale: 'en', strength: 2 } }],
        [{ p: 0, q: 0 }, { projection: { p: 1 } }],
        [{ p: 1 }, {}],
        [{}, {}],
        [{ p: -1, q: -1 }, {}],
        [{ p: 1, q: 2 }, {}],
        [{ p: 1, q: 1 }, { sort: { p: 1 } }],
      ]) {
        await a.command({ planCacheClear: 'source' })
        await find(f, opt).toArray()
        const v = (await pc())[0]
        log(
          f,
          opt,
          v
            ? [
                v.works,
                v.isActive,
                v.createdFromQuery,
                v.candidatePlanScores,
                v.creationExecStats.map((x) => [
                  x.totalDocsExamined,
                  x.nReturned,
                  x.executionStages.works,
                ]),
              ]
            : null,
        )
      }
      await cmd({
        planCacheSetFilter: 'source',
        query: { p: 1, q: 1 },
        indexes: ['q_1', { p: 1 }, 'p_1', 'q_1'],
        collation: { locale: 'en', strength: 2 },
      })
      await cmd({ planCacheListFilters: 'source' })
      await cmd({
        planCacheSetFilter: 'source',
        query: { q: 2, p: 2 },
        indexes: ['q_1', { p: 1 }, 'p_1', 'q_1'],
      })
      await cmd({ planCacheListFilters: 'source' })
      await find({ p: 1, q: 1 }).toArray()
      await stats()
      for (const v of [{ allHosts: 1 }, { allHosts: null }, { allHosts: 'test' }, []])
        await cmd({ aggregate: 'source', pipeline: [{ $planCacheStats: v }], cursor: {} })
      for (const v of ['queryPlanner', 'executionStats']) {
        const e = await a.command({
          explain: {
            aggregate: 'source',
            pipeline: [{ $planCacheStats: {} }, { $match: { isActive: true } }],
            cursor: {},
          },
          verbosity: v,
        })
        log(e.stages.map(({ executionTimeMillisEstimate, ...rest }) => rest))
      }

      break
    }
    case 'replanning': {
      const q = { p: 1, q: 1 }
      for (let i = 0; i < 2; i++) await find(q).toArray()
      await x.insertOne({ _id: 400, p: 2, q: 2 })
      await stats()
      await x.insertOne({ _id: 401, p: [3], q: 3 })
      await stats()
      await x.createIndex({ r: 1 })
      await stats()
      for (let i = 0; i < 2; i++) await find(q).toArray()
      await stats()
      await cmd({ planCacheClearFilters: 'source' })
      await stats()
      await cmd({ planCacheClearFilters: 'source', query: q })
      await stats()
      await cmd({
        planCacheSetFilter: 'source',
        query: { p: 1, q: 1 },
        indexes: [{ p: 1 }, { q: 1 }],
      })
      await stats()
      await find(q).toArray()
      await stats()
      await cmd({ planCacheClear: 'source' })
      await cmd({ planCacheListFilters: 'source' })
      await cmd({ planCacheSetFilter: 'source', query: { _id: 2 }, indexes: ['p_1'] })
      log(infoPlan(await find({ _id: 2 }).explain()))
      for (const n of [1, 2, 3, 4, 5]) {
        const k = { p: 1, q: 1 }
        if (n === 3)
          await x.insertMany(Array.from({ length: 400 }, (_, i) => ({ _id: 500 + i, p: 2, q: 1 })))
        await find(k).toArray()
        await stats()
      }

      break
    }
    case 'catalog': {
      const q = { p: 1, q: 1 }
      await cmd({ planCacheSetFilter: 'source', query: q, indexes: ['p_1', 'q_1'] })
      for (let i = 0; i < 2; i++) await x.find(q).toArray()
      await stats()
      await x.rename('alternate')
      await cmd({ planCacheListFilters: 'alternate' })
      log(
        'rename',
        await a
          .collection('alternate')
          .aggregate([{ $planCacheStats: {} }, { $project: { planCacheKey: 1 } }])
          .toArray(),
      )
      await a.collection('alternate').rename('source')
      for (const [field, opts] of [
        ['p', { sparse: true }],
        ['q', { partialFilterExpression: { q: { $gt: 0 } } }],
      ]) {
        await x.dropIndex(field + '_1')
        await x.createIndex({ [field]: 1 }, opts)
        for (const q of [
          { p: 1, q: 1 },
          { p: 1, q: -1 },
          { p: null, q: 1 },
          { p: null, q: -1 },
        ])
          log(q, infoPlan(await x.find(q).explain()))
      }

      break
    }
    case 'commands': {
      const q = { p: 1, q: 1 },
        f = 'planCacheSetFilter',
        cf = 'planCacheClearFilters',
        clear = 'planCacheClear',
        ls = 'planCacheListFilters'
      for (const name of ['source', 'absent', 'view']) {
        if (name === 'view') await a.createCollection('view', { viewOn: 'source', pipeline: [] })
        for (const op of [f, ls, clear, cf])
          await cmd({ [op]: name, ...(op === f && { query: q, indexes: ['p_1'] }) })
        for (const v of [{}, { allHosts: true }, { allHosts: false }, { foo: 1 }, null, 1])
          await cmd({ aggregate: name, pipeline: [{ $planCacheStats: v }], cursor: {} })
      }
      for (const op of [f, ls, clear, cf])
        for (const opt of [
          {},
          { query: q },
          { indexes: ['x'] },
          { sort: { p: 1 } },
          { projection: { p: 1 } },
          { collation: { locale: 'en' } },
          { query: 1 },
          { query: q, projection: 1 },
          { query: q, sort: 1 },
          { query: q, collation: 1 },
          { query: { $bogus: 1 } },
          { query: q, foo: 1 },
          { query: q, sort: { r: 3 } },
          { query: q, projection: { r: 1, p: 0 } },
          { query: q, collation: { locale: 'bad' } },
          { query: q, writeConcern: { w: 1 } },
          { query: q, apiVersion: '1', apiStrict: true },
        ])
          await cmd({ [op]: 'source', ...(op === f && { indexes: ['q_1'] }), ...opt })
      for (const indexes of [
        undefined,
        null,
        1,
        [],
        [''],
        [{}],
        [2],
        ['missing'],
        [{ bad: 1 }],
        [{ p: 'z' }],
        [{ p: 1 }, 'q_1', 'q_1', { p: 1 }],
      ])
        await cmd({ planCacheSetFilter: 'source', query: q, indexes })
      await cmd({ planCacheListFilters: 'source' })
      for (const [src, pipeline] of [
        [1, [{ $planCacheStats: {} }]],
        ['source', [{ $match: {} }, { $planCacheStats: {} }]],
        ['source', [{ $facet: { f: [{ $planCacheStats: {} }] } }]],
      ])
        await cmd({ aggregate: src, pipeline, cursor: {} })

      break
    }
  }
  return checks
}

try {
  let compared = 0
  for (const kind of [
    'queries',
    'hidden',
    'shapes',
    'trials',
    'replanning',
    'catalog',
    'commands',
  ]) {
    const [expected, actual] = await Promise.all(
      [oracle.client, client].map((c) => scenario(c.db('plans_' + kind), kind)),
    )
    assert.equal(actual.length, expected.length)
    for (let i = 0; i < expected.length; i++) {
      try {
        assert.deepEqual(actual[i], expected[i])
      } catch (error) {
        console.error(kind, i)
        throw error
      }
      compared++
    }
  }
  console.log('Matched', compared, 'query plans, cache records, filters and command responses')
} finally {
  await client.close()
  await server.close()
  await oracle.close()
}
