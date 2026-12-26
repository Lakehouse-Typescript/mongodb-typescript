import assert from 'node:assert/strict'
import { MongoClient } from 'mongodb'
import { Double, MongoDB } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'

const oracle = await reference(),
  server = await startServer({ database: 'geo' })
const client = new MongoClient(server.uri),
  local = MongoDB.memory({ databaseName: 'geo' })
const dbs = [oracle.client.db('geo'), local, client.db()]
const point = (...coordinates) => ({ type: 'Point', coordinates })
const shape = (type, coordinates) => ({ type, coordinates })
const poly = (...rings) => shape('Polygon', rings)
const line = (...points) => shape('LineString', points)
const rect = (x, y, w, h) => [
  [x, y],
  [x + w, y],
  [x + w, y + h],
  [x, y + h],
  [x, y],
]
const outer = rect(-2, -2, 6, 6),
  hole = rect(0, 0, 2, 2),
  square = rect(0, 0, 2, 2)
const dateLine = [
  [178, -5],
  [-178, -5],
  [-178, 5],
  [178, 5],
  [178, -5],
]
const multi = shape('MultiPolygon', [[outer, hole], [rect(8, 8, 2, 2)]])
const geometries = [
  [0, 0],
  [1, 1],
  [2, 2],
  [2, 1],
  [0, 1],
  [3, 1],
  point(1, 1),
  point(3, 0),
  point(0, 0),
  [1, 1, 99],
  { x: 1, y: 1 },
  null,
  {},
  [],
  line([-1, 1], [3, 1]),
  line([0, 0], [1, 1]),
  poly(square),
  shape('MultiPoint', [
    [1, 1],
    [3, 3],
  ]),
  shape('MultiPoint', [
    [1, 1],
    [1.5, 1.5],
  ]),
  poly(outer, hole),
  multi,
  shape('MultiLineString', [
    [
      [1, 1],
      [2, 2],
    ],
    [
      [4, 4],
      [7, 7],
    ],
  ]),
  { type: 'GeometryCollection', geometries: [point(1, 1), line([-3, 3], [3, 3])] },
  point(179, 1),
  point(-179, -3),
  poly(dateLine),
  point(9, 9),
  point(0, 88),
  point(-70, -89),
]
let seed = 81
const random = () => (seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0) / 2 ** 32
const points = Array.from({ length: 350 }, () => [random() * 359 - 179.5, random() * 178 - 89])
let checked = 0,
  failed = 0,
  errors = 0,
  rows = 0
function compareNumbers(a, b) {
  if (a instanceof Double) a = Number(a)
  if (b instanceof Double) b = Number(b)
  if (typeof a === 'number' && typeof b === 'number')
    return Math.abs(a - b) < 1e-6 + Math.abs(b) * 2e-12
  if (!a || !b || typeof a !== 'object' || typeof b !== 'object') return a === b
  return (
    Object.keys(a).length === Object.keys(b).length &&
    Object.keys(b).every((k) => Object.hasOwn(a, k) && compareNumbers(a[k], b[k]))
  )
}
async function compare(label, fn) {
  const results = []
  for (const db of dbs) {
    try {
      results.push(await fn(db))
    } catch (e) {
      const code = e.writeErrors?.[0]?.code ?? e.code
      if (typeof code !== 'number') throw e
      results.push({ error: code })
    }
  }
  if (results[0]?.error) errors++
  if (Array.isArray(results[0])) rows += results[0].length
  for (const [i, result] of results.slice(1).entries()) {
    if (compareNumbers(result, results[0])) continue
    const expected = results[0]
    const index =
      Array.isArray(result) && Array.isArray(expected)
        ? Math.max(
            0,
            result.findIndex((v, i) => !compareNumbers(v, expected[i])),
          )
        : -1
    if (failed++ < 50)
      console.error(
        JSON.stringify([
          label,
          i ? 'driver' : 'embedded',
          index,
          index >= 0
            ? [expected.length, result.length, expected[index], result[index]]
            : [expected, result],
        ]).slice(0, 490),
      )
  }
  checked++
}
async function setup(name, locations, key, options) {
  for (const db of dbs) {
    const c = db.collection(name)
    await c.insertMany(locations.map((p, _id) => ({ _id, p, g: _id % 3 })))
    if (key) await c.createIndex(key, options)
  }
}
async function find(name, filter, options = {}, ordered = false) {
  await compare([name, filter, options], async (db) => {
    const docs = await db.collection(name).find(filter, options).toArray()
    if (!ordered) docs.sort((a, b) => a._id - b._id)
    return options.projection ? docs : docs.map((d) => d._id)
  })
}
const geo = (name, spec, after = [], opts = {}) =>
  compare([name, spec], (db) =>
    db
      .collection(name)
      .aggregate([{ $geoNear: spec }, ...after], opts)
      .toArray(),
  )
const legacy = [
  {
    $box: [
      [2, 2],
      [0, 0],
    ],
  },
  { $center: [[0, 0], 2] },
  { $centerSphere: [[0, 0], 0.035] },
  { $polygon: square },
  {
    $polygon: [
      [-2, -2],
      [2, 0],
      [-2, 2],
    ],
  },
]
const spherical = [
  poly(square),
  poly(outer, hole),
  multi,
  poly(dateLine),
  poly([
    [-120, 80],
    [0, 80],
    [120, 80],
    [-120, 80],
  ]),
]
const basic = { near: [0.317, 0.219], distanceField: 'dist' }
try {
  await setup('plain', [
    ...geometries,
    [
      [1, 1],
      [5, 5],
    ],
    [
      [1, 1],
      [2, 2],
    ],
    'bad',
    false,
    1,
    [181, 0],
  ])
  await setup('shape', geometries, { p: '2dsphere' })
  await setup(
    'plane',
    [
      ...points,
      [
        [1, 1],
        [2, 2],
      ],
      null,
      [],
    ],
    { p: '2d', g: 1 },
  )
  await setup(
    'world',
    points.map(([x, y], i) => (i % 2 ? point(x, y) : [x, y])),
    { g: 1, p: '2dsphere' },
  )
  for (const name of ['plain', 'shape', 'plane', 'world']) {
    for (const op of ['$geoWithin', '$within', '$geoIntersects']) {
      for (const arg of [
        ...legacy,
        ...spherical.map(($geometry) => ({ $geometry })),
        ...[
          point(1, 1),
          line([0, 0], [2, 2]),
          shape('MultiPoint', [
            [1, 1],
            [2, 2],
          ]),
          [1, 1],
        ].map(($geometry) => ({ $geometry })),
      ])
        await find(name, { p: { [op]: arg } })
    }
  }
  for (const name of ['plain', 'plane', 'shape', 'world']) {
    for (const op of ['$near', '$nearSphere']) {
      for (const arg of [
        [0.317, 0.219],
        point(0.317, 0.219),
        { $geometry: point(0.317, 0.219), $minDistance: 50, $maxDistance: 12000000 },
        [0.317, 0.219, 0.35],
      ]) {
        await find(name, { p: { [op]: arg } }, {}, name !== 'shape')
      }
    }
    for (const near of [[0.317, 0.219], point(0.317, 0.219)])
      for (const spherical of [true, false]) {
        for (const opt of [
          {},
          {
            query: { g: 1 },
            maxDistance: 80,
            minDistance: 0.01,
            distanceMultiplier: 3,
            includeLocs: 'details.point',
          },
        ]) {
          await geo(name, { near, spherical, distanceField: 'details.distance', ...opt }, [
            {
              $project: {
                details: 1,
                loc: { $meta: 'geoNearPoint' },
                d: { $meta: 'geoNearDistance' },
              },
            },
            ...(name === 'shape' ? [{ $sort: { _id: 1 } }] : [{ $limit: 15 }]),
          ])
        }
      }
  }
  for (let i = 0; i < 45; i++) {
    const x = random() * 358 - 179,
      y = random() * 170 - 85,
      rad = random() * 1.5 + 0.01
    await find('world', { p: { $geoWithin: { $centerSphere: [[x, y], rad] } } })
    await find(
      'world',
      { p: { $near: { $geometry: point(x, y), $maxDistance: rad * 6378100 } }, g: i % 3 },
      { limit: 7, skip: i % 4 },
      true,
    )
    await find(
      'plane',
      { p: { $near: [x, y], $maxDistance: rad * 100 } },
      { limit: 8, skip: i % 5 },
      true,
    )
    await find('plane', { p: { $geoWithin: { $center: [[x, y], rad * 60] } } })
    await geo('world', { near: point(x, y), key: 'p', distanceField: 'd', query: { g: i % 3 } }, [
      { $limit: 8 },
      { $project: { d: 1 } },
    ])
  }
  for (const spec of [
    1,
    {},
    { near: [0, 0] },
    { distanceField: 'd' },
    ...Object.entries({
      unknown: 1,
      limit: 1,
      num: 2,
      start: 1,
      uniqueDocs: true,
      includeLocs: 1,
      key: 3,
      spherical: 1,
      query: 3,
      maxDistance: -1,
      minDistance: -1,
      distanceMultiplier: -1,
      near: line([0, 0], [1, 1]),
      distanceField: '$x',
    }).map(([k, x]) => ({ ...basic, [k]: x })),
    ...[
      { maxDistance: '1' },
      { distanceMultiplier: '1' },
      { near: 9 },
      { distanceField: 1 },
      { distanceField: '' },
      { key: 'g' },
      { near: '$p' },
      { query: { p: { $near: [0, 0] } } },
      { maxDistance: { $add: [1, 2] } },
      { near: '$$origin' },
    ].map((x) => ({ ...basic, ...x })),
  ])
    await geo('plane', spec, [{ $limit: 2 }], { let: { origin: [3, 4] } })
  for (const clause of [
    { $near: [0, 0], $minDistance: 1, $maxDistance: 4 },
    { $nearSphere: [0, 0], $minDistance: 0.02 },
    { $near: [0, 0], $maxDistance: -1 },
    { $near: [0, 0], $minDistance: -1 },
    { $near: [0] },
    { $near: 1 },
    { $near: { x: 0, y: 0 } },
    { $near: { $geometry: line([0, 0], [2, 2]) } },
    { $geoNear: [0, 0] },
    { $maxDistance: 1 },
    { $near: [0, 0], $exists: true },
    { $near: [0, 1, -1] },
    { $geoWithin: { $center: [[0, 0], -1] } },
    {
      $geoWithin: {
        $polygon: [
          [0, 0],
          [1, 1],
        ],
      },
    },
    {
      $geoWithin: {
        $geometry: poly([
          [0, 0],
          [1, 0],
          [1, 1],
          [0, 1],
        ]),
      },
    },
  ])
    await find('plane', { p: clause }, { limit: 3 }, true)
  await setup(
    'metadata',
    [
      [0, 0],
      [3, 4],
    ],
    { p: '2d' },
  )
  const dist = { $meta: 'geoNearDistance' },
    loc = { $meta: 'geoNearPoint' }
  for (const middle of [
    [],
    [{ $addFields: { z: 1 } }],
    [{ $project: { g: 1 } }],
    [{ $replaceWith: { $literal: { a: 1 } } }],
    [{ $unset: 'g' }],
    [{ $unwind: '$p' }],
    [{ $group: { _id: '$g' } }, { $sort: { _id: 1 } }],
    [{ $sort: { _id: -1 } }],
    [{ $match: { g: 1 } }],
    [{ $limit: 1 }],
    [{ $project: { d: dist } }],
    [{ $lookup: { from: 'metadata', as: 'links', localField: 'g', foreignField: 'g' } }],
    [{ $setWindowFields: { sortBy: { g: 1 }, output: { r: { $rank: {} } } } }],
  ]) {
    await geo('metadata', { near: [0, 0], distanceField: 'd', distanceMultiplier: 2 }, [
      ...middle,
      { $project: { loc, raw: dist, d: 1, t: { $type: dist }, t2: { $type: '$d' } } },
    ])
  }
  const nq = { p: { $near: [1.234, 2.345] } }
  await find('plane', { $or: [nq, { g: 1 }] })
  await find('plane', { $and: [nq, nq] })
  await find(
    'plane',
    nq,
    { limit: 6, projection: { x: { $meta: 'geoNearDistance' }, y: { $meta: 'geoNearPoint' } } },
    true,
  )
  for (const stages of [
    [{ $match: nq }],
    [{ $facet: { t: [{ $geoNear: basic }] } }],
    [{ $match: { g: 1 } }, { $geoNear: basic }],
    [{ $match: {} }, { $geoNear: basic }, { $limit: 3 }],
    [
      { $limit: 3 },
      {
        $lookup: {
          from: 'plane',
          let: { pt: '$p' },
          pipeline: [{ $geoNear: { ...basic, near: '$$pt' } }, { $limit: 2 }],
          as: 'close',
        },
      },
    ],
  ])
    await compare(stages, (db) => db.collection('plane').aggregate(stages).toArray())
  for (const [i, [key, options = {}]] of [
    [{ p: '2dsphere' }, { unique: true }],
    [{ p: '2d' }, { unique: true }],
    [{ p: '2d' }, { bits: 0 }],
    [{ p: '2d' }, { bits: 33 }],
    [{ p: '2d' }, { min: 5, max: -2 }],
    [{ p: '2d' }, { min: -100, max: 120, bits: 16 }],
    [{ p: '2dsphere' }, { '2dsphereIndexVersion': 4 }],
    [{ p: '2dsphere' }, { '2dsphereIndexVersion': 2 }],
    [{ g: 1, p: '2d' }],
    [{ p: '2d', q: '2d' }],
    [{ p: '2dsphere', q: '2dsphere' }],
    [{ p: '2d', q: '2dsphere' }],
    [{ p: '2dsphere', q: 'hashed' }],
    [{ p: '2dsphere' }, { sparse: true }],
    [{ p: '2d' }, { bits: 'x' }],
    [{ p: '2dsphere' }, { min: -80, max: 70 }],
    [{ p: '2d', q: 1 }],
  ].entries())
    await compare([key, options], async (db) => {
      const c = db.collection('index' + i)
      await c.createIndex(key, options)
      const { v, ...spec } = (await c.indexes()).at(-1)
      return spec
    })
  for (const kind of ['2d', '2dsphere']) {
    for (const db of dbs) await db.collection(kind).createIndex({ p: kind })
    for (const [i, p] of [
      ...geometries,
      [
        [1, 1],
        [5, 5],
      ],
      [180, 0],
      [181, 0],
      [0, 91],
      ['1', 0],
      [1],
      1,
      'a',
      false,
      {},
      [null],
      point(0, 0, 0),
      { type: 'bad', coordinates: [0, 0] },
    ].entries())
      await compare(
        [kind, 'insert', p],
        async (db) => (await db.collection(kind).insertOne({ _id: i, p })).insertedId,
      )
  }
  for (const name of ['plain', 'shape', 'world'])
    for (const op of ['$geoWithin', '$geoIntersects']) {
      for (const type of [
        'EPSG:4326',
        'urn:ogc:def:crs:OGC:1.3:CRS84',
        'urn:x-mongodb:crs:strictwinding:EPSG:4326',
        'EPSG:0000',
      ]) {
        for (const ring of [square, square.slice().reverse()]) {
          const area = { ...poly(ring), crs: { type: 'name', properties: { name: type } } }
          await find(name, { p: { [op]: { $geometry: area } } })
        }
      }
    }
  for (const db of dbs) {
    const c = await db.createCollection('series', {
      timeseries: { timeField: 't', metaField: 'tag' },
    })
    await c.insertMany(
      [point(1, 1), point(0, 1), point(3, 4)].map((p, _id) => ({
        _id,
        p,
        t: new Date(1000 * _id),
        tag: { p },
      })),
    )
  }
  for (const key of ['p', 'tag.p', undefined])
    for (const option of [{}, { query: { g: 1 } }, { includeLocs: 'loc' }, { spherical: true }]) {
      const spec = { near: point(0.4, 0), distanceField: 'd', ...option }
      if (key) spec.key = key
      await geo('series', spec, [{ $project: { d: 1, loc: 1 } }])
    }
  for (const db of dbs) await db.collection('series').createIndex({ p: '2dsphere' })
  await geo('series', { near: point(0.4, 0), distanceField: 'd', key: 'p' }, [
    { $project: { d: 1 } },
  ])
  for (const [i, [key, options = {}]] of [
    [{ p: '2d' }],
    [{ t: '2dsphere' }],
    [{ 'tag.p': '2dsphere', p: '2dsphere' }],
    [{ q: '2dsphere' }, { '2dsphereIndexVersion': 2 }],
    [{ 'tag.p': '2dsphere' }],
    [{ p: '2dsphere', g: 1 }],
    [{ p: '2dsphere', q: '2dsphere' }],
    [{ x: '2dsphere' }, { '2dsphereIndexVersion': 3, hidden: true }],
  ].entries())
    await compare(['series', key, options], (db) =>
      db.collection('series').createIndex(key, { ...options, name: 'geo' + i }),
    )
  for (const name of ['series', 'system.buckets.series']) {
    await compare(['indexes', name], async (db) =>
      (await db.collection(name).listIndexes().toArray())
        .map(({ v, ...spec }) => spec)
        .sort((a, b) => a.name.localeCompare(b.name)),
    )
    await compare(['$indexStats', name], async (db) =>
      db
        .collection(name)
        .aggregate([{ $indexStats: {} }, { $project: { spec: 1 } }, { $sort: { 'spec.name': 1 } }])
        .toArray(),
    )
  }
  for (const [i, p] of [
    true,
    [],
    {},
    [1],
    [
      [1, 2],
      [3, 4],
    ],
    [0, 91],
    point(181, 0),
    shape('Unknown', [1, 1]),
    shape('MultiPoint', [[2, 2]]),
    [1, 2, 3],
    { type: 'Polygon' },
    { a: 1, b: 2 },
    line([1, 0], [3, 3]),
    'hi',
    null,
    point(3, 4),
  ].entries()) {
    await compare(['time-series point', p], async (db) => {
      const s = await db.createCollection('sensor' + i, { timeseries: { timeField: 't' } })
      await s.createIndex({ p: '2dsphere' })
      return (await s.insertOne({ _id: i, t: new Date(1234), p })).insertedId
    })
  }
  for (const shape of [
    poly(outer, [
      [1, 1],
      [5, 1],
      [1, 2],
      [1, 1],
    ]),
    poly([
      [0, 0],
      [1, 1],
      [1, 0],
      [0, 1],
      [0, 0],
    ]),
    poly(outer, hole, hole),
    line([0, 0], [0, 0]),
    point(181, 0),
    point(0, 91),
  ]) {
    await find('shape', { p: { $geoIntersects: { $geometry: shape } } })
    await compare(['invalid shape', shape], (db) =>
      db
        .collection('shape')
        .insertOne({ p: shape })
        .then(() => true),
    )
  }
  for (const n of ['shape', 'world', 'plane'])
    for (const [op, filter] of [
      ['countDocuments', { p: { $geoWithin: { $centerSphere: [[0, 0], 1] } } }],
      ['countDocuments', nq],
      [
        'distinct',
        {
          p: {
            $geoWithin: {
              $box: [
                [-30, -30],
                [30, 30],
              ],
            },
          },
        },
      ],
      ['distinct', { p: { $nearSphere: [0, 0] }, g: 1 }],
      ['count', { p: { $nearSphere: [0, 0] }, g: 1 }],
    ])
      await compare([n, op, filter], async (db) => {
        const c = db.collection(n)
        if (op === 'distinct') return (await c.distinct('g', filter)).sort()
        return op === 'count' && db !== local
          ? (await db.command({ count: n, query: filter })).n
          : c[op](filter)
      })
  console.log({ checked, errors, rows, failed })
  assert.equal(failed, 0)
} finally {
  await client.close()
  await server.close()
  await local.close()
  await oracle.close()
}
