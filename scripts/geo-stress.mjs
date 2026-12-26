import { MongoDB } from '../dist/index.js'
import assert from 'node:assert/strict'
const db = MongoDB.memory({ ttlMonitorIntervalMS: 0 })
try {
  let state = 417
  const rand = () => (state = (Math.imul(state, 1664525) + 1013904223) >>> 0) / 4294967296
  const rad = Math.PI / 180
  for (const spherical of [false, true]) {
    const c = db.collection(spherical ? 'sphere' : 'plane')
    const location = () =>
      spherical
        ? [360 * rand() - 180, Math.asin(2 * rand() - 1) / rad]
        : [rand() * 8192 - 4096, rand() * 8192 - 4096]
    const rows = Array.from({ length: 20000 }, (_, i) => ({ _id: i, p: location(), g: i % 3 }))
    await c.insertMany(rows)
    await c.createIndex(
      { p: spherical ? '2dsphere' : '2d' },
      spherical ? {} : { min: -4096, max: 4096, bits: 32 },
    )
    const inspected = []
    const centers = spherical
      ? [
          [0, 90],
          [179.99, 0],
          [-135, -89.999],
          [-179.99, 20],
        ]
      : [
          [-4096, -4096],
          [0, 0],
          [4096, 4096],
          [2048, -2048],
        ]
    for (const origin of [...centers, ...Array.from({ length: 96 }, location)]) {
      const [x, y] = origin,
        [lon, lat] = origin.map((n) => n * rad)
      const limit = 5,
        skip = 3
      const query = { p: { [spherical ? '$nearSphere' : '$near']: origin }, g: 1 }
      const cursor = () => c.find(query).skip(skip).limit(limit)
      // Use a dot product to rank spherical positions independently of the engine’s distance formula.
      const scores = rows
        .filter((r) => r.g === 1)
        .map(({ p: [a, b], _id }) => ({
          id: _id,
          d: spherical
            ? 1 -
              (Math.sin(lat) * Math.sin(b * rad) +
                Math.cos(lat) * Math.cos(b * rad) * Math.cos(a * rad - lon))
            : Math.hypot(a - x, b - y),
        }))
      const expected = scores
        .sort((a, b) => a.d - b.d)
        .slice(skip, limit + skip)
        .map((r) => r.id)
      const actual = (await cursor().toArray()).map((r) => r._id)
      assert.deepEqual(actual, expected)
      const stats = await cursor().explain('executionStats')
      inspected.push(stats.totalDocsExamined)
    }
    inspected.sort((a, b) => a - b)
    console.log({
      spherical,
      documents: rows.length,
      independentChecks: inspected.length,
      medianDocsExamined: inspected[50],
      maxDocsExamined: inspected.at(-1),
    })
    assert(inspected.at(-1) < rows.length / 10, 'Selective near queries should prune distant cells')
    assert((await c.validate()).valid)
  }
} finally {
  await db.close()
}
