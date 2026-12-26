import assert from 'node:assert/strict'
import { MongoDB } from '../dist/index.js'
const db = MongoDB.memory({ ttlMonitorIntervalMS: 0 })
try {
  let seed = 1019
  const random = (n) =>
    Math.floor(((seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0) / 2 ** 32) * n)
  const token = () => 'term' + random(90)
  const sentence = () => Array.from({ length: 1 + random(6) }, token).join(' ')
  const rows = Array.from({ length: 20000 }, (_, i) => ({
    _id: i,
    section: i % 12,
    title: sentence(),
    paragraphs: [sentence(), sentence()],
  }))
  const c = db.collection('articles')
  await c.insertMany(rows)
  await c.createIndex(
    { section: 1, title: 'text', paragraphs: 'text' },
    { weights: { title: 4 }, default_language: 'none' },
  )
  const inspected = []
  // Compute scores directly from the original strings, including both array
  // elements. Each occurrence contributes half as much as the preceding one.
  function contribution(line, term) {
    const words = line.split(' ')
    let weight = 1,
      total = 0,
      seen = 0
    for (const word of words)
      if (word === term) {
        seen++
        total += weight
        weight /= 2
      }
    return ((total * (1 + seen / words.length)) / 2) * (line === term ? 1.1 : 1)
  }
  for (let i = 0; i < 150; i++) {
    const section = random(12),
      terms = [...new Set(Array.from({ length: 1 + (i % 3) }, token))],
      exclude = i % 2 ? token() : undefined
    const phrase = i % 4 === 0 ? terms.join(' ') : undefined
    const query = phrase ? '"' + phrase + '"' : terms.join(' ')
    const filter = { section, $text: { $search: query + (exclude ? ' -' + exclude : '') } }
    const skip = i % 7,
      limit = 5 + (i % 23)
    const expected = []
    let candidates = 0
    for (const row of rows) {
      if (row.section !== section) continue
      const fields = [row.title, ...row.paragraphs]
      const words = fields.join(' ').split(' ')
      if (!terms.some((term) => words.includes(term))) continue
      candidates++
      if (exclude && words.includes(exclude)) continue
      if (phrase && !fields.some((line) => line.includes(phrase))) continue
      let score = 0
      for (const term of terms.slice().sort()) {
        let part = 0
        for (const [j, line] of fields.entries())
          part += (j === 0 ? 4 : 1) * contribution(line, term)
        score += part
      }
      expected.push({ _id: row._id, score })
    }
    expected.sort((a, b) => b.score - a.score || a._id - b._id)
    const score = { $meta: 'textScore' }
    const cursor = () =>
      c.find(filter).sort({ score, _id: 1 }).project({ _id: 1, score }).skip(skip).limit(limit)
    const actual = await cursor().toArray()
    assert.deepEqual(
      actual.map(({ _id, score }) => ({ _id, score: Number(score) })),
      expected.slice(skip, skip + limit),
      JSON.stringify(filter),
    )
    const plan = await cursor().explain('executionStats')
    assert.equal(plan.totalDocsExamined, candidates)
    inspected.push(candidates)
  }
  assert((await c.validate()).valid)
  inspected.sort((a, b) => a - b)
  console.log({
    documents: rows.length,
    independentChecks: inspected.length,
    medianDocsExamined: inspected[75],
    maxDocsExamined: inspected.at(-1),
  })
} finally {
  await db.close()
}
