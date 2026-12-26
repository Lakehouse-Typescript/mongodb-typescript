import assert from 'node:assert/strict'
import { EmbeddedClient } from '../dist/index.js'

const client = new EmbeddedClient()
const admin = client.db('admin')
const databases = Array.from({ length: 4 }, (_, i) => client.db('tenant' + i))
const examples = Array.from({ length: 256 }, (_, i) => ({
  find: 'items',
  filter: { ['field' + Math.floor(i / databases.length)]: i },
  $db: databases[i % databases.length].databaseName,
}))
try {
  const rules = await Promise.all(
    examples.map((example, i) =>
      databases[i % databases.length].setQuerySettings(example, { reject: true, comment: i }),
    ),
  )
  assert.equal(new Set(rules.map((row) => row.queryShapeHash)).size, examples.length)
  const listed = await admin.querySettings({ showDebugQueryShape: true }).toArray()
  assert.equal(listed.length, examples.length)
  for (const row of listed)
    assert.deepEqual(row.representativeQuery, examples[row.settings.comment])
  const check = async (round) => {
    await Promise.all(
      examples.map(async (ex, i) => {
        const field = Object.keys(ex.filter)[0]
        const c = databases[i % databases.length].collection('items')
        const query = c.find({ [field]: 10000 + round })
        if (round < 4 || i % 2) await assert.rejects(query.next(), { code: 411 })
        else assert.equal(await query.next(), null)
      }),
    )
  }
  for (let round = 0; round < 4; round++) await check(round)
  await Promise.all(
    rules.map((row, i) =>
      i % 2
        ? admin.setQuerySettings(row.queryShapeHash, { queryFramework: 'classic' })
        : admin.removeQuerySettings(row.queryShapeHash),
    ),
  )
  for (let round = 4; round < 8; round++) await check(round)
  const remaining = await admin.querySettings().toArray()
  assert.equal(remaining.length, rules.length / 2)
  for (const { settings } of remaining) {
    assert.equal(settings.queryFramework, 'classic')
    assert.equal(settings.reject, true)
    assert.equal(settings.comment % 2, 1)
  }
  await Promise.all(remaining.map((row) => admin.removeQuerySettings(row.representativeQuery)))
  assert.equal(await admin.querySettings().next(), null)
  console.log(
    '256 concurrent settings across four databases, 2,048 reads and 384 updates or removals passed',
  )
} finally {
  await client.close()
}
