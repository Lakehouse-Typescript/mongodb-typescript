import { EJSON } from '../dist/index.js'
import { readdir, readFile } from 'node:fs/promises'
import { join } from 'node:path'
import assert from 'node:assert/strict'
import { calculateObjectSize, serialize, deserialize, Decimal128 } from '../dist/bson/bson.js'
const dir = process.env.BSON_CORPUS
assert.ok(dir, 'Set BSON_CORPUS to the upstream bson-corpus/tests directory')
let count = 0,
  failures = 0
const files = (await readdir(dir)).filter((f) => f.endsWith('.json'))
assert.ok(files.length > 0)
function encoded(doc) {
  const options = { ignoreUndefined: false }
  const bytes = serialize(doc, options)
  assert.equal(calculateObjectSize(doc, options), bytes.length)
  return Buffer.from(bytes).toString('hex')
}
for (const f of files) {
  const data = JSON.parse(await readFile(join(dir, f), 'utf8'))
  function run(row, fn) {
    count++
    try {
      fn()
    } catch (e) {
      failures++
      if (failures <= 15) console.log(f, row.description, e.message.slice(0, 250))
    }
  }
  for (const row of data.valid ?? []) {
    for (const json of [row.canonical_extjson, row.degenerate_extjson].filter(Boolean))
      run(row, () => {
        const doc = EJSON.parse(json, { relaxed: false })
        assert.deepEqual(
          EJSON.serialize(doc, { relaxed: false }),
          JSON.parse(row.canonical_extjson),
        )
        if (!row.lossy) assert.equal(encoded(doc), row.canonical_bson.toLowerCase())
        if (row.relaxed_extjson)
          assert.deepEqual(EJSON.serialize(doc), JSON.parse(row.relaxed_extjson))
      })
    for (const bytes of [row.canonical_bson, row.degenerate_bson].filter(Boolean))
      run(row, () => {
        const doc = deserialize(Buffer.from(bytes, 'hex'), {
          promoteValues: false,
          bsonRegExp: true,
        })
        assert.equal(encoded(doc), row.canonical_bson.toLowerCase())
        if (data.bson_type === '0x13') {
          const decimal = JSON.parse(row.canonical_extjson).d.$numberDecimal
          assert.equal(doc.d.toString(), decimal)
          if (!row.lossy) assert.deepEqual(Decimal128.fromString(decimal).bytes, doc.d.bytes)
          if (row.degenerate_extjson)
            assert.equal(
              Decimal128.fromString(JSON.parse(row.degenerate_extjson).d.$numberDecimal).toString(),
              decimal,
            )
        }
      })
  }
  for (const row of data.decodeErrors ?? [])
    run(row, () => assert.throws(() => deserialize(Buffer.from(row.bson, 'hex'))))
  if (data.bson_type !== '0x13')
    for (const row of data.parseErrors ?? [])
      run(row, () => assert.throws(() => EJSON.parse(row.string, { relaxed: false })))
  if (data.bson_type === '0x13')
    for (const row of data.parseErrors ?? [])
      run(row, () => assert.throws(() => Decimal128.fromString(row.string)))
}
console.log(
  count - failures,
  '/',
  count,
  'BSON, Extended JSON and Decimal128 checks passed across',
  files.length,
  'files',
)
if (failures) process.exitCode = 1
