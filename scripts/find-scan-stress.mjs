import assert from 'node:assert/strict'
import { setImmediate } from 'node:timers/promises'
import { addIndex, copyTable, select, store, table } from '../dist/indexes/indexes.js'

// Keep the cursors alive while collecting the previous version of the table.
// Explicit GC is limited to this standalone diagnostic.
function openScans() {
  const data = table()
  addIndex(data, { n: 1 })
  addIndex(data, { a: 1, n: 1 })
  addIndex(data, { b: 1, n: 1 })
  for (let n = 1; n <= 50000; n++) store(data, { _id: n, n, a: n % 2, b: 1 - (n % 2), z: 0 })
  const readers = []
  for (const options of [
    {},
    { hint: 'n_1' },
    { hint: 'n_1', sort: { n: -1 } },
    { hint: 'n_1', projection: { n: 1, _id: 0 } },
    { hint: 'n_1', min: { n: 1 }, max: { n: 49000 } },
    { hint: 'n_1', skip: 1 },
  ]) {
    const filter = options.hint ? { n: { $gte: 1 } } : {}
    const { scan, plan } = select(data, filter, options, {}, options, true)
    assert(scan)
    for (let i = 0; i < 101; i++) assert(scan.next())
    assert.equal(plan.totalDocsExamined, options.projection ? 0 : 101)
    assert.equal(plan.totalKeysExamined, options.hint ? 101 + (options.skip ?? 0) : 0)
    scan.suspend()
    const expected = options.sort ? 49899 : options.skip ? 103 : options.hint ? 101.5 : 102
    readers.push({
      scan,
      plan,
      expected,
      docs: options.projection ? 0 : 102,
      keys: options.hint ? 102 + (options.skip ?? 0) : 0,
    })
  }
  const either = { $or: [{ a: 1 }, { b: 1 }] }
  const sort = { n: 1 }
  for (const [filter, options, expected, docs, keys] of [
    [either, {}, 203, 102, 102],
    [either, { sort }, 101.5, 102, 103],
    [{ a: { $in: [0, 1] } }, { sort, hint: 'a_1_n_1' }, 101.5, 102, 103],
    [either, { sort, projection: { _id: 0, n: 1 } }, 101.5, 0, 103],
    [
      {
        $or: [
          { a: 1, z: 0 },
          { b: 1, z: 0 },
        ],
      },
      { sort },
      101.5,
      103,
      103,
    ],
  ]) {
    const { scan, plan } = select(data, filter, options, {}, options, true)
    assert.equal(
      plan.stage,
      options.sort ? 'SORT_MERGE' : 'OR',
      JSON.stringify({ filter, options }),
    )
    assert.equal(plan.totalKeysExamined, 0)
    for (let i = 0; i < 101; i++) assert(scan.next())
    assert.equal(plan.totalKeysExamined, keys - 1)
    scan.suspend()
    readers.push({ scan, plan, expected, docs, keys })
  }
  const current = copyTable(data)
  store(current, { _id: 50001, n: 101.5, a: 1, b: 0, z: 0 })
  const previous = [
    data,
    data.docs,
    ...[...data.indexes.values()].flatMap((index) => [index, index.buckets]),
  ].map((value) => new WeakRef(value))
  return { readers, current, previous }
}
const { readers, current, previous } = openScans()
for (let attempt = 0; attempt < 10; attempt++) {
  await setImmediate()
  global.gc()
  if (previous.every((ref) => ref.deref() === undefined)) break
}
assert(
  previous.every((ref) => ref.deref() === undefined),
  'An idle scan retained its previous trees',
)
for (const { scan, plan, expected, docs, keys } of readers) {
  scan.refresh(current)
  assert.equal(scan.next().n, expected)
  assert.equal(plan.totalDocsExamined, docs)
  assert.equal(plan.totalKeysExamined, keys)
}
console.log(
  readers.length,
  'scans of 50,000 records released their previous trees and resumed at the next key',
)
