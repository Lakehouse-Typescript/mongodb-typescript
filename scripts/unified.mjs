import assert from 'node:assert/strict'
export const version = (v) =>
  v.split('.').reduce((sum, n, i) => sum + Number(n) * 100 ** (2 - i), 0)
export function check(actual, expected, subset = false) {
  if (actual instanceof Map) actual = Object.fromEntries(actual)
  if (expected && typeof expected === 'object') {
    if ('$$unsetOrMatches' in expected) {
      if (actual !== undefined) check(actual, expected.$$unsetOrMatches, subset)
      return
    }
    if ('$$exists' in expected) {
      assert.equal(actual !== undefined, expected.$$exists)
      return
    }
    if (
      Array.isArray(expected.$$type) ||
      ['long', 'int', 'string', 'array', 'bool'].includes(expected.$$type)
    ) {
      const type =
        actual?._bsontype === 'Long'
          ? 'long'
          : Array.isArray(actual)
            ? 'array'
            : typeof actual === 'boolean'
              ? 'bool'
              : typeof actual === 'number'
                ? 'int'
                : typeof actual
      assert.ok(
        [expected.$$type].flat().includes(type),
        'Expected ' + expected.$$type + ', got ' + type,
      )
      return
    }
    if (expected.$$type === 'object') {
      assert.ok(actual && typeof actual === 'object')
      return
    }
    if (expected.$$type === 'double') {
      assert.equal(typeof actual, 'number')
      return
    }
    if ('$$type' in expected && expected.$$type === 'objectId') {
      assert.match(String(actual), /^[a-f0-9]{24}$/)
      return
    }
    assert.ok(
      actual && typeof actual === 'object',
      'Expected ' + JSON.stringify(expected) + ', got ' + String(actual),
    )
    if (!subset) {
      const required = Object.keys(expected).filter(
        (k) =>
          expected[k]?.$$exists !== false &&
          !(
            expected[k] &&
            typeof expected[k] === 'object' &&
            Object.hasOwn(expected[k], '$$unsetOrMatches')
          ),
      )
      for (const k of required) assert.ok(Object.hasOwn(actual, k), 'Missing ' + k)
      for (const k of Object.keys(actual))
        assert.ok(
          Object.hasOwn(expected, k) ||
            (k === 'didUpsert' && Object.hasOwn(expected, 'matchedCount')),
          'Unexpected field ' + k,
        )
    }
    for (const [k, v] of Object.entries(expected))
      check(actual[k], v, subset && Array.isArray(expected))
  } else assert.deepEqual(actual, expected)
}
