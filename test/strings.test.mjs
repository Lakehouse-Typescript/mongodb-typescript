import { test } from 'node:test'
import assert from 'node:assert/strict'
import { MongoClient } from 'mongodb'
import { MongoDB, Decimal128, Long, Double, BSONRegExp, BSONSymbol } from '../dist/index.js'
import { startServer } from '../dist/server.js'

async function sample(t) {
  const db = MongoDB.memory()
  t.after(() => db.close())
  const c = db.collection('text')
  await c.insertOne({ _id: 1, s: 'Aé🚀Zé', n: 3, pat: '(é)(.)?', opts: 'i', empty: '', nil: null })
  return c
}
const project = (c, fields, opts = {}) =>
  c.aggregate([{ $project: { _id: 0, ...fields } }], opts).next()
const errors = async (c, cases) => {
  for (const [v, code] of cases) await assert.rejects(project(c, { v }), { code })
}
test('UTF-8 bytes and code points preserve emoji, BOM, combining marks and embedded NULs', async (t) => {
  const c = await sample(t)
  const row = await project(c, {
    bytes: { $strLenBytes: '$s' },
    points: { $strLenCP: '$s' },
    forward: { $substrCP: ['$s', 1, 2] },
    rocket: { $substrBytes: ['$s', 3, 4] },
    rest: { $substr: ['$s', 3, -1] },
    mark: { $substrCP: ['ae\u0301', 2, 1] },
    bom: { $substrBytes: ['\ufeffabc', 0, 3] },
    nul: { $strLenBytes: '🚀\0é' },
    empty: { $substrCP: ['$missing', 0, 3] },
    long: { $substrBytes: ['abc', Long.MAX_VALUE, 1] },
    truncated: { $substrBytes: ['abcd', 1.9, 2.9] },
    rounded: { $substrBytes: ['abcd', Decimal128.fromString('1.5'), 1] },
  })
  assert.deepEqual(row, {
    bytes: 10,
    points: 5,
    forward: 'é🚀',
    rocket: '🚀',
    rest: '🚀Zé',
    mark: '\u0301',
    bom: '\ufeff',
    nul: 7,
    empty: '',
    long: '',
    truncated: 'bc',
    rounded: 'c',
  })
  await errors(c, [
    [{ $substrBytes: ['$s', 2, 0] }, 28656],
    [{ $substr: ['$s', 3, 1] }, 28657],
    [{ $substrBytes: ['$s', -1, 2] }, 50752],
    [{ $substrCP: ['$s', 0, -1] }, 34454],
    [{ $substrCP: ['$s', -1, 2] }, 34455],
    [{ $substrCP: ['$s', Decimal128.fromString('1.000000000000000001'), 1] }, 34451],
    [{ $substrCP: ['$s', 0, 2147483648] }, 34453],
    [{ $strLenCP: null }, 34471],
    [{ $strLenBytes: '$missing' }, 34473],
  ])
})
test('bounded string search distinguishes complete byte ranges from code-point start positions', async (t) => {
  const c = await sample(t)
  const bad = { $divide: ['$n', 0] }
  assert.deepEqual(
    await project(c, {
      bytes: { $indexOfBytes: ['$s', 'é', 2] },
      points: { $indexOfCP: ['$s', 'é', 2] },
      split: { $indexOfBytes: ['$s', '🚀', 3, 6] },
      cp: { $indexOfCP: ['$s', '🚀Z', 2, 3] },
      half: { $indexOfBytes: ['éa', 'a', 1] },
      zero: { $indexOfCP: ['', ''] },
      empty: { $indexOfCP: ['abc', '', 3] },
      end: { $indexOfBytes: ['abc', '', 3] },
      nil: { $indexOfCP: ['$missing', bad] },
      absent: { $concat: [null, bad] },
      nul: { $split: ['a\0b\0', '\0'] },
    }),
    {
      bytes: 8,
      points: 4,
      split: -1,
      cp: 2,
      half: 2,
      zero: 0,
      empty: -1,
      end: 3,
      nil: null,
      absent: null,
      nul: ['a', 'b', ''],
    },
  )
  await errors(c, [
    [{ $indexOfCP: ['$s', 'x', -1] }, 40097],
    [{ $indexOfBytes: ['$s', 'x', 1.5] }, 40096],
    [{ $indexOfBytes: ['$s', null] }, 40092],
    [{ $indexOfCP: ['$s'] }, 28667],
    [{ $concat: [1, null] }, 16702],
    [{ $split: ['abc', ''] }, 40087],
    [{ $split: [null, bad] }, 2],
  ])
})
test('case conversion, implicit formatting and comparison use MongoDB string rules', async (t) => {
  const c = await sample(t)
  assert.deepEqual(
    await project(
      c,
      {
        upper: { $toUpper: 'ßéΩiI' },
        lower: { $toLower: 'ÆİAẞ' },
        cmp: { $strcasecmp: ['á', 'Á'] },
        embedded: { $strcasecmp: ['a\0X', 'A\0z'] },
        missing: { $toLower: '$missing' },
        numbers: {
          $map: {
            input: [
              new Double(123456.5),
              new Double(123457.5),
              1e-7,
              new Double(1e6),
              -0,
              Long.MAX_VALUE,
              Decimal128.fromString('0.10'),
            ],
            in: { $substrCP: ['$$this', 0, 100] },
          },
        },
        date: { $toLower: new Date(0) },
      },
      { collation: { locale: 'en', strength: 1 } },
    ),
    {
      upper: 'ßéΩII',
      lower: 'Æİaẞ',
      cmp: 1,
      embedded: -1,
      missing: '',
      numbers: ['123456', '123458', '1e-07', '1e+06', '-0', '9223372036854775807', '0.10'],
      date: '1970-01-01t00:00:00.000z',
    },
  )
  await errors(c, [
    [{ $toUpper: true }, 16007],
    [{ $toLower: [] }, 16020],
    [{ $strcasecmp: ['a'] }, 16020],
  ])
})
test('trimming uses code point sets and replacement treats dollar syntax literally', async (t) => {
  const c = await sample(t)
  const pair = { input: '😀ééé😀', chars: '😀é' }
  assert.deepEqual(
    await project(
      c,
      {
        trim: { $trim: { input: '\0 \u200aOK\u00a0\u1680' } },
        keep: { $trim: { input: '\ufeffx\u200b' } },
        left: { $ltrim: pair },
        right: { $rtrim: pair },
        both: { $trim: pair },
        nil: { $trim: { input: null, chars: { $divide: ['$n', 0] } } },
        one: { $replaceOne: { input: 'aaaa', find: 'aa', replacement: { $literal: '$&' } } },
        many: { $replaceAll: { input: 'Éeée', find: 'e', replacement: { $literal: '$1' } } },
        all: { $replaceAll: { input: 'ab', find: '', replacement: '!' } },
      },
      { collation: { locale: 'en', strength: 1 } },
    ),
    {
      trim: 'OK',
      keep: '\ufeffx\u200b',
      left: 'éé😀',
      right: '😀éé',
      both: 'é',
      nil: null,
      one: '$&aa',
      many: 'É$1é$1',
      all: '!a!b!',
    },
  )
  await errors(c, [
    [{ $trim: { input: null, chars: { $divide: [1, 0] } } }, 2],
    [{ $trim: { input: 'x', chars: 4 } }, 50700],
    [{ $ltrim: { input: 3 } }, 50699],
    [{ $replaceAll: { input: null, find: 1, replacement: null } }, 51745],
    [{ $replaceOne: { input: 'x', find: 'x' } }, 51747],
    [{ $replaceAll: { input: 'é', find: '', replacement: '!' } }, 22],
  ])
})

test('regex matches count code points, preserve optional captures and advance on empty matches', async (t) => {
  const c = await sample(t)
  const spec = { input: '$s', regex: '$pat' }
  const first = { match: 'é🚀', idx: 1, captures: ['é', '🚀'] }
  const row = await project(c, {
    match: { $regexMatch: { input: '$s', regex: 'a', options: '$opts' } },
    first: { $regexFind: spec },
    all: { $regexFindAll: spec },
    zero: { $regexFindAll: { input: '🚀é', regex: '' } },
    last: { $regexFind: { input: '🚀é', regex: { $literal: '$' } } },
    none: { $regexFind: { input: '$missing', regex: 'x' } },
    missing: { $regexMatch: { input: '$missing', regex: 'x' } },
    empty: { $regexFindAll: { input: 'x', regex: null } },
    multi: { $regexFindAll: { input: 'a\nb\n', regex: '^', options: 'm' } },
  })
  assert.deepEqual(row, {
    match: true,
    first,
    all: [first, { match: 'é', idx: 4, captures: ['é', null] }],
    zero: [
      { match: '', idx: 0, captures: [] },
      { match: '', idx: 1, captures: [] },
    ],
    last: { match: '', idx: 2, captures: [] },
    none: null,
    missing: false,
    empty: [],
    multi: [
      { match: '', idx: 0, captures: [] },
      { match: '', idx: 2, captures: [] },
    ],
  })
})

test('regex syntax includes inline modifiers, quoting, Unicode classes and atomic groups', async (t) => {
  const c = await sample(t)
  for (const [input, regex, match, captures = []] of [
    ['AbC', '(?i)a(?-i)bC', 'AbC'],
    ['a.b', '\\Qa.b\\E', 'a.b'],
    ['é中α', '\\p{Greek}+', 'α'],
    ['é中α', '(*UCP)[[:alpha:]]+', 'é中α'],
    ['123ABC', '[[:^digit:]]+', 'ABC'],
    ['abc', '(?x) a #note\n b c', 'abc'],
    ['aba', '(?P<name>a)b(?P=name)', 'aba', ['a']],
    ['aabb', '(a++)(b+)', 'aabb', ['aa', 'bb']],
    ['abcc', '(?>ab)(c)\\1', 'abcc', ['c']],
    ['x\r\ny', '\\R', '\r\n'],
    ['a\rB', 'a.B', 'a\rB'],
  ]) {
    const { v } = await project(c, { v: { $regexFind: { input, regex } } })
    assert.equal(v.match, match, regex)
    assert.deepEqual(v.captures, captures, regex)
  }
  assert.equal((await project(c, { v: { $regexMatch: { input: 'aaa', regex: 'a++a' } } })).v, false)
})

test('regex filters share query options, matching of symbol and regex fields, and error handling', async (t) => {
  const c = await sample(t)
  await c.insertMany([
    { _id: 2, s: 'abc' },
    { _id: 3, s: new BSONSymbol('Abc') },
    { _id: 4, s: new BSONRegExp('abc', 'i') },
    { _id: 5, s: ['ABC'] },
    { _id: 6, s: 'a\nbc' },
  ])
  const ids = async (s) => (await c.find({ s }).sort({ _id: 1 }).toArray()).map((r) => r._id)
  assert.deepEqual(await ids({ $regex: 'abc', $options: 'i' }), [2, 3, 4, 5])
  assert.deepEqual(await ids({ $in: [/abc/i] }), [2, 3, 4, 5])
  assert.deepEqual(await ids({ $regex: 'a # comment\n b c', $options: 'ix' }), [2, 3, 5])
  assert.deepEqual(await ids({ $regex: 'a.bc', $options: 's' }), [6])
  for (const [q, code] of [
    [{ $regex: '(' }, 51091],
    [{ $regex: 'x', $options: 'g' }, 51108],
    [{ $regex: /a/i, $options: 'm' }, 51075],
    [{ $options: 'i', $regex: /a/m }, 51074],
  ])
    await assert.rejects(ids(q), { code })
  await errors(c, [
    [{ $regexMatch: { input: 'a', regex: '(' } }, 51111],
    [{ $regexFind: { input: 'a', regex: 'x\0' } }, 51109],
    [{ $regexFindAll: { input: 'a', regex: /x/i, options: 'i' } }, 51107],
    [{ $regexMatch: { input: '$n', regex: '$n' } }, 51104],
    [{ $regexFind: { input: '$s', regex: 'é'.repeat(8193) } }, 51111],
  ])
  await assert.rejects(
    c
      .aggregate([
        { $match: { _id: 0 } },
        { $project: { v: { $regexMatch: { input: '$s', regex: '(' } } } },
      ])
      .next(),
    { code: 51111 },
  )
})
test('official driver can filter, project and update multibyte strings', async (t) => {
  const server = await startServer()
  const client = new MongoClient(server.uri, { serverSelectionTimeoutMS: 10000 })
  t.after(async () => {
    await client.close()
    await server.close()
  })
  const c = client.db().collection('strings')
  await c.insertOne({ text: ' 🚀aBc ' })
  await c.updateOne({ text: { $regex: '(?i)abc' } }, [
    { $set: { text: { $trim: { input: '$text' } } } },
  ])
  const row = await c.findOne(
    { $expr: { $regexMatch: { input: '$text', regex: /abc/i } } },
    {
      projection: {
        _id: 0,
        at: { $indexOfBytes: ['$text', 'a'] },
        hit: { $regexFind: { input: '$text', regex: 'a.c' } },
      },
    },
  )
  assert.deepEqual(row, { at: 4, hit: { match: 'aBc', idx: 1, captures: [] } })
  await assert.rejects(project(c, { v: { $substrBytes: ['$text', 1, 1] } }), { code: 28656 })
})
