import assert from 'node:assert/strict'
import { MongoClient, ObjectId, Timestamp, Long, Decimal128, Double, Binary } from 'mongodb'
import {
  serialize as encode,
  deserialize as decode,
  EJSON,
  Code,
  BSONRegExp,
  BSONSymbol,
} from 'bson'
import { MongoDB, deserialize, serialize } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'
const { client, close } = await reference()
const embedded = MongoDB.memory()
const server = await startServer()
const driver = new MongoClient(server.uri, { serverSelectionTimeoutMS: 15000 })
const sources = [client.db('strings'), embedded, driver.db()].map((db) => db.collection('rows'))
const local = (v) =>
  deserialize(encode({ v }), { promoteLongs: false, preserveDoubles: 'integral', bsonRegExp: true })
    .v
let passed = 0,
  failed = 0,
  errors = 0,
  checkedRows = 0
async function check(label, makeCursor) {
  const results = await Promise.all(
    sources.map(async (c, i) => {
      try {
        const rows = await makeCursor(c, i === 1 ? local : (x) => x).toArray()
        return rows.map((row) =>
          Buffer.from(i === 1 ? serialize(row) : encode(row)).toString('hex'),
        )
      } catch (e) {
        if (!Number.isInteger(Number(e.code))) throw e
        return { error: Number(e.code) }
      }
    }),
  )
  try {
    assert.deepEqual(results[1], results[0])
    assert.deepEqual(results[2], results[0])
    passed++
    if (results[0].error) errors++
    else checkedRows += results[0].length
  } catch {
    failed++
    if (failed <= 45) {
      const j = Array.isArray(results[0])
        ? results[0].findIndex((v, i) => results[1][i] !== v || results[2][i] !== v)
        : 0
      const sample = (r) =>
        r.error ??
        (r[j] ? EJSON.stringify(decode(Buffer.from(r[j], 'hex'))).slice(0, 180) : 'empty')
      console.error(label.slice(0, 220), j, ...results.map(sample))
    }
  }
}
const expr = async (op, arg, opts = {}, empty = false) =>
  check(op + ' ' + JSON.stringify(arg), (c, input) =>
    c.aggregate(
      input([
        ...(empty ? [{ $match: { _id: 0 } }] : []),
        { $project: { _id: 0, v: { [op]: arg } } },
      ]),
      { promoteValues: false, ...opts },
    ),
  )
const many = async (op, args) => {
  for (const arg of args) await expr(op, arg)
}
const D = (v) => Decimal128.fromString(String(v)),
  L = (v) => Long.fromString(String(v)),
  F = (n) => new Double(n)
const doc = {
  _id: 1,
  s: 'Aé🚀Zé',
  es: '',
  ascii: 'abcABC',
  n: 3,
  z: null,
  pat: '(é)(.)?',
  opts: 'i',
  bad: 1,
  needle: 'é',
  empty: [],
  b: true,
  delim: ':',
  r: new BSONRegExp('a', 'i'),
}
const bad = { $divide: ['$n', 0] }
const val = [
  null,
  '$missing',
  false,
  true,
  0,
  1.2,
  F(1),
  -0,
  1e-7,
  1e21,
  1.2345678901234567,
  Infinity,
  -Infinity,
  NaN,
  D('0.10'),
  Long.MAX_VALUE,
  new Date(0),
  new Date(12345),
  new ObjectId('0102030405060708090abcde'),
  new Timestamp({ i: 2, t: 3 }),
  new Binary(new Uint8Array([1, 2])),
  new BSONRegExp('ab', 'i'),
  new Code('x'),
  new BSONSymbol('a'),
  {},
  [],
  ['abc'],
  '$s',
  'aßÆéΩαİ𝖊🛒A\0aA',
  '\uFEFFabc',
]
try {
  for (const [i, c] of sources.entries()) await c.insertOne(i === 1 ? local(doc) : doc)

  for (const op of ['$toUpper', '$toLower', '$strLenBytes', '$strLenCP'])
    for (const v of val) await expr(op, [v])
  for (const op of ['$substr', '$substrBytes', '$substrCP'])
    for (const v of val) await expr(op, [v, 0, 100])
  for (const op of ['$strcasecmp', '$split', '$concat'])
    for (const v of val) await expr(op, [v, 'a'])
  for (const op of ['$strcasecmp', '$split', '$concat'])
    await many(op, [
      [],
      ['abc'],
      ['a', 'b', 'c'],
      ['a', ''],
      ['', ''],
      ['A', 'a'],
      ['a', 'B'],
      ['c', 'B'],
      ['ä', 'Ä'],
      ['a\0x', 'A\0z'],
      ['a\0', 'A'],
      ['abc', null],
      ['abc', 1],
      [1, null],
      [null, 1],
      ['$missing', bad],
      [null, bad],
      [bad, null],
      ['$n', bad],
      ['$n', null],
      ['$n', '$missing'],
      ['ab::cd::', '::'],
      ['a\0b', '\0'],
    ])
  const bounds = [
    '1',
    null,
    '$missing',
    true,
    0,
    -1,
    -1.9,
    1.9,
    1.01,
    2,
    3,
    5,
    10,
    2147483647,
    2147483648,
    L(2),
    Long.MAX_VALUE,
    D('1.000000000000000001'),
    D('1.9'),
    D(-1.9),
    Infinity,
    NaN,
  ]
  for (const op of ['$substrBytes', '$substrCP']) {
    for (const b of bounds)
      for (const arg of [
        ['$ascii', b, 2],
        ['$ascii', 1, b],
      ])
        await expr(op, arg)
    await many(op, [
      [],
      ['x'],
      ['x', 2],
      ['x', 0, 1, 2],
      [null, 0, 1],
      [null, -1, -1],
      ['$s', 1, 2],
      ['$s', 1, 1],
      ['$s', 2, 0],
      ['$s', 3, 3],
      ['$s', 3, 4],
      ['$s', 5, -1],
      ['$s', 6, 42],
      ['$s', 8, 1],
      ['$s', 10, 1],
      ['$s', 11, 2],
      ['$s', 999, 1],
      ['$s', -1, null],
      ['$s', 1.1, 'x'],
      ['aé\0c', 1, 3],
      [{}, null, null],
      ['$missing', bad, 1],
    ])
  }
  for (const op of ['$indexOfBytes', '$indexOfCP']) {
    for (const b of bounds)
      for (const arg of [
        ['$ascii', 'b', b],
        ['$ascii', 'b', 1, b],
      ])
        await expr(op, arg)
    await many(op, [
      [],
      ['a'],
      ['a', 'b', 0, 1, 2],
      [null, 1],
      ['$missing', bad],
      [null, 'x', -1],
      [1, 'x'],
      ['x', null],
      ['x', 1],
      ['x', '$missing'],
      ['ab', 'bc', 0, 1],
      ['$s', 'é'],
      ['$s', 'é', 2],
      ['$s', 'Z', 2, 4],
      ['$s', '🚀', 3],
      ['$s', 'é', 4, 5],
      ['abc', '', 1, 0],
      ['abc', '', 1, 1],
      ['abc', '', 3],
      ['abc', '', 4],
      ['abc', '', 3, 9],
      ['', ''],
      ['', '', 1],
      ['', 'a'],
      ['a\0b', '\0'],
      ['\0\0', '\0', 1],
      ['éabc', 'a', 1],
      ['éabc', 'a', 0, 2],
      ['$s', 'é', -1, '$n'],
      [1, bad],
      ['x', 1, bad],
    ])
  }
  for (const op of ['$trim', '$ltrim', '$rtrim']) {
    await many(op, [
      null,
      'a',
      [],
      {},
      { input: 'a', x: 1 },
      { chars: 'x' },
      { input: null, chars: 1 },
      { input: 1, chars: null },
      { input: null, chars: bad },
      { input: '$missing', chars: bad },
      { input: '$n', chars: bad },
      { input: ' hello ', chars: '$missing' },
      { input: ' abc ', chars: null },
      { input: ' abc ', chars: 1 },
      { input: '  abc  ', chars: '' },
      { input: '\0 \t\nabc\u200B\u00A0 \0' },
      { input: '😀éßé😀', chars: 'é😀' },
      { input: 'aabb', chars: 'ba' },
    ])
    for (const n of [
      0, 8, 9, 10, 11, 12, 13, 28, 31, 32, 127, 133, 160, 5760, 6158, 8192, 8193, 8194, 8195, 8196,
      8197, 8198, 8199, 8200, 8201, 8202, 8203, 8232, 8233, 8239, 8287, 12288, 65279,
    ]) {
      const ch = String.fromCodePoint(n)
      await expr(op, { input: ch + 'X' + ch })
    }
  }
  for (const op of ['$replaceOne', '$replaceAll']) {
    const ok = { input: 'aaa', find: 'aa', replacement: 'Z' }
    await many(op, [
      null,
      [],
      {},
      'x',
      { input: 'abc' },
      { input: 'abc', find: 'a' },
      { input: 'abc', replacement: 'x' },
      { ...ok, x: 1 },
      ok,
      { ...ok, find: '' },
      { ...ok, input: '', find: '' },
      { ...ok, input: 'AaA', find: 'a' },
      { ...ok, find: 'a', replacement: { $literal: '$&-$1-$$' } },
      { ...ok, find: /a/i },
      { ...ok, input: null, find: 1 },
      { ...ok, input: 1, find: null },
      { ...ok, input: null, replacement: bad },
      { ...ok, input: 1, replacement: bad },
    ])
    for (const k of Object.keys(ok))
      for (const v of [null, '$missing', 1, false, [], {}, '$s']) await expr(op, { ...ok, [k]: v })
  }
  for (const op of ['$indexOfCP', '$indexOfBytes'])
    await many(op, [
      ['abc', '', 0, 0],
      ['abc', '', 0, 1],
      ['', '', 0, 0],
      ['', '', 0, 5],
      ['abc', '', 2, 5],
      ['abc', '', 7, 9],
      ['abc', 'bc', 1, 2],
      ['abc', 'bc', 1, 3],
      ['a🚀é', '🚀', 1, 2],
      ['éa', 'é', 0, 1],
      ['é', '', 1, 2],
      ['a🚀z', 'z', 0, 3],
      ['a🚀z', '🚀z', 1, 2],
      ['🚀a', 'a', 1, 1],
      ['aé', 'é', 0, 2],
    ])
  for (const op of ['$substrBytes', '$substrCP'])
    for (const v of [
      -0.9,
      -0.1,
      D('0.5'),
      D('1.5'),
      D('2.5'),
      D('-0.5'),
      D('NaN'),
      D('Infinity'),
      D('1E100'),
      F(2 ** 63),
      Long.MIN_VALUE,
      Long.MAX_VALUE,
    ])
      await expr(op, ['$ascii', v, 1])
  for (const op of ['$substrCP', '$toLower'])
    for (const v of [
      new Code('abc', { a: 1 }),
      new Timestamp({ i: 9, t: 1688777777 }),
      new Timestamp({ i: 9, t: 4294967295 }),
      new Date(-999999),
      F(1e6),
      F(1e-4),
      F(1e-5),
      F(123456.5),
      F(123457.5),
      F(-0),
      D('1.00E+5'),
      new BSONSymbol('A'),
    ])
      await expr(op, op === '$substrCP' ? [v, 0, 100] : [v])
  for (const op of ['$strLenCP', '$strLenBytes', '$toLower', '$toUpper'])
    await many(op, [[], [1, 2], ['$n'], ['$z'], ['$es']])
  for (const op of ['$replaceAll', '$replaceOne'])
    await many(op, [
      { input: 'hi', find: 'i', replacement: true },
      { input: null, find: null, replacement: true },
      { input: null, find: 1, replacement: false },
    ])

  for (const op of ['$substrBytes', '$substrCP'])
    for (const v of [null, -1, 3, '5', Infinity]) await expr(op, [bad, v, 5])
  for (const op of ['$substrBytes', '$substrCP'])
    for (const arg of [
      [{}, bad, 2],
      [{}, 2, bad],
      ['abc', 'x', bad],
      ['abc', null, bad],
      ['abc', -1, bad],
      ['abc', 1, D('NaN')],
      ['abc', 1, D('1E100')],
      ['abc', 1, D('-0.9')],
    ])
      await expr(op, arg)
  for (const op of ['$indexOfCP', '$indexOfBytes'])
    for (const arg of [
      ['a', '', 0, 0],
      ['𝄞', '', '1'],
      ['a', 'a', 0, 0],
      ['ééé', 'é', 1, 2],
      ['aaa', 'aaa', 0, 1],
      ['a', '', 1, 0],
    ])
      await expr(op, arg)
  for (const op of ['$toLower', '$substrCP'])
    for (const v of [
      new Date('0001-01-01T00:00:00.000Z'),
      new Date('1799-01-01T00:00:00.000Z'),
      new Date('9999-12-31T23:59:59.999Z'),
      new Date(8640000000000000),
      new Date(-8640000000000000),
    ])
      await expr(op, op === '$toLower' ? v : [v, 0, 100])

  const collation = { collation: { locale: 'en', strength: 1 } }
  for (const [op, v] of [
    ['$replaceOne', { input: 'Éeé', find: 'e', replacement: '_' }],
    ['$replaceAll', { input: 'Éeé', find: 'e', replacement: '_' }],
    ['$regexFindAll', { input: 'Éeé', regex: 'e' }],
    ['$indexOfCP', ['Éeé', 'e']],
    ['$indexOfBytes', ['Éeé', 'e']],
    ['$strcasecmp', ['é', 'e']],
  ])
    await expr(op, v, collation)
  for (const [op, v] of [
    ['$trim', {}],
    ['$replaceOne', { input: 'x', find: 'a' }],
    ['$split', ['x']],
    ['$strLenCP', []],
    ['$substrCP', []],
    ['$indexOfBytes', ['$s']],
    ['$regexMatch', { input: 'x', regex: '(' }],
    ['$regexFind', {}],
  ])
    await expr(op, v, {}, true)
  for (const [input, regex] of [
    ['aabb', '(a++)(b+)'],
    ['aabb', '(a|b)++'],
    ['ab', '(?>a|ab)b'],
    ['abcabc', '(?<name>abc)\\k<name>'],
    ['Éaɐαβ🍃', '\\p{Greek}+'],
    ['aa', '(?P<foo>a)(?P=foo)'],
    ['AAA', '[[:upper:]]+'],
    ['12é', '[[:^digit:]]+'],
    ['é3a国', '(*UCP)[[:alpha:]]+'],
    ['a_béß', '(*UCP)\\b\\w+\\b'],
    ['\n\n', '\\R'],
    ['àbcdé', '\\A\\p{L}+\\z'],
    ['thé café', '(?i)THÉ'],
    ['A<a>bé', '(?i)A(?-i)<a>'],
    ['Aaa', '(?i:a)(?-i:a)'],
    ['ΑΩ', '\\p{Script=Greek}+'],
    ['abc', '\\Qabc\\E'],
    ['a.b', 'a\\.b'],
    ['a\0b', 'a\\x00b'],
    ['😀é', '(?=.)'],
    ['a\u2000b', '\\h'],
    ['a\nb\n', '(?m)^.*$'],
    ['a\nb\n', '(?s)^.*$'],
    ['b\n', '(?m)^b$'],
    ['a\r\nb', '(?m)^.+$'],
    ['<hello>', '(?<=<)[^>]+(?=>)'],
    ['abc', '(a)(?:z|(b))(c)'],
    ['abc', '(?i)(?:A|B|C)'],
    ['a+b', '\\Qa+b\\E'],
    ['aaa', 'a++a'],
    ['ababc', '(ab)++c'],
    ['éé', '(é)\\1'],
    ['12abc34', '(\\d+)([A-Za-z]+)?'],
    ['abc', '(z)?(a)?(b)?(c)?'],
    ['abc', '\\x{61}'],
    ['a# b', '(?x)a \\# [ ] b'],
    ['one\ntwo', '\\Aone\\Rtwo\\z'],
  ])
    await expr('$regexFindAll', { input, regex })
  let seed = 737903
  const draw = (n) => {
    seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0
    return seed % n
  }
  const alphabet = [
    'a',
    'b',
    'é',
    '🛒',
    '😀',
    '\0',
    'ö',
    '𝄞',
    '中',
    '\n',
    'Α',
    'ß',
    ' ',
    '\u0301',
    '\ufeff',
    '~',
    '/',
    '0',
    '\t',
  ]
  const choose = () => alphabet[draw(alphabet.length)]
  const random = (n) => Array.from({ length: draw(n) }, choose).join('')
  for (let i = 0; i < 54; i++) {
    const text = random(18),
      start = draw(20),
      end = draw(24),
      needle = i % 3 === 0 ? random(3) : choose()
    for (const op of ['$substrCP', '$substrBytes', '$substr']) await expr(op, [text, start, end])
    for (const op of ['$indexOfCP', '$indexOfBytes']) await expr(op, [text, needle, start, end])
    for (const op of ['$trim', '$ltrim', '$rtrim'])
      await expr(op, { input: text, chars: random(8) })
    await expr('$replaceAll', { input: text, find: needle || ' ', replacement: random(4) })
    await expr('$regexFindAll', {
      input: text,
      regex: '(\\p{L}+)|(\\d+)|(.)',
      options: i % 2 ? 's' : '',
    })
  }
  const generated = Array.from({ length: 240 }, (_, i) => ({
    _id: i + 2,
    s: random(38),
    f: F((draw(2000000) - 1000000) * 10 ** (draw(560) - 280)),
    pat: ['.', '\\w+', '(\\p{L}+)?(.)', '(?=.)', '[[:digit:]]+', 'é|a', '\\s+', '\\p{L}'][i % 8],
    opts: ['', 'i', 'im', 'smx'][i % 4],
  }))
  for (const [i, c] of sources.entries()) await c.insertMany(i === 1 ? local(generated) : generated)
  const fields = {
    upper: { $toUpper: '$s' },
    lower: { $toLower: '$s' },
    cp: { $strLenCP: '$s' },
    bytes: { $strLenBytes: '$s' },
    raw: { $substrCP: ['$f', 0, 100] },
    matches: { $regexFindAll: { input: '$s', regex: '$pat', options: '$opts' } },
    idx: { $indexOfCP: ['$s', '😀'] },
    pos: { $indexOfBytes: ['$s', '😀'] },
    trim: { $trim: { input: '$s' } },
    split: { $split: ['$s', 'é'] },
  }
  for (const find of [false, true])
    await check('dynamic expressions ' + find, (c, input) =>
      find
        ? c.find({}, { projection: input(fields), promoteValues: false }).sort({ _id: 1 })
        : c.aggregate(input([{ $sort: { _id: 1 } }, { $project: fields }]), {
            promoteValues: false,
          }),
    )

  for (const c of sources) await c.deleteMany({ _id: { $gt: 1 } })

  for (const op of ['$regexMatch', '$regexFind', '$regexFindAll']) {
    const ok = { input: '$s', regex: '$pat' }
    await many(op, [
      null,
      [],
      {},
      'x',
      { input: 'abc' },
      { regex: 'x' },
      { ...ok, x: 1 },
      ok,
      { ...ok, regex: '' },
      { ...ok, input: '', regex: '' },
      { ...ok, regex: '^|$' },
      { ...ok, regex: '(?=.)' },
      { ...ok, regex: '(?=é)' },
      { ...ok, regex: '(.)?' },
      { ...ok, regex: '(' },
      { ...ok, regex: '[' },
      { ...ok, regex: 'a\0b' },
      { ...ok, input: 'a\0b', regex: '.' },
      { ...ok, input: 'abc', regex: /a/i, options: 'i' },
      { ...ok, regex: /a/i, options: '' },
      { ...ok, regex: /a/i, options: null },
      { ...ok, regex: /a/, options: 'i' },
      { ...ok, regex: '$r', options: 'i' },
      { ...ok, regex: '$r', options: null },
      { ...ok, regex: '$r', options: '' },
      { ...ok, input: null, regex: 1 },
      { ...ok, input: 1, regex: null },
      { ...ok, input: 1, regex: 1 },
      { ...ok, input: null, regex: '(' },
      { ...ok, input: '$n', regex: '(' },
      { ...ok, input: '$n', regex: 'x', options: 'g' },
      { ...ok, input: null, regex: bad },
      { ...ok, regex: null, options: 1 },
    ])
    for (const k of ['input', 'regex', 'options'])
      for (const v of [null, '$missing', 1, false, [], {}, '$s', '$opts'])
        await expr(op, { ...ok, [k]: v })
    for (const options of ['u', 'x', 'i', 'g', 'imxs', 'ii', 'y', 'I', 'l', '\0', 'i\0'])
      await expr(op, { input: '$s', regex: 'a', options })
  }
  for (const op of ['$regexFindAll', '$regexFind', '$regexMatch'])
    for (const regex of [
      '',
      'a*',
      '^',
      '$',
      'a|$',
      'a*?',
      '(?=b)',
      '\\Aabc\\z',
      '(?i)ABC',
      '(?i)a(?-i)bc',
      '(?i:ABC)',
      '(?<one>a)(b)?(z)?',
      '(.)\\1',
      '\\w+',
      '\\b',
      '\\p{L}+',
      'b|$',
      '(?<=a)b',
      '\\Qabc\\E',
      'a #comment\n b',
      '[a-z]++',
    ])
      await expr(op, { input: 'abc', regex })

  for (const op of ['$regexMatch', '$regexFindAll'])
    for (const arg of [
      { input: '$n', regex: '$n' },
      { input: '$n', regex: '$s', options: 'g' },
      { input: '$n', regex: '$s', options: '$s' },
      { input: '$n', regex: 'x', options: '$s' },
      { input: '$n', regex: '$z', options: '$n' },
      { input: '$z', regex: '$n', options: 'g' },
      { input: '$s', regex: null, options: 'g' },
      { input: '$s', regex: '$z', options: 'g' },
      { input: '$s', regex: '$r', options: '$opts' },
      { input: '$s', regex: '$pat', options: 'i' },
      { input: '$n', regex: '$missing' },
      { input: '$s', regex: 'a', options: 1 },
      { input: bad, regex: '(' },
      { input: 'xy\n', regex: '$' },
      { input: 'a\nb\n', regex: '.+' },
      { input: '\r\n', regex: '.' },
      { input: 'ÄäÆœß', regex: 'ä', options: 'i' },
      { input: 'éa🚀5', regex: '\\w+' },
      { input: 'éa🚀5', regex: '(*UCP)\\w+' },
    ])
      await expr(op, arg)

  for (const op of ['$regexFindAll', '$regexFind'])
    for (const arg of [
      { input: 'abc', regex: '(?=b)|(?=c)' },
      { input: 'abc', regex: 'a|(?=c)' },
      { input: 'abc', regex: { $literal: '$' } },
      { input: 'abc', regex: 'a|b|c|$' },
      { input: 'x\n', regex: { $literal: '$' } },
      { input: 'x\n', regex: 'x$' },
      { input: 'x\ry', regex: '.' },
      { input: 'x\u2028y', regex: '.' },
      { input: 'abc', regex: '[a-z]++b' },
      { input: 'aab', regex: '(?i)A+' },
      { input: 'f00,☁️ xy', regex: '(\\w+)' },
      { input: 'a', regex: '(?=a)(a)?(b)?' },
    ])
      await expr(op, arg)

  for (const op of ['$regexFindAll', '$regexFind', '$regexMatch'])
    for (const arg of [
      { input: '$missing', regex: '$n' },
      { input: '$n', regex: '(', options: '$opts' },
      { input: '$s', regex: '$r', options: 1 },
      { input: '$n', regex: '$r', options: 1 },
      { input: '$s', regex: null, options: 'a\0b' },
      { input: '$s', regex: '$missing', options: 'a\0b' },
      { input: null, regex: '$r', options: 'i' },
      { input: bad, regex: '$r', options: 'i' },
      { input: 'ab', regex: 'a?', options: 'xx' },
      { input: 'abc', regex: '(?P<foo>a)bc' },
      { input: 'abc', regex: '(?#Hello)a' },
      { input: 'a b#', regex: 'a\\ b\\#', options: 'x' },
      { input: 'a b#', regex: 'a [ ] b [#]', options: 'x' },
      { input: 'a\nb\n', regex: '^', options: 'm' },
      { input: 'ßÉÄü 99', regex: '[[:alpha:]]+' },
      { input: 'a b\r\nc', regex: '\\R' },
      { input: 'a\xA0b', regex: '\\s' },
      { input: '🚀éabc', regex: '\\p{L}+' },
      { input: 'ab', regex: '(?=b)|$' },
      { input: 'abc', regex: 'a(?i)bC' },
      { input: 'a b', regex: '(?x)a \\s b' },
    ])
      await expr(op, arg)

  for (const arg of [
    { input: '$s', regex: /a/i, options: 'g' },
    { input: '$s', regex: '(', options: 'g' },
    { input: '$s', regex: 1, options: 1 },
    { input: '$s', regex: null, options: 'xy' },
    { input: 'abc', regex: 'x', options: 'iii' },
    { input: 'abc', regex: 'x', options: 'sxxu' },
    { input: 'a', regex: '(?-i)a' },
    { input: 'abc', regex: '(?i)^ABC$' },
    { input: 'a', regex: 'a{2,1}' },
    { input: 'abc', regex: '\\x{61}' },
    { input: 'abc', regex: '[[:alpha:]]+' },
    { input: 'abc', regex: '(?i)(?<a>a)(?P<b>b)' },
    { input: 'xy', regex: '()()()' },
  ])
    await expr('$regexFindAll', arg)
  for (const arg of [
    { input: '$s', regex: '(' },
    { input: '$s', regex: 1 },
    { input: '$s', regex: 'a', options: 'g' },
    { input: '$s', regex: '$pat', options: 'g' },
    { input: '$s', regex: '$n' },
    { input: 1, regex: 'abc' },
    { input: null, regex: 1 },
  ])
    await expr('$regexMatch', arg, {}, true)
  for (const n of [8192, 8193, 16384, 16385])
    for (const ch of ['a', 'é']) await expr('$regexMatch', { input: 'abc', regex: ch.repeat(n) })
  // Overlapping captures exercise the server buffer limit with a small input.
  const wide = '(?=' + '('.repeat(64) + 'a{256}' + ')'.repeat(64) + ')a'
  for (const count of [6500, 6765, 6766, 6767, 6800, 7200])
    await expr('$size', { $regexFindAll: { input: 'a'.repeat(count + 255), regex: wide } })
  for (const regex of [
    '(?>ab)(c)\\1',
    '(?>a(b))\\1',
    '((a)++)(b)\\3',
    '(?<letter>a)\\k<letter>',
    '\\pL+',
    '(?>a(b)++)',
    '((ab)++)(c)',
    'a(?i:b)C',
  ])
    await expr('$regexFindAll', { input: 'abbccaabcababcc', regex })
  const subjects = [
    'abc',
    'ABC',
    'Abcd',
    'a\nbc',
    'ABC\n',
    new BSONRegExp('abc', 'i'),
    new BSONRegExp('abc', ''),
    new BSONSymbol('abc'),
    ['abc'],
    123,
    null,
    'ÄÉ',
    'a\rb',
    'A B',
    '🛒🚀',
    'a\nb',
  ]
  for (const [i, c] of sources.entries()) {
    await c.deleteMany({})
    const rows = subjects.map((x, _id) => ({ _id, x }))
    await c.insertMany(i === 1 ? local(rows) : rows)
  }
  const query = async (arg) =>
    check('query ' + JSON.stringify(arg), (c, input) =>
      c.find(input({ x: arg }), { projection: { _id: 1 }, promoteValues: false }).sort({ _id: 1 }),
    )
  for (const arg of [
    /abc/,
    /abc/i,
    { $regex: 'abc' },
    { $regex: 'abc', $options: 'i' },
    { $regex: /abc/ },
    { $regex: /abc/i },
    { $regex: /abc/i, $options: 'i' },
    { $options: 'm', $regex: /abc/i },
    { $options: '', $regex: /abc/i },
    { $regex: '\\w+' },
    { $regex: '\\Aabc\\z' },
    { $regex: 'abc$', $options: 'i' },
    { $regex: 'a.b' },
    { $regex: '(?i)abc' },
    { $regex: '^..$' },
    { $regex: 'a #comment\n b c', $options: 'x' },
    { $regex: 'a\\ b', $options: 'xi' },
    { $regex: '(', $options: 'g' },
    { $regex: 'abc', $options: null },
    { $in: [/abc/i] },
    { $not: /abc/ },
  ])
    await query(arg)
  for (const arg of [
    { $regex: '(' },
    { $regex: 'abc', $options: 'g' },
    { $regex: 'a', $options: 'ii' },
    { $regex: 'a', $options: 'x' },
    { $regex: /a/i, $options: 'm' },
    { $regex: /a/i, $options: '' },
    { $regex: /a/, $options: 'i' },
    { $regex: null },
    { $regex: 'a', $options: 1 },
    { $regex: 'a\0b' },
    { $regex: 'a', $options: 'i\0' },
    { $regex: '(?i)abc' },
    { $regex: 'abc', $options: 'u' },
    { $regex: 'abc', $options: 'l' },
  ])
    await query(arg)

  console.log({ passed, failed, errors, checkedRows })
  if (failed) process.exitCode = 1
} finally {
  await driver.close()
  await server.close()
  await embedded.close()
  await close()
}
