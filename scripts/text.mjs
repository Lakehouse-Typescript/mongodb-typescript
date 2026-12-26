import assert from 'node:assert/strict'
import { MongoClient } from 'mongodb'
import { MongoDB, Double } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'
const oracle = await reference(),
  server = await startServer({ database: 'search' })
const client = new MongoClient(server.uri),
  local = MongoDB.memory({ databaseName: 'search' })
const dbs = [oracle.client.db('search'), local, client.db()]
const text = ($search, options = {}) => ({ $text: { $search, ...options } })
const score = { $meta: 'textScore' }
let checked = 0,
  failed = 0,
  rows = 0,
  errors = 0
function equal(a, b) {
  if (a instanceof Double) a = Number(a)
  if (b instanceof Double) b = Number(b)
  if (typeof a === 'number' && typeof b === 'number') return Math.abs(a - b) < 1e-12
  if (!a || !b || typeof a !== 'object' || typeof b !== 'object') return a === b
  return (
    Object.keys(a).length === Object.keys(b).length &&
    Object.keys(a).every((k) => Object.hasOwn(b, k) && equal(a[k], b[k]))
  )
}
async function compare(label, run) {
  const results = []
  for (const db of dbs) {
    try {
      results.push(await run(db))
    } catch (error) {
      const code = error.writeErrors?.[0]?.code ?? error.code
      if (typeof code !== 'number') throw error
      results.push({ error: code })
    }
  }
  checked++
  const expected = results[0]
  if (expected?.error) errors++
  if (Array.isArray(expected)) rows += expected.length
  for (const [i, value] of results.slice(1).entries())
    if (!equal(expected, value)) {
      const idx =
        Array.isArray(value) && Array.isArray(expected)
          ? value.findIndex((x, i) => !equal(x, expected[i]))
          : -1
      if (failed++ < 85)
        console.error(
          JSON.stringify([
            i ? 'driver' : 'embedded',
            label,
            idx,
            idx < 0 ? expected : expected[idx],
            idx < 0 ? value : value[idx],
          ]).slice(0, 580),
        )
    }
}
async function setup(name, docs, key = { a: 'text' }, options = {}) {
  for (const db of dbs) {
    const c = db.collection(name)
    if (docs.length)
      await c.insertMany(
        docs.map((x, _id) => ({ _id, g: _id % 3, ...(typeof x === 'string' ? { a: x } : x) })),
      )
    if (key) await c.createIndex(key, options)
  }
}
const find = (name, filter, options = {}) =>
  compare([name, filter, options], (db) =>
    db
      .collection(name)
      .find(filter, { projection: { _id: 1, rank: score }, sort: { _id: 1 }, ...options })
      .toArray(),
  )
const agg = (name, stages) =>
  compare([name, stages], (db) => db.collection(name).aggregate(stages).toArray())
const docs = [
  'coffee',
  'Coffee',
  'COFFEE',
  'coffee!',
  'a coffee',
  'the coffee cups',
  'coffee coffee',
  'coffee coffee coffee',
  'coffee shops',
  'shops coffee and tea',
  'tea coffee coffee',
  'coffee with milk',
  'coffees',
  'coffee cup coffee cup',
  "coffee's",
  'coffee-shop',
  'tea',
  { a: ['coffee', 'coffee'] },
  { a: ['coffee', 'tea', 'coffee shop'] },
  { a: [['coffee tea'], ['tea']] },
  { a: { b: 'coffee' } },
  { a: 'coffee', b: 'coffee' },
  'red fox',
  'RED',
  'red',
  'Red Fox',
  'red foxes',
  'the quick brown fox jumps over the lazy dog',
  'red fox and blue fox',
  'red_fox',
  'blue-fox',
  'red+fox',
  "fox's café",
  'fox’café',
  'milk thé',
  'thé',
  'tea café',
  'cafÉ',
  'cafe',
  'café',
  'CAFÉ',
  'CAFÉS',
  'cafés',
  'Café Noir',
  'NOIR café',
  'cafe\u0301',
  'café-noir',
  'red blue',
  'red Blue',
  'blue red',
  'red green',
  'blue red,green',
  'café résumé',
  'resume',
  'Resumé',
  'résumés',
  'running',
  'runner',
  'runners',
  'ran',
  'runs',
  'RUN',
  'runS',
  'Run',
  'run',
  'run run run',
  'test.bucket',
  'red🙂fox',
  '🙂',
  'red,fox',
  'red|fox',
  'red fox red fox red fox red fox',
  'the a or an',
  'red  fox',
  'red—fox',
  'red#fox',
  'red\tfox',
  'red$fox',
  'red！fox',
  'red、fox',
  'red\u00a0fox',
  'red–fox',
  { a: null },
  { a: 2 },
  { a: [] },
  { a: [1, 'tea', ['coffee']] },
  { a: ['red', 'fox'], b: 'red fox' },
  { a: 'dogs', language: 'none' },
  { a: 'the fox', language: 'none' },
  { a: 'the', language: 'none' },
  { a: 'Coffee', b: 'Fox', language: 'en' },
  { a: 'Cafés', language: 'fr' },
  { a: 'tea', b: ['tea', 'cup', 'coffee', 'apple'] },
  {},
]
const queries = [
  '',
  'the',
  'the or a and',
  'a',
  'the -a',
  '-fox',
  'red',
  'fox',
  'foxes',
  'red fox',
  'red red',
  'Red fox',
  'fox -red',
  'red -fox',
  'red - fox',
  'red -blue-green',
  'red -blue,green',
  'red fox -green',
  'red -the',
  '"red fox"',
  '"Red Fox"',
  '"red  fox"',
  '"red" "fox"',
  '"red" fox',
  '"red" green',
  'red -"red fox"',
  'fox -"the"',
  '"the" fox',
  'red -red',
  'red -fox fox',
  'red-fox',
  'red_fox',
  'red+fox',
  "red'fox",
  'red fox"',
  '"red',
  '"" red',
  '"fox" -red',
  '"fox" -"foxes"',
  '-red -fox',
  'red🙂fox',
  '🙂',
  'coffee',
  'coffees',
  'coffee cup',
  'coffee coffee tea',
  'coffee -tea',
  'tea -"coffee"',
  'coffee "tea"',
  '"coffee" "tea"',
  '"coffee shop" milk',
  '"COFFEE SHOP"',
  "coffee's",
  'milk',
  'milk coffee -cup',
  'cafe',
  'CAFE',
  'CAFÉ',
  'CAFÉS',
  'café',
  'cafe\u0301',
  'cafés',
  '"café"',
  '"cafe noir"',
  'café -CAFÉ',
  'Café -cafe',
  'thé',
  'tea',
  'the tea café',
  'rerun',
  'run',
  'Run',
  'RUN',
  'runS',
  'running',
  'runners',
  'runs',
  '"run"',
  'dog',
  'dogs',
  'quick jump',
  '"quick brown" dog',
  'resume',
  'résumé',
  'résumés',
  'résumé -resume',
  'nonexistent',
  'bucket',
  'coffee\t-tea',
  'red\nfox',
]
const variants = [
  {},
  { $caseSensitive: true },
  { $diacriticSensitive: true },
  { $caseSensitive: true, $diacriticSensitive: true },
]
const langs = {
  da: 'og hus huset huse hund hunde bøger bog lærer',
  nl: 'de katten kat huis huizen lopen werken cafés gebergte',
  en: 'the running runners runner ran works worked work enjoying songs studies coffee',
  fi: 'ja talo talossa kissat kissa meillä talot',
  fr: 'le café cafés chante chanter chanteurs mange mangeais manger chevaux cheval école écoles garçons',
  de: 'und haus häuser bücher buch katze katzen straße strassen spielen spielte käse',
  hu: 'és ház házak házban kávé kutyák kutya',
  it: 'il casa case caffè ragazzi ragazzo mangiando mangiare gatti gatto',
  nb: 'og hus huset husene hunder hund arbeider arbeid',
  pt: 'de ações ação café cafés casas casa correr correndo português',
  ro: 'şi casa case zile zilele carte cărți câini',
  ru: 'и кошка кошки кошку собаки собака машины машина книги книга бегущий бегут',
  es: 'el café cafés gatos gato casas casa correr corriendo comer comiendo niños niño canciones canción',
  sv: 'och katt katter katten huset husen hus bilar bil',
  tr: 've kitap kitaplar kitapları ev evler evden İstanbul istanbul IĞDIR ığdır',
  none: 'the coffee coffees runs running cafés café dog dogs',
}
try {
  await setup('base', docs)
  for (const options of variants) for (const q of queries) await find('base', text(q, options))
  for (const v of [1, 2]) {
    await setup('legacy' + v, docs, { a: 'text' }, { textIndexVersion: v })
    for (const q of queries) await find('legacy' + v, text(q))
  }
  for (const [lang, words] of Object.entries(langs)) {
    const corpus = words.split(' ')
    await setup(
      'lang' + lang,
      [...corpus, ...corpus.map((x) => x.toUpperCase()), words],
      { a: 'text' },
      { default_language: lang },
    )
    for (const word of corpus) await find('lang' + lang, text(word))
    for (const options of variants) await find('lang' + lang, text(words, options))
    await find('lang' + lang, text(words, { $language: 'none' }))
  }
  const nested = [
    { a: { b: 'red', c: 'red' } },
    { a: [{ b: 'red' }, { c: 'red' }] },
    { a: [['red'], ['red', 'blue']] },
    { a: [{ b: ['red', 'blue'] }] },
    { a: ['red', { b: 'red' }, 3] },
    { a: { x: { b: 'red' } } },
    { a: 'red', language: 'en' },
    { a: { b: 'red', language: 'none' } },
    { language: 'english', a: ['red', 'red'] },
    { a: [{ b: 'red' }, { b: 'red' }] },
    { a: [{ b: ['red', 'red'] }] },
    {
      a: [
        { b: 'red fox', language: 'en' },
        { b: 'dogs', language: 'none' },
      ],
    },
    { a: 'fox', b: 'fox' },
    { a: 'red red', b: 'red blue' },
  ]
  for (const [i, [key, opts = {}]] of [
    [{ a: 'text' }],
    [{ 'a.b': 'text' }],
    [{ a: 'text', 'a.b': 'text' }],
    [{ '$**': 'text' }],
    [{ '$**': 'text' }, { weights: { 'a.b': 3, b: 2 } }],
    [{ a: 'text', b: 'text' }, { weights: { a: 3, b: 7 } }],
    [{ a: 'text' }, { weights: { b: 5 } }],
  ].entries()) {
    const name = 'fields' + i
    await setup(name, nested, key, opts)
    for (const query of [
      'red',
      'blue',
      'English',
      'fox',
      'fox red',
      'red -blue',
      'dogs',
      'red fox',
      '"red fox"',
      'red -"red fox"',
    ])
      await find(name, text(query))
    for (const [j, x] of [
      { a: { language: 9, b: 'red' } },
      { b: { language: 9 } },
      { a: [{ language: 'xx', b: 'red' }] },
      { a: { language: null } },
    ].entries())
      await compare([name, 'nested', j], (db) =>
        db
          .collection(name)
          .insertOne({ _id: j + 200, ...x })
          .then((r) => r.insertedId),
      )
  }
  await setup('prefix', docs, { g: -1, a: 'text', b: 'text', extra: 1 }, { weights: { b: 7 } })
  for (const condition of [
    {},
    { g: 1 },
    { g: null },
    { g: { $eq: 0 } },
    { g: { $in: [1] } },
    { g: { $in: [1, 2] } },
    { g: { $gt: 0 } },
    { $and: [{ g: 2 }] },
  ])
    for (const q of ['coffee', 'tea', 'red fox']) await find('prefix', { ...condition, ...text(q) })
  for (const [i, x] of [
    { g: [] },
    { g: [1], a: 'tea' },
    { extra: ['x'], a: 'tea' },
    { language: false },
    { language: null },
    { language: 'xx' },
    { language: [] },
    { language: 'en' },
    { language: 'None' },
  ].entries())
    await compare(['insert', x], (db) =>
      db
        .collection('prefix')
        .insertOne({ _id: 200 + i, ...x })
        .then((r) => r.insertedId),
    )
  const q = text('coffee tea')
  for (const filter of [
    { $text: 1 },
    { $text: {} },
    { $text: null },
    { $text: [] },
    text(4),
    text('red', { x: 2 }),
    text('red', { $caseSensitive: 1 }),
    text('blue', { $diacriticSensitive: 'true' }),
    text('red', { $language: 3 }),
    text('red', { $language: 'zz' }),
    { $and: [q, q] },
    { $or: [q, q] },
    { $or: [q, { _id: 23 }] },
    { $or: [q, { x: 5 }] },
    { $nor: [q] },
    { x: { $elemMatch: q } },
    { ...q, p: { $near: [1, 2] } },
    { $and: [q, { g: 1 }] },
    { $and: [q, { $or: [{ g: 1 }, { g: 2 }] }] },
  ])
    await find('base', filter)
  for (const opts of [
    { hint: 'a_text' },
    { hint: '_id_' },
    { hint: { $natural: 1 } },
    { sort: { $natural: 1 } },
    { sort: { s: score, _id: 1 } },
    { sort: { s: score, _id: -1 }, skip: 3, limit: 10 },
    { sort: { score: { $meta: 'random' } } },
    { returnKey: true },
  ])
    await find('base', q, opts)
  for (const stages of [
    [{ $match: { _id: 1 } }, { $match: q }],
    [{ $limit: 1 }, { $match: q }],
    [{ $match: q }, { $sort: { abc: score, _id: 1 } }, { $project: { s: score } }],
    [{ $match: q }, { $group: { _id: null, s: { $sum: score } } }],
    [{ $match: q }, { $project: { _id: 1 } }, { $project: { s: score } }, { $sort: { _id: 1 } }],
    [
      { $match: q },
      { $set: { n: 1 } },
      { $sort: { s: score, _id: 1 } },
      { $limit: 4 },
      { $project: { s: score, t: { $type: score } } },
    ],
    [{ $facet: { a: [{ $match: q }] } }],
    [{ $match: q }, { $facet: { top: [{ $project: { s: score } }, { $sort: { _id: 1 } }] } }],
    [
      { $limit: 1 },
      {
        $lookup: {
          from: 'base',
          pipeline: [{ $match: q }, { $project: { s: score } }, { $sort: { _id: 1 } }],
          as: 'hits',
        },
      },
    ],
    [
      { $limit: 1 },
      {
        $unionWith: {
          coll: 'base',
          pipeline: [{ $match: q }, { $project: { s: score } }, { $sort: { _id: 1 } }],
        },
      },
    ],
  ])
    await agg('base', stages)
  await setup('noIndex', ['test'], null)
  await setup('hidden', docs, { a: 'text' }, { hidden: true })
  await setup('partial', docs, { a: 'text' }, { partialFilterExpression: { g: 1 } })
  for (const name of ['noIndex', 'missing', 'base', 'hidden', 'partial', 'prefix'])
    for (const query of [q, { ...q, g: 1 }]) {
      await find(name, query)
      await compare(['count', name, query], (db) =>
        db.collection(name).countDocuments(query, { skip: 1, limit: 5 }),
      )
      await compare(['distinct', name, query], async (db) =>
        (await db.collection(name).distinct('g', query)).sort(),
      )
    }
  for (const [i, [key, opts = {}]] of [
    [{ a: 'text', b: 'text' }],
    [{ b: 'text', n: -1, a: 'text' }],
    [{ n: -1, a: 'text', b: 'text', s: 1 }, { weights: { b: 3, c: 2 } }],
    [{ '$**': 'text' }, { weights: { a: 10 } }],
    [{ 'a.$**': 'text' }],
    [{ a: 'text' }, { weights: { b: 4 } }],
    [{ a: 'text' }, { weights: { a: 1.7 } }],
    [{ a: 'text' }, { weights: { a: 0 } }],
    [{ a: 'text' }, { weights: { a: 100000 } }],
    [{ a: 'text' }, { weights: { a: 'x' } }],
    [{ a: 'text' }, { weights: 5 }],
    [{ a: 'text' }, { weights: '$**' }],
    [{ a: 'text' }, { default_language: 'bad' }],
    [{ a: 'text' }, { default_language: 'EN' }],
    [{ a: 'text' }, { default_language: 5 }],
    [{ a: 'text' }, { language_override: 5 }],
    [{ a: 'text' }, { language_override: 'a.b' }],
    [{ a: 'text' }, { language_override: '' }],
    [{ a: 'text' }, { textIndexVersion: 1 }],
    [{ a: 'text' }, { textIndexVersion: 2 }],
    [{ a: 'text' }, { textIndexVersion: 4 }],
    [{ a: 'text' }, { textIndexVersion: '3' }],
    [{ a: 'text' }, { unique: true }],
    [{ a: 'text' }, { sparse: true }],
    [{ a: 'text' }, { hidden: true }],
    [{ a: 'text' }, { collation: { locale: 'en' } }],
    [{ a: 'text', b: 'hashed' }],
    [{ a: 'text', b: '2dsphere' }],
    [{ _fts: 'text', _ftsx: 1 }, { weights: { a: 1 } }],
    [{ _fts: 'text' }],
    [{ a: 'text', b: 'text' }, { weights: { '$**': 2 } }],
    [{ a: 1 }, { weights: { a: 4 } }],
    [{ a: 'text' }, { default_language: 'none', weights: { a: 99999 } }],
    [{ _id: 'text' }],
    [{ '$**': 'text', a: 'text' }],
    [{ n: 1, '$**': 'text' }],
    [{ a: 'text' }, { weights: { a: 1 }, partialFilterExpression: { ok: true } }],
    [{ 'a.0': 'text' }],
    [{ a: 'text' }, { language_override: '$lng' }],
    [{ a: 'text' }, { default_language: 'turkish' }],
  ].entries()) {
    await compare(['index', i, key, opts], async (db) => {
      const c = db.collection('idx' + i)
      await c.createIndex(key, opts)
      const { v, ...spec } = (await c.listIndexes().toArray()).at(-1)
      return spec
    })
  }
  await setup('edits', ['fox fox', 'fox', 'fox red', 'green', 'fox blue'])
  const modified = { sort: { s: score, _id: 1 }, projection: { s: score, _id: 1, a: 1 } }
  for (const op of ['findOneAndUpdate', 'findOneAndReplace', 'findOneAndDelete']) {
    for (const returnDocument of ['after', 'before']) {
      await compare([op, returnDocument], (db) => {
        const options = { ...modified, returnDocument }
        const c = db.collection('edits')
        if (op === 'findOneAndDelete') return c.findOneAndDelete(text('fox'), modified)
        return c[op](
          text('fox'),
          op === 'findOneAndReplace' ? { a: 'fox dog' } : { $set: { a: 'fox dog' } },
          options,
        )
      })
      await find('edits', text('fox dog'))
    }
  }
  await compare(
    'updateMany',
    async (db) =>
      (await db.collection('edits').updateMany(text('fox'), { $set: { a: 'tiger' } }))
        .modifiedCount,
  )
  await find('edits', text('fox tiger'))
  await compare(
    'deleteMany',
    async (db) => (await db.collection('edits').deleteMany(text('tiger'))).deletedCount,
  )
  await find('edits', text('tiger'))
  for (const db of dbs)
    await db.createCollection('view', {
      viewOn: 'base',
      pipeline: [{ $match: q }, { $project: { s: score } }],
    })
  await compare('text view', (db) => db.collection('view').find().sort({ _id: 1 }).toArray())
  await find('view', q)
  for (const w of [
    'coffee\n-tea',
    'coffee\r-tea',
    'coffee\u00a0-tea',
    'coffee -tea\tshop',
    'coffee -"tea"shop',
    'coffee --tea',
    'coffee -"coffee shop',
    'red "blue -green"',
    'fox ""',
    'red .-fox',
    'red-fox',
    'red \"fox\"',
    'café fox coffee -tea',
    '-red"blue"',
  ])
    await find('base', text(w))
  for (const [i, version] of [1, 2, 3].entries()) {
    for (const lng of ['en', 'english', 'EN']) {
      const name = 'language' + i + lng
      await setup(
        name,
        ['the', 'run', 'runs', 'running', 'dogs', 'dog', 'a cat'],
        { a: 'text' },
        { textIndexVersion: version, default_language: lng },
      )
      for (const q of ['the', 'run', 'the run', 'running', 'dog']) await find(name, text(q))
    }
  }
  for (const query of [text('red'), text('fox red'), text('coffee tea'), text('fox dogs')]) {
    await find('base', query, {
      projection: { _id: 1, s: score, k: { $meta: 'sortKey' } },
      sort: { s: score, _id: 1 },
    })
  }
  await agg('base', [
    { $match: q },
    { $sort: { _id: 1 } },
    { $limit: 4 },
    {
      $lookup: {
        from: 'base',
        as: 'alt',
        let: { n: '$_id' },
        pipeline: [
          { $match: { ...text('coffee'), $expr: { $eq: ['$_id', '$$n'] } } },
          { $project: { s: score } },
        ],
      },
    },
    { $project: { s: score, alt: 1 } },
  ])
  const query = text('red fox')
  for (const filter of [
    { $or: [query] },
    { $or: [query, ...Array.from({ length: 70 }, (_, i) => ({ _id: i }))] },
    { $and: [{ g: 2 }, { $or: [query, { _id: 8 }] }] },
    { ...query, $expr: { $gte: [score, 0.8] } },
  ])
    await find('base', filter)
  for (const step of [
    { $group: { _id: null, top: { $top: { sortBy: { p: score, _id: 1 }, output: '$_id' } } } },
    {
      $group: { _id: null, top: { $topN: { n: 3, sortBy: { p: score, _id: 1 }, output: '$_id' } } },
    },
    {
      $setWindowFields: {
        sortBy: { s: score },
        output: { r: { $rank: {} }, d: { $denseRank: {} } },
      },
    },
    {
      $setWindowFields: {
        sortBy: { s: score, _id: 1 },
        output: { r: { $sum: score, window: { documents: ['unbounded', 'current'] } } },
      },
    },
    { $match: { $expr: { $gt: [score, 0.8] } } },
  ])
    await agg('base', [{ $match: query }, step, { $sort: { _id: 1 } }])
  const separators = [
    '@',
    '#',
    '$',
    '%',
    '&',
    '!',
    '^',
    '*',
    '_',
    '/',
    '+',
    '\\',
    '~',
    '|',
    '=',
    '<',
    '>',
    '\u00ad',
    '\u2027',
    '\u30fb',
    '\uff65',
    '\u2011',
    '\u00b7',
    '\u0387',
    '\u058a',
    '\u200b',
    '\u200d',
    "'",
    ' ',
    '\u2002',
    '\u3000',
    '\u2019',
    '\u2013',
    '\u1806',
    '\u2043',
    '\uFEFF',
  ]
  for (const version of [1, 2, 3]) {
    const name = 'separators' + version
    await setup(
      name,
      separators.map((ch) => 'foo' + ch + 'bar'),
      { a: 'text' },
      { textIndexVersion: version },
    )
    for (const query of ['foo', 'bar', 'foobar', ...separators.map((ch) => 'foo' + ch + 'bar')])
      await find(name, text(query))
  }
  await setup(
    'pages',
    Array.from({ length: 180 }, (_, i) => (i % 3 ? 'fox' : 'fox red')),
  )
  for (const options of [
    {},
    { limit: 2 },
    { limit: 2, projection: { s: score } },
    { limit: 2, sort: { s: score } },
    { limit: 2, skip: 2, projection: { _id: 1 } },
    { limit: 2, sort: { _id: 1 } },
    { limit: 2, skip: 2 },
  ]) {
    for (const words of ['fox', 'fox red', 'fox -red'])
      await compare(['page stats', words, options], async (db) => {
        const plan = await db
          .collection('pages')
          .find(text(words), options)
          .explain('executionStats')
        const { totalDocsExamined, totalKeysExamined, nReturned } = plan.executionStats ?? plan
        return { totalDocsExamined, totalKeysExamined, nReturned }
      })
  }
  console.log({ checked, errors, rows, failed })
  assert.equal(failed, 0)
} finally {
  await client.close()
  await server.close()
  await local.close()
  await oracle.close()
}
