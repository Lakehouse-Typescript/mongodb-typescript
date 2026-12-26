import assert from 'node:assert/strict'
import { MongoClient } from 'mongodb'
import {
  ObjectId,
  Timestamp,
  Double,
  Long,
  Decimal128,
  serialize as encode,
  deserialize as decode,
  EJSON,
} from 'bson'
import { MongoDB, serialize, deserialize } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'

const instants = [
  '1969-12-31T23:59:59.999Z',
  '1999-12-31T23:59:59.999Z',
  '2000-01-01T00:00:00Z',
  '2000-02-29T01:02:03.456Z',
  '2011-12-30T12:00:00Z',
  '2014-12-29T00:00:00Z',
  '2015-01-01T00:00:00Z',
  '2019-12-30T12:00:00Z',
  '2021-01-01T01:02:03.004Z',
  '2023-12-31T23:59:59.999Z',
  '2024-01-31T22:45:00Z',
  '2024-02-29T05:01:01Z',
  '2024-03-09T07:30:00Z',
  '2024-03-10T06:59:59.500Z',
  '2024-03-10T07:00:00Z',
  '2024-03-11T06:30:00Z',
  '2024-03-31T01:00:00Z',
  '2024-04-06T14:45:00Z',
  '2024-04-06T15:15:00Z',
  '2024-10-05T15:15:00Z',
  '2024-10-05T15:50:00Z',
  '2024-10-27T01:30:00Z',
  '2024-11-02T05:30:00Z',
  '2024-11-03T05:30:00Z',
  '2024-11-03T06:30:00Z',
  '2024-11-04T06:30:00Z',
  '2025-12-31T23:30:40Z',
  '2039-01-02T01:02:03.004Z',
].map((s) => new Date(s))
const samples = instants.map((date, i) => ({
  _id: i,
  date,
  end: instants[(i + 1) % instants.length],
  amount: (i % 5) - 2,
  timezone: i % 2 ? 'Asia/Kathmandu' : 'America/New_York',
  text: date.toISOString(),
}))
const parts =
  'year month dayOfMonth dayOfYear dayOfWeek hour minute second millisecond week isoWeekYear isoWeek isoDayOfWeek'.split(
    ' ',
  )
const units = 'year quarter month week day hour minute second millisecond'.split(' ')
const zones = [
  'UTC',
  '+05:45',
  '-0330',
  'Europe/Berlin',
  'America/New_York',
  'Australia/Lord_Howe',
  'Asia/Kathmandu',
  'Pacific/Apia',
  '$timezone',
]
const cases = []
function add(op, arg, invalid = false, all = false) {
  cases.push({ expr: { [op]: arg }, invalid, all })
}
for (const timezone of zones) {
  const d = { date: '$date', timezone }
  for (const part of parts) add('$' + part, d, false, true)
  for (const iso8601 of [false, true]) add('$dateToParts', { ...d, iso8601 }, false, true)
  for (const format of [undefined, '%Y-%m-%d %H:%M:%S.%L %w %U %j %G-W%V-%u %z %Z %B %b %%'])
    add('$dateToString', { ...d, ...(format && { format }) }, false, true)
  for (const unit of units) {
    for (const amount of [1, '$amount'])
      for (const op of ['$dateAdd', '$dateSubtract'])
        add(op, { startDate: '$date', unit, amount, timezone }, false, true)
    for (const startOfWeek of unit === 'week' ? ['Sunday', 'MON', 'fri'] : ['sunday']) {
      add(
        '$dateDiff',
        { startDate: '$date', endDate: '$end', unit, timezone, startOfWeek },
        false,
        true,
      )
      add(
        '$dateDiff',
        { startDate: '$end', endDate: '$date', unit, timezone, startOfWeek },
        false,
        true,
      )
      for (const binSize of [1, 2, 7])
        add('$dateTrunc', { ...d, unit, binSize, startOfWeek }, false, true)
    }
  }
}
for (const op of ['$toString', '$toLong', '$toDouble', '$toDecimal']) add(op, '$date', false, true)
for (const op of ['$toDate', '$dateFromString'])
  add(op, op === '$toDate' ? '$text' : { dateString: '$text' }, false, true)
for (const v of [
  new Timestamp({ t: 1610000000, i: 2 }),
  new ObjectId('654321abcde01234567890ff'),
]) {
  for (const part of parts) add('$' + part, v)
  add('$dateToParts', { date: v })
  add('$dateAdd', { startDate: v, amount: 5, unit: 'hour' })
  add('$toDate', v)
}
for (const v of [
  new Long(12345),
  new Double(1000),
  Decimal128.fromString('123.999'),
  -1.5,
  null,
  '2020-02-29',
])
  add('$toDate', v)
for (const v of [1, true, {}, 'not a date', '2023-02-29']) add('$toDate', v, true)
for (const timezone of [
  'UTC',
  'Etc/UTC',
  'GMT',
  '+00',
  '+0000',
  '-00:00',
  '+05:45',
  '-02',
  'EST',
  '-00:30',
  '+2369',
]) {
  add('$dateToString', { date: '$date', timezone })
  add('$dateToString', { date: '$date', timezone, format: '%z|%Z' })
}
for (const [timezone, dates] of [
  ['America/New_York', ['2024-03-10T02:30', '2024-11-03T01:30']],
  ['Europe/Berlin', ['2024-03-31T02:30', '2024-10-27T02:30']],
  ['Australia/Lord_Howe', ['2024-10-06T02:15', '2024-04-07T01:45']],
  ['Pacific/Apia', ['2011-12-30T00:00', '2011-12-30T12:00']],
]) {
  for (const dateString of dates) {
    const t = new Date(dateString + 'Z')
    add('$dateFromString', { dateString, timezone })
    add('$dateFromParts', {
      year: t.getUTCFullYear(),
      month: t.getUTCMonth() + 1,
      day: t.getUTCDate(),
      hour: t.getUTCHours(),
      minute: t.getUTCMinutes(),
      timezone,
    })
  }
}
for (const arg of [
  { year: 1 },
  { year: 99, month: 2, day: 28 },
  { year: 2020, month: 13, day: 0, hour: 25 },
  { year: 2024, month: 2, day: 30, millisecond: -1 },
  { year: 2024, day: -1, minute: -10, second: 90 },
  { isoWeekYear: 2020, isoWeek: 53, isoDayOfWeek: 5 },
  { isoWeekYear: 2021, isoWeek: 0, isoDayOfWeek: 8 },
  { isoWeekYear: 2024, isoWeek: 9, timezone: 'Asia/Tokyo' },
])
  add('$dateFromParts', arg)
for (const dateString of [
  '2023-Mar-05 noon',
  '2020-04-02 midnight',
  '3/4/69',
  '3/4/70',
  '9/4/06',
  '2019-03-08 17:15 GMT+0545',
  '2022-10-31T11:30.59.8',
  '2021-12-06T11:30.59',
  '2022-08-03 09:00 BST',
  '2022-05-01 12:30 M',
  '2020-04-09 09:00 P',
  '2020-04-04 3pm',
  'Dec 30, 2020 04pm',
  '2023-01-03 PDT',
  '2023-01-01 12:00 GMT-03:30',
  '2023-01-02T12:34:56.9991z',
  '2020-07-29 12:34:56 +0530',
  '2023-01-01T10:15+730',
  '2024-02',
  '20240229',
  '2024-1-2',
  '2024-02-01T02:03:04.123456Z',
  '2024-01-01T12',
  '2024-01-01Z',
  '2020-W53-5',
  '02/29/2024',
  '01-03-2020',
  'Mar 4 2018',
  'July 4, 2021 3:30 PM',
  '30 Jan 2024',
  'Fri, 01 Jan 2021 04:00:00 GMT',
  '2018-03-15 +04:00',
  '2021-01-01 12:00 EST',
  '2024-01-01T01:00:00.999-02:30',
])
  add('$dateFromString', { dateString })
for (const [dateString, format] of [
  ['2021-W00-1', '%G-W%V-%u'],
  ['2021-W54-1', '%G-W%V-%u'],
  ['2021-W01-0', '%G-W%V-%u'],
  ['2021-W01-8', '%G-W%V-%u'],
  ['2021-07-07', '%G-%m-%d'],
  ['2021-3-1 10:1:02', '%Y-%m-%d %H:%M:%S'],
])
  add('$dateFromString', { dateString, format }, true)
for (const [dateString, format] of [
  ['2021', '%G'],
  ['2021.4', '%G.%u'],
  ['2021-W1-3', '%G-W%V-%u'],
  ['2017-04-10 23:04:05 BST', '%Y-%m-%d %H:%M:%S %z'],
  ['2021-1-2', '%Y-%m-%d'],
  ['2024-02-29 12:03:45.1', '%Y-%m-%d %H:%M:%S.%L'],
  ['20240310', '%Y%m%d'],
  ['01-March-2020', '%d-%b-%Y'],
  ['10/Feb/2021', '%d/%B/%Y'],
  ['2021-001', '%Y-%j'],
  ['2020-W53-5', '%G-W%V-%u'],
  ['2020-W53', '%G-W%V'],
  ['2020-02-01 +330', '%Y-%m-%d %Z'],
  ['2020-02-01 +05:30', '%Y-%m-%d %z'],
  ['2020-02-01 Z', '%Y-%m-%d %z'],
  ['2024%02%11', '%Y%%%m%%%d'],
])
  add('$dateFromString', { dateString, format })
for (const dateString of [
  '2024-02-28 11:00 J',
  '2023-01-03junk',
  '2023-01-01T00:00:00.123+12:60',
  '2024',
  '2024-02-30',
  '2023-02-29',
  '2024-13-10',
  '2024-03-02T23:59:60Z',
  '2019-12-31 24:00',
  '12:34:56',
  'bad',
  123,
  false,
]) {
  add('$dateFromString', { dateString }, true)
  add('$dateFromString', { dateString, onError: '$text' })
}
for (const [op, base] of Object.entries({
  $dateAdd: { startDate: '$date', unit: 'day', amount: 2 },
  $dateSubtract: { startDate: '$date', unit: 'day', amount: 2 },
  $dateDiff: { startDate: '$date', endDate: '$date', unit: 'day' },
  $dateTrunc: { date: '$date', unit: 'day' },
  $dateFromParts: { year: 2020 },
  $dateToParts: { date: '$date' },
  $dateToString: { date: '$date' },
  $dateFromString: { dateString: '$text' },
  $year: { date: '$date' },
})) {
  for (const arg of [
    {},
    { ...base, bad: true },
    { ...base, timezone: 'Neverland' },
    { ...base, timezone: 4 },
    { ...base, timezone: 'america/new_york' },
  ])
    add(op, arg, true)
  add(op, null, op !== '$year')
  add(op, { ...base, timezone: null })
  for (const key of Object.keys(base)) {
    const missing = { ...base }
    delete missing[key]
    add(op, missing, true)
    add(op, { ...base, [key]: 'invalid' }, true)
    add(op, { ...base, [key]: null })
  }
}
for (const arg of [
  { year: 0 },
  { year: 10000 },
  { isoWeekYear: 0 },
  { year: 2020, isoWeek: 2 },
  { isoWeekYear: 2020, month: 1 },
  { year: 2020, month: 32768 },
  { year: 2020, day: -32769 },
  { year: 2020, hour: 40000 },
  { year: 2020, month: 1.5 },
])
  add('$dateFromParts', arg, true)
for (const arg of [[], ['$date', '$date'], { date: 2 }]) add('$year', arg, true)
for (const arg of [['$date'], { $literal: new Date(0) }]) add('$year', arg)
for (const binSize of [0, -1, 1.5, '1'])
  add('$dateTrunc', { date: '$date', unit: 'day', binSize }, true)
for (const startOfWeek of ['X', 4])
  for (const op of ['$dateTrunc', '$dateDiff'])
    add(
      op,
      {
        ...(op === '$dateTrunc' ? { date: '$date' } : { startDate: '$date', endDate: '$end' }),
        unit: 'week',
        startOfWeek,
      },
      true,
    )
for (const op of ['$dateToString', '$dateFromString']) {
  const arg = op === '$dateToString' ? { date: '$date' } : { dateString: '$text' }
  for (const format of [42, 'bad %', '%q']) add(op, { ...arg, format }, true)
  add(op, { ...arg, format: null })
  add(op, { [Object.keys(arg)[0]]: null, onNull: 'fallback' })
}
add('$dateFromString', { dateString: '$text', timezone: 'America/New_York' }, true)
add('$dateFromString', { dateString: '$text', timezone: 'UTC' })
add('$dateToParts', { date: '$date', iso8601: 'no' }, true)
add('$dateFromString', {
  dateString: '$text',
  onError: { $divide: ['$amount', 0] },
  onNull: { $divide: ['$amount', 0] },
})
add('$dateSubtract', { startDate: '$date', unit: 'millisecond', amount: Long.MIN_VALUE }, true)
for (const v of [
  { $literal: { toString: 'data' } },
  '-9223372036854775808',
  Long.MAX_VALUE,
  Decimal128.fromString('-9223372036854775808'),
  Decimal128.fromString('2020.0000000000000001'),
  new Double(1e20),
]) {
  add('$dateFromParts', { year: v }, true)
  add('$dateSubtract', { startDate: '$date', unit: 'year', amount: v }, true)
  add('$dateTrunc', { date: '$date', unit: 'day', binSize: v }, true)
}
for (const n of ['1.999999999999999999', '-0.99999999999999999', '-2.999999999999999999'])
  add('$toDate', Decimal128.fromString(n))
add('$dateAdd', {
  startDate: new Date(-8000000000000000),
  unit: 'millisecond',
  amount: Long.fromString('10000000000000001'),
})

const { client, close } = await reference()
const local = MongoDB.memory()
const server = await startServer()
const driver = new MongoClient(server.uri, { promoteLongs: false, serverSelectionTimeoutMS: 10000 })
const dbs = [client.db('dates'), local, driver.db()]
const toEmbedded = (value) =>
  deserialize(encode({ value }), { promoteLongs: false, preserveDoubles: 'integral' }).value
let passed = 0,
  failed = 0,
  errors = 0,
  rowsChecked = 0
try {
  for (const db of dbs) await db.collection('samples').insertMany(samples)
  for (const { expr, all, invalid } of cases) {
    const pipeline = [
      ...(all ? [] : [{ $limit: 1 }]),
      { $project: { v: expr } },
      { $set: { kind: { $type: '$v' } } },
      { $sort: { _id: 1 } },
    ]
    const results = await Promise.all(
      dbs.map(async (db) => {
        try {
          let rows = await db
            .collection('samples')
            .aggregate(db === local ? toEmbedded(pipeline) : pipeline)
            .toArray()
          if (db === local) rows = decode(serialize({ rows }), { promoteLongs: false }).rows
          return EJSON.serialize(rows, { relaxed: false })
        } catch (e) {
          return { error: e.code ?? String(e) }
        }
      }),
    )
    try {
      assert.equal(
        !!results[0].error,
        invalid,
        'Unexpected reference outcome ' + JSON.stringify(results[0]).slice(0, 130),
      )
      if (invalid) errors++
      else assert.equal(results[0].length, all ? samples.length : 1)
      for (const [i, label] of [
        [1, 'embedded'],
        [2, 'driver'],
      ]) {
        if (invalid || results[i].error) assert.deepEqual(results[i], results[0], label)
        else {
          assert.equal(results[i].length, results[0].length, label)
          for (let j = 0; j < results[0].length; j++)
            assert.deepEqual(
              results[i][j],
              results[0][j],
              label + ' ' + samples[j].date.toISOString(),
            )
        }
      }
      passed++
      rowsChecked += results[0].length ?? 0
    } catch (e) {
      failed++
      console.error(JSON.stringify(expr), e.message.slice(0, 365))
    }
  }
  // Vary the unit, zone and bin size per row to exercise dynamic expressions.
  let seed = 97251
  const rand = () => (seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0)
  const sample = () =>
    new Date(
      Date.UTC(
        1910 + (rand() % 178),
        rand() % 12,
        (rand() % 31) + 1,
        rand() % 24,
        rand() % 60,
        rand() % 60,
        rand() % 1000,
      ),
    )
  const names = [
    'America/New_York',
    'Europe/Berlin',
    'Australia/Lord_Howe',
    'Asia/Kathmandu',
    'America/St_Johns',
    'Pacific/Apia',
    'UTC',
    '-05:30',
    '+09:45',
    'Asia/Tokyo',
    'Pacific/Chatham',
  ]
  const docs = Array.from({ length: 2500 }, (_, i) => ({
    _id: i,
    a: sample(),
    b: sample(),
    z: names[rand() % names.length],
    n: (rand() % 13) - 6,
    sz: (rand() % 11) + 1,
    u: units[rand() % units.length],
  }))
  const args = { date: '$a', timezone: '$z' }
  const project = {
    part: { $dateToParts: { ...args, iso8601: true } },
    cal: { $dateToParts: args },
    format: { $dateToString: { ...args, format: '%Y-%m-%dT%H:%M:%S.%L%z %U %j %G-W%V-%u' } },
    add: { $dateAdd: { startDate: '$a', amount: '$n', unit: '$u', timezone: '$z' } },
    trunc: { $dateTrunc: { ...args, unit: '$u', binSize: '$sz', startOfWeek: 'Wed' } },
    diff: {
      $dateDiff: { startDate: '$a', endDate: '$b', unit: '$u', timezone: '$z', startOfWeek: 'Thu' },
    },
  }
  const results = await Promise.all(
    dbs.map(async (db) => {
      const c = db.collection('generated')
      await c.insertMany(docs)
      let rows = await c.aggregate([{ $project: project }, { $sort: { _id: 1 } }]).toArray()
      if (db === local) rows = decode(serialize({ rows }), { promoteLongs: false }).rows
      return EJSON.serialize(rows, { relaxed: false })
    }),
  )
  for (const result of results) assert.equal(result.length, docs.length)
  for (const [i, doc] of docs.entries())
    for (const which of [1, 2]) {
      assert.deepEqual(results[which][i], results[0][i], JSON.stringify(doc))
    }
  console.log({
    passed,
    failed,
    errors,
    rowsChecked,
    generatedFields: docs.length * Object.keys(project).length,
  })
  if (failed) process.exitCode = 1
} finally {
  await driver.close()
  await server.close()
  await local.close()
  await close()
}
