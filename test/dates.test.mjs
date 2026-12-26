import { test } from 'node:test'
import assert from 'node:assert/strict'
import { MongoClient } from 'mongodb'
import { Decimal128, Double, Long, MongoDB, ObjectId, Timestamp } from '../dist/index.js'
import { startServer } from '../dist/server.js'

function example(t) {
  const db = MongoDB.memory()
  t.after(() => db.close())
  return (output, doc = {}) =>
    db.aggregate([{ $documents: [doc] }, { $project: { _id: 0, ...output } }]).next()
}

test('a local calendar day and 24 elapsed hours cross DST independently', async (t) => {
  const run = example(t)
  const timezone = 'America/New_York'
  for (const [startDate, next, hours] of [
    ['2024-03-09T17:00Z', '2024-03-10T16:00Z', 23],
    ['2024-11-02T16:00Z', '2024-11-03T17:00Z', 25],
  ]) {
    const args = { startDate: '$begin', timezone: '$zone' }
    const fields = await run(
      {
        day: { $dateAdd: { ...args, unit: 'day', amount: 1 } },
        elapsed: { $dateAdd: { ...args, unit: 'hour', amount: 24 } },
        hours: { $dateDiff: { ...args, endDate: '$end', unit: 'hour' } },
        days: { $dateDiff: { ...args, endDate: '$end', unit: 'day' } },
        reverse: { $dateSubtract: { startDate: '$end', unit: 'day', amount: 1, timezone } },
      },
      { begin: new Date(startDate), end: new Date(next), zone: timezone },
    )
    assert.deepEqual(fields.day, new Date(next))
    assert.equal(+fields.elapsed, +new Date(startDate) + 86400000)
    assert.equal(fields.hours.toBigInt(), BigInt(hours))
    assert.equal(fields.days.toBigInt(), 1n)
    assert.deepEqual(fields.reverse, new Date(startDate))
  }
})

test('clock gaps, folds and half-hour transitions resolve like MongoDB 8.0', async (t) => {
  const run = example(t)
  for (const [timezone, dateString, expected] of [
    ['America/New_York', '2024-03-10T02:30', '2024-03-10T07:30Z'],
    ['America/New_York', '2024-11-03T01:30', '2024-11-03T06:30Z'],
    ['Europe/Berlin', '2024-10-27T02:30', '2024-10-27T01:30Z'],
    ['Australia/Lord_Howe', '2024-10-06T02:15', '2024-10-05T15:45Z'],
    ['Pacific/Apia', '2011-12-30T12:00', '2011-12-30T22:00Z'],
  ]) {
    const [year, month, day, hour, minute] = dateString.split(/[-T:]/).map(Number)
    const result = await run({
      parsed: { $dateFromString: { timezone, dateString } },
      constructed: { $dateFromParts: { year, month, day, hour, minute, timezone } },
    })
    assert.deepEqual(result, { parsed: new Date(expected), constructed: new Date(expected) })
  }
})

test('ISO week year, calendar year, Sunday weeks and offsets at a year boundary', async (t) => {
  const run = example(t)
  const date = new Date('2021-01-01T01:02:03.004Z')
  const result = await run({
    iso: { $dateToParts: { date, iso8601: true } },
    year: { $isoWeekYear: date },
    date: { $dateFromParts: { isoWeekYear: 2020, isoWeek: 53, isoDayOfWeek: 5 } },
    week: { $week: date },
    sunday: { $dayOfWeek: date },
    utc: { $dateToString: { date } },
    west: {
      $dateToString: {
        date,
        timezone: '-02',
        format: '%Y-%m-%d %b %B %G-W%V-%u %j %U %w %z %Z %%',
      },
    },
    east: { $dateToString: { date, timezone: 'Asia/Kathmandu', format: '%H:%M:%S.%L %z %Z' } },
  })
  assert.deepEqual(result, {
    iso: {
      isoWeekYear: 2020,
      isoWeek: 53,
      isoDayOfWeek: 5,
      hour: 1,
      minute: 2,
      second: 3,
      millisecond: 4,
    },
    year: Long.fromNumber(2020),
    date: new Date('2021-01-01Z'),
    week: 0,
    sunday: 6,
    utc: date.toISOString(),
    west: '2020-12-31 Dec December 2020-W53-4 366 52 5 -0200 -120 %',
    east: '06:47:03.004 +0545 345',
  })
})

test('calendar rollover, end-of-month clamping and signed remainders before 1970', async (t) => {
  const run = example(t)
  const result = await run({
    leap: { $dateAdd: { startDate: new Date('2024-01-31T01:00Z'), amount: 1, unit: 'month' } },
    prior: { $dateSubtract: { startDate: new Date('2024-02-29T01:00Z'), amount: 1, unit: 'year' } },
    rollover: { $dateFromParts: { year: 2024, month: 3, day: 0, millisecond: -1 } },
    early: { $dateFromParts: { year: 23, month: 5, day: 2 } },
    second: { $dateAdd: { startDate: new Date(-1), unit: 'second', amount: 1 } },
    ms: { $dateAdd: { startDate: new Date(-1), unit: 'millisecond', amount: 1 } },
    previous: { $dateTrunc: { date: new Date('1999-12-31T23:59:59Z'), unit: 'year', binSize: 10 } },
  })
  assert.deepEqual(result, {
    leap: new Date('2024-02-29T01:00Z'),
    prior: new Date('2023-02-28T01:00Z'),
    rollover: new Date('2024-02-28T23:59:59.999Z'),
    early: new Date('0023-05-02T00:00Z'),
    second: new Date(-1),
    ms: new Date(0),
    previous: new Date('1990-01-01Z'),
  })
})

test('date truncation and differences count local boundaries in either direction', async (t) => {
  const run = example(t)
  const startDate = new Date('2024-02-25T23:59:59.999Z'),
    endDate = new Date('2024-02-26T00:00Z')
  const result = await run({
    monday: { $dateDiff: { startDate, endDate, unit: 'week', startOfWeek: 'Mon' } },
    sunday: { $dateDiff: { startDate, endDate, unit: 'week' } },
    reverse: { $dateDiff: { startDate: endDate, endDate: startDate, unit: 'day' } },
    twoWeeks: {
      $dateTrunc: {
        date: new Date('2024-03-10T07:00Z'),
        unit: 'week',
        binSize: 2,
        startOfWeek: 'Monday',
        timezone: 'America/New_York',
      },
    },
    threeHours: {
      $dateTrunc: {
        date: new Date('2024-03-10T07:20Z'),
        unit: 'hour',
        binSize: 3,
        timezone: 'Asia/Kathmandu',
      },
    },
  })
  assert.deepEqual(result, {
    monday: Long.ONE,
    sunday: Long.ZERO,
    reverse: Long.fromNumber(-1),
    twoWeeks: new Date('2024-02-26T05:00Z'),
    threeHours: new Date('2024-03-10T06:15Z'),
  })
})

test('date parsing preserves explicit separators, ISO weeks and lazy fallbacks', async (t) => {
  const run = example(t)
  const bad = { $divide: ['$x', 0] }
  const out = await run(
    {
      short: {
        $dateFromString: {
          dateString: '10/Feb/2021 23:14:56.12 +05:30',
          format: '%d/%b/%Y %H:%M:%S.%L %z',
          onNull: bad,
          onError: bad,
        },
      },
      iso: { $dateFromString: { dateString: '2020-W53-5', format: '%G-W%V-%u' } },
      day: { $dateFromString: { dateString: '2021-001', format: '%Y-%j' } },
      invalid: { $dateFromString: { dateString: '2023-02-29', onError: '$raw' } },
      missing: { $dateFromString: { dateString: '$missing', onNull: 'empty', onError: bad } },
      mixed: {
        $dateFromString: {
          dateString: '2024-02-29T00:00Z',
          timezone: 'Europe/Berlin',
          onError: false,
        },
      },
      utc: { $dateFromString: { dateString: '2024-02-29T01:00:00.42176' } },
    },
    { x: 7, raw: 'original' },
  )
  assert.deepEqual(out, {
    short: new Date('2021-02-10T17:44:56.120Z'),
    iso: new Date('2021-01-01Z'),
    day: new Date('2021-01-02Z'),
    invalid: 'original',
    missing: 'empty',
    mixed: false,
    utc: new Date('2024-02-29T01:00:00.421Z'),
  })
})

test('date conversions distinguish BSON int32, double, decimal, long, ObjectId and Timestamp', async (t) => {
  const run = example(t)
  const stamp = new Timestamp({ t: 1610000000, i: 2 }),
    id = new ObjectId('654321abcde01234567890ff')
  assert.deepEqual(
    await run({
      stamp: { $toDate: stamp },
      object: { $toDate: id },
      millis: { $toDate: new Long(100) },
      double: { $toDate: new Double(2) },
      decimal: { $toDate: Decimal128.fromString('-2.9') },
      text: { $toString: new Date(0) },
    }),
    {
      stamp: new Date(stamp.t * 1000),
      object: id.getTimestamp(),
      millis: new Date(100),
      double: new Date(2),
      decimal: new Date(-2),
      text: new Date(0).toISOString(),
    },
  )
  await assert.rejects(run({ date: { $toDate: 2 } }), { code: 241 })
})

test('date arithmetic and conversion preserve exact BSON values until the final millisecond', async (t) => {
  const run = example(t)
  const { date, truncated } = await run({
    date: {
      $dateAdd: {
        startDate: new Date(-8000000000000000),
        unit: 'millisecond',
        amount: Long.fromString('10000000000000001'),
      },
    },
    truncated: { $toDate: Decimal128.fromString('-2.999999999999999999') },
  })
  assert.equal(+date, 2000000000000001)
  assert.equal(+truncated, -2)
})

test('date operators expose server error codes for bad options and malformed values', async (t) => {
  const run = example(t)
  for (const [expr, code] of [
    [{ $dateFromParts: { year: 0 } }, 40523],
    [{ $dateFromParts: { year: Long.MAX_VALUE } }, 40523],
    [{ $dateFromParts: { year: Decimal128.fromString('2020.0000000000000001') } }, 40515],
    [{ $dateFromParts: { year: { $literal: { toString: 'data' } } } }, 40515],
    [
      { $dateSubtract: { startDate: new Date(), unit: 'day', amount: '-9223372036854775808' } },
      5166405,
    ],
    [{ $dateFromParts: { year: 2024, isoWeek: 2 } }, 40489],
    [{ $dateFromParts: { year: 2024, day: 32768 } }, 31034],
    [{ $year: '2024-01-01' }, 16006],
    [{ $year: { date: new Date(), timezone: 'america/new_york' } }, 40485],
    [{ $dateTrunc: { date: new Date(), unit: 'day', binSize: 0 } }, 5439018],
    [{ $dateAdd: { startDate: new Date(), unit: 'day', amount: 0.5 } }, 5166405],
    [{ $dateFromString: { dateString: 'not-a-date', format: '%q', onError: 4 } }, 18536],
    [{ $dateToString: { date: new Date(), format: '%' } }, 18535],
    [{ $dateFromString: { dateString: '2024-03-31 24:00' } }, 241],
  ])
    await assert.rejects(run({ result: expr }), { code })
})

test('official driver uses date expressions in pipeline writes, filters and aggregation', async (t) => {
  const server = await startServer()
  const client = new MongoClient(server.uri, { serverSelectionTimeoutMS: 5000 })
  t.after(async () => {
    await client.close()
    await server.close()
  })
  const c = client.db().collection('events')
  await c.insertMany([
    { _id: 1, when: '2024-03-30 12:00' },
    { _id: 2, when: '2024-03-31 12:00' },
  ])
  await c.updateMany({}, [
    { $set: { at: { $dateFromString: { dateString: '$when', timezone: 'Europe/Berlin' } } } },
  ])
  const rows = await c.find({ $expr: { $eq: [{ $hour: '$at' }, 10] } }).toArray()
  assert.deepEqual(
    rows.map((r) => r._id),
    [2],
  )
  const series = await c
    .aggregate([
      {
        $group: {
          _id: { $dateTrunc: { date: '$at', unit: 'month', timezone: 'Europe/Berlin' } },
          count: { $sum: 1 },
        },
      },
    ])
    .toArray()
  assert.deepEqual(series, [{ _id: new Date('2024-02-29T23:00Z'), count: 2 }])
})
