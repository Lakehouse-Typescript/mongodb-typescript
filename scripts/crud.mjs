import { randomBytes } from 'node:crypto'
import { check, version } from './unified.mjs'
import { reference } from './reference.mjs'
// Exercise operation results and final collection contents from the upstream unified CRUD fixtures.
// Command events come from the official driver connected to each loopback server.
import assert from 'node:assert/strict'
import { readdir, readFile } from 'node:fs/promises'
import { join } from 'node:path'
import { MongoClient, MongoServerError } from 'mongodb'
import { EmbeddedClient, MongoError, MongoInvalidArgumentError } from '../dist/index.js'
import { fixtureServer } from './fixtures.mjs'

const retries = process.argv.includes('--retryable-writes')
const dir = retries ? process.env.RETRY_WRITES_SUITE : process.env.CRUD_SUITE
assert.ok(
  dir,
  retries
    ? 'Set RETRY_WRITES_SUITE to source/retryable-writes/tests/unified'
    : 'Set CRUD_SUITE to the upstream crud/tests/unified directory',
)
function applicable(rules) {
  return (
    !rules ||
    rules.some(
      (rule) =>
        (!rule.minServerVersion || version(rule.minServerVersion) <= 80012) &&
        (!rule.maxServerVersion || version(rule.maxServerVersion) >= 80012) &&
        (!rule.topologies || rule.topologies.includes(retries ? 'replicaset' : 'single')) &&
        (rule.auth === undefined || rule.auth === retries) &&
        !rule.serverParameters,
    )
  )
}
async function execute(c, op) {
  const { name, arguments: args = {} } = op
  const {
    filter = {},
    document,
    documents,
    requests,
    fieldName,
    pipeline,
    update,
    replacement,
    ...options
  } = args
  if (options.returnDocument) options.returnDocument = options.returnDocument.toLowerCase()
  switch (name) {
    case 'runCommand':
      return c.command(args.command)
    case 'clientBulkWrite': {
      const { models, ...opts } = args
      return c.bulkWrite(
        models.map((m) => ({ name: Object.keys(m)[0], ...Object.values(m)[0] })),
        opts,
      )
    }
    case 'modifyCollection': {
      const { collection, ...changes } = args
      return c.modifyCollection
        ? c.modifyCollection(collection, changes)
        : c.command({ collMod: collection, ...changes })
    }
    case 'dropCollection':
      return c.dropCollection(args.collection)
    case 'createCollection':
      return c.createCollection(args.collection, { viewOn: args.viewOn, pipeline: args.pipeline })
    case 'find':
      return c.find(filter, options).toArray()
    case 'aggregate':
      return c.aggregate(pipeline, options).toArray()
    case 'count':
      return c.count ? c.count(filter, options) : c.countDocuments(filter, options)
    case 'distinct':
      return c.distinct(fieldName, filter, options)
    case 'bulkWrite':
      return c.bulkWrite(requests, {
        ...options,
        forceServerObjectId: requests.some((r) => r.insertOne?.document._id === null),
      })
    case 'insertOne':
      return c.insertOne(document, { ...options, forceServerObjectId: document._id === null })
    case 'insertMany':
      return c.insertMany(documents, {
        ...options,
        forceServerObjectId: documents.some((d) => d._id === null),
      })
    case 'updateOne':
    case 'updateMany':
    case 'findOneAndUpdate':
      return c[name](filter, update, options)
    case 'replaceOne':
    case 'findOneAndReplace':
      return c[name](filter, replacement, options)
    case 'estimatedDocumentCount':
      return c.estimatedDocumentCount(options)
    case 'createIndex':
      return c.createIndex(args.keys, options)
    default:
      return c[name](filter, options)
  }
}
async function run(connection, suite, test) {
  const extra = test.operations.flatMap((o) =>
    o.name === 'createEntities' ? o.arguments.entities : [],
  )
  if (extra.length) suite = { ...suite, createEntities: suite.createEntities.concat(extra) }
  const fault = test.operations.find((o) => o.name === 'failPoint')
  const options = suite.createEntities.find(
    (e) => e.client?.id === (fault?.arguments.client ?? test.operations[0]?.object),
  )?.client?.uriOptions
  if (connection instanceof MongoClient && (options?.w !== undefined || fault)) {
    const scoped = new MongoClient(connection === client ? server.uri : oracle.uri, {
      monitorCommands: true,
      ...credentials,
      appName: options?.appName,
      ...(options?.w !== undefined ? { writeConcern: { w: options.w } } : {}),
      ...(retries && { heartbeatFrequencyMS: 500, serverSelectionTimeoutMS: 6000 }),
      retryReads: options?.retryReads ?? true,
      retryWrites: options?.retryWrites ?? true,
    })
    try {
      return await runWithClient(scoped, suite, test, connection === oracle?.client)
    } finally {
      await scoped.close()
    }
  }
  return runWithClient(connection, suite, test)
}
async function runWithClient(connection, suite, test, referenceRun = false) {
  let partialError, activeFault
  const dbNames = new Map(
    suite.createEntities.filter((e) => e.database).map(({ database: d }) => [d.id, d.databaseName]),
  )
  const names = new Set([
    ...dbNames.values(),
    ...(suite.initialData ?? []).map((d) => d.databaseName),
  ])
  for (const name of names) await connection.db(name).dropDatabase()
  for (const { collectionName, documents, databaseName } of suite.initialData ?? []) {
    const db = connection.db(databaseName)
    const c = await db.createCollection(collectionName)
    if (documents.length) await c.insertMany(structuredClone(documents))
  }
  const events = []
  const listeners = []
  if (connection instanceof MongoClient && test.expectEvents) {
    for (const eventType of suite.createEntities.find((e) => e.client)?.client.observeEvents ??
      []) {
      const name = eventType.replace(/Event$/, '')
      const onEvent = (event) => {
        // The unified runner excludes configureFailPoint commands from command monitoring.
        if (event.commandName !== 'configureFailPoint') events.push({ [eventType]: event })
      }
      connection.on(name, onEvent)
      listeners.push(() => connection.off(name, onEvent))
    }
  }
  try {
    for (const op of test.operations) {
      if (op.name === 'createEntities') continue
      if (op.name === 'failPoint') {
        if (op.arguments.failPoint.data?.appName) {
          // A driver checkout for the fail point is part of the handshake fixtures.
          await connection.db('admin').command(op.arguments.failPoint)
          if (referenceRun) activeFault = op.arguments.failPoint.configureFailPoint
        } else if (referenceRun) {
          const fault = op.arguments.failPoint
          await oracle.client.db('admin').command(fault)
          activeFault = fault.configureFailPoint
        } else server.configure(op.arguments.failPoint)
        continue
      }
      const entity = suite.createEntities.find((e) => e.collection?.id === op.object)?.collection
      const db = connection.db(dbNames.get(entity?.database ?? op.object))
      const c =
        op.name === 'clientBulkWrite'
          ? connection
          : entity
            ? db.collection(entity.collectionName, entity.collectionOptions)
            : db
      let result, error
      try {
        result = await execute(c, structuredClone(op))
      } catch (e) {
        error = e
      }
      if (op.expectError) {
        assert.ok(error, 'Expected an error')
        const expected = op.expectError
        // The driver wraps a top-level bulk command failure in the operation error.
        const cause = error.cause instanceof MongoServerError ? error.cause : error
        for (const label of expected.errorLabelsContain ?? [])
          assert(cause.hasErrorLabel?.(label), 'Missing error label ' + label)
        for (const label of expected.errorLabelsOmit ?? [])
          assert(!cause.hasErrorLabel?.(label), 'Unexpected error label ' + label)
        if (expected.isClientError !== undefined)
          assert.equal(
            cause instanceof MongoInvalidArgumentError ||
              !(cause instanceof MongoServerError || cause instanceof MongoError),
            expected.isClientError,
          )
        if (expected.writeConcernErrors)
          check(error.writeConcernErrors, expected.writeConcernErrors, true)
        if (expected.errorResponse)
          check(cause.details ?? cause.errorResponse, expected.errorResponse, true)
        if (expected.errorCode !== undefined) assert.equal(cause.code, expected.errorCode)
        if (expected.errorContains)
          assert.ok(
            error.message.toLowerCase().includes(expected.errorContains.toLowerCase()),
            error.message,
          )
        if (expected.writeErrors) {
          const entries = Object.fromEntries(error.writeErrors)
          assert.deepEqual(Object.keys(entries), Object.keys(expected.writeErrors))
          for (const [index, value] of Object.entries(expected.writeErrors))
            check(entries[index], value, true)
        }
        if (expected.expectResult) {
          // Verify the final collection even when the driver reports a different partial result.
          try {
            check(error.partialResult ?? error.result, expected.expectResult, true)
          } catch (e) {
            partialError ??= e
          }
        }
      } else {
        if (error) throw error
        if (Object.hasOwn(op, 'expectResult')) check(result, op.expectResult, true)
        if (Array.isArray(op.expectResult)) assert.equal(result.length, op.expectResult.length)
      }
    }
  } finally {
    for (const stop of listeners) stop()
    if (activeFault)
      await oracle.client.db('admin').command({ configureFailPoint: activeFault, mode: 'off' })
  }
  if (connection instanceof MongoClient && test.expectEvents) {
    const expected = test.expectEvents.flatMap((e) => e.events)
    // The unified format checks each event family independently, preserving order within it.
    const family = (item) => (Object.keys(item)[0].startsWith('connection') ? 'cmap' : 'command')
    const order = test.expectEvents.map((e) => e.eventType ?? 'command')
    events.sort((a, b) => order.indexOf(family(a)) - order.indexOf(family(b)))
    assert.equal(events.length, expected.length, 'Command event count')
    for (const [i, item] of expected.entries()) {
      const kind = Object.keys(item)[0]
      const got = events[i][kind]
      assert.ok(got, 'Expected ' + kind)
      for (const [field, value] of Object.entries(item[kind])) {
        try {
          check(got[field], value, true)
        } catch (e) {
          throw Error('Event ' + i + ' ' + field + ': ' + e.message)
        }
      }
    }
  }
  for (const expected of test.outcome ?? []) {
    const docs = await connection
      .db(expected.databaseName)
      .collection(expected.collectionName)
      .find()
      .sort({ _id: 1 })
      .toArray()
    check(docs, expected.documents)
  }
  if (partialError) throw partialError
}
const auth = retries
  ? { username: 'fixture', password: randomBytes(24).toString('base64') }
  : undefined
const credentials = auth ? { auth, authSource: 'admin' } : {}
const oracle = process.env.MONGOD
  ? await reference({ replicaSet: retries, testCommands: retries, auth })
  : undefined
const server = await fixtureServer(
  retries,
  auth && { users: [{ user: auth.username, pwd: auth.password, roles: ['root'] }] },
)
const client = new MongoClient(server.uri, {
  ...credentials,
  monitorCommands: true,
  serverSelectionTimeoutMS: 3000,
})
const embedded = new EmbeddedClient()
const counts = { passed: 0, failed: 0, skipped: 0, referenceDifferences: 0 }
const failures = new Map()
const skippedByReason = {}
function skipReason(suite, test) {
  if (!applicable(suite.runOnRequirements) || !applicable(test.runOnRequirements))
    return retries ? 'version, topology or authentication' : 'version or topology'
  if (
    !test.outcome &&
    !test.operations.some((op) => Object.hasOwn(op, 'expectResult') || op.expectError)
  )
    if (!test.expectEvents?.length) return 'no assertions'
}
try {
  for (const file of (await readdir(dir)).filter((x) => x.endsWith('.json')).sort()) {
    const suite = JSON.parse(await readFile(join(dir, file), 'utf8'))
    for (const test of suite.tests) {
      const reason = skipReason(suite, test)
      if (reason) {
        skippedByReason[reason] = (skippedByReason[reason] ?? 0) + 1
        counts.skipped++
        continue
      }
      const issues = []
      const fault = test.operations.some((op) => op.name === 'failPoint')
      for (const [kind, db] of [
        ['embedded', embedded],
        ['driver', client],
      ]) {
        if ((fault || retries) && kind === 'embedded') continue
        try {
          await run(db, suite, test)
          if (fault) server.verify()
        } catch (e) {
          issues.push(kind + ' ' + e.message.replaceAll('\n', ' '))
        } finally {
          if (fault) server.reset()
        }
      }
      if ((!fault || retries) && oracle && issues.length === 1 && issues[0].startsWith('driver ')) {
        try {
          await run(oracle.client, suite, test)
        } catch (e) {
          if ('driver ' + e.message.replaceAll('\n', ' ') === issues[0]) {
            counts.referenceDifferences++
            console.warn('Also fails on reference:', file, test.description, issues[0])
            continue
          }
        }
      }
      if (!issues.length) counts.passed++
      else {
        counts.failed++
        if (!failures.has(file) || process.env.VERBOSE)
          console.error(file, test.description, issues.join(' / '))
        failures.set(file, true)
      }
    }
  }
  console.log(
    retries
      ? 'Retryable write results, outcomes and driver events'
      : 'CRUD results, outcomes and driver events',
    counts,
    skippedByReason,
  )
  assert.ok(counts.passed > 0)
  if (counts.failed) process.exitCode = 1
} finally {
  await oracle?.close()
  await embedded.close()
  await client.close()
  await server.close()
}
