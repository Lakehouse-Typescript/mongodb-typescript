import assert from 'node:assert/strict'
import { readFile, readdir, mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { openRouter } from '../dist/sharding/sharded-cluster.js'
import { join } from 'node:path'
import { MongoClient, MongoServerError } from 'mongodb'
import { fixtureServer } from './fixtures.mjs'
import { check, version } from './unified.mjs'

const topology = process.argv.includes('--sharded') ? 'sharded' : 'replicaset'
const dir = process.env.CHANGE_STREAM_SUITE
assert.ok(dir, 'Set CHANGE_STREAM_SUITE to source/change-streams/tests/unified')
function applicable(rules) {
  return (
    !rules ||
    rules.some(
      (rule) =>
        (!rule.minServerVersion || version(rule.minServerVersion) <= 80012) &&
        (!rule.maxServerVersion || version(rule.maxServerVersion) >= 80012) &&
        (!rule.topologies || rule.topologies.includes(topology)) &&
        !rule.serverParameters,
    )
  )
}
async function startRouter(_, hooks) {
  const directory = await mkdtemp(join(tmpdir(), 'stream-fixture-'))
  const clean = () => rm(directory, { recursive: true, force: true })
  try {
    const router = await openRouter({ directory }, hooks)
    return {
      uri: router.uri,
      async close() {
        try {
          await router.close()
        } finally {
          await clean()
        }
      },
    }
  } catch (error) {
    await clean()
    throw error
  }
}
async function run(suite, test) {
  const server =
    topology === 'sharded'
      ? await fixtureServer(false, undefined, startRouter)
      : await fixtureServer()
  const entities = new Map(),
    commands = new Map(),
    clients = [],
    streams = []
  async function execute(op) {
    const target = entities.get(op.object)
    const {
      pipeline,
      collection,
      document,
      filter,
      update,
      replacement,
      command,
      keys,
      name,
      to,
      ...opts
    } = op.arguments ?? {}
    switch (op.name) {
      case 'failPoint':
        return server.configure(op.arguments.failPoint)
      case 'insertOne':
        return target.insertOne(document)
      case 'updateOne':
        return target.updateOne(filter, update, opts)
      case 'replaceOne':
        return target.replaceOne(filter, replacement, opts)
      case 'deleteOne':
        return target.deleteOne(filter)
      case 'createIndex':
        return target.createIndex(keys, { name })
      case 'dropIndex':
        return target.dropIndex(name)
      case 'rename':
        return target.rename(to, opts)
      case 'runCommand':
        return target.command(command)
      case 'createCollection':
        return target.createCollection(collection, { pipeline, ...opts })
      case 'dropCollection':
        return target.dropCollection(collection)
      case 'createChangeStream': {
        const stream = target.watch(pipeline, { maxAwaitTimeMS: 100, ...opts })
        streams.push(stream)
        // The unified format opens the cursor eagerly. A public next() would send getMore too early.
        await stream.cursor.cursorInit()
        return stream
      }
      case 'iterateUntilDocumentOrError': {
        for (let i = 0; i < 6; i++) {
          const event = await target.tryNext()
          if (event) return event
        }
        assert.fail('Timed out waiting for a change event')
        break
      }
      default:
        assert.fail('Unhandled operation ' + op.name)
    }
  }
  try {
    for (const spec of suite.createEntities) {
      const [type, entity] = Object.entries(spec)[0]
      const { id } = entity
      if (type === 'client') {
        const client = new MongoClient(server.uri, {
          monitorCommands: true,
          serverSelectionTimeoutMS: 2000,
        })
        clients.push(client)
        entities.set(id, client)
        const events = []
        commands.set(id, events)
        client.on('commandStarted', (event) => {
          if (!entity.ignoreCommandMonitoringEvents?.includes(event.commandName)) events.push(event)
        })
      } else if (type === 'database')
        entities.set(id, entities.get(entity.client).db(entity.databaseName))
      else if (type === 'collection')
        entities.set(id, entities.get(entity.database).collection(entity.collectionName))
      else assert.fail('Unhandled entity ' + type)
    }
    for (const data of suite.initialData ?? []) {
      const c = await clients[0].db(data.databaseName).createCollection(data.collectionName)
      if (data.documents.length) await c.insertMany(structuredClone(data.documents))
    }
    for (const log of commands.values()) log.length = 0
    for (const op of test.operations) {
      if (op.expectError) {
        const { errorCode, errorCodeName, errorLabelsContain, isClientError } = op.expectError
        await assert.rejects(execute(op), (error) => {
          if (isClientError === false) assert(error instanceof MongoServerError)
          if (errorCode !== undefined) assert.equal(error.code, errorCode)
          if (errorCodeName) assert.equal(error.codeName, errorCodeName)
          for (const label of errorLabelsContain ?? []) assert(error.hasErrorLabel(label))
          return true
        })
      } else {
        const result = await execute(op)
        if (op.saveResultAsEntity) entities.set(op.saveResultAsEntity, result)
        if ('expectResult' in op) check(result, op.expectResult, true)
      }
    }
    server.verify()
    for (const { client, events, ignoreExtraEvents } of test.expectEvents ?? []) {
      const actual = commands.get(client)
      if (!ignoreExtraEvents)
        assert.equal(actual.length, events.length, actual.map((e) => e.commandName).join(', '))
      for (const [i, { commandStartedEvent }] of events.entries()) {
        assert(commandStartedEvent && actual[i])
        const { command, ...meta } = commandStartedEvent
        check(actual[i], meta, true)
        if (command) check(actual[i].command, command, true)
      }
    }
  } finally {
    await Promise.allSettled(streams.map((s) => s.close()))
    await Promise.all(clients.map((c) => c.close()))
    await server.close()
  }
}
let passed = 0,
  failed = 0,
  environment = 0,
  failpoints = 0
for (const file of (await readdir(dir)).filter((f) => f.endsWith('.json')).sort()) {
  const suite = JSON.parse(await readFile(join(dir, file), 'utf8'))
  for (const test of suite.tests) {
    if (!applicable(suite.runOnRequirements) || !applicable(test.runOnRequirements)) {
      environment++
      continue
    }
    if (test.operations.some((op) => op.name === 'failPoint')) {
      failpoints++
    }
    try {
      await run(suite, test)
      passed++
    } catch (error) {
      console.error(file, test.description, error.stack)
      failed++
    }
  }
}
console.log({
  topology,
  passed,
  failed,
  skippedVersionOrTopology: environment,
  withFaultInjection: failpoints,
})
if (failed) process.exitCode = 1
