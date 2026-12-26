import assert from 'node:assert/strict'
import { readFile, readdir } from 'node:fs/promises'
import { join } from 'node:path'
import { finished } from 'node:stream/promises'
import { MongoDB, GridFSBucket, GridFSError, ObjectId, Long, EJSON } from '../dist/index.js'
import { NodeGridFSBucket } from '../dist/server.js'

const dir = process.env.GRIDFS_SUITE
assert.ok(dir, 'Set GRIDFS_SUITE to source/gridfs/tests in the MongoDB specifications repository')
function match(actual, want, entities) {
  if (want instanceof Array) {
    assert.ok(Array.isArray(actual))
    assert.equal(actual.length, want.length)
    want.forEach((v, i) => match(actual[i], v, entities))
  } else if (want?.constructor === Object) {
    if ('$$matchesEntity' in want)
      return assert.deepEqual(actual, entities.get(want.$$matchesEntity))
    if ('$$unsetOrMatches' in want)
      return actual === undefined ? undefined : match(actual, want.$$unsetOrMatches, entities)
    if ('$$exists' in want) return assert.equal(actual !== undefined, want.$$exists)
    if ('$$matchesHexBytes' in want)
      return assert.deepEqual(actual, Buffer.from(want.$$matchesHexBytes, 'hex'))
    if ('$$type' in want) {
      assert.ok(['objectId', 'date'].includes(want.$$type))
      return assert.ok(actual instanceof (want.$$type === 'date' ? Date : ObjectId))
    }
    for (const [k, v] of Object.entries(want)) match(actual[k], v, entities)
  } else assert.deepEqual(actual instanceof Long ? Number(actual) : actual, want)
}

// Capture the actual embedded collection calls for fixtures which assert
// query shapes, without requiring a TCP server under the portable bucket.
function observe(db, events) {
  return {
    collection(name, options) {
      const c = db.collection(name, options)
      for (const op of ['findOne', 'find', 'deleteOne', 'deleteMany', 'updateOne']) {
        const call = c[op].bind(c)
        c[op] = (...args) => {
          const [filter, u] = args
          if (op === 'find') events.push({ find: name, filter })
          if (op.startsWith('delete'))
            events.push({
              delete: name,
              deletes: [{ q: filter, limit: op === 'deleteOne' ? 1 : 0 }],
            })
          if (op === 'updateOne') events.push({ update: name, updates: [{ q: filter, u }] })
          return call(...args)
        }
      }
      return c
    },
  }
}
async function bytes(input) {
  const parts = []
  for await (const b of input) parts.push(b)
  return Buffer.concat(parts)
}
async function run(db, suite, test, Bucket) {
  await db.dropDatabase()
  for (const { collectionName, documents } of suite.initialData) {
    const c = await db.createCollection(collectionName)
    if (documents.length) await c.insertMany(documents)
  }
  const events = [],
    entities = new Map()
  const bucket = new Bucket(observe(db, events))
  for (const { collection } of suite.createEntities)
    if (collection) entities.set(collection.id, db.collection(collection.collectionName))
  async function execute({ name, object, arguments: a }) {
    const coll = entities.get(object)
    switch (name) {
      case 'upload': {
        const input = Buffer.from(a.source.$$hexBytes, 'hex')
        const upload = bucket.openUploadStream(a.filename, a)
        if (Bucket === NodeGridFSBucket) {
          upload.end(input)
          await finished(upload)
        } else {
          const writer = upload.getWriter()
          await writer.write(input)
          await writer.close()
        }
        return upload.id
      }
      case 'download':
        return bytes(bucket.openDownloadStream(a.id))
      case 'downloadByName':
        return bytes(bucket.openDownloadStreamByName(a.filename, a))
      case 'delete':
        return bucket.delete(a.id)
      case 'deleteByName':
        return bucket.deleteByName(a.filename)
      case 'rename':
        return bucket.rename(a.id, a.newFilename)
      case 'renameByName':
        return bucket.renameByName(a.filename, a.newFilename)
      case 'deleteOne':
        return coll.deleteOne(a.filter)
      case 'find':
        return coll.find(a.filter).toArray()
      case 'bulkWrite':
        return coll.bulkWrite(a.requests)
      case 'updateOne':
        return coll.updateOne(a.filter, a.update)
      default:
        assert.fail(name)
    }
  }
  for (const op of test.operations) {
    if (op.expectError) {
      await assert.rejects(
        execute(op),
        (e) =>
          e instanceof GridFSError ||
          (op.expectError.isError === true && typeof e.code === 'number'),
      )
      continue
    }
    const actual = await execute(op)
    if (op.saveResultAsEntity) entities.set(op.saveResultAsEntity, actual)
    if ('expectResult' in op) match(actual, op.expectResult, entities)
  }
  for (const group of test.expectEvents ?? [])
    match(
      events,
      group.events.map((e) => e.commandStartedEvent.command),
      entities,
    )
  for (const { collectionName, documents } of test.outcome ?? []) {
    const rows = await db.collection(collectionName).find().sort({ _id: 1 }).toArray()
    assert.deepEqual(rows, documents)
  }
}
const db = MongoDB.memory()
try {
  const files = (await readdir(dir)).filter((name) => name.endsWith('.json')).sort()
  assert.ok(files.length)
  for (const Bucket of [GridFSBucket, NodeGridFSBucket]) {
    let total = 0
    for (const file of files) {
      const suite = EJSON.parse(await readFile(join(dir, file), 'utf8'), { relaxed: true })
      for (const test of suite.tests) {
        try {
          await run(db, suite, test, Bucket)
        } catch (e) {
          console.error(Bucket.name, file, test.description)
          throw e
        }
        total++
      }
    }
    console.log(Bucket.name, total, 'GridFS fixtures passed across', files.length, 'files')
  }
} finally {
  await db.close()
}
