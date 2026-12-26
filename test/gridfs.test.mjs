import assert from 'node:assert/strict'
import { test } from 'node:test'
import { finished, pipeline } from 'node:stream/promises'
import { Readable } from 'node:stream'
import { mkdtemp, rm } from 'node:fs/promises'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
import { MongoClient, GridFSBucket as DriverBucket, ObjectId as DriverId } from 'mongodb'
import {
  MongoDB,
  GridFSBucket,
  Binary,
  Long,
  Double,
  ObjectId,
  MinKey,
  Decimal128,
} from '../dist/index.js'
import { NodeGridFSBucket, startServer } from '../dist/server.js'

function memory(t) {
  const db = MongoDB.memory({ databaseName: 'shop' })
  t.after(() => db.close())
  return db
}
async function bytes(stream) {
  const chunks = []
  for await (const chunk of stream) chunks.push(chunk)
  return Buffer.concat(chunks)
}
const data = Buffer.from('0123456789abcdefg')

test('GridFS only publishes a file on close and builds ordered indexes once for concurrent uploads', async (t) => {
  const db = memory(t)
  const bucket = new GridFSBucket(db, { bucketName: 'photos', chunkSizeBytes: 4 })
  const files = db.collection('photos.files'),
    chunks = db.collection('photos.chunks')
  const metadata = { nested: { key: 'old' } }
  const stream = bucket.openUploadStream('image', { metadata })
  metadata.nested.key = 'new'
  assert.deepEqual(await db.listCollections().toArray(), [])
  assert.deepEqual(await bucket.find().toArray(), [])
  assert.equal(stream.gridFSFile, null)
  const writer = stream.getWriter()
  const others = Array.from({ length: 5 }, (_, i) => bucket.uploadFromStream('doc' + i, data))
  await Promise.all([writer.write(data.subarray(0, 7)), ...others])
  assert.equal(await files.findOne({ _id: stream.id }), null)
  assert.equal(await chunks.countDocuments({ files_id: stream.id }), 1)
  const before = Date.now()
  await writer.write(data.subarray(7))
  await writer.close()
  await assert.rejects(writer.write(data))
  assert.equal(stream.gridFSFile.uploadDate.getTime() >= before, true)
  assert.equal(stream.gridFSFile.length.toBigInt(), 17n)
  assert.deepEqual(stream.gridFSFile.metadata, { nested: { key: 'old' } })
  const parts = await chunks.find({ files_id: stream.id }).sort({ n: 1 }).toArray()
  assert.deepEqual(
    parts.map((p) => [p.n, p.data.sub_type, p.data.length()]),
    [
      [0, 0, 4],
      [1, 0, 4],
      [2, 0, 4],
      [3, 0, 4],
      [4, 0, 1],
    ],
  )
  assert.deepEqual(
    (await files.indexes()).map((i) => i.key),
    [{ _id: 1 }, { filename: 1, uploadDate: 1 }],
  )
  assert.deepEqual(
    (await chunks.indexes()).map((i) => i.key),
    [{ _id: 1 }, { files_id: 1, n: 1 }],
  )
  assert.equal((await chunks.indexes())[1].unique, true)
  assert.equal((await bucket.find({ 'metadata.nested.key': 'old' }).next()).filename, 'image')
  assert.deepEqual(await bytes(bucket.openDownloadStream(stream.id)), data)
  await bucket.drop()
  assert.deepEqual(await db.listCollections().toArray(), [])
  const zero = await bucket.uploadFromStream('empty', new Uint8Array())
  assert.equal(await chunks.countDocuments(), 0)
  assert.equal((await chunks.indexes())[1].unique, true)
  assert.deepEqual(await bytes(bucket.openDownloadStream(zero)), Buffer.alloc(0))
})

test('name revisions, range endpoints and filename operations are independent of the bucket default', async (t) => {
  const db = memory(t),
    bucket = db.gridFSBucket({ chunkSizeBytes: 7 })
  const ids = []
  for (let i = 0; i < 3; i++) {
    const id = await bucket.uploadFromStreamWithId('id' + i, 'version', data.subarray(i), {
      chunkSizeBytes: 4,
    })
    ids.push(id)
    await db
      .collection('fs.files')
      .updateOne({ _id: id }, { $set: { uploadDate: new Date(100 + i) } })
  }
  for (const [revision, id] of [
    [0, 0],
    [1, 1],
    [2, 2],
    [-1, 2],
    [-2, 1],
    [-3, 0],
  ]) {
    const stream = bucket.openDownloadStreamByName('version', { revision })
    assert.equal((await stream.file)._id, ids[id])
    assert.deepEqual(await bytes(stream), data.subarray(id))
  }
  for (let start = 0; start <= data.length; start++)
    for (let end = start; end <= data.length; end++)
      assert.deepEqual(
        await bytes(bucket.openDownloadStream(ids[0], { start, end })),
        data.subarray(start, end),
      )
  for (const options of [
    { start: -1 },
    { start: 1.5 },
    { end: 18 },
    { start: 5, end: 2 },
    { start: 18 },
  ]) {
    await assert.rejects(bytes(bucket.openDownloadStream(ids[0], options)), /range/)
  }
  await assert.rejects(bytes(bucket.openDownloadStreamByName('version', { revision: 3 })), {
    code: 'RevisionNotFound',
  })
  await assert.rejects(bytes(bucket.openDownloadStreamByName('missing', { revision: 3 })), {
    code: 'FileNotFound',
  })
  await bucket.rename(ids[0], 'different')
  await bucket.renameByName('version', 'same')
  await bucket.deleteByName('same')
  assert.equal(await db.collection('fs.chunks').countDocuments(), 5)
  assert.deepEqual(await bytes(bucket.openDownloadStreamByName('different')), data)
  await bucket.delete(ids[0])
  await assert.rejects(bucket.delete(ids[0]), { code: 'FileNotFound' })
  await assert.rejects(bucket.renameByName('same', 'x'), { code: 'FileNotFound' })
})

test('range downloads read only needed chunks and reject malformed or missing data', async (t) => {
  const db = memory(t),
    bucket = db.gridFSBucket({ chunkSizeBytes: 4 })
  const id = await bucket.uploadFromStream('document', data)
  const chunks = db.collection('fs.chunks')
  await chunks.deleteOne({ files_id: id, n: 0 })
  assert.deepEqual(
    await bytes(bucket.openDownloadStream(id, { start: 4, end: 9 })),
    data.subarray(4, 9),
  )
  await assert.rejects(bytes(bucket.openDownloadStream(id)), { code: 'ChunkIsMissing' })
  await chunks.insertOne({ files_id: id, n: 0, data: data.subarray(0, 4) })
  await chunks.insertOne({ files_id: id, n: 5, data: new Binary() })
  await assert.rejects(bytes(bucket.openDownloadStream(id)), { code: 'ExtraChunk' })
  await chunks.deleteMany({ files_id: id, n: { $gte: 4 } })
  await assert.rejects(bytes(bucket.openDownloadStream(id)), { code: 'ChunkIsMissing' })
  await chunks.insertOne({ files_id: id, n: 4, data: data.subarray(0, 2) })
  await assert.rejects(bytes(bucket.openDownloadStream(id)), { code: 'ChunkIsWrongSize' })
  const reader = bucket.openDownloadStream(id).getReader()
  assert.deepEqual(Buffer.from((await reader.read()).value), data.subarray(0, 4))
  await reader.cancel()
  assert.equal((await reader.read()).done, true)
})

test('aborting and source failures clean only matching chunks, while storage failures preserve prior inserts', async (t) => {
  const db = memory(t),
    bucket = db.gridFSBucket({ chunkSizeBytes: 2 })
  const chunks = db.collection('fs.chunks')
  const id = await bucket.uploadFromStream('keep', data)
  const injected = { $gt: new MinKey() }
  const aborted = bucket.openUploadStreamWithId(injected, 'abort').getWriter()
  await aborted.write(data.subarray(0, 4))
  assert.equal(await chunks.countDocuments({ files_id: { $eq: injected } }), 2)
  await aborted.abort()
  await assert.rejects(aborted.write(data))
  assert.deepEqual(await bytes(bucket.openDownloadStream(id)), data)
  assert.equal(await chunks.countDocuments({ files_id: { $eq: injected } }), 0)
  const error = new Error('source stopped')
  async function* failed() {
    yield data
    throw error
  }
  await assert.rejects(
    bucket.uploadFromStreamWithId('source', 'broken', failed()),
    (e) => e === error,
  )
  assert.equal(await chunks.countDocuments({ files_id: 'source' }), 0)
  await chunks.insertOne({ files_id: 'conflict', n: 1, data })
  await assert.rejects(bucket.uploadFromStreamWithId('conflict', 'broken', data), { code: 11000 })
  assert.equal(await chunks.countDocuments({ files_id: 'conflict' }), 2)
  await assert.rejects(bucket.delete('conflict'), { code: 'FileNotFound' })
  assert.equal(await chunks.countDocuments({ files_id: 'conflict' }), 0)
  assert.equal((await bucket.find().toArray()).length, 1)
})

test('legacy sizes, byte stream destinations, custom indexes and stream deadlines', async (t) => {
  const db = memory(t)
  const files = db.collection('fs.files'),
    chunks = db.collection('fs.chunks')
  await files.createIndex({ filename: 1, uploadDate: 1 }, { name: 'myName' })
  await chunks.createIndex({ files_id: 1, n: 1 }, { name: 'myOrder', unique: true })
  const bucket = db.gridFSBucket()
  const id = await bucket.uploadFromStream('stream', new Blob([data]).stream(), {
    chunkSizeBytes: 4,
  })
  assert.equal((await files.indexes()).length, 2)
  assert.equal((await chunks.indexes()).length, 2)
  await files.updateOne(
    { _id: id },
    { $set: { chunkSize: new Double(4), length: Decimal128.fromString('17') } },
  )
  await chunks.updateOne({ files_id: id, n: 0 }, { $set: { n: Long.ZERO } })
  const parts = []
  const destination = new WritableStream({
    write: (part) => {
      parts.push(part)
    },
  })
  await bucket.downloadToStream(id, destination)
  assert.equal(destination.locked, false)
  assert.deepEqual(Buffer.concat(parts), data)
  await destination.close()
  const read = bucket.openDownloadStream(id, { timeoutMS: 1 })
  await new Promise((resolve) => setTimeout(resolve, 10))
  await assert.rejects(bytes(read), { code: 'Timeout' })
  const abort = new AbortController()
  abort.abort(new Error('consumer stopped'))
  await assert.rejects(
    bytes(bucket.openDownloadStream(id, { signal: abort.signal })),
    /consumer stopped/,
  )
  assert.throws(() => db.gridFSBucket({ chunkSizeBytes: 0 }), /chunk size/)
  assert.throws(() => bucket.openUploadStream('x', { chunkSizeBytes: -1 }), /chunk size/)
  assert.throws(() => bucket.openUploadStream('x', { timeoutMS: -1 }), /timeout/)
})

test('portable, Node and official driver streams share files across incremental restart', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'gridfs-'))
  const options = { path: join(directory, 'db'), databaseName: 'shop', incremental: true }
  let db = await MongoDB.open(options),
    server = await startServer({ db, database: 'shop' })
  const client = new MongoClient(server.uri, { compressors: ['zstd'] })
  t.after(async () => {
    await client.close()
    await server.close()
    await db.close()
    await rm(directory, { recursive: true, force: true })
  })
  const bucket = new NodeGridFSBucket(db, { chunkSizeBytes: 4 }),
    official = new DriverBucket(client.db(), { chunkSizeBytes: 5 })
  const upload = bucket.openUploadStream('node')
  await pipeline(Readable.from([data.subarray(0, 10), data.subarray(10)]), upload)
  assert.equal(upload.gridFSFile.chunkSize, 4)
  assert.deepEqual(
    await bytes(official.openDownloadStream(new DriverId(upload.id.toHexString()))),
    data,
  )
  const other = official.openUploadStream('driver', { metadata: { team: 'eng' } })
  other.end(data)
  await finished(other)
  const stored = new ObjectId(other.id.toHexString())
  const read = bucket.openDownloadStream(stored).start(3).end(11)
  let file
  read.on('file', (doc) => (file = doc))
  assert.deepEqual(await bytes(read), data.subarray(3, 11))
  assert.equal(file.metadata.team, 'eng')
  const tmp = bucket.openUploadStream('temporary')
  await new Promise((resolve, reject) => tmp.write(data, (e) => (e ? reject(e) : resolve())))
  await tmp.abort()
  assert.equal(await db.collection('fs.chunks').countDocuments({ files_id: tmp.id }), 0)
  await client.close()
  await server.close()
  await db.close()
  db = await MongoDB.open(options)
  assert.deepEqual(await bytes(db.gridFSBucket().openDownloadStream(stored)), data)
  assert.deepEqual(await bytes(db.gridFSBucket().openDownloadStreamByName('node')), data)
})

test('deadlines span stream waits and file cursor batches while cancellation releases user streams', async (t) => {
  const db = memory(t)
  const bucket = db.gridFSBucket({ chunkSizeBytes: 3 })
  const id = await bucket.uploadFromStream('ok', data)
  const source = new ReadableStream({
    start(controller) {
      controller.enqueue(data)
    },
  })
  await assert.rejects(bucket.uploadFromStream('blocked', source, { timeoutMS: 40 }), {
    code: 'Timeout',
  })
  assert.equal(source.locked, false)
  await source.cancel()
  assert.equal((await bucket.find().toArray()).length, 1)
  let release
  const blocked = new WritableStream({ write: () => new Promise((resolve) => (release = resolve)) })
  await assert.rejects(bucket.downloadToStream(id, blocked, { timeoutMS: 30 }), { code: 'Timeout' })
  assert.equal(blocked.locked, false)
  release?.()
  await blocked.close()
  const timed = new NodeGridFSBucket(db, { timeoutMS: 5 })
  const delayed = timed.openDownloadStream(id)
  const unlimited = timed.openDownloadStreamByName('ok', { timeoutMS: 0 })
  const cursor = bucket.find({}, { timeoutMS: 5 })
  assert.throws(() => bucket.find({}, { timeoutMS: NaN }), /timeout/)
  const write = bucket.openUploadStream('slow', { timeoutMS: 5 }).getWriter()
  await new Promise((resolve) => setTimeout(resolve, 15))
  await assert.rejects(bytes(delayed), { code: 'Timeout' })
  assert.deepEqual(await bytes(unlimited), data)
  await assert.rejects(cursor.next(), { code: 'Timeout' })
  await assert.rejects(write.close(), { code: 'Timeout' })
  const abort = new AbortController()
  const source2 = new ReadableStream()
  const pending = bucket.uploadFromStream('cancelled', source2, { signal: abort.signal })
  abort.abort(new Error('upload cancelled'))
  await assert.rejects(pending, /upload cancelled/)
  assert.equal(source2.locked, false)
  await source2.cancel()
})
