import assert from 'node:assert/strict'
import { finished } from 'node:stream/promises'
import { MongoClient, GridFSBucket as DriverBucket, ObjectId as DriverId } from 'mongodb'
import { MongoDB, ObjectId } from '../dist/index.js'
import { NodeGridFSBucket, startServer } from '../dist/server.js'
import { reference } from './reference.mjs'

async function contents(stream) {
  const chunks = []
  for await (const part of stream) chunks.push(part)
  return Buffer.concat(chunks)
}
async function exercise(bucket, db, Id) {
  const results = []
  const ids = []
  for (const n of [0, 1, 3, 4, 5, 8, 9, 37, 261119, 261120, 261121]) {
    const payload = Buffer.alloc(n, 'file ' + n)
    const id = new Id((n + 1).toString(16).padStart(24, '0'))
    const file = bucket.openUploadStreamWithId(id, 'revisions', {
      metadata: { size: n },
      ...(n <= 37 && { chunkSizeBytes: 4 }),
    })
    file.write(payload.subarray(0, 2))
    file.write(payload.subarray(2, 11))
    file.end(payload.subarray(11))
    await finished(file)
    ids.push(id)
    const row = await bucket.find({ _id: id }).next()
    assert.ok(row.uploadDate instanceof Date)
    results.push([
      row._id.toHexString(),
      Number(row.length),
      row.chunkSize,
      row.filename,
      row.metadata,
    ])
    const pieces = await db
      .collection('archive.chunks')
      .find({ files_id: id })
      .sort({ n: 1 })
      .toArray()
    results.push(pieces.map((p) => [p.n, p.data.sub_type, p.data.length()]))
    assert.deepEqual(await contents(bucket.openDownloadStream(id)), payload)
    if (n > 4) {
      for (const [start, end] of [
        [0, 3],
        [1, 5],
        [3, n],
        [n - 2, n],
      ]) {
        const part = await contents(bucket.openDownloadStream(id, { start, end }))
        assert.deepEqual(part, payload.subarray(start, end))
        results.push([start, end, part.length])
      }
    }
    await db
      .collection('archive.files')
      .updateOne({ _id: id }, { $set: { uploadDate: new Date(n + 1) } })
  }
  for (const revision of [0, 1, 4, -1, -2, -5]) {
    const stream = bucket.openDownloadStreamByName('revisions', { revision })
    results.push((await contents(stream)).length)
  }
  for (const collection of ['archive.files', 'archive.chunks']) {
    results.push(
      (await db.collection(collection).indexes()).map((i) => [i.name, i.key, !!i.unique]),
    )
  }
  const abort = bucket.openUploadStream('partial', { chunkSizeBytes: 2 })
  await new Promise((resolve, reject) =>
    abort.write(Buffer.from('in progress'), (error) => (error ? reject(error) : resolve())),
  )
  await abort.abort()
  results.push(await db.collection('archive.chunks').countDocuments({ files_id: abort.id }))
  await bucket.rename(ids[0], 'first')
  results.push((await bucket.find({ _id: ids[0] }).next()).filename)
  await bucket.delete(ids[1])
  results.push(await db.collection('archive.chunks').countDocuments({ files_id: ids[1] }))
  await assert.rejects(bucket.delete(ids[1]))
  await assert.rejects(contents(bucket.openDownloadStream(ids[1])))
  await bucket.drop()
  results.push((await db.listCollections({ name: /^archive\./ }).toArray()).length)
  return results
}
const oracle = await reference()
const db = MongoDB.memory({ databaseName: 'grid' })
const server = await startServer({ db, database: 'grid' })
const client = new MongoClient(server.uri, { compressors: ['zstd'] })
const options = { bucketName: 'archive' }
try {
  const real = oracle.client.db('grid')
  const expected = await exercise(new DriverBucket(real, options), real, DriverId)
  const remote = client.db()
  const driver = new DriverBucket(remote, options)
  const embedded = new NodeGridFSBucket(db, options)
  assert.deepEqual(await exercise(driver, remote, DriverId), expected)
  assert.deepEqual(await exercise(embedded, db, ObjectId), expected)
  console.log(expected.length, 'GridFS comparisons each for the wire server and Node adapter')
  // Produce and check bytes incrementally across the BSON document size limit.
  const size = 17 * 1024 * 1024 + 13
  async function* source() {
    for (let pos = 0; pos < size; pos += 92003)
      yield Buffer.alloc(Math.min(92003, size - pos), Math.floor(pos / 92003) % 251)
  }
  async function verify(download) {
    let total = 0
    for await (const value of download) {
      const chunk = Buffer.from(value.buffer, value.byteOffset, value.byteLength)
      let i = 0
      while (i < chunk.length) {
        const count = Math.min(chunk.length - i, 92003 - (total % 92003))
        assert.deepEqual(
          chunk.subarray(i, i + count),
          Buffer.alloc(count, Math.floor(total / 92003) % 251),
        )
        i += count
        total += count
      }
    }
    assert.equal(total, size)
  }
  const portable = db.gridFSBucket(options)
  const id = await portable.uploadFromStream('big', source())
  await verify(driver.openDownloadStream(new DriverId(id.toHexString())))
  const upload = driver.openUploadStream('big-driver')
  for await (const chunk of source())
    await new Promise((resolve, reject) => upload.write(chunk, (e) => (e ? reject(e) : resolve())))
  upload.end()
  await finished(upload)
  await verify(portable.openDownloadStream(new ObjectId(upload.id.toHexString())))
  console.log('Bidirectional streaming passed for', size, 'bytes')
} finally {
  await client.close()
  await server.close()
  await db.close()
  await oracle.close()
}
