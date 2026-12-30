import assert from 'node:assert/strict'
import { connect } from 'node:net'
import { connect as secure } from 'node:tls'
import { once } from 'node:events'
import { deflateSync, inflateSync, zstdCompressSync, zstdDecompressSync } from 'node:zlib'
import { BSON } from 'mongodb'
import { snappy, unsnappy } from '../dist/network/snappy.js'

const codecs = [
  null,
  [snappy, unsnappy],
  [deflateSync, inflateSync],
  [zstdCompressSync, zstdDecompressSync],
]
function crc(bytes) {
  let c = -1
  for (const b of bytes) {
    c ^= b
    for (let bit = 0; bit < 8; bit++) c = (c >>> 1) ^ (c & 1 ? 0x82f63b78 : 0)
  }
  return ~c >>> 0
}
export function message(id, cmd, codec = 0, flags = 0) {
  const data = BSON.serialize({ ...cmd, $db: cmd.$db ?? 'admin' })
  const frame = Buffer.alloc(21 + data.length + (flags & 1 ? 4 : 0))
  frame.writeInt32LE(frame.length)
  frame.writeInt32LE(id, 4)
  frame.writeInt32LE(2013, 12)
  frame.writeUInt32LE(flags, 16)
  data.copy(frame, 21)
  if (flags & 1) frame.writeUInt32LE(crc(frame.subarray(0, -4)), frame.length - 4)
  if (!codec) return frame
  const body = codecs[codec][0](frame.subarray(16))
  const header = Buffer.alloc(25)
  header.writeInt32LE(25 + body.length)
  header.writeInt32LE(id, 4)
  header.writeInt32LE(2012, 12)
  header.writeInt32LE(2013, 16)
  header.writeInt32LE(frame.length - 16, 20)
  header[24] = codec
  return Buffer.concat([header, body])
}

export async function wire(uri, ca) {
  const port = +new URL(uri).port
  const socket = ca ? secure(port, '127.0.0.1', { ca }) : connect(port, '127.0.0.1')
  await once(socket, ca ? 'secureConnect' : 'connect')
  socket.setTimeout(10000, () => socket.destroy(new Error('Wire read timed out')))
  const chunks = socket[Symbol.asyncIterator]()
  let pending = Buffer.alloc(0)
  async function next() {
    const { done, value } = await chunks.next()
    assert.equal(done, false, 'Expected reply')
    return value
  }
  async function packet() {
    while (pending.length < 4) pending = Buffer.concat([pending, await next()])
    const size = pending.readInt32LE()
    assert.ok(size >= 21 && size <= 48000000)
    if (pending.length < size) {
      const parts = [pending]
      let received = pending.length
      while (received < size) {
        const chunk = await next()
        parts.push(chunk)
        received += chunk.length
      }
      pending = Buffer.concat(parts, received)
    }
    const frame = pending.subarray(0, size)
    pending = pending.subarray(size)
    return frame
  }
  async function read(responseTo, codec = 0, flags = 0) {
    const frame = await packet()
    assert.equal(frame.readInt32LE(8), responseTo)
    assert.equal(frame.readInt32LE(12), codec ? 2012 : 2013)
    let decoded = frame
    if (codec) {
      assert.equal(frame[24], codec)
      assert.equal(frame.readInt32LE(16), 2013)
      const length = frame.readInt32LE(20)
      const payload =
        codec === 1 ? unsnappy(frame.subarray(25), length) : codecs[codec][1](frame.subarray(25))
      assert.equal(payload.length, length)
      decoded = Buffer.concat([frame.subarray(0, 16), payload])
      decoded.writeInt32LE(decoded.length)
      decoded.writeInt32LE(2013, 12)
    }
    assert.equal(decoded.readInt32LE(16), flags)
    assert.equal(decoded[20], 0)
    if (flags & 1)
      assert.equal(decoded.readUInt32LE(decoded.length - 4), crc(decoded.subarray(0, -4)))
    const end = decoded.length - (flags & 1 ? 4 : 0)
    assert.equal(decoded.readInt32LE(21), end - 21)
    const body = BSON.deserialize(decoded.subarray(21, end), { promoteLongs: false })
    return { body, id: decoded.readInt32LE(4) }
  }
  let id = 10
  async function run(command, codec = 0, flags = 0) {
    socket.write(message(++id, command, codec, flags))
    return (await read(id, codec, flags & 1)).body
  }
  return { socket, read, run, packet }
}

export async function exercise(uri) {
  const { run, socket, read } = await wire(uri)
  const rows = []
  try {
    const choices = ['zstd', 'other', 'zlib', 'snappy', 'zlib']
    for (const name of ['hello', 'isMaster']) {
      for (const compression of [
        choices,
        undefined,
        null,
        [],
        ['zstd'],
        ['ZLIB'],
        ['snappy', 'zlib'],
        42,
        'zlib',
        [1],
        {},
        ['zlib', false],
      ]) {
        const result = await run({
          [name]: 1,
          ...(compression === undefined ? {} : { compression }),
        })
        rows.push([result.ok, result.compression, result.code, result.codeName])
      }
    }
    const hello = await run({ hello: 1, compression: choices })
    assert.deepEqual(hello.compression, ['zstd', 'zlib', 'snappy', 'zlib'])
    const base = { $db: 'compression' }
    for (const codec of [1, 2, 3, 0]) {
      for (const flags of [0, 1]) {
        const doc = { _id: 10 * codec + flags, text: 'sample content '.repeat(5000) }
        const inserted = await run({ insert: 'docs', documents: [doc], ...base }, codec, flags)
        rows.push([inserted.ok, inserted.n])
        const result = await run({ find: 'docs', filter: { _id: doc._id }, ...base }, codec, flags)
        assert.deepEqual(result.cursor.firstBatch, [doc])
        rows.push([result.ok, result.cursor.ns, result.cursor.firstBatch.length])
        const duplicate = await run({ insert: 'docs', documents: [doc], ...base }, codec, flags)
        rows.push([duplicate.ok, duplicate.writeErrors[0].code])
      }
    }
    // Coalesce a silent write and a read, then change compressors on the same connection.
    const first = message(
      80,
      { insert: 'docs', documents: [{ _id: 101 }], writeConcern: { w: 0 }, ...base },
      1,
      3,
    )
    const second = message(81, { find: 'docs', filter: { _id: 101 }, ...base }, 3, 1)
    const third = message(82, { ping: 1 }, 2)
    socket.write(first.subarray(0, 2))
    socket.write(Buffer.concat([first.subarray(2), second, third]))
    rows.push((await read(81, 3, 1)).body.cursor.firstBatch)
    rows.push((await read(82, 2)).body.ok)
    const { network } = await run({ serverStatus: 1 })
    for (const codec of ['snappy', 'zlib', 'zstd']) {
      for (const direction of ['compressor', 'decompressor']) {
        const { bytesIn, bytesOut } = network.compression[codec][direction]
        assert.equal(bytesIn._bsontype, 'Long')
        assert.equal(bytesOut._bsontype, 'Long')
        assert.ok(
          direction === 'compressor'
            ? bytesIn.toBigInt() > bytesOut.toBigInt()
            : bytesOut.toBigInt() > bytesIn.toBigInt(),
          [codec, direction, String(bytesIn), String(bytesOut)].join(' '),
        )
        rows.push([codec, direction, Number(bytesIn) > 0, Number(bytesOut) > 0])
      }
    }
    for (const key of ['bytesIn', 'bytesOut', 'physicalBytesIn', 'physicalBytesOut', 'numRequests'])
      assert.equal(network[key]._bsontype, 'Long')
    rows.push((await run({ serverStatus: 1, network: 0 })).network === undefined)
    socket.write(
      message(
        155,
        { hello: 1, topologyVersion: hello.topologyVersion, maxAwaitTimeMS: 20 },
        2,
        65537,
      ),
    )
    let previous = 155
    for (let i = 0; i < 4; i++) {
      const { body, id } = await read(previous, 2, 3)
      previous = id
      rows.push([body.ok, body.compression])
    }
    return rows
  } finally {
    socket.destroy()
  }
}
