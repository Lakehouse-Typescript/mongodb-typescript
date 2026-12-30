import assert from 'node:assert/strict'
import { test } from 'node:test'
import { MongoClient } from 'mongodb'
import { startServer, startReplicaSet } from '../dist/server.js'
import { crc32c, frames, parse, maxMessage } from '../dist/network/protocol.js'
import { WireTraffic } from '../dist/network/wire-compression.js'
import { snappy, unsnappy } from '../dist/network/snappy.js'
import { exercise, wire, message } from '../scripts/compression-fixture.mjs'

async function setup(t, options = {}) {
  const server = await startServer(options)
  const clients = []
  t.after(async () => {
    await Promise.all(clients.map((c) => c.close()))
    await server.close()
  })
  const open = (compressors, options = {}) => {
    const client = new MongoClient(server.uri, {
      compressors,
      serverSelectionTimeoutMS: 3000,
      ...options,
    })
    clients.push(client)
    return client
  }
  return { server, open }
}

test('compressed commands preserve request ids, checksums, error replies and silent writes', async (t) => {
  const { server } = await setup(t)
  const rows = await exercise(server.uri)
  assert.deepEqual(rows[0], [1, ['zstd', 'zlib', 'snappy', 'zlib'], undefined, undefined])
  assert.ok(rows.some((r) => r[0]?._id === 101))
  assert.equal(rows.filter((row) => row[1] === 11000).length, 8)
  assert.equal(rows.filter((row) => row[2] === 14).length, 10)
})

test('negotiation follows each client offer and retains the selection on that connection', async (t) => {
  const { server, open } = await setup(t, { compressors: ['snappy', 'zlib'] })
  const { run, socket } = await wire(server.uri)
  t.after(() => socket.destroy())
  const hello = (compression) =>
    run({ hello: 1, ...(compression !== undefined && { compression }) })
  assert.deepEqual((await hello(['zlib', 'zstd', 'snappy'])).compression, ['zlib', 'snappy'])
  assert.equal((await hello([1])).code, 14)
  assert.deepEqual((await hello()).compression, ['zlib', 'snappy'])
  const other = open(['zstd']).db('admin')
  assert.equal((await other.command({ hello: 1 })).compression, undefined)
  assert.deepEqual((await hello(null)).compression, ['zlib', 'snappy'])
  assert.equal((await hello([])).compression, undefined)
  assert.equal((await hello()).compression, undefined)
  assert.equal((await other.command({ ping: 1 })).ok, 1)
  const { open: plain } = await setup(t, { compressors: [] })
  const disabled = plain(['zstd', 'zlib']).db('admin')
  assert.equal((await disabled.command({ isMaster: 1 })).compression, undefined)
  assert.deepEqual((await disabled.command({ serverStatus: 1 })).network.compression, {})
  await assert.rejects(startServer({ compressors: ['bad'] }), /snappy, zlib or zstd/)
  await assert.rejects(startServer({ compressors: 'zlib' }), /list of wire compressors/)
})

test('driver batches, getMore, concurrent compressed traffic and uncompressed fallbacks share a listener', async (t) => {
  const { open } = await setup(t, { transactions: true })
  const admin = open([]).db('admin')
  const stats = async () => (await admin.command({ serverStatus: 1 })).network
  const before = await stats()
  await Promise.all(
    ['zstd', 'zlib'].map(async (codec) => {
      const client = open([codec])
      const docs = Array.from({ length: 10 }, (_, i) => ({ _id: i, text: codec.repeat(20000) }))
      const coll = client.db().collection(codec)
      await client.withSession((session) =>
        session.withTransaction(async () => {
          await coll.insertMany(docs, { session })
        }),
      )
      assert.deepEqual(await coll.find().sort({ _id: 1 }).batchSize(2).toArray(), docs)
      await assert.rejects(coll.insertOne({ _id: 0 }), { code: 11000 })
      const streamed = await coll.watch([], { maxAwaitTimeMS: 50 })
      await streamed.tryNext()
      await coll.updateOne({ _id: 1 }, { $set: { new: true } })
      assert.equal((await streamed.next()).documentKey._id, 1)
      await streamed.close()
    }),
  )
  const after = await stats()
  assert.ok(after.numRequests > before.numRequests)
  assert.ok(after.physicalBytesIn < after.bytesIn)
  assert.ok(after.physicalBytesOut < after.bytesOut)
  for (const codec of ['zstd', 'zlib']) {
    const { compressor, decompressor } = after.compression[codec]
    assert.ok(compressor.bytesIn > 700000 && compressor.bytesOut < compressor.bytesIn)
    assert.ok(decompressor.bytesOut > 700000 && decompressor.bytesIn < decompressor.bytesOut)
  }
  assert.equal(after.compression.snappy.compressor.bytesIn, 0)
})

test('a replica set passes its compressor selection to each member and keeps it on restart', async (t) => {
  const set = await startReplicaSet({ members: 3, compressors: ['zlib'] })
  t.after(() => set.close())
  const probe = async (m) => {
    const c = new MongoClient(m.uri, {
      compressors: ['zstd', 'zlib'],
      serverSelectionTimeoutMS: 2500,
    })
    try {
      const db = c.db('admin')
      assert.deepEqual((await db.command({ hello: 1 })).compression, ['zlib'])
      await db.command({ ping: 1 })
      const { network } = await db.command({ serverStatus: 1 })
      assert.ok(network.compression.zlib.decompressor.bytesOut > 0)
    } finally {
      await c.close()
    }
  }
  await Promise.all(set.members.map(probe))
  await set.members[2].stop()
  await set.members[2].restart()
  await probe(set.members[2])
})

test('message framing handles split length prefixes and several frames in a packet', async () => {
  const expected = [
    message(1, { ping: 1 }),
    message(2, { hello: 1 }, 2),
    message(3, { hello: 1 }, 3, 1),
  ]
  const packet = Buffer.concat(expected)
  async function* pieces(step) {
    for (let i = 0; i < packet.length; i += step) yield packet.subarray(i, i + step)
  }
  for (const n of [1, 2, 3, 4, 5, 17, expected[0].length - 1, expected[0].length, packet.length]) {
    assert.deepEqual(await Array.fromAsync(frames(pieces(n))), expected)
  }
  assert.equal(await crc32c(Buffer.from('123456789')), 0xe3069283)
  const frame = message(77, { ping: 1 }, 0, 1)
  assert.equal((await parse(frame)).checksum, true)
  frame[4]++
  await assert.rejects(parse(frame), /checksum/)
})

test('compressed lengths, compressor names, and underlying opcodes are checked before parsing', async () => {
  const traffic = new WireTraffic()
  const disabled = new WireTraffic([])
  for (const codec of [1, 2, 3]) {
    const frame = message(88, { ping: 1, padding: 'hello'.repeat(500) }, codec, 1)
    await assert.rejects(disabled.receive(frame), /disabled/)
    assert.equal((await parse((await traffic.receive(frame)).bytes)).requestId, 88)
    for (const size of [0, -1, 10, maxMessage, frame.readInt32LE(20) + 1]) {
      const copy = Buffer.from(frame)
      copy.writeInt32LE(size, 20)
      await assert.rejects(traffic.receive(copy))
    }
    const nested = Buffer.from(frame)
    nested.writeInt32LE(2012, 16)
    await assert.rejects(traffic.receive(nested), /compressed request/)
    frame[24] = 128
    await assert.rejects(traffic.receive(frame), /Unknown wire compressor/)
  }
})

test('raw Snappy blocks support overlapping matches and all three offset widths', () => {
  const repeat = Buffer.from('ababababab')
  for (const tag of [
    [17, 2],
    [30, 2, 0],
    [31, 2, 0, 0, 0],
  ]) {
    assert.deepEqual(unsnappy(Buffer.from([10, 4, 97, 98, ...tag]), 10), repeat)
  }
  for (const n of [0, 1, 4, 59, 60, 61, 63, 64, 65, 127, 128, 256, 257, 65536, 65537, 131072]) {
    const samples = [
      Buffer.alloc(n, 65),
      Buffer.from(Array.from({ length: n }, (_, i) => (i * 31 + (i >>> 7)) & 255)),
    ]
    for (const b of samples) assert.deepEqual(unsnappy(snappy(b), b.length), b)
  }
  assert.ok(snappy(Buffer.alloc(200000, 45)).length < 12000)
  for (const data of [
    [0, 0],
    [1, 0],
    [1, 2, 0, 0],
    [1, 2, 1, 0],
    [1, 0, 1, 0, 2],
    [1, 240],
    [2, 0, 2],
    [128],
  ]) {
    assert.throws(() => unsnappy(Buffer.from(data), data[0]))
  }
})

test('large Snappy and checksum operations let small frames through between slices', async () => {
  const traffic = new WireTraffic()
  const small = message(2, { ping: 1 })
  const large = message(1, { echo: 'ab1234567'.repeat(70000) }, 0, 1)
  async function interleave(task) {
    let complete = false
    const pending = task().then((result) => {
      complete = true
      return result
    })
    await new Promise((resolve) => setImmediate(resolve))
    const { bytes } = await traffic.receive(await traffic.send(small, 'snappy'))
    assert.deepEqual(bytes, small)
    assert.equal(complete, false)
    return pending
  }
  const frame = await interleave(() => traffic.send(large, 'snappy'))
  const { bytes } = await interleave(() => traffic.receive(frame))
  assert.deepEqual(bytes, large)
  const parsed = await interleave(() => parse(bytes))
  assert.equal(parsed.body.echo.length, 630000)
  assert.equal(parsed.checksum, true)
  const corrupted = Buffer.from(bytes)
  corrupted[corrupted.length - 6] ^= 1
  await assert.rejects(parse(corrupted), /checksum/)
})

test('a closed peer cancels large messages without counting a partial frame', async () => {
  const traffic = new WireTraffic()
  const raw = message(9, { echo: 'a'.repeat(512000) }, 0, 1)
  const frame = message(9, { echo: 'a'.repeat(512000) }, 1, 1)
  for (const run of [
    (peer) => traffic.send(raw, 'snappy', peer),
    (peer) => traffic.receive(frame, peer),
    (peer) => parse(raw, undefined, peer),
  ]) {
    const peer = { destroyed: false }
    const work = run(peer)
    peer.destroyed = true
    await assert.rejects(work, /Connection closed/)
  }
  const totals = traffic.status()
  assert.equal(Number(totals.numRequests), 0)
  for (const obj of [totals, ...Object.values(totals.compression.snappy)]) {
    assert.equal(Number(obj.bytesIn), 0)
    assert.equal(Number(obj.bytesOut), 0)
  }
})

test('one large literal, cross-slice copies and document boundaries survive concurrent decoding', async () => {
  const traffic = new WireTraffic()
  // Literal length 131072 uses a three-byte count, followed by a copy from
  // 65537 bytes back, across two scheduling boundaries.
  const literal = Buffer.alloc(131072)
  for (let i = 0; i < literal.length; i++) literal[i] = i % 251
  const block = Buffer.concat([
    Buffer.from([132, 128, 8, 248, 255, 255, 1]),
    literal,
    Buffer.from([15, 1, 0, 1, 0]),
  ])
  const frame = Buffer.alloc(25 + block.length)
  frame.writeInt32LE(frame.length)
  frame.writeInt32LE(100, 4)
  frame.writeInt32LE(2012, 12)
  frame.writeInt32LE(2013, 16)
  frame.writeInt32LE(literal.length + 4, 20)
  frame[24] = 1
  block.copy(frame, 25)
  const pending = traffic.receive(frame)
  const concurrent = await Promise.all(
    [32767, 32768, 32769, 65536, 131072, 262145].map(async (length) => {
      const raw = message(length, { data: 'a'.repeat(length) }, 0, 1)
      const saved = Buffer.from(raw)
      const sent = await traffic.send(raw, 'snappy')
      assert.deepEqual(saved, raw)
      const decoded = await traffic.receive(sent)
      assert.deepEqual(decoded.bytes, saved)
      return (await parse(decoded.bytes)).body.data.length
    }),
  )
  assert.deepEqual(concurrent, [32767, 32768, 32769, 65536, 131072, 262145])
  const { bytes } = await pending
  assert.deepEqual(bytes.subarray(16, 16 + literal.length), literal)
  assert.deepEqual(bytes.subarray(-4), literal.subarray(65535, 65539))
  assert.equal(bytes.readInt32LE(4), 100)
})

test('large checksummed commands and replies preserve Unicode and document boundaries', async (t) => {
  const { server } = await setup(t)
  const { socket, run } = await wire(server.uri)
  t.after(() => socket.destroy())
  await run({ hello: 1, compression: ['snappy'] })
  const docs = Array.from({ length: 5 }, (_, i) => ({
    _id: i,
    data: 'abc世界🍵'.repeat(12550 + i),
  }))
  const out = await run({ insert: 'large', documents: docs, $db: 'shop' }, 1, 1)
  assert.equal(out.n, 5)
  const rows = await run({ find: 'large', sort: { _id: 1 }, $db: 'shop' }, 1, 1)
  assert.deepEqual(rows.cursor.firstBatch, docs)
})
