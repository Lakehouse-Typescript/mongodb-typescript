import assert from 'node:assert/strict'
import { startServer } from '../dist/server.js'
import { exercise, wire, message } from './compression-fixture.mjs'
import { certificates } from './certificates.mjs'
import { reference } from './reference.mjs'

const real = await reference()
const local = await startServer()
try {
  const expected = await exercise(real.uri)
  const actual = await exercise(local.uri)
  assert.deepEqual(actual, expected)
  console.log(actual.length, 'wire compression and checksum comparisons passed')
} finally {
  await local.close()
  await real.close()
}

const tls = await certificates()
try {
  const ref = await reference({ tls })
  const test = await startServer({ tls: { cert: tls.server.cert, key: tls.server.key } })
  try {
    for (const server of [ref, test]) {
      const { socket, run, read } = await wire(server.uri, tls.ca)
      try {
        assert.deepEqual(
          (await run({ hello: 1, compression: ['snappy', 'zlib', 'zstd'] })).compression,
          ['snappy', 'zlib', 'zstd'],
        )
        for (const id of [0, 1, 2, 3]) {
          socket.write(message(7 + id, { ping: 1 }, id, 1))
          assert.equal((await read(7 + id, id, 0)).body.ok, 1)
        }
      } finally {
        socket.destroy()
      }
    }
    console.log('TLS checksum behavior matched for all three codecs and plain messages')
  } finally {
    await test.close()
    await ref.close()
  }
} finally {
  await tls.close()
}
