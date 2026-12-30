import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { randomBytes } from 'node:crypto'
import { once } from 'node:events'
import { createInterface } from 'node:readline'
import { setTimeout as sleep } from 'node:timers/promises'
import { MongoClient, BSON } from 'mongodb'
import { unsnappy } from '../dist/network/snappy.js'
import { message, wire } from './compression-fixture.mjs'

// Use a separate process so synchronous client decoding never runs on the
// listener's event loop. Timings are observations, not hardware-specific gates.
const child = spawn(process.execPath, ['dist/cli.js', '--port', '0'], {
  stdio: ['ignore', 'pipe', 'inherit'],
})
const exit = once(child, 'exit')
let client, transport
try {
  const [uri] = await Promise.race([
    once(createInterface({ input: child.stdout }), 'line'),
    exit.then(() => {
      throw Error('CLI exited before listening')
    }),
  ])
  client = new MongoClient(uri, { serverSelectionTimeoutMS: 5000 })
  const items = client.db('shop').collection('rows')
  const admin = client.db('admin')
  transport = await wire(uri)
  const { socket, run, packet } = transport
  assert.deepEqual((await run({ hello: 1, compression: ['snappy'] })).compression, ['snappy'])
  const size = 12 * 1024 * 1024
  const samples = [
    ['repeated', 'a'.repeat(size)],
    ['hex', randomBytes(size / 2).toString('hex')],
    [
      'structured',
      Array.from({ length: 90000 }, (_, i) =>
        JSON.stringify({
          id: i,
          price: i % 50,
          name: 'Example product ' + i,
          category: 'equipment',
          note: 'test product description ' + (i % 1000),
        }),
      ).join('\n'),
    ],
  ]
  let id = 100
  for (const [name, content] of samples) {
    await items.insertOne({ _id: name, content })
    for (const codec of [0, 1, 1]) {
      const request = message(++id, { find: 'rows', filter: { _id: name }, $db: 'shop' }, codec)
      const pings = []
      let active = true
      const probe = (async () => {
        while (active) {
          const start = performance.now()
          await admin.command({ ping: 1 })
          pings.push(performance.now() - start)
          await sleep(1)
        }
      })()
      const start = performance.now()
      let frame, elapsed
      try {
        socket.write(request)
        frame = await packet()
        elapsed = performance.now() - start
      } finally {
        active = false
        await probe
      }
      assert.equal(frame.readInt32LE(8), id)
      assert.equal(frame.readInt32LE(12), codec ? 2012 : 2013)
      if (codec) assert.equal(frame[24], codec)
      const body = codec ? unsnappy(frame.subarray(25), frame.readInt32LE(20)) : frame.subarray(16)
      const result = BSON.deserialize(body.subarray(5))
      assert.equal(result.cursor.firstBatch[0].content, content)
      console.log(name, codec ? 'snappy' : 'plain', {
        bytes: frame.length,
        elapsedMS: Math.round(elapsed),
        pings: pings.length,
        maxPingMS: Math.round(Math.max(...pings)),
      })
    }
  }
} finally {
  transport?.socket.destroy()
  await client?.close()
  child.kill()
  await exit
}
