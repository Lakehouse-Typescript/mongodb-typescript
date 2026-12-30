import { test, before, after } from 'node:test'
import assert from 'node:assert/strict'
import { execFileSync, spawn } from 'node:child_process'
import { randomUUID, X509Certificate } from 'node:crypto'
import { once } from 'node:events'
import { readFile, writeFile } from 'node:fs/promises'
import { join } from 'node:path'
import { connect } from 'node:net'
import { createInterface } from 'node:readline'
import { MongoClient } from 'mongodb'
import { certificates } from '../scripts/certificates.mjs'
import { startServer } from '../dist/server.js'
import { listen } from '../dist/network/listener.js'
import { certificateSubject } from '../dist/security/tls.js'

let fixture, tls, auth
const operator = { user: 'operator', pwd: randomUUID(), roles: ['root'] }
const login = { authSource: 'admin', auth: { username: operator.user, password: operator.pwd } }
before(async () => {
  fixture = await certificates()
  tls = { cert: fixture.server.cert, key: fixture.server.key, ca: fixture.ca }
  auth = {
    users: [
      operator,
      ...['reader', 'writer'].map((k) => ({
        user: fixture[k].user,
        db: '$external',
        roles: [{ db: 'shop', role: k === 'reader' ? 'read' : 'readWrite' }],
      })),
    ],
  }
})
after(async () => fixture?.close())
function client(uri, account, options = {}) {
  return new MongoClient(uri, {
    tlsCAFile: fixture.caFile,
    serverSelectionTimeoutMS: 2500,
    ...(account && { tlsCertificateKeyFile: account.file, authMechanism: 'MONGODB-X509' }),
    ...options,
  })
}
async function start(t, options = {}, hooks) {
  const server = await listen({ database: 'shop', tls, auth, ...options }, hooks)
  const clients = []
  t.after(async () => {
    await Promise.all(clients.map((c) => c.close()))
    await server.close()
  })
  return {
    server,
    open(account, options) {
      const c = client(server.uri, account, options)
      clients.push(c)
      return c
    },
  }
}
test('mutual TLS supports speculative X.509, cursor batches and account-scoped transactions', async (t) => {
  const seen = []
  const { server, open } = await start(
    t,
    { transactions: true },
    {
      beforeCommand(name, cmd) {
        seen.push([name, cmd.speculativeAuthenticate?.mechanism])
      },
      afterCheckout() {},
    },
  )
  assert.equal(new URL(server.uri).searchParams.get('tls'), 'true')
  const writer = open(fixture.writer, { compressors: ['zstd'] }),
    reader = open(fixture.reader, {
      compressors: ['zlib'],
      auth: { username: fixture.reader.user, password: '' },
    })
  assert.deepEqual((await writer.db().command({ hello: 1 })).compression, ['zstd'])
  assert.deepEqual((await reader.db().command({ hello: 1 })).compression, ['zlib'])
  const items = writer.db().collection('items')
  await writer.withSession((session) =>
    session.withTransaction(async () => {
      await items.insertMany([{ _id: 1 }, { _id: 2 }, { _id: 3 }], { session })
    }),
  )
  assert.deepEqual(
    (await reader.db().collection('items').find().batchSize(1).toArray()).map((x) => x._id),
    [1, 2, 3],
  )
  await assert.rejects(reader.db().collection('items').insertOne({ _id: 4 }), { code: 13 })
  const { authInfo } = await writer.db().command({ connectionStatus: 1 })
  assert.deepEqual(authInfo.authenticatedUsers, [{ user: fixture.writer.user, db: '$external' }])
  assert.deepEqual(authInfo.authenticatedUserRoles, [{ role: 'readWrite', db: 'shop' }])
  assert(seen.some(([, mechanism]) => mechanism === 'MONGODB-X509'))
  assert(!seen.some(([name]) => name === 'authenticate'))
})
test('an explicit authenticate command binds a verified peer to its external account', async (t) => {
  const { open } = await start(t)
  const c = open(undefined, { tlsCertificateKeyFile: fixture.reader.file, maxPoolSize: 1 })
  assert.deepEqual((await c.db().command({ connectionStatus: 1 })).authInfo.authenticatedUsers, [])
  assert.deepEqual(
    await c.db('$external').command({ authenticate: 1, mechanism: 'MONGODB-X509' }),
    { ok: 1, dbname: '$external', user: fixture.reader.user },
  )
  assert.equal(await c.db().collection('items').countDocuments(), 0)
})
test('server-authenticated TLS and optional client certificates both work with SCRAM', async (t) => {
  const only = { cert: tls.cert, key: tls.key }
  for (const options of [
    { tls: only, auth: { users: [operator] } },
    { tls: { ...tls, requireClientCertificate: false } },
  ]) {
    const { open } = await start(t, options)
    const c = open(undefined, login)
    assert.equal(
      (await c.db().command({ connectionStatus: 1 })).authInfo.authenticatedUsers[0].user,
      operator.user,
    )
    const guest = open()
    await assert.rejects(guest.db().collection('items').findOne(), { code: 13 })
    if (options.tls.ca)
      assert.equal(await open(fixture.reader).db().collection('items').countDocuments(), 0)
  }
})
test('mutual TLS requires a client certificate before accepting driver commands', async (t) => {
  let commands = 0
  const { open } = await start(
    t,
    {},
    {
      beforeCommand() {
        commands++
      },
      afterCheckout() {},
    },
  )
  const missing = open(undefined, { ...login, serverSelectionTimeoutMS: 400 })
  await assert.rejects(missing.connect(), { name: 'MongoServerSelectionError' })
  assert.equal(commands, 0)
  await open(fixture.writer).connect()
  assert(commands > 0)
})
test('TLS configuration errors happen before opening storage', async () => {
  const path = join(fixture.folder, 'unopened.db')
  for (const options of [
    { tls: null },
    { tls: {} },
    { tls: { ...tls, key: fixture.reader.key } },
    { tls: { ...tls, ca: 'invalid' } },
    { tls: { ...tls, ca: undefined, requireClientCertificate: true } },
    { tls: { ...tls, ca: undefined }, auth },
    { auth },
    { tls, auth: { users: [{ ...auth.users[1], pwd: randomUUID() }] } },
  ])
    await assert.rejects(startServer({ path, ...options }))
  await assert.rejects(readFile(path), { code: 'ENOENT' })
})
test(
  'shutdown closes pending handshakes and established connections',
  { timeout: 3500 },
  async () => {
    const server = await startServer({ tls, auth })
    const c = client(server.uri, fixture.reader)
    const pending = connect(server.port, '127.0.0.1')
    try {
      await Promise.all([once(pending, 'connect'), c.connect()])
      const closed = once(pending, 'close')
      await server.close()
      await closed
    } finally {
      pending.destroy()
      await c.close()
    }
  },
)
test('certificate subjects preserve escaping, Unicode, RDN order and multi-valued attributes', async () => {
  for (const [i, dn] of [
    '/C=DE/O=Unit/OU=Group+CN=Reader',
    '/C=DE/O=Unit/CN=Jörg',
    '/O=Acme, Inc/CN=one\\+two',
    '/O=Unit/CN=#prefix ',
  ].entries()) {
    const issued = await fixture.issue('subject' + i, dn, 'clientAuth')
    assert.equal(certificateSubject(new X509Certificate(issued.cert)), issued.user)
  }
})
test(
  'CLI serves a combined encrypted PEM and mutual TLS accounts',
  { timeout: 9000 },
  async (t) => {
    const file = (name) => join(fixture.folder, name)
    const pass = file('passphrase'),
      pem = file('encrypted.pem'),
      users = file('accounts.json')
    await writeFile(pass, randomUUID() + '\n', { mode: 0o600 })
    const key = execFileSync('openssl', [
      'pkey',
      '-in',
      fixture.server.file,
      '-aes-256-cbc',
      '-passout',
      'file:' + pass,
    ])
    await writeFile(pem, Buffer.concat([tls.cert, key]), { mode: 0o600 })
    await writeFile(users, JSON.stringify(auth), { mode: 0o600 })
    const child = spawn(
      process.execPath,
      [
        'dist/cli.js',
        '--port',
        '0',
        '--database',
        'shop',
        '--auth-file',
        users,
        '--tls-certificate-key-file',
        pem,
        '--tls-passphrase-file',
        pass,
        '--tls-ca-file',
        fixture.caFile,
      ],
      { stdio: ['ignore', 'pipe', 'inherit'] },
    )
    const exited = once(child, 'exit')
    t.after(async () => {
      child.kill()
      await exited
    })
    const lines = createInterface({ input: child.stdout })
    const [uri] = await Promise.race([
      once(lines, 'line'),
      exited.then(() => {
        throw Error('Server stopped')
      }),
    ])
    assert.match(uri, /^mongodb:\/\/127\.0\.0\.1:\d+\/shop\?directConnection=true&tls=true$/)
    const c = client(uri, fixture.writer)
    try {
      assert.equal((await c.db().collection('items').insertOne({ _id: 1 })).insertedId, 1)
    } finally {
      await c.close()
    }
  },
)
