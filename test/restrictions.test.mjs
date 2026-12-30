import { test } from 'node:test'
import assert from 'node:assert/strict'
import { randomUUID } from 'node:crypto'
import { once } from 'node:events'
import { spawn } from 'node:child_process'
import { createInterface } from 'node:readline'
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { MongoClient } from 'mongodb'
import { startServer } from '../dist/server.js'
import { readSnapshot } from '../dist/storage/storage.js'
import { restrictions } from '../dist/query/restrictions.js'
import { certificates } from '../scripts/certificates.mjs'

const admin = { user: 'operator', pwd: randomUUID(), roles: ['root'] }
const user = { user: 'reader', db: 'sales', pwd: randomUUID(), roles: ['readWrite'] }
const allow4 = [{ clientSource: ['127.0.0.1'], serverAddress: ['127.0.0.0/8'] }]
const allow6 = [{ clientSource: ['::/64'], serverAddress: ['::1/128'] }]
const config = { users: [admin, { ...user, authenticationRestrictions: allow4 }] }
async function setup(t) {
  const dir = await mkdtemp(join(tmpdir(), 'mongodb-address-rules-'))
  const storePath = join(dir, 'users.bson')
  const open = new Set()
  t.after(async () => {
    for (const close of open) await close()
    await rm(dir, { recursive: true, force: true })
  })
  async function serve(auth = config, options = {}) {
    const server = await startServer({ auth, database: 'sales', transactions: true, ...options })
    const clients = []
    const close = async () => {
      if (!open.delete(close)) return
      await Promise.all(clients.map((c) => c.close()))
      await server.close()
    }
    open.add(close)
    function client(entry = user, opts = {}) {
      const c = new MongoClient(server.uri, {
        ...(entry && {
          authSource: entry.db ?? 'admin',
          auth: { username: entry.user, password: entry.pwd },
        }),
        serverSelectionTimeoutMS: 3500,
        maxPoolSize: 1,
        ...opts,
      })
      clients.push(c)
      return c
    }
    return { server, client, close }
  }
  return { dir, storePath, serve }
}
const status = async (c) =>
  (await c.db().command({ connectionStatus: 1 })).authInfo.authenticatedUsers
const update = (authenticationRestrictions) => ({
  updateUser: user.user,
  authenticationRestrictions,
})
const rejected = (c) => assert.rejects(c.connect(), { code: 18, codeName: 'AuthenticationFailed' })
test('client and server rules independently match exact addresses, ranges, alternatives and address families', () => {
  const match = (rules, clientSource, serverAddress) =>
    restrictions(rules).allows({ clientSource, serverAddress })
  assert(match([], undefined, undefined))
  assert(!match([{ clientSource: [] }], '127.0.0.1'))
  assert(!match([{ serverAddress: ['0.0.0.0/0'] }], '127.0.0.1'))
  assert(!match([{ clientSource: ['::/0'] }], '127.0.0.1'))
  assert(!match([{ clientSource: ['::ffff:127.0.0.1'] }], '127.0.0.1'))
  assert(!match([{ clientSource: ['127.0.0.1'] }], '::ffff:127.0.0.1'))
  const rules = [
    { clientSource: ['192.0.2.17/28', '198.51.100.7'], serverAddress: ['192.0.2.1'] },
    ...allow6,
  ]
  assert(match(rules, '192.0.2.16', '192.0.2.1'))
  assert(match(rules, '192.0.2.31', '192.0.2.1'))
  assert(!match(rules, '192.0.2.32', '192.0.2.1'))
  assert(match(rules, '198.51.100.7', '192.0.2.1'))
  assert(!match(rules, '192.0.2.22', '::1'))
  assert(match(rules, '::abcd', '::1'))
  assert(!match(rules, '::abcd', '::2'))
  assert(match([{ clientSource: ['2001:db8::/127'] }], '2001:db8::1'))
  assert(!match([{ clientSource: ['2001:db8::/127'] }], '2001:db8::2'))
})
test('both SCRAM mechanisms honor account rules in speculative and regular authentication', async (t) => {
  const { serve } = await setup(t)
  const { client } = await serve({ ...config, allowScramSha1: true })
  const db = client(admin).db()
  for (const authMechanism of ['SCRAM-SHA-256', 'SCRAM-SHA-1']) {
    const c = client(user, { authMechanism })
    assert.deepEqual(await status(c), [{ user: user.user, db: user.db }])
    await db.command(update(allow6))
    assert.deepEqual(await status(c), [])
    await rejected(client(user, { authMechanism }))
    await db.command(update([]))
    assert.deepEqual(await status(c), [])
  }
})
test('address changes across listeners retire access, cursors and pending transactions', async (t) => {
  const { serve, storePath } = await setup(t)
  const a = await serve({ ...config, storePath })
  const b = await serve({ storePath }, { host: '::1' })
  assert.equal(new URL(b.server.uri).hostname, '[::1]')
  const c = a.client(),
    db = c.db(),
    items = db.collection('orders')
  await items.insertMany([{ _id: 1 }, { _id: 2 }])
  const cursor = items.find().batchSize(1)
  await cursor.next()
  const session = c.startSession()
  try {
    session.startTransaction()
    await items.insertOne({ _id: 3 }, { session })
    const control = b.client(admin).db()
    await rejected(b.client())
    await control.command(update(allow6))
    assert.deepEqual(await status(c), [])
    await assert.rejects(items.findOne(), { code: 13 })
    await assert.rejects(cursor.next(), (e) => e.code === 13 || e.code === 43)
    assert.equal(await a.client(admin).db().collection('orders').countDocuments(), 2)
    const v6 = b.client()
    assert.deepEqual(await status(v6), [{ user: user.user, db: user.db }])
    assert.deepEqual((await v6.db().command({ hello: 1 })).hosts, ['[::1]:' + b.server.port])
    const details = await v6
      .db()
      .command({ usersInfo: user.user, showAuthenticationRestrictions: true })
    assert.deepEqual(details.users[0].authenticationRestrictions, allow6)
    assert.deepEqual(details.users[0].inheritedAuthenticationRestrictions, [])
    await control.command(update([...allow4, ...allow6]))
    assert.equal((await status(a.client())).length, 1)
    assert.equal((await status(v6)).length, 1)
  } finally {
    await cursor.close()
    await session.endSession()
  }
})
test('store upgrades preserve existing identities and round-trip rules across a restart', async (t) => {
  const { serve, storePath } = await setup(t)
  const original = await serve({ storePath, users: [admin, user] })
  const version = async () => (await readSnapshot(await readFile(storePath))).format
  const db = original.client(admin).db()
  const info = async (d) =>
    (await d.command({ usersInfo: user.user, showAuthenticationRestrictions: true })).users[0]
  const before = await info(db)
  assert.equal(await version(), 'mongodb-typescript/accounts/1')
  await db.command(update(allow6))
  assert.equal(await version(), 'mongodb-typescript/accounts/2')
  await db.command({ updateUser: user.user, customData: { test: true } })
  await db.command({ grantRolesToUser: user.user, roles: ['read'] })
  await original.close()
  const next = await serve({ storePath })
  const after = await info(next.client(admin).db())
  assert.deepEqual(after.userId, before.userId)
  assert.deepEqual(after.authenticationRestrictions, allow6)
  await rejected(next.client())
  await next.client(admin).db().command(update([]))
  assert.equal((await status(next.client())).length, 1)
})
test('malformed policies are rejected on creation and fail closed after a deferred update', async (t) => {
  const { serve, storePath } = await setup(t)
  const { client, close } = await serve({ ...config, storePath })
  const db = client(admin).db()
  const bad = [{ serverAddress: ['localhost'] }]
  await assert.rejects(
    db.command({
      createUser: 'bad',
      pwd: randomUUID(),
      roles: [],
      authenticationRestrictions: bad,
    }),
    { code: 2 },
  )
  await assert.rejects(db.command(update([{ other: [] }])), { code: 40415 })
  await assert.rejects(db.command(update([{ clientSource: [123] }])), { code: 14 })
  await db.command(update(bad))
  await close()
  const next = await serve({ storePath })
  await assert.rejects(next.client().connect(), { code: 2 })
  await next.client(admin).db().command(update(allow4))
  await next.client().connect()
  for (const host of ['0.0.0.0', '::', 'localhost', 'example.invalid'])
    await assert.rejects(startServer({ host }), /loopback/)
  for (const rules of [
    [{}],
    [{ clientSource: ['::1/129'] }],
    [{ serverAddress: ['127.0.0.1/33'] }],
    bad,
  ])
    await assert.rejects(
      startServer({ auth: { users: [{ ...admin, authenticationRestrictions: rules }] } }),
    )
})
test('X.509 restrictions use verified TLS socket endpoints on IPv6', async (t) => {
  const fixture = await certificates()
  t.after(fixture.close)
  const { serve } = await setup(t)
  const account = {
    user: fixture.writer.user,
    db: '$external',
    roles: [{ role: 'read', db: 'sales' }],
    authenticationRestrictions: allow6,
  }
  const tls = {
    cert: fixture.server.cert,
    key: fixture.server.key,
    ca: fixture.ca,
    requireClientCertificate: false,
  }
  const { client } = await serve({ users: [admin, account] }, { tls, host: '::1' })
  const login = () =>
    client(null, {
      authMechanism: 'MONGODB-X509',
      tlsCAFile: fixture.caFile,
      tlsCertificateKeyFile: fixture.writer.file,
    })
  const c = login()
  assert.deepEqual(await status(c), [{ user: account.user, db: '$external' }])
  const db = client(admin, { tlsCAFile: fixture.caFile }).db('$external')
  await db.command({ updateUser: account.user, authenticationRestrictions: allow4 })
  assert.deepEqual(await status(c), [])
  await rejected(login())
})
test(
  'CLI accepts the IPv6 loopback host and reads account restrictions from JSON',
  { timeout: 15000 },
  async (t) => {
    const { dir } = await setup(t)
    const file = join(dir, 'accounts.json')
    await writeFile(
      file,
      JSON.stringify({ users: [{ ...user, authenticationRestrictions: allow6 }] }),
      { mode: 0o600 },
    )
    const child = spawn(
      process.execPath,
      ['dist/cli.js', '--host', '::1', '--port', '0', '--auth-file', file],
      { stdio: ['ignore', 'pipe', 'inherit'] },
    )
    const exit = once(child, 'exit')
    try {
      const lines = createInterface({ input: child.stdout })
      const [uri] = await Promise.race([
        once(lines, 'line'),
        exit.then(() => {
          throw Error('Server stopped')
        }),
      ])
      assert.match(uri, /^mongodb:\/\/\[::1\]:\d+\//)
      const c = new MongoClient(uri, {
        auth: { username: user.user, password: user.pwd },
        authSource: user.db,
      })
      try {
        assert.deepEqual(await status(c), [{ user: user.user, db: user.db }])
      } finally {
        await c.close()
      }
    } finally {
      child.kill()
      await exit
    }
  },
)

test(
  'the driver can bind a distinct loopback client address while the server stays on its own endpoint',
  { skip: process.platform !== 'linux' },
  async (t) => {
    const { serve } = await setup(t)
    const rules = [{ clientSource: ['127.0.0.2'], serverAddress: ['127.0.0.1'] }]
    const { client } = await serve({
      users: [admin, { ...user, authenticationRestrictions: rules }],
    })
    const second = client(user, { localAddress: '127.0.0.2' })
    assert.deepEqual(await status(second), [{ user: user.user, db: user.db }])
    await rejected(client())
    const control = client(admin)
    await control.db().command(update(allow4))
    assert.deepEqual(await status(second), [])
    assert.deepEqual(await status(client()), [{ user: user.user, db: user.db }])
  },
)
