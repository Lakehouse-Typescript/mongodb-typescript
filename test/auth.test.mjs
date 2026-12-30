import assert from 'node:assert/strict'
import { test } from 'node:test'
import { randomUUID, createHash } from 'node:crypto'
import { mkdtemp, writeFile, rm } from 'node:fs/promises'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
import { spawn } from 'node:child_process'
import { once } from 'node:events'
import { createInterface } from 'node:readline'
import { MongoClient } from 'mongodb'
import { startServer } from '../dist/server.js'
import { listen } from '../dist/network/listener.js'
import { preparePassword } from '../dist/security/saslprep.js'

const password = randomUUID()
const root = { user: 'operator', pwd: password, roles: ['root'] }
const reader = { user: 'reader', pwd: password, db: 'sales', roles: ['read'] }
const writer = {
  user: 'writer',
  pwd: password,
  roles: [
    { role: 'readWrite', db: 'sales' },
    { role: 'read', db: 'archive' },
  ],
}
const auth = { users: [root, reader, writer] }
function driver(uri, entry, options = {}) {
  return new MongoClient(uri, {
    serverSelectionTimeoutMS: 3000,
    ...(entry && {
      authSource: entry.db ?? 'admin',
      auth: { username: entry.user, password: entry.pwd },
    }),
    ...options,
  })
}
async function setup(t, options = {}, hooks) {
  const server = await listen({ auth, transactions: true, ...options }, hooks)
  const clients = []
  t.after(async () => {
    await Promise.all(clients.map((c) => c.close()))
    await server.close()
  })
  return {
    server,
    client(entry, opts) {
      const c = driver(server.uri, entry, opts)
      clients.push(c)
      return c
    },
  }
}
const denied = (promise) => assert.rejects(promise, { code: 13, codeName: 'Unauthorized' })
test('driver negotiates SCRAM, isolates pooled clients and reports authenticated roles', async (t) => {
  const commands = []
  const { client, server } = await setup(
    t,
    {},
    {
      beforeCommand(name, cmd) {
        commands.push([name, !!cmd.speculativeAuthenticate])
      },
      afterCheckout() {},
    },
  )
  const guest = client(),
    c = client(reader)
  assert.equal((await guest.db().command({ ping: 1 })).ok, 1)
  assert.deepEqual(
    (await guest.db().command({ connectionStatus: 1 })).authInfo.authenticatedUsers,
    [],
  )
  await denied(guest.db('sales').collection('items').find().toArray())
  const hello = await guest.db().command({ hello: 1, saslSupportedMechs: 'sales.reader' })
  assert.deepEqual(hello.saslSupportedMechs, ['SCRAM-SHA-256'])
  const { authInfo } = await c.db().command({ connectionStatus: 1, showPrivileges: true })
  assert.deepEqual(authInfo.authenticatedUsers, [{ user: 'reader', db: 'sales' }])
  assert.deepEqual(authInfo.authenticatedUserRoles, [{ role: 'read', db: 'sales' }])
  assert(authInfo.authenticatedUserPrivileges.some((p) => p.actions.includes('find')))
  assert(commands.some(([, spec]) => spec))
  assert(commands.some(([name]) => name === 'saslContinue'))
  assert(!commands.some(([name]) => name === 'saslStart'))
  assert(!server.uri.includes(password))
  await denied(c.db('admin').command({ serverStatus: 1 }))
  await denied(guest.db('sales').command({ startSession: 1 }))
})

test('SCRAM handles password normalization, escaped account names and optional legacy clients', async (t) => {
  const unicode = { ...root, user: 'mgr,1=ok', pwd: 'a\u00adb\u00a0Ⅸ' + password }
  const { client } = await setup(t, { auth: { users: [root, unicode], allowScramSha1: true } })
  for (const [entry, authMechanism] of [
    [unicode, 'SCRAM-SHA-256'],
    [root, 'SCRAM-SHA-1'],
  ]) {
    const c = client(entry, { authMechanism })
    assert.equal(
      (await c.db().command({ connectionStatus: 1 })).authInfo.authenticatedUsers[0].user,
      entry.user,
    )
  }
  assert.equal(preparePassword('a\u00adb\u00a0Ⅸ'), 'ab IX')
  assert.equal(preparePassword('ا1ب'), 'ا1ب')
  for (const pwd of ['\0', '\u0221', 'aب', 'ب1', '\u00ad'])
    assert.throws(() => preparePassword(pwd))
})
test('account configuration fails before opening storage or listening', async () => {
  for (const value of [
    null,
    {},
    { users: [] },
    { users: [root, root] },
    { users: [{ ...reader, roles: ['root'] }] },
    { users: [{ ...reader, roles: ['invalid'] }] },
    { users: [{ ...reader, pwd: '' }] },
    { users: [{ ...reader, db: 'bad.name' }] },
  ]) {
    await assert.rejects(startServer({ auth: value }), (e) => !e.message.includes(password))
  }
})
test('scoped users see authorized databases and check all bulk, view and pipeline destinations', async (t) => {
  const { client } = await setup(t)
  const a = client(root),
    w = client(writer),
    r = client(reader)
  const items = w.db('sales').collection('items')
  await items.insertOne({ _id: 1, x: 42 })
  await a.db('archive').collection('items').insertOne({ _id: 2 })
  await a.db('other').collection('items').insertOne({ _id: 3 })
  const visible = await w.db().admin().listDatabases()
  assert.deepEqual(
    visible.databases.map((d) => d.name),
    ['archive', 'sales'],
  )
  assert.equal(
    visible.totalSize,
    visible.databases.reduce((n, d) => n + d.sizeOnDisk, 0),
  )
  const c = r.db('sales').collection('items')
  assert.equal((await c.findOne()).x, 42)
  await denied(c.insertOne({ _id: 4 }))
  await denied(c.aggregate([{ $out: 'copy' }]).toArray())
  await denied(items.aggregate([{ $merge: { into: { db: 'archive', coll: 'items' } } }]).toArray())
  await denied(w.db('other').collection('items').findOne())
  await denied(
    w.db('sales').command({ create: 'v', viewOn: 'items', pipeline: [{ $currentOp: {} }] }),
  )
  await denied(w.db('admin').command({ renameCollection: 'sales.items', to: 'archive.items' }))
  await denied(
    w.db('admin').command({
      bulkWrite: 1,
      nsInfo: [{ ns: 'sales.items' }, { ns: 'archive.items' }],
      ops: [
        { insert: 0, document: { _id: 5 } },
        { insert: 1, document: { _id: 6 } },
      ],
    }),
  )
  assert.equal(await items.countDocuments(), 1)
  await items.aggregate([{ $out: 'copy' }]).toArray()
  assert.equal(await r.db('sales').collection('copy').countDocuments(), 1)
  await denied(w.db().admin().listDatabases({ authorizedDatabases: false }))
  await denied(
    r
      .db('sales')
      .aggregate([{ $listLocalSessions: { allUsers: true } }])
      .toArray(),
  )
})
test('role variables, cursor ownership, sessions and transactions follow the authenticated principal', async (t) => {
  const { client, server } = await setup(t)
  const w = client(writer),
    r = client(reader),
    db = w.db('sales')
  await w.withSession((session) =>
    session.withTransaction(async () => {
      await db.collection('items').insertMany([{ _id: 1 }, { _id: 2 }], { session })
    }),
  )
  const roles = (c) =>
    c
      .db('sales')
      .collection('items')
      .aggregate([{ $project: { roles: '$$USER_ROLES' } }, { $limit: 1 }])
      .next()
  await Promise.all(
    Array.from({ length: 16 }, async (_, i) => {
      const row = await roles(i % 2 ? w : r)
      assert.deepEqual(
        row.roles.map((g) => g._id).sort(),
        i % 2 ? ['archive.read', 'sales.readWrite'] : ['sales.read'],
      )
    }),
  )
  assert.deepEqual(
    (await server.db.aggregate([{ $documents: [{}] }, { $project: { r: '$$USER_ROLES' } }]).next())
      .r,
    [],
  )
  const cursor = await db.command({ find: 'items', batchSize: 1 })
  await denied(r.db('sales').command({ killCursors: 'items', cursors: [cursor.cursor.id] }))
  await denied(r.db('sales').command({ getMore: cursor.cursor.id, collection: 'items' }))
  const rows = await r
    .db('sales')
    .aggregate([{ $listLocalSessions: {} }])
    .toArray()
  assert(rows.length)
  for (const row of rows) {
    assert.equal(row.user, 'reader@sales')
    assert.equal(row._id.uid.toString('hex'), createHash('sha256').update(row.user).digest('hex'))
  }
  await denied(w.db('admin').command({ endSessions: [rows[0]._id] }))
  await db.command({ killCursors: 'items', cursors: [cursor.cursor.id] })
})
test(
  'CLI loads SCRAM accounts from a file and prints a credential-free URI',
  { timeout: 10000 },
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'mongodb-ts-auth-'))
    const file = join(dir, 'accounts.json')
    await writeFile(file, JSON.stringify(auth), { mode: 0o600 })
    const child = spawn(process.execPath, ['dist/cli.js', '--auth-file', file, '--port', '0'], {
      stdio: ['ignore', 'pipe', 'inherit'],
    })
    const exit = once(child, 'exit')
    t.after(async () => {
      child.kill()
      await exit
      await rm(dir, { recursive: true, force: true })
    })
    const lines = createInterface({ input: child.stdout })
    const [uri] = await Promise.race([
      once(lines, 'line'),
      exit.then(() => {
        throw Error('Server stopped')
      }),
    ])
    assert.match(uri, /^mongodb:\/\/127\.0\.0\.1:\d+\/test\?directConnection=true$/)
    const c = driver(uri, reader)
    try {
      assert.equal(
        (await c.db().command({ connectionStatus: 1 })).authInfo.authenticatedUsers[0].user,
        reader.user,
      )
    } finally {
      await c.close()
    }
  },
)

test('driver reports authentication failure when a temporary account password changes', async (t) => {
  const { client } = await setup(t)
  const stale = client({ ...reader, pwd: randomUUID() })
  await assert.rejects(stale.connect(), { code: 18, codeName: 'AuthenticationFailed' })
  assert.equal(
    (await client(reader).db().command({ connectionStatus: 1 })).authInfo.authenticatedUsers.length,
    1,
  )
})
test('authentication database distinguishes equal user names and limits collectionless joins', async (t) => {
  const second = { ...reader, db: 'audit' }
  const { client } = await setup(t, { auth: { users: [reader, second, root] } })
  await client(root).db('sales').collection('items').insertOne({ _id: 1 })
  const c = client(second)
  const roles = await c
    .db('sales')
    .aggregate([{ $documents: [{}] }, { $project: { roles: '$$USER_ROLES' } }])
    .next()
  assert.deepEqual(roles.roles, [{ _id: 'audit.read', role: 'read', db: 'audit' }])
  await denied(
    c
      .db('sales')
      .aggregate([{ $documents: [{}] }, { $lookup: { from: 'items', pipeline: [], as: 'rows' } }])
      .toArray(),
  )
  await denied(c.db('sales').collection('items').findOne())
  assert.equal((await client(reader).db('sales').collection('items').findOne())._id, 1)
})
