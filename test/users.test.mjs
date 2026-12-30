import { test } from 'node:test'
import assert from 'node:assert/strict'
import { randomUUID } from 'node:crypto'
import { mkdtemp, readFile, rm, stat, writeFile } from 'node:fs/promises'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
import { spawn } from 'node:child_process'
import { once } from 'node:events'
import { createInterface } from 'node:readline'
import { MongoClient } from 'mongodb'
import { AccountDirectory } from '../dist/security/user-store.js'
import { startServer } from '../dist/server.js'
import { certificates } from '../scripts/certificates.mjs'

const initial = { user: 'operator', pwd: randomUUID(), roles: ['root'] }
const reader = { user: 'report', db: 'sales', pwd: randomUUID(), roles: ['read'] }
const create = { createUser: reader.user, pwd: reader.pwd, roles: reader.roles }
const seed = { users: [initial] }
function client(server, entry = initial, options = {}) {
  return new MongoClient(server.uri, {
    serverSelectionTimeoutMS: 3000,
    auth: { username: entry.user, password: entry.pwd },
    authSource: entry.db ?? 'admin',
    ...options,
  })
}
async function setup(t) {
  const dir = await mkdtemp(join(tmpdir(), 'mongodb-accounts-'))
  const storePath = join(dir, 'users.bson')
  const handles = new Set()
  t.after(async () => {
    for (const close of handles) await close()
    await rm(dir, { recursive: true, force: true })
  })
  async function open(auth, options = {}) {
    const server = await startServer({ transactions: true, auth, ...options })
    const clients = []
    const close = async () => {
      if (!handles.delete(close)) return
      await Promise.all(clients.map((c) => c.close()))
      await server.close()
    }
    handles.add(close)
    function use(entry, settings) {
      const c = client(server, entry, settings)
      clients.push(c)
      return c
    }
    const admin = use(initial)
    return { server, close, use, admin, db: admin.db('sales') }
  }
  return { dir, storePath, open }
}
const denied = (p) => assert.rejects(p, { code: 13, codeName: 'Unauthorized' })
const info = async (db, user = reader.user) => (await db.command({ usersInfo: user })).users[0]
test('live roles, custom data, filters and password changes follow the same account ID', async (t) => {
  const { open } = await setup(t)
  const { db, use } = await open(seed)
  await db.command({ ...create, customData: { tag: 'team' } })
  const c = use(reader),
    sales = c.db('sales')
  const before = await info(sales)
  assert.equal(before.userId.sub_type, 4)
  assert.deepEqual(before.customData, { tag: 'team' })
  assert.deepEqual(before.mechanisms, ['SCRAM-SHA-256'])
  await denied(sales.command({ usersInfo: 1 }))
  await denied(sales.command({ dropUser: reader.user }))
  await denied(sales.collection('x').insertOne({ _id: 1 }))
  await db.command({ grantRolesToUser: reader.user, roles: ['readWrite', 'readWrite'] })
  await sales.collection('x').insertOne({ _id: 1 })
  const next = randomUUID()
  await db.command({ updateUser: reader.user, customData: { tag: 'new' }, pwd: next })
  const current = await info(sales)
  assert.deepEqual(current.userId, before.userId)
  assert.equal(current.roles.length, 2)
  assert.equal(current.customData.tag, 'new')
  assert.equal(
    (await db.command({ usersInfo: { forAllDBs: true }, filter: { 'customData.tag': 'new' } }))
      .users.length,
    1,
  )
  assert.equal(
    (await db.command({ usersInfo: reader.user, showCustomData: false })).users[0].customData,
    undefined,
  )
  const detailed = await db.command({ usersInfo: reader.user, showPrivileges: true })
  assert(detailed.users[0].inheritedPrivileges.some((p) => p.actions.includes('insert')))
  assert(!('credentials' in current))
  await assert.rejects(db.command({ usersInfo: reader.user, showCredentials: true }), { code: 20 })
  await assert.rejects(use(reader).connect(), { code: 18 })
  const newer = use({ ...reader, pwd: next })
  assert.equal(await newer.db('sales').collection('x').countDocuments(), 1)
  await db.command({ revokeRolesFromUser: reader.user, roles: ['readWrite'] })
  await denied(sales.collection('x').insertOne({ _id: 2 }))
  await denied(newer.db('sales').collection('x').insertOne({ _id: 2 }))
})
test('role removal retires open transaction work and cursor state', async (t) => {
  const { open } = await setup(t)
  const { db, use } = await open(seed)
  await db.command({ ...create, roles: ['readWrite'] })
  const c = use(reader),
    items = c.db('sales').collection('items')
  await items.insertMany([{ _id: 1 }, { _id: 2 }])
  const cursor = items.find().batchSize(1)
  await cursor.next()
  const session = c.startSession()
  try {
    session.startTransaction()
    await items.insertOne({ _id: 3 }, { session })
    await db.command({ updateUser: reader.user, roles: ['read'] })
    await assert.rejects(cursor.next(), (e) => e.code === 43 || e.code === 13)
    await assert.rejects(session.commitTransaction(), { code: 251 })
    assert.equal(await items.countDocuments(), 2)
  } finally {
    await cursor.close()
    await session.endSession()
  }
})
test('drop and recreate gives a fresh identity on both listeners sharing one private file', async (t) => {
  const { open, storePath } = await setup(t)
  const a = await open({ ...seed, storePath })
  const b = await open({ storePath })
  await a.db.command(create)
  const original = await info(b.db)
  const old = b.use(reader, { maxPoolSize: 1 }).db('sales')
  await old.collection('items').findOne()
  await a.db.command({ grantRolesToUser: reader.user, roles: ['readWrite'] })
  await old.collection('items').insertOne({ _id: 1 })
  await a.db.command({ dropUser: reader.user })
  await a.db.command(create)
  assert.notDeepEqual((await info(b.db)).userId, original.userId)
  assert.deepEqual((await old.command({ connectionStatus: 1 })).authInfo.authenticatedUsers, [])
  await denied(old.collection('items').findOne())
  assert.equal((await b.use(reader).db('sales').collection('items').findOne())._id, 1)
  assert.equal((await b.db.command({ dropAllUsersFromDatabase: 1 })).n, 1)
  assert.equal(await info(a.db), undefined)
})
test('private snapshots preserve verifiers, identity and BSON metadata across restarts', async (t) => {
  const { open, storePath } = await setup(t)
  const first = await open({ ...seed, allowScramSha1: true, storePath })
  await first.db.command({ ...create, customData: { joined: new Date(12345) } })
  const saved = await info(first.db)
  const rotated = randomUUID()
  await first.admin.db('admin').command({ updateUser: initial.user, pwd: rotated })
  await first.close()
  const bytes = await readFile(storePath)
  for (const value of [reader.pwd, initial.pwd, rotated]) assert(!bytes.includes(value))
  if (process.platform !== 'win32') assert.equal((await stat(storePath)).mode & 0o777, 0o600)
  const second = await open({ ...seed, storePath })
  const root = second.use({ ...initial, pwd: rotated })
  assert.deepEqual(await info(root.db('sales')), saved)
  await second.use(reader, { authMechanism: 'SCRAM-SHA-1' }).connect()
  await root.db('sales').command({ updateUser: reader.user, mechanisms: ['SCRAM-SHA-256'] })
  await second.close()
  const third = await open({ storePath })
  assert.deepEqual((await info(third.use(reader).db('sales'))).mechanisms, ['SCRAM-SHA-256'])
  await assert.rejects(third.use(reader, { authMechanism: 'SCRAM-SHA-1' }).connect(), { code: 18 })
})
test('concurrent creates serialize and rejected mutations preserve the saved revision', async (t) => {
  const { open, storePath } = await setup(t)
  const { db } = await open({ ...seed, storePath })
  const results = await Promise.allSettled(Array.from({ length: 8 }, () => db.command(create)))
  assert.equal(results.filter((r) => r.status === 'fulfilled').length, 1)
  for (const result of results)
    if (result.status === 'rejected') assert.equal(result.reason.code, 51003)
  const before = await readFile(storePath)
  await assert.rejects(db.command({ updateUser: reader.user, roles: ['unknown'] }), { code: 31 })
  await assert.rejects(db.command({ updateUser: reader.user, roles: [], unexpected: true }), {
    code: 40415,
  })
  assert.deepEqual(await readFile(storePath), before)
  await db.command({ grantRolesToUser: reader.user, roles: ['readWrite'] })
  assert.equal((await info(db)).roles.length, 2)
})
test('startup preserves corrupt or missing stores and keeps database snapshots distinct', async (t) => {
  const { open, storePath } = await setup(t)
  await assert.rejects(startServer({ auth: { storePath } }), /Initialize/)
  await assert.rejects(
    startServer({ auth: { ...seed, storePath }, clientPath: storePath }),
    /separate/,
  )
  const a = await open({ ...seed, storePath })
  await a.close()
  const bytes = await readFile(storePath)
  bytes[bytes.length - 1] ^= 1
  await writeFile(storePath, bytes)
  await assert.rejects(startServer({ auth: { ...seed, storePath } }), /checksum/)
  assert.deepEqual(await readFile(storePath), bytes)
})
test('X.509 accounts can be provisioned at runtime and reopened', async (t) => {
  const fixture = await certificates()
  t.after(fixture.close)
  const { open, storePath } = await setup(t)
  const tls = {
    ca: fixture.ca,
    cert: fixture.server.cert,
    key: fixture.server.key,
    requireClientCertificate: false,
  }
  const a = await open({ ...seed, storePath }, { tls })
  const db = a.use(initial, { tlsCAFile: fixture.caFile }).db('$external')
  await db.command({ createUser: fixture.reader.user, roles: [{ db: 'sales', role: 'read' }] })
  assert.deepEqual((await info(db, fixture.reader.user)).mechanisms, ['external'])
  await a.close()
  const b = await open({ storePath }, { tls })
  const c = new MongoClient(b.server.uri, {
    tlsCAFile: fixture.caFile,
    tlsCertificateKeyFile: fixture.reader.file,
    authMechanism: 'MONGODB-X509',
  })
  try {
    assert.equal(await c.db('sales').collection('x').countDocuments(), 0)
  } finally {
    await c.close()
  }
})
test(
  'CLI provisions the account store once and then starts using the store alone',
  { timeout: 15000 },
  async (t) => {
    const { dir, storePath } = await setup(t)
    const file = join(dir, 'seed.json')
    await writeFile(file, JSON.stringify(seed), { mode: 0o600 })
    for (const first of [true, false]) {
      const child = spawn(
        process.execPath,
        [
          'dist/cli.js',
          '--port',
          '0',
          '--auth-store',
          storePath,
          ...(first ? ['--auth-file', file] : []),
        ],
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
        const c = client({ uri }, first ? initial : reader)
        try {
          if (first) await c.db('sales').command(create)
          else assert.equal((await info(c.db('sales'))).user, reader.user)
        } finally {
          await c.close()
        }
      } finally {
        child.kill()
        await exit
      }
      if (first) await rm(file)
    }
  },
)

test('a delayed writer cannot supersede an account change published by another listener', async (t) => {
  const { storePath, open } = await setup(t)
  const directory = await AccountDirectory.open({ ...seed, storePath }, false)
  const other = await open({ storePath })
  await assert.rejects(
    directory.change(async (staged) => {
      staged.clear()
      await other.db.command(create)
      return {}
    }),
    { code: 112 },
  )
  assert.equal(directory.users.size, 1)
  await directory.refresh()
  assert.equal(directory.users.size, 2)
  const current = await info(other.db)
  assert.deepEqual(
    directory.users.get('sales.report').principal.userId.toString(),
    current.userId.toString(),
  )
})
test('in-memory administration leaves bootstrap objects unchanged and respects transaction boundaries', async (t) => {
  const { open } = await setup(t)
  const a = await open(seed)
  const session = a.admin.startSession()
  try {
    session.startTransaction()
    await assert.rejects(a.db.command(create, { session }), { code: 263 })
    await session.abortTransaction()
  } finally {
    await session.endSession()
  }
  assert.equal(await info(a.db), undefined)
  await a.db.command(create)
  assert.equal(seed.users.length, 1)
  await a.close()
  const b = await open(seed)
  assert.equal(await info(b.db), undefined)
})
