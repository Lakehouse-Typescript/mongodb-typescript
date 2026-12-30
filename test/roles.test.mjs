import { test } from 'node:test'
import assert from 'node:assert/strict'
import { randomUUID } from 'node:crypto'
import { mkdtemp, readFile, rm } from 'node:fs/promises'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
import { MongoClient } from 'mongodb'
import { startServer } from '../dist/server.js'
import { readSnapshot } from '../dist/storage/storage.js'
import { catalogFrom, resolveRoles } from '../dist/security/roles.js'

const root = { user: 'operator', pwd: randomUUID(), roles: ['root'] }
const person = { user: 'clerk', db: 'sales', pwd: randomUUID(), roles: ['desk'] }
const grant = (collection, ...actions) => ({ resource: { db: 'sales', collection }, actions })
const stock = {
  role: 'stock',
  db: 'sales',
  roles: [],
  privileges: [grant('items', 'find', 'insert')],
}
const desk = { role: 'desk', db: 'sales', roles: ['stock'], privileges: [] }
const seed = { users: [root, person], roles: [desk, stock] }
const denied = (p) => assert.rejects(p, { code: 13, codeName: 'Unauthorized' })
async function setup(t) {
  const dir = await mkdtemp(join(tmpdir(), 'mongodb-roles-'))
  const storePath = join(dir, 'accounts.bson'),
    handles = new Set()
  t.after(async () => {
    for (const close of handles) await close()
    await rm(dir, { recursive: true, force: true })
  })
  async function open(auth = seed) {
    const server = await startServer({ auth, transactions: true })
    const clients = []
    function use(entry) {
      const c = new MongoClient(server.uri, {
        auth: { username: entry.user, password: entry.pwd },
        authSource: entry.db ?? 'admin',
        maxPoolSize: 1,
        serverSelectionTimeoutMS: 3000,
      })
      clients.push(c)
      return c
    }
    async function close() {
      if (!handles.delete(close)) return
      await Promise.all(clients.map((c) => c.close()))
      await server.close()
    }
    handles.add(close)
    const admin = use(root),
      client = use(person)
    return { admin, client, db: admin.db('sales'), sales: client.db('sales'), use, close }
  }
  return { open, storePath }
}
test('a forward role reference grants only the named collection and updates connected clients', async (t) => {
  const { open } = await setup(t)
  const { db, sales, client } = await open()
  const items = sales.collection('items')
  await items.insertOne({ _id: 1 })
  await db.collection('private').insertOne({ _id: 2 })
  assert.deepEqual(await items.findOne(), { _id: 1 })
  await denied(sales.collection('private').findOne())
  await denied(client.db('archive').collection('items').findOne())
  await denied(items.updateOne({}, { $set: { n: 1 } }))
  await denied(items.deleteMany({}))
  await denied(sales.command({ listCollections: 1 }))
  const list = await sales
    .listCollections({}, { nameOnly: true, authorizedCollections: true })
    .toArray()
  assert.deepEqual(
    list.map((r) => r.name),
    ['items'],
  )
  assert.deepEqual(
    await sales
      .listCollections({ name: 'private' }, { nameOnly: true, authorizedCollections: true })
      .toArray(),
    [],
  )
  await denied(sales.command({ rolesInfo: 'stock' }))
  await denied(sales.command({ rolesInfo: 1 }))
  await denied(sales.command({ grantRolesToRole: 'desk', roles: ['readWrite'] }))
  const direct = (await sales.command({ rolesInfo: 'desk', showPrivileges: true })).roles[0]
  assert.deepEqual(direct.inheritedPrivileges, stock.privileges)
  const report = (await sales.command({ usersInfo: 'clerk', showPrivileges: true })).users[0]
  assert.deepEqual(report.roles, [{ db: 'sales', role: 'desk' }])
  const inherited = report.inheritedRoles.map((r) => r.role).sort()
  assert.deepEqual(inherited, ['desk', 'stock'])
  const row = await items.aggregate([{ $project: { roles: '$$USER_ROLES' } }]).next()
  assert.deepEqual(row.roles.map((r) => r.role).sort(), inherited)
  await db.command({
    grantPrivilegesToRole: 'desk',
    privileges: [grant('items', 'update', 'find')],
  })
  assert.equal((await items.updateOne({}, { $set: { n: 1 } })).modifiedCount, 1)
  await db.command({
    revokePrivilegesFromRole: 'stock',
    privileges: [grant('items', 'find', 'insert')],
  })
  await denied(items.updateOne({ _id: 2 }, { $set: { n: 1 } }, { upsert: true }))
  await denied(items.insertOne({ _id: 3 }))
  assert.equal((await items.findOne()).n, 1)
  await db.command({ revokePrivilegesFromRole: 'desk', privileges: [grant('items', 'find')] })
  await denied(items.findOne())
  await denied(items.findOneAndUpdate({}, { $set: { n: 2 } }))
  assert.equal((await items.updateOne({}, { $set: { n: 2 } })).modifiedCount, 1)
})
test('bulk, explain, view, join and output checks cover every referenced collection before writing', async (t) => {
  const { open } = await setup(t)
  const { db, client, sales } = await open()
  const items = sales.collection('items')
  await items.insertOne({ _id: 1 })
  const join = { $lookup: { from: 'private', pipeline: [], as: 'records' } }
  for (const pipeline of [
    [join],
    [{ $facet: { b: [join] } }],
    [{ $unionWith: 'private' }],
    [{ $unionWith: { coll: 'items', pipeline: [join] } }],
    [{ $out: 'copy' }],
    [{ $merge: { into: 'copy' } }],
  ]) {
    await denied(items.aggregate(pipeline).toArray())
    await denied(sales.command({ explain: { aggregate: 'items', pipeline, cursor: {} } }))
  }
  await denied(
    client.db('admin').command({
      bulkWrite: 1,
      nsInfo: [{ ns: 'sales.items' }, { ns: 'sales.private' }],
      ops: [
        { insert: 0, document: { _id: 2 } },
        { insert: 1, document: { _id: 3 } },
      ],
    }),
  )
  assert.equal(await items.countDocuments(), 1)
  await db.command({
    grantPrivilegesToRole: 'stock',
    privileges: [grant('copy', 'insert', 'remove'), grant('itemsView', 'createCollection', 'find')],
  })
  await denied(sales.createCollection('itemsView', { viewOn: 'private' }))
  await items.aggregate([{ $out: 'copy' }]).toArray()
  assert.equal(await db.collection('copy').countDocuments(), 1)
  await denied(items.aggregate([{ $merge: { into: 'copy' } }]).toArray())
  await denied(sales.collection('copy').findOne())
})
test('inherited privilege removal retires existing cursors and uncommitted work', async (t) => {
  const { open } = await setup(t)
  const { db, client, sales } = await open()
  const items = sales.collection('items')
  await items.insertMany([{ _id: 1 }, { _id: 2 }])
  const cursor = items.find().batchSize(1)
  await cursor.next()
  await client.withSession(async (session) => {
    session.startTransaction()
    await items.insertOne({ _id: 3 }, { session })
    await db.command({ revokePrivilegesFromRole: 'stock', privileges: [grant('items', 'insert')] })
    await assert.rejects(cursor.next(), (e) => e.code === 43 || e.code === 13)
    await assert.rejects(session.commitTransaction(), { code: 251 })
  })
  await cursor.close()
  assert.equal(await items.countDocuments(), 2)
})
test('role edits persist across listeners, rejected graphs leave the prior snapshot unchanged, drops remove references', async (t) => {
  const { open, storePath } = await setup(t)
  const a = await open({ ...seed, storePath }),
    b = await open({ storePath })
  const saved = await readFile(storePath)
  assert.equal((await readSnapshot(saved)).format, 'mongodb-typescript/accounts/3')
  for (const [cmd, code] of [
    [{ updateRole: 'stock', roles: ['desk'] }, 49],
    [{ grantRolesToRole: 'stock', roles: ['stock'] }, 49],
    [{ updateRole: 'stock', roles: ['missing'] }, 31],
    [{ updateRole: 'stock', roles: [{ db: 'admin', role: 'root' }] }, 49],
    [
      {
        grantPrivilegesToRole: 'desk',
        privileges: [{ resource: { cluster: true }, actions: ['serverStatus'] }],
      },
      49,
    ],
    [{ updateRole: 'stock', privileges: [grant('items', 'unknown')] }, 2],
    [{ createRole: 'stock', roles: [], privileges: [] }, 51002],
  ]) {
    await assert.rejects(a.db.command(cmd), { code })
    assert.deepEqual(await readFile(storePath), saved)
  }
  const items = b.sales.collection('items')
  await items.insertOne({ _id: 1 })
  await a.db.command({ revokeRolesFromRole: 'desk', roles: ['stock'] })
  await denied(items.findOne())
  await a.db.command({ grantRolesToRole: 'desk', roles: ['stock'] })
  assert.equal((await items.findOne())._id, 1)
  await a.close()
  await b.close()
  const c = await open({ storePath })
  await c.sales.collection('items').insertOne({ _id: 2 })
  await c.db.command({ dropRole: 'stock' })
  await denied(c.sales.collection('items').findOne())
  assert.deepEqual((await c.db.command({ rolesInfo: 'desk' })).roles[0].roles, [])
  assert.equal((await c.db.command({ dropAllRolesFromDatabase: 1 })).n, 1)
  assert.deepEqual((await c.db.command({ usersInfo: 'clerk' })).users[0].roles, [])
  assert.equal(
    (await readSnapshot(await readFile(storePath))).format,
    'mongodb-typescript/accounts/1',
  )
})
test('a role address policy and a user policy must both allow the connection', async (t) => {
  const { open, storePath } = await setup(t)
  const allow = [{ serverAddress: ['127.0.0.1'] }]
  const a = await open({
    users: [root, { ...person, authenticationRestrictions: allow }],
    roles: [desk, { ...stock, authenticationRestrictions: [{ clientSource: ['127.0.0.1'] }] }],
    storePath,
  })
  await a.sales.collection('items').findOne()
  const info = (await a.db.command({ usersInfo: 'clerk', showAuthenticationRestrictions: true }))
    .users[0]
  assert.deepEqual(info.authenticationRestrictions, allow)
  assert.deepEqual(info.inheritedAuthenticationRestrictions, [[{ clientSource: ['127.0.0.1/32'] }]])
  await a.db.command({
    updateRole: 'stock',
    authenticationRestrictions: [{ clientSource: ['192.0.2.0/24'] }],
  })
  await denied(a.sales.collection('items').findOne())
  await assert.rejects(a.use(person).connect(), { code: 18 })
  const b = await open({ storePath })
  await assert.rejects(b.client.connect(), { code: 18 })
  await b.db.command({ updateRole: 'stock', authenticationRestrictions: [] })
  await a.use(person).db('sales').collection('items').findOne()
})
test('only admin roles grant across databases and root on another database is an ordinary name', async (t) => {
  const { open } = await setup(t)
  const roles = [
    { ...desk, roles: ['root'] },
    { ...stock, role: 'root' },
  ]
  const { admin, client, sales, db } = await open({ ...seed, roles })
  await sales.collection('items').insertOne({ _id: 1 })
  await denied(client.db('admin').command({ serverStatus: 1 }))
  await denied(sales.collection('other').findOne())
  await admin.db('admin').command({
    createRole: 'review',
    roles: [{ db: 'other', role: 'read' }],
    privileges: [{ resource: { cluster: true }, actions: ['serverStatus'] }, grant('', 'viewRole')],
  })
  await db.command({ grantRolesToUser: 'clerk', roles: [{ db: 'admin', role: 'review' }] })
  assert.equal((await client.db('admin').command({ serverStatus: 1 })).ok, 1)
  assert.equal((await sales.command({ rolesInfo: 1 })).roles.length, 2)
  assert.equal(await client.db('other').collection('x').findOne(), null)
  await denied(client.db('other').collection('x').insertOne({ _id: 2 }))
  await denied(sales.command({ dropRole: 'desk' }))
})
test('custom roles respect the database scope of reserved names', () => {
  for (const role of ['dbAdmin', 'dbOwner', 'enableSharding', 'userAdmin'])
    assert.throws(() => catalogFrom([{ ...desk, role, roles: [] }]), { code: 2 })
  for (const role of ['clusterAdmin', 'readAnyDatabase', 'root']) {
    assert.throws(() => catalogFrom([{ ...desk, role, roles: [], db: 'admin' }]), { code: 2 })
    assert.equal(catalogFrom([{ ...desk, role, roles: [] }]).size, 1)
  }
})
test('large acyclic role graphs resolve iteratively and reject back edges', () => {
  const chain = Array.from({ length: 10000 }, (_, i) => ({
    ...desk,
    role: 'r' + i,
    roles: [i ? 'r' + (i - 1) : 'read'],
  }))
  const catalog = catalogFrom(chain.slice().reverse())
  assert.equal(resolveRoles([{ db: 'sales', role: 'r9999' }], catalog).inheritedRoles.length, 10001)
  chain[0].roles = ['r9999']
  assert.throws(() => catalogFrom(chain), { code: 49 })
})

test('collection validation and cluster checkpoints use independent grants', async (t) => {
  const { open } = await setup(t)
  const operator = { user: 'checkpoint', pwd: randomUUID(), roles: ['flush'] }
  const { db, sales, client, use } = await open({
    users: [...seed.users, operator, { ...operator, user: 'release', roles: ['release'] }],
    roles: [
      stock,
      { ...desk, privileges: [grant('items', 'validate')] },
      {
        role: 'release',
        db: 'admin',
        roles: [],
        privileges: [{ resource: { cluster: true }, actions: ['unlock'] }],
      },

      {
        role: 'flush',
        db: 'admin',
        roles: [],
        privileges: [{ resource: { cluster: true }, actions: ['fsync'] }],
      },
    ],
  })
  await db.collection('items').insertOne({ _id: 1 })
  await db.collection('private').insertOne({ _id: 2 })
  const sync = use(operator)
  await denied(client.db('admin').command({ fsync: 1 }))
  await denied(sales.command({ validate: 'private' }))
  await denied(sync.db('sales').command({ validate: 'items' }))
  const release = use({ ...operator, user: 'release' }).db('admin')
  await denied(release.command({ fsync: 1, lock: true }))
  await sync.db('admin').command({ fsync: 1, lock: true })
  await denied(sync.db('admin').command({ fsyncUnlock: 1 }))
  await denied(client.db('admin').command({ fsyncUnlock: 1 }))
  assert.equal((await release.command({ fsyncUnlock: 1 })).lockCount, 0)
  assert.equal((await sales.command({ validate: 'items', background: true })).nrecords, 1)
})

test('range commands check the target database and distinguish find from splitVector', async (t) => {
  const { open } = await setup(t)
  const planner = { user: 'planner', db: 'sales', pwd: randomUUID(), roles: ['planner'] }
  const { client, admin, db, use } = await open({
    users: [...seed.users, planner],
    roles: [
      ...seed.roles,
      { role: 'planner', db: 'sales', roles: [], privileges: [grant('items', 'splitVector')] },
    ],
  })
  for (const database of [db, admin.db('private')])
    await database.collection('items').insertMany([{ _id: 1 }, { _id: 2 }])
  const commands = client.db('admin')
  const planning = use(planner).db('sales')
  const split = { splitVector: 'sales.items', keyPattern: { _id: 1 }, force: true }
  assert.deepEqual((await planning.command(split)).splitKeys, [{ _id: 2 }])
  await denied(planning.command({ ...split, splitVector: 'private.items' }))
  await denied(commands.command(split))
  for (const operation of ['dataSize', 'datasize']) {
    assert.equal((await commands.command({ [operation]: 'sales.items' })).numObjects, 2)
    await denied(commands.command({ [operation]: 'private.items' }))
    await denied(client.db('sales').command({ [operation]: 'sales.other' }))
    await denied(planning.command({ [operation]: 'sales.items' }))
  }
})

test('dbHash requires database privileges even with a one-collection filter', async (t) => {
  const { open } = await setup(t)
  const account = (role) => ({ user: role, db: 'sales', pwd: randomUUID(), roles: [role] })
  const scoped = account('scoped'),
    auditor = account('auditor'),
    reader = account('read')
  const { db, sales, use } = await open({
    users: [...seed.users, scoped, auditor, reader],
    roles: [
      ...seed.roles,
      { role: 'scoped', db: 'sales', roles: [], privileges: [grant('items', 'dbHash')] },
      { role: 'auditor', db: 'sales', roles: [], privileges: [grant('', 'dbHash')] },
    ],
  })
  await db.collection('items').insertOne({ _id: 1 })
  const limited = use(scoped).db('sales'),
    checker = use(auditor),
    read = use(reader).db('sales')
  const audit = checker.db('sales')
  for (const op of ['dbHash', 'dbhash']) {
    for (const options of [{}, { collections: ['items'] }, { collections: ['absent'] }]) {
      const cmd = { [op]: 1, ...options }
      await denied(sales.command(cmd))
      await denied(limited.command(cmd))
      await denied(checker.db('other').command(cmd))
      const expected = (await db.command(cmd)).md5
      assert.equal((await audit.command(cmd)).md5, expected)
      assert.equal((await read.command(cmd)).md5, expected)
    }
  }
  await denied(audit.collection('items').findOne())
})
const assigned = (role, db = 'sales') => ({ user: role, db, pwd: randomUUID(), roles: [role] })
test('built-in roles expand by database and compose into custom roles', async (t) => {
  const { open } = await setup(t)
  const { admin, db } = await open({ users: [root] })
  const list = async (d) =>
    (
      await d.command({
        rolesInfo: 1,
        showBuiltinRoles: true,
        showPrivileges: true,
        showAuthenticationRestrictions: true,
      })
    ).roles
  const local = await list(db),
    global = await list(admin.db('admin'))
  assert.deepEqual(local.map((r) => r.role).sort(), [
    'dbAdmin',
    'dbOwner',
    'enableSharding',
    'read',
    'readWrite',
    'userAdmin',
  ])
  assert.equal(global.length, 20)
  for (const r of [...local, ...global]) {
    assert(r.isBuiltin)
    assert.deepEqual(r.roles, [])
    assert.deepEqual(r.inheritedRoles, [])
    assert.deepEqual(r.privileges, r.inheritedPrivileges)
    assert.deepEqual(r.authenticationRestrictions, [])
    assert.equal(
      new Set(r.privileges.map((p) => JSON.stringify(p.resource))).size,
      r.privileges.length,
    )
  }
  assert.equal(global.find((r) => r.role === 'root').privileges.length, 26)
  const owner = local.find((r) => r.role === 'dbOwner')
  const actions = owner.privileges.find((p) => p.resource.collection === '').actions
  for (const action of ['createUser', 'dropRole', 'find', 'insert', 'validate'])
    assert(actions.includes(action))
  assert(!actions.includes('serverStatus'))
  await db.command({ createRole: 'operator', roles: ['dbAdmin', 'read'], privileges: [] })
  const { userFragment } = await db.command({
    rolesInfo: 'operator',
    showPrivileges: 'asUserFragment',
  })
  assert.deepEqual(userFragment.inheritedRoles.map((r) => r.role).sort(), [
    'dbAdmin',
    'operator',
    'read',
  ])
  assert.equal(
    userFragment.inheritedPrivileges.filter((p) => p.resource.collection === '').length,
    1,
  )
  for (const cmd of [
    { grantRolesToRole: 'dbAdmin', roles: ['read'] },
    { revokePrivilegesFromRole: 'dbOwner', privileges: [grant('', 'find')] },
    { dropRole: 'userAdmin' },
  ])
    await assert.rejects(db.command(cmd), { code: 2 })
})
test('database administrators manage indexes and views independently of data and account access', async (t) => {
  const { open } = await setup(t)
  const manager = assigned('dbAdmin'),
    owner = assigned('dbOwner'),
    monitor = assigned('clusterMonitor', 'admin')
  const { db, use } = await open({ users: [root, manager, owner, monitor] })
  await db.collection('items').insertOne({ _id: 1, n: 10 })
  const scoped = use(manager).db('sales')
  await scoped.collection('items').createIndex({ n: 1 })
  await scoped.createCollection('recent', { viewOn: 'items', pipeline: [{ $match: { n: 10 } }] })
  assert.equal((await scoped.command({ validate: 'items' })).valid, true)
  await denied(scoped.collection('items').findOne())
  await denied(scoped.collection('recent').findOne())
  await denied(scoped.collection('items').insertOne({ _id: 2 }))
  await denied(scoped.command({ usersInfo: 1 }))
  const full = use(owner).db('sales')
  assert.equal((await full.collection('recent').findOne()).n, 10)
  assert.equal((await full.command({ usersInfo: 1 })).users.length, 2)
  const watch = use(monitor)
  assert.equal((await watch.db('admin').command({ serverStatus: 1 })).ok, 1)
  assert(Array.isArray((await watch.db('admin').command({ currentOp: 1 })).inprog))
  assert.equal(
    (
      await watch
        .db('sales')
        .collection('items')
        .aggregate([{ $indexStats: {} }])
        .toArray()
    ).length,
    2,
  )
  await denied(watch.db('sales').collection('items').findOne())
  await denied(watch.db('admin').command({ setParameter: 1, ttlMonitorEnabled: false }))
})
test('delegated changes persist across listeners and recheck live account privileges', async (t) => {
  const { open, storePath } = await setup(t)
  const delegate = assigned('userAdmin'),
    global = assigned('userAdminAnyDatabase', 'admin')
  const a = await open({ users: [root, delegate, global], storePath }),
    b = await open({ storePath })
  const admin = a.use(delegate).db('sales'),
    directory = b.use(global)
  const newUser = { user: 'reporter', pwd: randomUUID(), db: 'sales' }
  await b.db.collection('items').insertOne({ _id: 1 })
  await admin.command({ createRole: 'reports', roles: [], privileges: [grant('items', 'find')] })
  await admin.command({ createUser: newUser.user, pwd: newUser.pwd, roles: ['reports'] })
  const report = b.use(newUser).db('sales')
  assert.equal((await report.collection('items').findOne())._id, 1)
  await denied(admin.collection('items').findOne())
  await denied(report.collection('items').insertOne({ _id: 2 }))
  await admin.command({ grantRolesToUser: newUser.user, roles: ['readWrite'] })
  await report.collection('items').insertOne({ _id: 2 })
  await admin.command({ revokeRolesFromUser: newUser.user, roles: ['readWrite'] })
  await denied(report.collection('items').insertOne({ _id: 3 }))
  const saved = await readFile(storePath)
  for (const cmd of [
    { updateUser: newUser.user, roles: ['read'] },
    { updateRole: 'reports', roles: ['read'] },
    { grantRolesToUser: newUser.user, roles: [{ db: 'other', role: 'read' }] },
    { usersInfo: { forAllDBs: true } },
  ])
    await denied(admin.command(cmd))
  assert.deepEqual(await readFile(storePath), saved)
  await directory.db('sales').command({ updateUser: newUser.user, roles: ['read'] })
  await directory.db('sales').command({ updateRole: 'reports', roles: [] })
  assert(
    (await directory.db('admin').command({ usersInfo: { forAllDBs: true } })).users.some(
      (r) => r.user === newUser.user,
    ),
  )
  await b.db.command({ revokeRolesFromUser: delegate.user, roles: ['userAdmin'] })
  await denied(admin.command({ dropUser: newUser.user }))
  await a.close()
  await b.close()
  const restored = await open({ storePath })
  await restored.db.collection('items').insertOne({ _id: 42 })
  const after = restored.use(newUser).db('sales')
  assert.equal((await after.collection('items').findOne())._id, 42)
  await denied(after.collection('items').insertOne({ _id: 43 }))
  await denied(restored.use(delegate).db('sales').command({ rolesInfo: 1 }))
})
test('bucket privileges select physical namespaces and support filtered listings', async (t) => {
  const { open } = await setup(t)
  const scoped = assigned('inspect', 'admin')
  const { admin, use, db } = await open({
    users: [root, scoped],
    roles: [
      {
        db: 'admin',
        role: 'inspect',
        roles: [],
        privileges: [{ resource: { db: 'sales', system_buckets: 'events' }, actions: ['find'] }],
      },
    ],
  })
  for (const d of [db, admin.db('other')])
    for (const name of ['events', 'more']) {
      const c = await d.createCollection(name, { timeseries: { timeField: 'time' } })
      await c.insertOne({ _id: 1, time: new Date(0) })
    }
  const client = use(scoped),
    sales = client.db('sales')
  const list = async () =>
    (await sales.listCollections({}, { authorizedCollections: true, nameOnly: true }).toArray())
      .map((c) => c.name)
      .sort()
  assert.deepEqual(await list(), ['system.buckets.events'])
  assert.equal((await sales.collection('system.buckets.events').findOne()).control.count, 1)
  await denied(sales.collection('events').findOne())
  await denied(sales.collection('system.buckets.more').findOne())
  await denied(client.db('other').collection('system.buckets.events').findOne())
  await admin.db('admin').command({
    grantPrivilegesToRole: 'inspect',
    privileges: [{ resource: { system_buckets: '' }, actions: ['find'] }],
  })
  assert.deepEqual(await list(), ['system.buckets.events', 'system.buckets.more'])
  assert(await client.db('other').collection('system.buckets.events').findOne())
  await assert.rejects(
    db.command({
      createRole: 'invalid',
      roles: [],
      privileges: [{ resource: { db: 'sales', system_buckets: '' }, actions: ['find'] }],
    }),
    { code: 49 },
  )
})
test('named collection grants and ordinary database wildcards apply different scopes', async (t) => {
  const { open } = await setup(t)
  const global = assigned('readAnyDatabase', 'admin'),
    data = assigned('readWriteAnyDatabase', 'admin')
  const { admin, use, db } = await open({ users: [root, global, data] })
  await db.collection('items').insertOne({ _id: 1 })
  const read = use(global)
  assert(await read.db('sales').collection('items').findOne())
  for (const database of ['local', 'config']) {
    await denied(read.db(database).collection('items').findOne())
    assert.equal(await read.db(database).collection('system.js').findOne(), null)
  }
  await denied(read.db('sales').collection('system.views').findOne())
  await denied(admin.db('sales').collection('system.views').findOne())
  const editor = use(data)
  await editor
    .db('sales')
    .command({ cloneCollectionAsCapped: 'items', toCollection: 'log', size: 8192 })
  assert.equal((await editor.db('sales').collection('log').findOne())._id, 1)
  await editor.db('admin').command({ renameCollection: 'sales.items', to: 'archive.items' })
  assert.equal((await read.db('archive').collection('items').findOne())._id, 1)
})
