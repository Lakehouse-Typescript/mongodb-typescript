import assert from 'node:assert/strict'
import { randomUUID } from 'node:crypto'
import { MongoClient } from 'mongodb'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'

const auth = { username: 'operator', password: randomUUID() }
const stats = { catalog: 0, access: 0, management: 0, denied: 0, differences: 0 }
function normalized(value) {
  if (!value || typeof value !== 'object') return value
  if (Array.isArray(value))
    return value.map(normalized).sort((a, b) => JSON.stringify(a).localeCompare(JSON.stringify(b)))
  return Object.fromEntries(
    Object.keys(value)
      .sort()
      .map((k) => [k, normalized(value[k])]),
  )
}
function compare(label, kind, actual, expected) {
  stats[kind]++
  if (expected === 13) stats.denied++
  try {
    assert.deepEqual(actual, expected)
  } catch (e) {
    if (++stats.differences <= 24) console.log(label, e.message.slice(0, 320))
  }
}
const connect = (uri, auth, authSource) =>
  new MongoClient(uri, { auth, authSource, directConnection: true, serverSelectionTimeoutMS: 5000 })
async function invoke(client, db, cmd, field) {
  try {
    const r = await client.db(db).command(cmd)
    if (field) return normalized(r[field])
    return Number(r.writeErrors?.[0]?.code ?? r.ok)
  } catch (e) {
    if (!e.code || !Number.isInteger(Number(e.code))) throw e
    return Number(e.code)
  }
}
async function suite(replicaSet) {
  const oracle = await reference({ auth, replicaSet })
  const server = await startServer({
    transactions: replicaSet,
    auth: { users: [{ user: auth.username, pwd: auth.password, roles: ['root'] }] },
  })
  const owner = connect(server.uri, auth, 'admin')
  const owners = [oracle.client, owner]
  const endpoints = [oracle.uri, server.uri]
  const pair = async (clients, role, kind, db, cmd, field) => {
    const [expected, actual] = await Promise.all(clients.map((c) => invoke(c, db, cmd, field)))
    const label = [
      role,
      db,
      Object.keys(cmd)[0],
      JSON.stringify({ ...cmd, pwd: undefined }).slice(0, 106),
    ].join(' ')
    compare(label, kind, actual, expected)
    return expected
  }
  async function asRole(role, work) {
    const username = 'account_' + role.role,
      password = randomUUID()
    await Promise.all(
      owners.map((c) =>
        c.db('sales').command({ createUser: username, pwd: password, roles: [role] }),
      ),
    )
    const clients = endpoints.map((uri) => connect(uri, { username, password }, 'sales'))
    try {
      await work(clients)
    } finally {
      await Promise.all(clients.map((c) => c.close()))
    }
  }
  try {
    const identities = []
    for (const db of ['sales', 'admin', 'config', 'local']) {
      const base = { rolesInfo: 1, showBuiltinRoles: true }
      const roles = await pair(owners, 'catalog', 'catalog', db, base, 'roles')
      assert.equal(roles.length, db === 'admin' ? 20 : 6)
      for (const { role } of roles) {
        if (db === 'sales' || (db === 'admin' && !identities.some((x) => x.role === role)))
          identities.push({ db, role })
        await pair(
          owners,
          role,
          'catalog',
          db,
          { rolesInfo: role, showPrivileges: true, showAuthenticationRestrictions: true },
          'roles',
        )
        await pair(
          owners,
          role,
          'catalog',
          db,
          { rolesInfo: role, showPrivileges: 'asUserFragment' },
          'userFragment',
        )
      }
      await pair(owners, 'all', 'catalog', db, { ...base, showPrivileges: true }, 'roles')
    }
    await Promise.all(
      owners.map(async (client) => {
        const db = client.db('sales')
        await db.collection('items').insertOne({ _id: 1, v: 5 })
        await db.createCollection('events', { timeseries: { timeField: 'ts' } })
        await db.collection('events').insertOne({ _id: 1, ts: new Date(1000) })
        await client.db('other').collection('items').insertOne({ _id: 1 })
      }),
    )
    for (const bucket of [
      { system_buckets: '' },
      { system_buckets: 'events' },
      { db: 'sales', system_buckets: '' },
      { db: 'sales', system_buckets: 'events' },
      { db: '', system_buckets: 'events' },
      { db: 'sales', collection: 'system.buckets.events' },
      { db: 'sales', system_buckets: 4 },
      { system_buckets: 'events', collection: 'x' },
    ]) {
      const role = 'bucket_' + stats.catalog
      const cmd = {
        createRole: role,
        roles: [],
        privileges: [{ resource: bucket, actions: ['find'] }],
      }
      await pair(owners, role, 'management', 'sales', cmd)
      const ok = await pair(owners, role, 'management', 'admin', cmd)
      if (ok !== 1) continue
      await pair(
        owners,
        role,
        'catalog',
        'admin',
        { rolesInfo: role, showPrivileges: true },
        'roles',
      )
      await asRole({ db: 'admin', role }, async (clients) => {
        for (const db of ['sales', 'other', 'config', 'local']) {
          for (const find of ['events', 'system.buckets.events', 'system.buckets.more'])
            await pair(clients, role, 'access', db, { find })
        }
        const listing = { listCollections: 1, authorizedCollections: true, nameOnly: true }
        const names = await Promise.all(
          clients.map(async (client) =>
            (await client.db('sales').command(listing)).cursor.firstBatch.map((r) => r.name).sort(),
          ),
        )
        compare(role + ' names', 'catalog', names[1], names[0])
      })
    }
    for (const name of ['read', 'dbAdmin', 'userAdmin', 'dbOwner', 'enableSharding']) {
      for (const cmd of [
        { updateRole: name, roles: [] },
        { grantRolesToRole: name, roles: ['read'] },
        { revokeRolesFromRole: name, roles: ['read'] },
        {
          grantPrivilegesToRole: name,
          privileges: [{ resource: { db: 'sales', collection: '' }, actions: ['find'] }],
        },
        { dropRole: name },
      ])
        await pair(owners, name, 'management', 'sales', cmd)
    }
    for (const role of identities) {
      await asRole(role, async (clients) => {
        const name = role.role
        const test = (db, cmd) => pair(clients, name, 'access', db, cmd)
        for (const db of ['sales', 'admin', 'other', 'config', 'local'])
          await test(db, {
            aggregate: 1,
            pipeline: [
              {
                $listClusterCatalog: { tracked: true, shards: true, balancingConfiguration: true },
              },
              { $count: 'n' },
            ],
            cursor: {},
          })
        await pair(
          clients,
          name,
          'catalog',
          'sales',
          { connectionStatus: 1, showPrivileges: true },
          'authInfo',
        )
        for (const db of ['sales', 'other', 'local', 'config']) {
          for (const cmd of [
            { find: 'items' },
            { find: 'system.js' },
            { find: 'system.profile' },
            { find: 'system.views' },
            { listCollections: 1 },
            { dbStats: 1 },
            { dbHash: 1, collections: ['items'] },
          ]) {
            await test(db, cmd)
          }
        }
        for (const cmd of [
          { find: 'events' },
          { find: 'system.buckets.events' },
          { listIndexes: 'items' },
          { collStats: 'items' },
          { validate: 'items' },
          { count: 'items' },
          { dataSize: 'sales.items' },
          { splitVector: 'sales.items', keyPattern: { _id: 1 }, force: true },
          { aggregate: 'items', pipeline: [{ $indexStats: {} }], cursor: {} },
          { aggregate: 'items', pipeline: [{ $planCacheStats: {} }], cursor: {} },
          { aggregate: 'items', pipeline: [{ $collStats: { count: {} } }], cursor: {} },
          { rolesInfo: 1 },
          { usersInfo: 1 },
          { planCacheClear: 'items' },
          { insert: 'items', documents: [{ _id: name }] },
          { update: 'items', updates: [{ q: { _id: name }, u: { $set: { v: 2 } } }] },
          { delete: 'items', deletes: [{ q: { _id: name }, limit: 1 }] },
          { create: 'unique_' + name },
          { create: 'view_' + name, viewOn: 'items', pipeline: [] },
          { createIndexes: 'items', indexes: [{ key: { v: 1 }, name: 'v_1' }] },
          { cloneCollectionAsCapped: 'items', toCollection: 'clone_' + name, size: 8192 },
        ])
          await test('sales', cmd)
        for (const cmd of [
          { serverStatus: 1 },
          { getParameter: 1, ttlMonitorEnabled: 1 },
          { currentOp: 1 },
          { aggregate: 1, pipeline: [{ $currentOp: { allUsers: true } }], cursor: {} },
          { aggregate: 1, pipeline: [{ $querySettings: {} }], cursor: {} },
          { listDatabases: 1, authorizedDatabases: false },
          { usersInfo: { forAllDBs: true } },
        ])
          await test('admin', cmd)
        await Promise.all(
          owners.map((client) =>
            client
              .db('sales')
              .collection('move_' + name)
              .insertOne({ _id: 1 }),
          ),
        )
        await test('admin', { renameCollection: 'sales.move_' + name, to: 'other.moved_' + name })
        await test('admin', {
          renameCollection: 'sales.unique_' + name,
          to: 'sales.renamed_' + name,
        })
        if (
          ![
            'dbOwner',
            'userAdmin',
            'userAdminAnyDatabase',
            'read',
            'dbAdmin',
            'restore',
            'root',
          ].includes(name)
        )
          return
        const user = 'managed_' + name,
          child = 'child_' + name
        const roleRef = { role: 'read', db: 'other' }
        const privilege = { resource: { db: 'sales', collection: 'items' }, actions: ['find'] }
        const go = (cmd, db = 'sales') => pair(clients, name, 'management', db, cmd)
        for (const cmd of [
          { createRole: child, roles: [], privileges: [] },
          { grantPrivilegesToRole: child, privileges: [privilege] },
          { revokePrivilegesFromRole: child, privileges: [privilege] },
          { grantRolesToRole: child, roles: ['read'] },
          { revokeRolesFromRole: child, roles: ['read'] },
          { updateRole: child, roles: ['read'] },
          { createUser: user, pwd: randomUUID(), roles: ['read'] },
          { grantRolesToUser: user, roles: ['readWrite'] },
          { revokeRolesFromUser: user, roles: ['readWrite'] },
          { updateUser: user, customData: { assigned: true } },
          { updateUser: user, roles: ['read'] },
          { grantRolesToUser: user, roles: [roleRef] },
          { revokeRolesFromUser: user, roles: [roleRef] },
          { dropUser: user },
          { dropRole: child },
        ])
          await go(cmd)
      })
    }
  } finally {
    await owner.close()
    await server.close()
    await oracle.close()
  }
}
await suite(false)
await suite(true)
console.log(stats)
assert.equal(stats.differences, 0)
