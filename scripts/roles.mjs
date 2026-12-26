import assert from 'node:assert/strict'
import { randomUUID } from 'node:crypto'
import { MongoClient } from 'mongodb'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'

const auth = { username: 'operator', password: randomUUID() },
  pwd = randomUUID()
const user = 'report',
  role = 'stock',
  child = 'clerk'
const privilege = (...actions) => ({ resource: { db: 'sales', collection: 'items' }, actions })
const custom = { createRole: role, roles: [], privileges: [privilege('find', 'insert')] },
  sub = { createRole: child, roles: [role], privileges: [] }
function normalize(row) {
  if (!row || typeof row !== 'object') return row
  if (Array.isArray(row)) return row.map(normalize)
  if (row.userId) {
    assert.equal(row.userId.sub_type, 4)
    delete row.userId
  }
  const fields = Object.entries(row).map(([k, v]) => {
    const value = normalize(v)
    if (Array.isArray(value) && /roles|privileges|actions|restrictions|firstBatch/i.test(k)) {
      const key = (r) =>
        r.role ? r.db + '.' + r.role : r.resource ? JSON.stringify(r.resource) : JSON.stringify(r)
      value.sort((a, b) => key(a).localeCompare(key(b)))
    }
    return [k, value]
  })
  return Object.fromEntries(fields)
}
async function exercise(uri) {
  const rows = []
  const connect = (auth, authSource) =>
    new MongoClient(uri, { auth, authSource, maxPoolSize: 1, serverSelectionTimeoutMS: 4000 })
  const admin = connect(auth, 'admin'),
    client = connect({ username: user, password: pwd }, 'sales'),
    db = admin.db('sales'),
    sales = client.db('sales')
  async function go(cmd, d = db) {
    let value
    try {
      const result = await d.command(cmd)
      if (result.cursor) {
        assert.equal(result.cursor.id.toString(), '0')
        delete result.cursor.id
      }
      value = normalize(result)
    } catch (e) {
      if (typeof e.code !== 'number') throw e
      value = { code: e.code, codeName: e.codeName }
    }
    rows.push([Object.keys(cmd)[0], value])
  }
  try {
    for (const cmd of [
      { rolesInfo: 1 },
      { rolesInfo: 0 },
      { rolesInfo: true },
      { rolesInfo: [] },
      { rolesInfo: { forAllDBs: true } },
      { rolesInfo: 'missing' },
      { rolesInfo: 1, showPrivileges: 'asUserFragment' },
      { rolesInfo: 'missing', showPrivileges: 'asUserFragment' },
      { rolesInfo: 1, showPrivileges: 'bad' },
      { rolesInfo: 1, unexpected: 1 },
      { rolesInfo: 1, apiVersion: '1', apiStrict: true },
      { createRole: role },
      { createRole: role, roles: [] },
      { ...custom, createRole: 123 },
      { ...custom, createRole: 'read' },
      { ...custom, createRole: 'dbAdmin' },
      { ...custom, createRole: 'userAdmin' },
      { ...custom, createRole: 'dbOwner' },
      { ...custom, createRole: 'enableSharding' },
      { ...custom, roles: ['unknown'] },
      { ...custom, roles: [role] },
      { ...custom, roles: [{ role: 'read', db: 'other' }] },
      { ...custom, privileges: [privilege('fake')] },
      { ...custom, privileges: [privilege()] },
      { ...custom, privileges: [{ resource: { cluster: true }, actions: ['serverStatus'] }] },
      {
        ...custom,
        privileges: [{ resource: { db: 'other', collection: 'items' }, actions: ['find'] }],
      },
      { updateRole: 'missing', roles: [] },
      { dropRole: 'missing' },
      { dropRole: 'read' },
      custom,
      custom,
      sub,
      { rolesInfo: 1 },
      { rolesInfo: [role, role, 'missing'] },
      { rolesInfo: { role: child, db: 'sales' }, showPrivileges: true },
      { rolesInfo: 1, showPrivileges: true, showAuthenticationRestrictions: true },
      { rolesInfo: child, showPrivileges: 'asUserFragment' },
      { rolesInfo: ['read', 'readWrite'], showPrivileges: true },
      { updateRole: role },
      { updateRole: role, roles: [child] },
      { grantRolesToRole: role, roles: [child] },
      { grantRolesToRole: role, roles: ['missing'] },
      { revokeRolesFromRole: role, roles: ['missing'] },
      { grantRolesToRole: role, roles: [] },
      { grantPrivilegesToRole: role, privileges: [] },
      { revokePrivilegesFromRole: role, privileges: [] },
      { createUser: user, pwd, roles: [child], mechanisms: ['SCRAM-SHA-256'] },
      { usersInfo: user, showPrivileges: true },
      { insert: 'items', documents: [{ _id: 1 }] },
      { insert: 'private', documents: [{ _id: 1 }] },
    ])
      await go(cmd)
    for (const name of ['clusterAdmin', 'backup', 'readAnyDatabase', 'root']) {
      await go({ createRole: name, roles: [], privileges: [] }, admin.db('admin'))
      await go({ dropRole: name }, admin.db('admin'))
    }
    await client.connect()
    const read = { find: 'items', filter: { _id: 1 } },
      write = { update: 'items', updates: [{ q: { _id: 1 }, u: { $set: { n: 2 } } }] }
    for (const cmd of [
      { connectionStatus: 1, showPrivileges: true },
      { rolesInfo: 1 },
      { rolesInfo: role },
      { rolesInfo: child, showPrivileges: true },
      { usersInfo: user, showPrivileges: true },
      { updateRole: child, roles: [] },
      { dropRole: role },
      { grantPrivilegesToRole: child, privileges: [privilege('update')] },
      read,
      { find: 'private' },
      { count: 'items' },
      { distinct: 'items', key: '_id' },
      { listCollections: 1 },
      { listCollections: 1, nameOnly: true, authorizedCollections: true },
      { listIndexes: 'items' },
      { insert: 'items', documents: [{ _id: 2 }] },
      { insert: 'private', documents: [{ _id: 2 }] },
      write,
      {
        aggregate: 'items',
        pipeline: [{ $lookup: { from: 'private', pipeline: [], as: 'rows' } }],
        cursor: {},
      },
      { aggregate: 'items', pipeline: [{ $out: 'private' }], cursor: {} },
      {
        aggregate: 'items',
        pipeline: [{ $match: { _id: 1 } }, { $project: { roles: '$$USER_ROLES' } }],
        cursor: {},
      },
    ])
      await go(cmd, sales)
    for (const cmd of [
      { grantPrivilegesToRole: child, privileges: [privilege('update', 'find')] },
      { rolesInfo: child, showPrivileges: true },
      { grantPrivilegesToRole: role, privileges: [privilege('update', 'find')] },
      { rolesInfo: child, showPrivileges: true },
    ])
      await go(cmd)
    await go({ rolesInfo: child, showPrivileges: 'asUserFragment' })
    await go({ usersInfo: user, showPrivileges: true })
    await go({ connectionStatus: 1, showPrivileges: true }, sales)
    await go(write, sales)
    await go({ revokePrivilegesFromRole: child, privileges: [privilege('update', 'find')] })
    await go(write, sales)
    await go({ revokePrivilegesFromRole: role, privileges: [privilege('update')] })
    await go(write, sales)
    await go({ updateRole: role, authenticationRestrictions: [{ clientSource: ['127.0.0.1'] }] })
    for (const cmd of [
      { rolesInfo: 1, showAuthenticationRestrictions: true },
      { usersInfo: user, showAuthenticationRestrictions: true },
      { rolesInfo: child, showPrivileges: 'asUserFragment', showAuthenticationRestrictions: true },
    ])
      await go(cmd)
    await go({ revokeRolesFromRole: child, roles: [role] })
    await go(read, sales)
    await go({ grantRolesToRole: child, roles: [role] })
    await go(read, sales)
    await go({ dropRole: role })
    await go({ rolesInfo: child, showPrivileges: true })
    await go(read, sales)
    for (const cmd of [
      { dropRole: child },
      { usersInfo: user },
      custom,
      sub,
      { dropAllRolesFromDatabase: 1 },
      { rolesInfo: 1 },
      { dropAllRolesFromDatabase: 1 },
    ])
      await go(cmd)
    return rows
  } finally {
    await Promise.all([admin.close(), client.close()])
  }
}
const oracle = await reference({ auth })
let local
try {
  local = await startServer({
    auth: {
      allowScramSha1: true,
      users: [{ user: auth.username, pwd: auth.password, roles: ['root'] }],
    },
  })
  const expected = await exercise(oracle.uri),
    actual = await exercise(local.uri)
  assert.equal(actual.length, expected.length)
  let differences = 0
  for (const [i, row] of expected.entries()) {
    try {
      assert.deepEqual(actual[i], row)
    } catch {
      differences++
      console.error(i, JSON.stringify(row), JSON.stringify(actual[i]))
    }
  }
  console.log('Role command comparisons', { checked: expected.length, differences })
  assert.equal(differences, 0)
} finally {
  await local?.close()
  await oracle.close()
}
