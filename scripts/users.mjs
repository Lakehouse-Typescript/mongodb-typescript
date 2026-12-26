import assert from 'node:assert/strict'
import { randomUUID } from 'node:crypto'
import { MongoClient } from 'mongodb'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'

const auth = { username: 'operator', password: randomUUID() },
  pwd = randomUUID(),
  changed = randomUUID()
const account = 'reader'
async function exercise(uri) {
  const rows = [],
    ids = new Map(),
    clients = []
  function client(auth, authSource = 'admin') {
    const client = new MongoClient(uri, {
      auth,
      authSource,
      serverSelectionTimeoutMS: 4000,
      maxPoolSize: 1,
    })
    clients.push(client)
    return client
  }
  const admin = client(auth),
    db = admin.db('sales')
  function normalize(result) {
    if (result.users)
      for (const u of result.users) {
        assert.equal(u.userId.sub_type, 4)
        const id = u.userId.toString()
        if (!ids.has(id)) ids.set(id, ids.size)
        u.userId = ids.get(id)
        u.roles.sort((a, b) => (a.db + '.' + a.role).localeCompare(b.db + '.' + b.role))
        u.mechanisms.sort()
      }
    result.authInfo?.authenticatedUserRoles.sort((a, b) =>
      (a.db + '.' + a.role).localeCompare(b.db + '.' + b.role),
    )
    return result
  }
  async function go(cmd, d = db) {
    let value
    try {
      value = normalize(await d.command(cmd))
    } catch (e) {
      if (typeof e.code !== 'number') throw e
      value = { code: e.code, codeName: e.codeName }
    }
    rows.push([Object.keys(cmd)[0], value])
  }
  const create = {
    createUser: account,
    pwd,
    roles: ['read'],
    mechanisms: ['SCRAM-SHA-256'],
    customData: { team: 'stock' },
  }
  try {
    for (const cmd of [
      { usersInfo: 1 },
      { createUser: 'invalid', roles: [] },
      { createUser: 'invalid', pwd },
      { ...create, pwd: '' },
      { ...create, createUser: '' },
      { ...create, roles: ['bad'] },
      { ...create, roles: ['root'] },
      { ...create, roles: 1 },
      { ...create, roles: [{}] },
      { ...create, roles: [1] },
      { ...create, customData: 'x' },
      { ...create, mechanisms: [] },
      { ...create, mechanisms: ['bad'] },
      create,
      create,
      { usersInfo: 1 },
      { usersInfo: account },
      { usersInfo: account, showCustomData: false },
      { usersInfo: { user: account, db: 'sales' } },
      { usersInfo: [account, 'unknown'] },
      { usersInfo: [account, account] },
      { usersInfo: 1, filter: { 'customData.team': 'stock' } },
      { usersInfo: 1, filter: { user: 'nobody' } },
      { usersInfo: { forAllDBs: true }, filter: { db: 'sales' } },
      { usersInfo: 1, showPrivileges: true },
      { usersInfo: 1, showAuthenticationRestrictions: true },
      { usersInfo: 0 },
      { usersInfo: {} },
      { usersInfo: [] },
      { usersInfo: true },
      { usersInfo: 1, unexpected: 1 },
      { usersInfo: 1, apiVersion: '1', apiStrict: true },
      { usersInfo: 1, filter: 'invalid' },
      { usersInfo: account, showPrivileges: true, filter: {} },
      { updateUser: account },
      { grantRolesToUser: account, roles: [] },
      { revokeRolesFromUser: account, roles: ['bad'] },
      { updateUser: account, roles: ['bad'] },
      { updateUser: account, mechanisms: ['SCRAM-SHA-1'] },
      { updateUser: account, pwd: '' },
      { updateUser: account, customData: { team: 'sales' } },
      { usersInfo: account },
    ])
      await go(cmd)
    const reader = client({ username: account, password: pwd }, 'sales').db('sales')
    await reader.client.connect()
    for (const cmd of [
      { usersInfo: account },
      { usersInfo: 1 },
      { usersInfo: 'another' },
      { grantRolesToUser: account, roles: ['readWrite'] },
      { updateUser: account, roles: [] },
      { dropUser: account },
      { connectionStatus: 1 },
      { insert: 'items', documents: [{ _id: 1 }] },
    ])
      await go(cmd, reader)
    await go({ grantRolesToUser: account, roles: ['readWrite', 'readWrite'] })
    await go({ connectionStatus: 1 }, reader)
    await go({ insert: 'items', documents: [{ _id: 2 }] }, reader)
    await go({ revokeRolesFromUser: account, roles: ['readWrite'] })
    await go({ connectionStatus: 1 }, reader)
    await go({ insert: 'items', documents: [{ _id: 3 }] }, reader)
    await go({
      updateUser: account,
      pwd: changed,
      roles: [{ role: 'read', db: 'audit' }],
      mechanisms: ['SCRAM-SHA-256'],
    })
    await go({ connectionStatus: 1 }, reader)
    await go({ usersInfo: account })
    const next = client({ username: account, password: changed }, 'sales').db('sales')
    await next.client.connect()
    await go({ connectionStatus: 1 }, next)
    await go({ dropUser: account })
    await go({ connectionStatus: 1 }, next)
    await go({ dropUser: account })
    await go({ updateUser: account, roles: [] })
    await go({ grantRolesToUser: account, roles: ['read'] })
    await go(create)
    await go({ ...create, createUser: 'alice', roles: [] })
    await go({ usersInfo: 1 })
    await go({ dropAllUsersFromDatabase: 1 })
    await go({ dropAllUsersFromDatabase: 1 })
    await go({ usersInfo: 1 })
    await go(create, admin.db('local'))
    return rows
  } finally {
    await Promise.all(clients.map((c) => c.close()))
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
  console.log('User command comparisons', { checked: expected.length, differences })
  assert.equal(differences, 0)
} finally {
  await local?.close()
  await oracle.close()
}
