import assert from 'node:assert/strict'
import { randomUUID } from 'node:crypto'
import { MongoClient } from 'mongodb'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'

const auth = { username: 'operator', password: randomUUID() }
const password = randomUUID()
const lists = [
  [],
  [{}],
  [{ clientSource: [] }],
  [{ serverAddress: [] }],
  [{ clientSource: ['127.0.0.1'] }],
  [{ serverAddress: ['::1'] }],
  [{ clientSource: ['127.0.0.1/8'], serverAddress: ['127.0.0.0/24'] }],
  [{ clientSource: ['::/64'], serverAddress: ['::1/128'] }],
  [{ clientSource: ['127.0.0.1'], serverAddress: ['::1'] }],
  [{ clientSource: ['127.0.0.1'] }, { serverAddress: ['::1'] }],
  [{ serverAddress: ['192.0.2.12', '127.0.0.1', '::1'] }],
  [{ clientSource: ['::ffff:127.0.0.1'] }],
  [{ clientSource: ['192.0.2.34/0'] }],
  [{ clientSource: ['::/0'] }],
  [{ serverAddress: ['192.0.2.0/24', '2001:db8::/32'] }],
  [{ clientSource: ['127.0.0.1/32', '::1/128'], serverAddress: ['192.0.2.1'] }],
  [{ clientSource: ['127.0.0.1/32', '::1/128'], serverAddress: ['127.0.0.1', '::1'] }],
  [{ clientSource: ['127.0.0.1/08'] }],
  [{ clientSource: ['127.0.0.1/33'] }],
  [{ serverAddress: ['::1/129'] }],
  [{ serverAddress: ['localhost'] }],
  [{ clientSource: ['127.0.0.1/'] }],
  [{ record: ['::1'] }],
  [{ serverAddress: 1 }],
  [{ clientSource: [true] }],
  { clientSource: ['127.0.0.1'] },
  [123],
]
async function exercise(uri) {
  const result = new Map()
  const admin = new MongoClient(uri, {
    auth,
    authSource: 'admin',
    directConnection: true,
    serverSelectionTimeoutMS: 5000,
  })
  const db = admin.db('sales')
  const reader = (username) =>
    new MongoClient(uri, {
      auth: { username, password },
      authSource: 'sales',
      directConnection: true,
      serverSelectionTimeoutMS: 5000,
      maxPoolSize: 1,
    })
  async function record(label, work) {
    try {
      result.set(label, await work())
      return true
    } catch (e) {
      if (typeof e.code !== 'number') throw e
      result.set(label, { error: e.code, codeName: e.codeName })
      return false
    }
  }
  async function describe(user) {
    const { users } = await db.command({ usersInfo: user, showAuthenticationRestrictions: true })
    return [users[0].authenticationRestrictions, users[0].inheritedAuthenticationRestrictions]
  }
  try {
    await admin.connect()
    for (const [i, rules] of lists.entries()) {
      const user = 'reader' + i
      const ok = await record('create ' + i, () =>
        db.command({
          createUser: user,
          pwd: password,
          roles: ['read'],
          mechanisms: ['SCRAM-SHA-256'],
          authenticationRestrictions: rules,
        }),
      )
      if (!ok) continue
      await record('info ' + i, () => describe(user))
      const c = reader(user)
      try {
        await record('connect ' + i, async () => {
          await c.connect()
          return (await c.db('sales').command({ connectionStatus: 1 })).authInfo
        })
      } finally {
        await c.close()
      }
    }
    const user = 'updates'
    await db.command({
      createUser: user,
      pwd: password,
      roles: ['read'],
      mechanisms: ['SCRAM-SHA-256'],
    })
    const pool = reader(user)
    try {
      await pool.connect()
      for (const [i, rules] of [
        [{ clientSource: ['127.0.0.1', '::1'] }],
        [{ serverAddress: ['192.0.2.13'] }],
        [],
        [{}],
        [{ clientSource: ['localhost'] }],
        [{ serverAddress: ['::1'] }],
        [],
      ].entries()) {
        await record('update ' + i, () =>
          db.command({ updateUser: user, authenticationRestrictions: rules }),
        )
        await record('info update ' + i, () => describe(user))
        await record(
          'pool ' + i,
          async () => (await pool.db('sales').command({ connectionStatus: 1 })).authInfo,
        )
        const next = reader(user)
        try {
          await record('new ' + i, async () => {
            await next.connect()
            return (await next.db('sales').command({ connectionStatus: 1 })).authInfo
          })
        } finally {
          await next.close()
        }
      }
    } finally {
      await pool.close()
    }
    return result
  } finally {
    await admin.close()
  }
}
for (const ipv6 of [false, true]) {
  const host = ipv6 ? '::1' : '127.0.0.1'
  const oracle = await reference({ auth, ipv6 })
  let local
  try {
    local = await startServer({
      host,
      auth: { users: [{ user: auth.username, pwd: auth.password, roles: ['root'] }] },
    })
    const expected = await exercise(oracle.uri),
      actual = await exercise(local.uri)
    let failed = 0
    for (const key of new Set([...expected.keys(), ...actual.keys()])) {
      try {
        assert.deepEqual(actual.get(key), expected.get(key))
      } catch {
        failed++
        console.error(key, expected.get(key), actual.get(key))
      }
    }
    console.log(host, { checked: expected.size, failed })
    assert.equal(failed, 0)
  } finally {
    await local?.close()
    await oracle.close()
  }
}
