import assert from 'node:assert/strict'
import { randomUUID } from 'node:crypto'
import { MongoClient } from 'mongodb'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'

const auth = { username: 'operator', password: randomUUID() }
const users = [
  { user: 'reader', db: 'sales', pwd: randomUUID(), roles: ['read'] },
  {
    user: 'editor',
    db: 'admin',
    pwd: randomUUID(),
    roles: [
      { role: 'readWrite', db: 'sales' },
      { role: 'read', db: 'audit' },
    ],
  },
]
const admin = { user: auth.username, pwd: auth.password, roles: ['root'] }
const ref = await reference({ auth })
let local
async function exercise(uri) {
  const results = new Map()
  async function compare(label, fn) {
    try {
      results.set(label, await fn())
    } catch (e) {
      if (typeof e.code !== 'number') throw e
      results.set(label, { error: e.code })
    }
  }
  const clients = [admin, ...users, undefined].map(
    (account) =>
      new MongoClient(uri, {
        directConnection: true,
        serverSelectionTimeoutMS: 5000,
        ...(account && {
          authSource: account.db ?? 'admin',
          auth: { username: account.user, password: account.pwd },
        }),
      }),
  )
  try {
    const [operator, reader, editor, guest] = clients
    for (const db of ['sales', 'audit', 'private'])
      await operator.db(db).collection('items').insertOne({ _id: 1, n: 1 })
    for (const [who, c] of Object.entries({ guest, reader, editor, operator })) {
      const db = c.db('sales'),
        items = db.collection('items')
      const check = (what, f) => compare(who + ' ' + what, f)
      await check('ping', async () => (await db.command({ ping: 1 })).ok)
      await check('connectionStatus', async () => {
        const info = (await db.command({ connectionStatus: 1 })).authInfo
        return [
          info.authenticatedUsers,
          info.authenticatedUserRoles.map(({ role, db }) => db + '.' + role).sort(),
        ]
      })
      await check('serverStatus', async () => (await c.db('admin').command({ serverStatus: 1 })).ok)
      await check('listDatabases', async () =>
        (
          await c
            .db()
            .admin()
            .listDatabases({
              nameOnly: true,
              filter: { name: { $in: ['sales', 'audit', 'private'] } },
            })
        ).databases
          .map((row) => row.name)
          .sort(),
      )
      await check(
        'unrestricted list',
        async () => (await c.db().admin().listDatabases({ authorizedDatabases: false })).ok,
      )
      await check('find', async () => items.findOne({ _id: 1 }))
      await check('roles', async () =>
        (
          await items
            .aggregate([{ $match: { _id: 1 } }, { $project: { roles: '$$USER_ROLES' } }])
            .next()
        ).roles
          .map((x) => x._id)
          .sort(),
      )
      await check('audit', async () => c.db('audit').collection('items').findOne({ _id: 1 }))
      await check('private', async () => c.db('private').collection('items').findOne({ _id: 1 }))
      await check('insert', async () => (await items.insertOne({ _id: who })).insertedId)
      await check(
        'update',
        async () =>
          (await items.updateOne({ _id: who }, { $set: { updated: true } })).modifiedCount,
      )
      await check('delete', async () => (await items.deleteOne({ _id: who })).deletedCount)
      await check('out', async () => items.aggregate([{ $out: 'copy' }]).toArray())
      await check('merge to audit', async () =>
        items.aggregate([{ $merge: { into: { db: 'audit', coll: 'copies' } } }]).toArray(),
      )
      await check('startSession', async () => (await c.db('admin').command({ startSession: 1 })).ok)
      await check('sessions', async () =>
        [
          ...new Set(
            (
              await c
                .db('admin')
                .aggregate([{ $listLocalSessions: {} }])
                .toArray()
            ).map((row) => row.user),
          ),
        ].sort(),
      )
      await check('create index', async () => items.createIndex({ n: 1 }))
      await check('drop database', async () =>
        c
          .db('sales')
          .command({ dropDatabase: 1 })
          .then((r) => r.ok),
      )
    }
    return results
  } finally {
    await Promise.all(clients.map((c) => c.close()))
  }
}
try {
  for (const { user, pwd, db, roles } of users)
    await ref.client.db(db).command({ createUser: user, pwd, roles })
  local = await startServer({ auth: { users: [admin, ...users] } })
  const expected = await exercise(ref.uri),
    actual = await exercise(local.uri)
  for (const [name, value] of expected) {
    try {
      assert.deepEqual(actual.get(name), value)
    } catch (e) {
      console.error(name, actual.get(name), value)
      process.exitCode = 1
    }
  }
  assert.equal(actual.size, expected.size)
  console.log('Authentication and permission comparisons', expected.size)
} finally {
  await local?.close()
  await ref.close()
}
