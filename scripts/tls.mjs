import assert from 'node:assert/strict'
import { randomUUID } from 'node:crypto'
import { MongoClient } from 'mongodb'
import { startServer } from '../dist/server.js'
import { certificates } from './certificates.mjs'
import { reference } from './reference.mjs'

const certs = await certificates()
const auth = { username: 'operator', password: randomUUID() }
let oracle, local
async function run(uri, identities) {
  const results = new Map()
  const options = {
    directConnection: true,
    tls: true,
    tlsCAFile: certs.caFile,
    serverSelectionTimeoutMS: 5000,
    maxPoolSize: 1,
  }
  const accounts = [
    ['operator', { auth, authSource: 'admin' }],
    ...identities.map(([name, cert]) => [
      name,
      { tlsCertificateKeyFile: cert.file, authMechanism: 'MONGODB-X509' },
    ]),
    [
      'named',
      {
        tlsCertificateKeyFile: certs.reader.file,
        authMechanism: 'MONGODB-X509',
        auth: { username: certs.reader.user, password: '' },
      },
    ],
    ['explicit', { tlsCertificateKeyFile: certs.reader.file }],
    ['guest', {}],
  ]
  for (const [name, settings] of accounts) {
    const c = new MongoClient(uri, { ...options, ...settings })
    const db = c.db('shop'),
      items = db.collection('items')
    async function capture(what, fn) {
      const key = name + ' ' + what
      try {
        results.set(key, await fn())
      } catch (e) {
        if (typeof e.code !== 'number') throw e
        results.set(key, { error: e.code })
      }
    }
    try {
      await c.connect()
      if (name === 'explicit')
        await capture('authenticate', () =>
          c.db('$external').command({ authenticate: 1, mechanism: 'MONGODB-X509' }),
        )
      await capture('status', async () => (await db.command({ connectionStatus: 1 })).authInfo)
      await capture('ping', async () => (await db.command({ ping: 1 })).ok)
      await capture(
        'list',
        async () =>
          (
            await c
              .db()
              .admin()
              .listDatabases({ filter: { name: 'shop' }, nameOnly: true })
          ).databases,
      )
      await capture('insert', async () => (await items.insertOne({ _id: name, n: 1 })).insertedId)
      await capture('query', async () => items.find().sort({ _id: 1 }).batchSize(1).toArray())
      await capture('roles', async () =>
        items.aggregate([{ $limit: 1 }, { $project: { _id: 0, roles: '$$USER_ROLES' } }]).next(),
      )
      await capture(
        'update',
        async () => (await items.updateOne({ _id: name }, { $inc: { n: 1 } })).modifiedCount,
      )
      await capture('other database', () => c.db('audit').collection('logs').findOne())
      await capture('index', () => items.createIndex({ n: 1 }))
      await capture(
        'serverStatus',
        async () => (await c.db('admin').command({ serverStatus: 1 })).ok,
      )
    } finally {
      await c.close()
    }
  }
  return results
}
try {
  const unicode = await certs.issue(
    'unicode',
    '/C=DE/O=Local Clients/OU=Apps/CN=Jörg',
    'clientAuth',
  )
  const identities = [
    ['writer', certs.writer, 'readWrite'],
    ['reader', certs.reader, 'read'],
    ['unicode', unicode, 'read'],
  ]
  const users = identities.map(([, cert, role]) => ({
    user: cert.user,
    db: '$external',
    roles: [{ role, db: 'shop' }],
  }))
  oracle = await reference({ auth, tls: certs })
  for (const { user, roles } of users)
    await oracle.client.db('$external').command({ createUser: user, roles })
  local = await startServer({
    tls: {
      cert: certs.server.cert,
      key: certs.server.key,
      ca: certs.ca,
      requireClientCertificate: false,
    },
    auth: { users: [{ user: auth.username, pwd: auth.password, roles: ['root'] }, ...users] },
  })
  const expected = await run(oracle.uri, identities),
    actual = await run(local.uri, identities)
  assert.equal(actual.size, expected.size)
  for (const [name, value] of expected) assert.deepEqual(actual.get(name), value, name)
  console.log('TLS, SCRAM and X.509 comparisons', expected.size)
} finally {
  await local?.close()
  await oracle?.close()
  await certs.close()
}
