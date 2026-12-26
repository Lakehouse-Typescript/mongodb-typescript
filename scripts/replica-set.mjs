import assert from 'node:assert/strict'
import { MongoClient, BSON } from 'mongodb'
import { localReplica } from './local-replica.mjs'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'

let comparisons = 0
function equal(actual, expected, label) {
  assert.deepEqual(actual, expected, label)
  comparisons++
}
async function result(client, command, db = 'admin') {
  try {
    const response = await client.db(db).command(command)
    return { ok: response.ok }
  } catch (e) {
    if (!e.code) throw e
    return { code: e.code, codeName: e.codeName }
  }
}
async function commands(actual, expected) {
  for (const key of ['replSetGetConfig', 'replSetGetStatus', 'replSetGetRBID']) {
    for (const [db, options] of [
      ['sales', {}],
      ['admin', {}],
      ['admin', { extra: 1 }],
      ['admin', { writeConcern: { w: 1 } }],
      ['admin', { apiVersion: '1', apiStrict: true }],
      ['admin', { readConcern: { level: 'majority' } }],
    ]) {
      const cmd = { [key]: 1, ...options }
      equal(
        await result(actual, cmd, db),
        await result(expected, cmd, db),
        JSON.stringify([db, cmd]),
      )
    }
  }
}
async function details(client) {
  const admin = client.db('admin')
  const config = (await admin.command({ replSetGetConfig: 1 }, { promoteValues: false })).config
  const hosts = config.members.map((m) => m.host)
  for (const m of config.members) m.host = hosts.indexOf(m.host)
  assert(config.settings.replicaSetId instanceof BSON.ObjectId)
  delete config.settings.replicaSetId
  const status = await admin.command({ replSetGetStatus: 1 })
  const hello = await admin.command({ hello: 1 })
  const summary = ({
    set,
    myState,
    majorityVoteCount,
    writeMajorityCount,
    votingMembersCount,
    writableVotingMembersCount,
    members,
  }) => ({
    set,
    myState,
    majorityVoteCount,
    writeMajorityCount,
    votingMembersCount,
    writableVotingMembersCount,
    members: members.map(({ _id, name, health, state, stateStr, self, configVersion }) => ({
      _id,
      host: hosts.indexOf(name),
      health,
      state,
      stateStr,
      self,
      configVersion,
    })),
  })
  assert(hello.lastWrite.opTime.ts instanceof BSON.Timestamp)
  assert(status.optimes.appliedOpTime.ts instanceof BSON.Timestamp)
  return {
    config: BSON.EJSON.serialize(config, { relaxed: false }),
    status: summary(status),
    hello: {
      setName: hello.setName,
      version: hello.setVersion,
      primary: hosts.indexOf(hello.primary),
      me: hosts.indexOf(hello.me),
      hosts: hello.hosts.map((h) => hosts.indexOf(h)),
      passives: hello.passives?.map((h) => hosts.indexOf(h)),
      secondary: hello.secondary,
      passive: hello.passive,
      writable: hello.isWritablePrimary,
      elected: !!hello.electionId,
    },
    rbid: (await admin.command({ replSetGetRBID: 1 })).rbid,
  }
}
async function compare(members) {
  const ref = await reference({
    replicaSet: !!members,
    members,
    elections: process.argv.includes('--peers'),
  })
  const local = members ? await localReplica({ members, elections: false }) : await startServer()
  const clients = (members ? local.members : [local]).map(
    (n) => new MongoClient(n.uri, { serverSelectionTimeoutMS: 3000, promoteLongs: false }),
  )
  try {
    const refs = [ref.client, ...ref.peers.map((p) => p.client)]
    if (members) {
      for (const primary of [ref.client, clients[0]]) {
        const c = primary.db('sales').collection('rows')
        await c.insertMany(
          [
            { _id: 1, n: 1 },
            { _id: 2, n: 3 },
          ],
          { writeConcern: { w: members, wtimeoutMS: 15000 } },
        )
        await primary.db('sales').command({
          createIndexes: 'rows',
          indexes: [{ key: { n: 1 }, name: 'n_1' }],
          writeConcern: { w: members, wtimeout: 15000 },
        })
      }
      for (const w of [members + 1, 'missing']) {
        const cmd = {
          insert: 'concerns',
          documents: [{ _id: w }],
          writeConcern: { w, wtimeout: 50 },
        }
        equal(
          await result(clients[0], cmd, 'sales'),
          await result(ref.client, cmd, 'sales'),
          'write concern ' + w,
        )
      }
      const move = {
        renameCollection: 'sales.concerns',
        to: 'archive.moved',
        writeConcern: { w: members + 1 },
      }
      equal(await result(clients[0], move), await result(ref.client, move), 'rename concern')
      const moved = (c) => c.db('archive').collection('moved').find().sort({ _id: 1 }).toArray()
      equal(await moved(clients[0]), await moved(ref.client), 'published rename')
      for (const db of ['admin', 'config', 'local']) {
        const cmd = { aggregate: 1, pipeline: [{ $changeStream: {} }], cursor: {} }
        equal(
          await result(clients[0], cmd, db),
          await result(ref.client, cmd, db),
          'internal database ' + db,
        )
      }
      // Allow the reference processes to exchange their post-initial-sync state.
      const deadline = Date.now() + 30000
      for (const peer of refs)
        while (
          (await peer.db('admin').command({ replSetGetStatus: 1 })).members.some(
            (m) => ![1, 2].includes(m.state),
          )
        ) {
          assert(Date.now() < deadline, 'waiting for all members to report ready')
          await new Promise((resolve) => setTimeout(resolve, 100))
        }
    }
    for (const [i, actual] of clients.entries()) {
      const expected = refs[i]
      await commands(actual, expected)
      if (!members) continue
      for (const commitmentStatus of [true, false, 1, 'yes']) {
        const cmd = { replSetGetConfig: 1, commitmentStatus }
        equal(
          await result(actual, cmd),
          await result(expected, cmd),
          'commitmentStatus ' + commitmentStatus,
        )
      }
      const left = await details(actual),
        right = await details(expected)
      for (const key of Object.keys(right)) equal(left[key], right[key], key + ' on member ' + i)
      const rows = (c) =>
        c
          .db('sales')
          .collection('rows')
          .find({ n: { $gte: 1 } }, { hint: { n: 1 }, batchSize: 1 })
          .toArray()
      equal(await rows(actual), await rows(expected), 'indexed secondary cursor')
      if (!i) continue
      for (const cmd of [
        { insert: 'rows', documents: [{ _id: 4 }] },
        { create: 'new' },
        { delete: 'rows', deletes: [{ q: {}, limit: 1 }] },
        { aggregate: 'rows', pipeline: [{ $out: 'dest' }], cursor: {} },
      ])
        equal(
          await result(actual, cmd, 'sales'),
          await result(expected, cmd, 'sales'),
          Object.keys(cmd)[0],
        )
    }
  } finally {
    await Promise.all(clients.map((c) => c.close()))
    await Promise.all([local.close(), ref.close()])
  }
}
for (const members of [0, 1, 3]) await compare(members)
console.log('Replica set comparisons passed:', comparisons)
