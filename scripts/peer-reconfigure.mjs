import assert from 'node:assert/strict'
import { MongoClient } from 'mongodb'
import { reference } from './reference.mjs'
import { startReplicaMember } from '../dist/server.js'
import { fixture, until } from './peer-fixture.mjs'

const admin = (client, cmd) => client.db('admin').command(cmd)
const get = async (c) => (await admin(c, { replSetGetConfig: 1 })).config
const f = await fixture(3, 10000)
const nodes = [],
  clients = []
let ref,
  checks = 0
async function outcome(c, edit, extra = {}, db = 'admin') {
  const next = await get(c)
  next.version++
  edit(next)
  try {
    const { ok } = await c.db(db).command({ replSetReconfig: next, maxTimeMS: 10000, ...extra })
    return { ok }
  } catch (e) {
    if (!e.code) throw e
    return { code: e.code, codeName: e.codeName }
  }
}
function compare(a, b, label) {
  assert.deepEqual(a, b, label)
  checks++
}
async function describe(c) {
  const { config, commitmentStatus } = await admin(c, {
    replSetGetConfig: 1,
    commitmentStatus: true,
  })
  const { votingMembersCount, writableVotingMembersCount, majorityVoteCount, writeMajorityCount } =
    await admin(c, { replSetGetStatus: 1 })
  const { setVersion, passives, hosts } = await admin(c, { hello: 1 })
  const index = (host) => config.members.find((m) => m.host === host)._id
  return {
    version: config.version,
    term: config.term,
    commitmentStatus,
    votingMembersCount,
    writableVotingMembersCount,
    majorityVoteCount,
    writeMajorityCount,
    setVersion,
    hosts: hosts.map(index).sort(),
    passives: passives?.map(index).sort(),
    members: config.members.map(({ _id, priority, votes, hidden }) => ({
      _id,
      priority,
      votes,
      hidden,
    })),
  }
}
try {
  ref = await reference({ replicaSet: true, members: 3 })
  for (const config of f.configs) {
    const node = await startReplicaMember({ ...config, setName: 'rs0' })
    nodes.push(node)
    clients.push(
      new MongoClient(node.directUri, { serverSelectionTimeoutMS: 5000, retryWrites: false }),
    )
  }
  const primary = clients[0]
  await admin(primary, { replSetStepUp: 1 })
  for (const [label, edit, extra, db] of [
    [
      'set name',
      (d) => {
        d._id = 'changed'
      },
    ],
    [
      'version',
      (d) => {
        d.version--
      },
    ],
    [
      'empty',
      (d) => {
        d.members = []
      },
    ],
    [
      'votes',
      (d) => {
        d.members[2].votes = 2
      },
    ],
    [
      'priority',
      (d) => {
        d.members[1].priority = -0.5
      },
    ],
    [
      'electable nonvoter',
      (d) => {
        Object.assign(d.members[1], { priority: 1, votes: 0 })
      },
    ],
    [
      'hidden',
      (d) => {
        Object.assign(d.members[1], { priority: 1, hidden: true })
      },
    ],
    [
      'no candidate',
      (d) => {
        for (const m of d.members) m.priority = 0
      },
    ],
    [
      'primary',
      (d) => {
        d.members[0].priority = 0
        d.members[1].priority = 1
      },
    ],
    [
      'id',
      (d) => {
        d.members[2]._id = 1
      },
    ],
    [
      'host',
      (d) => {
        d.members[2].host = d.members[1].host
      },
    ],
    [
      'two votes',
      (d) => {
        d.members.length = 1
      },
    ],
    [
      'remap',
      (d) => {
        d.members[2]._id = 3
      },
    ],
    [
      'extra member option',
      (d) => {
        d.members[2].other = true
      },
    ],
    [
      'extra field',
      (d) => {
        d.other = true
      },
    ],
    ['versioned API', () => {}, { apiVersion: '1', apiStrict: true }],
    ['write concern', () => {}, { writeConcern: { w: 1 } }],
    ['read concern', () => {}, { readConcern: { level: 'majority' } }],
    ['wrong database', () => {}, {}, 'shop'],
  ]) {
    const expected = await outcome(ref.client, edit, extra, db)
    assert.ok(expected.code, label)
    compare(await outcome(primary, edit, extra, db), expected, label)
  }
  compare(
    await outcome(clients[1], () => {}),
    await outcome(ref.peers[0].client, () => {}),
    'secondary',
  )
  for (const [label, values] of [
    ['nonvoter', { priority: 0, votes: 0, hidden: false }],
    ['hidden', { priority: 0, votes: 0, hidden: true }],
    ['passive', { priority: 0, votes: 1, hidden: false }],
    ['voter', { priority: 1, votes: 1, hidden: false }],
  ]) {
    const edit = (d) => {
      d.members[1].priority = 1
      Object.assign(d.members[2], values)
    }
    const expected = await outcome(ref.client, edit)
    assert.equal(expected.ok, 1, label + JSON.stringify(expected))
    compare(await outcome(primary, edit), expected, label)
    await until(
      async () =>
        (await admin(ref.client, { replSetGetConfig: 1, commitmentStatus: true })).commitmentStatus,
    )
    compare(await describe(primary), await describe(ref.client), label + ' topology')
  }
  for (const [label, tags, modes] of [
    ['tag document', [], {}],
    ['tag value', { region: 2 }, {}],
    ['nested tag', { region: { name: 'a' } }, {}],
    ['modes array', {}, []],
    ['null modes', {}, null],
    ['mode document', {}, { test: 'bad' }],
    ['missing key', {}, { test: { region: 2 } }],
    ['mode type', { region: 'a' }, { test: { region: 'bad' } }],
    ['negative count', { region: 'a' }, { test: { region: -1 } }],
    ['zero count', { region: 'a' }, { test: { region: 0 } }],
  ]) {
    const edit = (d) => {
      d.members[0].tags = tags
      d.settings.getLastErrorModes = modes
    }
    const expected = await outcome(ref.client, edit)
    assert.equal(expected.code, 93, label)
    compare(await outcome(primary, edit), expected, label)
  }
  const tagged = (d) => {
    d.members.forEach((m, i) => {
      m.tags = { region: i === 2 ? 'east' : 'west', rack: 'rack' + i }
    })
    d.settings.getLastErrorModes = {
      regions: { region: 2 },
      all: { rack: 3, region: 2 },
      impossible: { region: 3 },
      rounded: { rack: 1.5 },
    }
  }
  const expected = await outcome(ref.client, tagged)
  assert.equal(expected.ok, 1)
  compare(await outcome(primary, tagged), expected, 'configure tags')
  const discover = async (c) => {
    const d = await get(c)
    return {
      modes: d.settings.getLastErrorModes,
      tags: d.members.map((m) => m.tags),
      hello: (await admin(c, { hello: 1 })).tags,
    }
  }
  compare(await discover(primary), await discover(ref.client), 'discovery tags and modes')
  async function write(c, w) {
    try {
      const { n } = await c
        .db('shop')
        .command({ insert: 'orders', documents: [{ w }], writeConcern: { w, wtimeout: 5000 } })
      return { n }
    } catch (e) {
      if (!e.code) throw e
      return { code: e.code, codeName: e.codeName, writeConcernError: e.result?.writeConcernError }
    }
  }
  for (const w of [
    'all',
    'regions',
    'impossible',
    'absent',
    { region: 2 },
    { region: 3 },
    { region: 2, rack: 3 },
    { missing: 1 },
    {},
    { rack: 1.5 },
  ]) {
    compare(await write(primary, w), await write(ref.client, w), JSON.stringify(w))
  }
  compare(
    await primary.db('shop').collection('orders').countDocuments(),
    await ref.client.db('shop').collection('orders').countDocuments(),
    'writes after concern errors',
  )
  for (const [delay, priority, code] of [
    [1, 1, 93],
    [-1, 0, 93],
    ['3', 0, 93],
    [true, 0, 93],
    [31622401, 0, 93],
    [31622400, 0],
    [1.5, 0],
    [null, 0],
  ]) {
    const edit = (d) => Object.assign(d.members[2], { secondaryDelaySecs: delay, priority })
    const expected = await outcome(ref.client, edit)
    assert.equal(expected.code, code)
    compare(
      await outcome(primary, edit),
      expected,
      'secondaryDelaySecs ' + JSON.stringify([delay, priority]),
    )
    if (!code)
      compare(
        Number((await get(primary)).members[2].secondaryDelaySecs),
        Number((await get(ref.client)).members[2].secondaryDelaySecs),
        'reported delay',
      )
  }
  async function lagged(current, archive) {
    const coll = (c) => c.db('shop').collection('archive')
    const count = () => coll(archive).countDocuments({}, { readPreference: 'secondaryPreferred' })
    await coll(current).insertOne({ _id: 1 }, { writeConcern: { w: 3, wtimeoutMS: 10000 } })
    const enabled = await outcome(current, (d) =>
      Object.assign(d.members[2], { priority: 0, secondaryDelaySecs: 3 }),
    )
    assert.equal(enabled.ok, 1)
    await until(async () => Number((await admin(archive, { hello: 1 })).secondaryDelaySecs) === 3)
    // Finish any replication batch that was open before the configuration changed.
    await current
      .db('shop')
      .collection('markers')
      .insertOne({ phase: 'delay' }, { writeConcern: { w: 3, wtimeoutMS: 12000 } })
    const reported = await admin(archive, { hello: 1 })
    const discover = await admin(current, { hello: 1 })
    const ack = []
    for (const [i, w] of [
      [2, 3],
      [3, 'all'],
      [4, 'majority'],
    ]) {
      try {
        await coll(current).insertOne({ _id: i }, { writeConcern: { w, wtimeoutMS: 250 } })
        ack.push('ok')
      } catch (e) {
        if (e.code !== 64) throw e
        ack.push(e.code)
      }
    }
    const immediate = await count()
    await until(async () => (await count()) === 4)
    const delayed = await count()
    const restored = await outcome(current, (d) =>
      Object.assign(d.members[2], { priority: 1, secondaryDelaySecs: 0 }),
    )
    assert.equal(restored.ok, 1)
    await until(async () => !(await admin(archive, { hello: 1 })).secondaryDelaySecs)
    return {
      ack,
      immediate,
      delayed,
      delay: Number(reported.secondaryDelaySecs),
      secondary: reported.secondary,
      passive: reported.passive,
      hidden: reported.hidden,
      listed: [...discover.hosts, ...(discover.passives ?? [])].includes(reported.me),
    }
  }
  const [delayed, baseline] = await Promise.all([
    lagged(primary, clients[2]),
    lagged(ref.client, ref.peers[1].client),
  ])
  assert.deepEqual(baseline.ack, [64, 64, 'ok'])
  assert.equal(baseline.immediate, 1)
  compare(delayed, baseline, 'delayed member discovery, application and acknowledgement')
  async function takeover(current, preferred) {
    const initial = await admin(current, { hello: 1 })
    const promote = await outcome(current, (d) => {
      d.members[1].priority = 2
    })
    assert.equal(promote.ok, 1)
    await until(async () => (await admin(preferred, { hello: 1 })).isWritablePrimary, 50000)
    const elected = await admin(preferred, { hello: 1 })
    await until(async () => (await admin(current, { hello: 1 })).primary === elected.me)
    return {
      preferred: elected.isWritablePrimary,
      oldPrimary: (await admin(current, { hello: 1 })).secondary,
      newerTerm: elected.electionId.toHexString() > initial.electionId.toHexString(),
      version: elected.setVersion,
      priority: (await get(preferred)).members[1].priority,
      preserved: await preferred.db('shop').collection('orders').countDocuments(),
      taggedWrite: await write(preferred, 'all'),
    }
  }
  const [localResult, referenceResult] = await Promise.all([
    takeover(primary, clients[1]),
    takeover(ref.client, ref.peers[0].client),
  ])
  compare(localResult, referenceResult, 'automatic priority takeover and tagged writes')
  console.log('Live reconfiguration comparisons passed:', checks)
} finally {
  await Promise.all(clients.map((c) => c.close()))
  await Promise.all(nodes.map((n) => n.close()))
  await ref?.close()
  await f.close()
}
