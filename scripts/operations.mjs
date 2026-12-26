import assert from 'node:assert/strict'
import { setTimeout as delay } from 'node:timers/promises'
import { MongoClient, Long } from 'mongodb'
import { reference } from './reference.mjs'
import { startServer } from '../dist/server.js'

async function exercise(c, transactions) {
  const a = c.db('alpha'),
    admin = c.db('admin'),
    x = a.collection('source')
  const results = []
  const log = (...v) => results.push(v)
  const raw = (db, cmd, session) => db.command(cmd, { session, promoteLongs: false })
  const get = (o = {}, extra = [], comment = 'observer') => ({
    aggregate: 1,
    pipeline: [{ $currentOp: o }, ...extra],
    cursor: {},
    comment,
  })
  const check = async (cmd, db = admin) => {
    try {
      const result = await raw(db, cmd)
      log(cmd, result.info ?? 'ok')
    } catch (e) {
      if (!Number.isInteger(e.code)) throw e
      log(cmd, e.code, e.codeName)
    }
  }
  const read = async (o = {}, q = {}, extra = []) =>
    (await raw(admin, get(o, [{ $match: q }, ...extra]))).cursor.firstBatch

  for (const d of [
    get(),
    { currentOp: 1 },
    { currentOp: true },
    { currentop: 1 },
    { killOp: 1, op: 1780000000 },
  ])
    await check(d, a)
  for (const d of [
    get(),
    { ...get(), aggregate: 'source' },
    { ...get(), pipeline: [{ $match: {} }, { $currentOp: {} }] },
    { ...get(), apiVersion: '1', apiStrict: true },
    { currentOp: 1, apiVersion: '1', apiStrict: true },
    { currentOp: 1 },
    { currentOp: 0 },
    { currentop: 1 },
    { currentOp: 1, $all: true },
    { currentOp: 1, $ownOps: true },
    { currentOp: 1, $all: 'a' },
    { currentOp: 1, $ownOps: 'x' },
    { currentOp: 1, $all: true, ns: 'noname' },
    { currentOp: 1, bogus: 1 },
    { currentOp: 1, $bogus: 1 },
    { currentOp: 1, ns: 'nomatch' },
    { currentOp: 1, $or: [{ op: 'foo' }] },
  ])
    await check(d)
  for (const o of [
    false,
    true,
    1,
    null,
    [],
    {},
    { junk: 1 },
    {
      allUsers: true,
      idleCursors: true,
      idleConnections: true,
      idleSessions: true,
      localOps: true,
      truncateOps: true,
    },
    { allUsers: 1 },
    { allUsers: null },
    { idleConnections: 100 },
    { targetAllNodes: true },
    { backtrace: true },
    { idleCursors: 'x' },
    { idleSessions: 'x' },
    { localOps: 'x' },
    { truncateOps: 'x' },
  ])
    await check(get(o))
  for (const d of [
    { killOp: 1 },
    { killOp: 1, op: 'abc' },
    { killop: 1, op: 1780000000 },
    { killOp: 1, op: 1780000000, other: 5 },
    { killOp: 1, op: -3 },
    { killOp: true, op: 1780000000 },
    { killOp: 1, op: 0 },
    { killOp: 1, op: 1.5 },
    { killOp: 1, op: 8589934592 },
    { killOp: 1, op: null },
    { killOp: 1, op: 1780000000, apiVersion: '1', apiStrict: true },
  ])
    await check(d)

  for (const d of [
    get({ targetAllNodes: false }),
    get({ backtrace: 1 }),
    get({ fsyncLock: true }),
    get({ allUsers: false, localOps: false }),
    { ...get(), readConcern: { level: 'majority' } },
    { ...get(), writeConcern: { w: 1 } },
    { currentOp: 1, writeConcern: { w: 1 } },
    { killOp: 1, op: 1780000000, writeConcern: { w: 1 } },
    { currentOp: 1, readConcern: { level: 'majority' } },
    { killOp: 1, op: 1780000000, readConcern: { level: 'majority' } },
    { killOp: 1, op: 4294967295 },
    { killOp: 1, op: -2147483649 },
    { killOp: 1, op: 2147483648 },
    get({}, [{ $currentOp: {} }]),
    { ...get(), pipeline: [{ $documents: [] }, { $currentOp: {} }] },
  ])
    await check(d)

  function clientFields(row) {
    assert.equal(row.clientMetadata.driver.name, 'nodejs')
    assert.equal(row.appName, 'operation-comparison')
    assert.equal(row.desc, 'conn' + row.connectionId)
    assert.equal(typeof row.client, 'string')
    assert.ok(!Number.isNaN(Date.parse(row.currentOpTime)))
    assert.ok(row.host.length)
    return [row.type, row.active, row.isFromUserConnection, row.threaded, row.appName]
  }
  function active(row) {
    assert.ok(Number.isInteger(row.opid))
    assert.ok(Long.isLong(row.microsecs_running) && Number(row.microsecs_running) >= 0)
    assert.ok(Long.isLong(row.secs_running))
    assert.equal(row.lsid.uid.length(), 32)
    return [
      ...clientFields(row),
      row.ns,
      row.op,
      row.command.$db,
      row.command.comment,
      row.queryFramework,
      row.redacted,
      row.waitingForLock,
      row.waitingForFlowControl,
    ]
  }
  const [self] = await read({}, { 'command.comment': 'observer' })
  log('self', active(self))
  for (const options of [{}, { $all: true }, { $ownOps: true }, { $ownOps: true, $all: true }]) {
    const r = await raw(admin, {
      currentOp: 1,
      ...options,
      'command.currentOp': 1,
      comment: 'mine',
    })
    log('current', active(r.inprog[0]), r.inprog.length)
  }
  for (const truncateOps of [false, true]) {
    const large = 'z'.repeat(1300)
    const tr = (
      await raw(admin, get({ truncateOps }, [{ $match: { 'command.comment': large } }], large))
    ).cursor.firstBatch
    assert.equal(tr.length, 1)
    const cmd = tr[0].command
    // The replica set also includes its clock and signature after the pipeline.
    const preview = cmd.$truncated?.split(', lsid:')[0]
    log('truncation', !!cmd.aggregate, preview, cmd.comment.length)
  }
  const opts = {
    localOps: true,
    idleConnections: false,
    idleSessions: false,
    truncateOps: false,
    backtrace: false,
    allUsers: true,
    idleCursors: true,
  }
  const ex = await raw(admin, { explain: get(opts), verbosity: 'queryPlanner' })
  log('explain', ex.explainVersion, ex.stages)
  await a.createCollection('source', { capped: true, size: 8192 })
  await x.insertMany([1, 2, 3, 4].map((_id) => ({ _id })))
  // Keep the read concern identical even when only the reference returns a cluster clock.
  const s = c.startSession({ causalConsistency: false })
  const idle = (id) => read({ idleCursors: true }, { type: 'idleCursor', 'cursor.cursorId': id })
  function describe(row, id) {
    const cursor = row.cursor
    assert.ok(cursor.cursorId.equals(id))
    assert.ok(cursor.createdDate instanceof Date && cursor.lastAccessDate >= cursor.createdDate)
    assert.deepEqual(row.lsid.id.buffer, s.id.id.buffer)
    assert.ok(Long.isLong(cursor.nDocsReturned) && Long.isLong(cursor.nBatchesReturned))
    if (row.active) {
      assert.ok(Long.isLong(cursor.operationUsingCursorId))
      assert.equal(Number(cursor.operationUsingCursorId), row.opid)
    } else assert.equal(cursor.operationUsingCursorId, undefined)
    const orig = cursor.originatingCommand
    return [
      row.type,
      row.ns,
      row.planSummary,
      Number(cursor.nDocsReturned),
      Number(cursor.nBatchesReturned),
      cursor.noCursorTimeout,
      cursor.tailable,
      cursor.awaitData,
      orig.$db,
      orig.comment,
      orig.find ?? orig.aggregate ?? orig.listCollections,
    ]
  }
  async function status(label) {
    const {
      connections,
      metrics: { cursor },
    } = await raw(admin, { serverStatus: 1 })
    const { current, threaded, active, totalCreated } = connections
    assert.ok(current >= active && totalCreated >= current)
    assert.equal(threaded, current)
    const { lifespan, open, totalOpened, timedOut, moreThanOneBatch } = cursor
    for (const n of [
      totalOpened,
      timedOut,
      moreThanOneBatch,
      ...Object.values(open),
      ...Object.values(lifespan),
    ])
      assert.ok(Long.isLong(n))
    log(
      'status',
      label,
      active,
      Number(totalOpened),
      Number(timedOut),
      Number(moreThanOneBatch),
      Object.values(lifespan).reduce((count, v) => count + Number(v), 0),
      Object.fromEntries(Object.entries(open).map(([k, v]) => [k, Number(v)])),
    )
  }
  try {
    await status('initial')
    const cursors = []
    for (const [i, cmd] of [
      { find: 'source', batchSize: 0 },
      { find: 'source', filter: { _id: { $gte: 1 } }, batchSize: 1, hint: '_id_' },
      {
        aggregate: 'source',
        pipeline: [{ $match: { _id: { $gte: 0 } } }],
        cursor: { batchSize: 1 },
      },
      { listCollections: 1, cursor: { batchSize: 0 } },
      { find: 'source', batchSize: 1, noCursorTimeout: true },
    ].entries()) {
      const cur = (await raw(a, { ...cmd, comment: 'origin' + i }, s)).cursor
      cursors.push(cur)
      const [row] = await idle(cur.id)
      log('open', i, describe(row, cur.id))
      await status('open' + i)
    }
    log('hidden', (await read({}, { type: 'idleCursor' })).length)
    log(
      'legacy',
      (await raw(admin, { currentOp: 1, $all: true, type: 'idleCursor' })).inprog.length,
    )
    log(
      'aggregate',
      await read({ idleCursors: true }, { type: 'idleCursor', ns: 'alpha.source' }, [
        { $group: { _id: '$cursor.tailable', n: { $sum: 1 } } },
      ]),
    )
    const next = { getMore: cursors[0].id, collection: 'source', batchSize: 2 }
    await raw(a, next, s)
    await status('second batch')
    log('more', describe((await idle(next.getMore))[0], next.getMore))
    const links = await read(
      { idleConnections: true },
      { active: false, appName: 'operation-comparison', type: 'op' },
    )
    assert.ok(links.length > 0)
    log('connection', clientFields(links[0]))
    for (const kind of transactions ? ['tail', 'change'] : ['tail']) {
      const cmd =
        kind === 'tail'
          ? { find: 'source', tailable: true, awaitData: true }
          : { aggregate: 'source', pipeline: [{ $changeStream: {} }], cursor: { batchSize: 0 } }
      const { id } = (await raw(a, { ...cmd, comment: kind }, s)).cursor
      log('before', kind, describe((await idle(id))[0], id))
      const poll = {
        getMore: id,
        collection: 'source',
        maxTimeMS: 10000,
        ...(kind === 'tail' && { comment: 'override' }),
      }
      const pending = raw(a, poll, s).then(
        () => ['finished'],
        (e) => [e.code, e.codeName, e.errorLabels],
      )
      let row
      for (let i = 0; i < 200 && !row; i++) {
        ;[row] = await read({ idleCursors: true }, { op: 'getmore', 'cursor.cursorId': id })
        if (!row) await delay(5)
      }
      assert.ok(row, 'Waiting getMore should be visible')
      await status('waiting ' + kind)
      log('busy', kind, active(row), describe(row, id), (await idle(id)).length)
      const live = (await raw(admin, { currentOp: 1, opid: row.opid })).inprog
      log(
        'legacy poll',
        kind,
        live.length,
        active(live[0]),
        Number(live[0].cursor.operationUsingCursorId) === row.opid,
      )
      const result = await raw(admin, { killOp: 1, op: row.opid })
      log('kill', kind, result.info, await pending, (await idle(id)).length)
      try {
        await raw(a, { ...poll, maxTimeMS: 1 }, s)
        assert.fail('interrupted cursor was reused')
      } catch (e) {
        log('after', kind, e.code, e.codeName)
      }
      await status('interrupted ' + kind)
      log('released', kind, (await read({}, { opid: row.opid })).length)
      log('sibling', kind, (await idle(next.getMore)).length)
    }
    await raw(a, { ...next, batchSize: 100 }, s)
    await status('exhausted')
    for (const { id, ns } of cursors) {
      await raw(a, { killCursors: ns.slice(6), cursors: [id] }, s)
      await status('closed ' + ns)
    }
    if (transactions) {
      const { cursor } = await raw(
        a,
        { aggregate: 'source', pipeline: [{ $changeStream: {} }], cursor: { batchSize: 0 } },
        s,
      )
      await raw(a, { getMore: cursor.id, collection: 'source', maxTimeMS: 5 }, s)
      await status('empty change stream batch')
      await raw(a, { killCursors: 'source', cursors: [cursor.id] }, s)
      await status('closed change stream')
    }
    log('remaining', (await read({ idleCursors: true }, { type: 'idleCursor' })).length)
    if (transactions)
      for (const level of [undefined, 'local', 'majority', 'snapshot']) {
        s.startTransaction(level ? { readConcern: { level } } : {})
        await x.findOne({}, { session: s })
        const match = { type: 'idleSession', 'lsid.id': s.id.id }
        for (const o of [{}, { idleSessions: true }, { idleSessions: false }]) {
          const list = await read(o, match)
          log(
            'transaction',
            o,
            list.map((r) => [
              r.desc,
              r.active,
              r.appName,
              r.transaction.parameters.autocommit,
              r.transaction.parameters.readConcern.level,
              r.transaction.parameters.readConcern.provenance,
              r.waitingForLock,
              Number(r.transaction.timeOpenMicros) >= Number(r.transaction.timeActiveMicros),
            ]),
          )
        }
        await s.abortTransaction()
        log('aborted', (await read({}, match)).length)
      }
  } finally {
    await s.endSession()
  }
  return results
}
for (const replicaSet of [false, true]) {
  const oracle = await reference({ replicaSet })
  const server = await startServer({ transactions: replicaSet })
  await oracle.client.close()
  // Polling keeps the monitor out of active operation counts. Use a separate
  // application connection as the idle connection under observation.
  const pair = () =>
    [oracle.uri, server.uri].map(
      (uri) =>
        new MongoClient(uri, {
          appName: 'operation-comparison',
          directConnection: true,
          serverMonitoringMode: 'poll',
          retryWrites: false,
        }),
    )
  const clients = pair(),
    idleClients = pair()
  try {
    await Promise.all(idleClients.map((c) => c.db('admin').command({ ping: 1 })))
    const [expected, actual] = await Promise.all(clients.map((c) => exercise(c, replicaSet)))
    assert.equal(actual.length, expected.length)
    for (const [i, ref] of expected.entries()) assert.deepEqual(actual[i], ref)
    console.log(
      replicaSet ? 'Replica set' : 'Standalone',
      actual.length,
      'operation comparisons matched',
    )
  } finally {
    await Promise.all([...clients, ...idleClients].map((c) => c.close()))
    await server.close()
    await oracle.close()
  }
}
