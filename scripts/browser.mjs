import { createServer } from 'node:http'
import { once } from 'node:events'
import assert from 'node:assert/strict'
import { build } from 'esbuild'
import { chromium } from 'playwright-core'
const { outputFiles } = await build({
  entryPoints: ['dist/index.js'],
  platform: 'browser',
  bundle: true,
  format: 'esm',
  write: false,
})
const server = createServer((req, res) => {
  if (req.url === '/db.js') {
    res.writeHead(200, { 'Content-Type': 'text/javascript' })
    res.end(outputFiles[0].contents)
  } else {
    res.writeHead(200, { 'Content-Type': 'text/html' })
    res.end('<!doctype html><title>Storage test</title>')
  }
})
server.listen(0, '127.0.0.1')
await once(server, 'listening')
let browser
try {
  browser = await chromium.launch({ channel: process.env.BROWSER_CHANNEL ?? 'chrome' })
  const context = await browser.newContext()
  const page = await context.newPage()
  await page.goto('http://127.0.0.1:' + server.address().port)
  await page.evaluate(async () => {
    const { MongoDB } = await import('/db.js')
    const db = await MongoDB.open({ indexedDB: 'grid', incremental: true })
    try {
      const timeline = await db.createCollection('ordered', {
        clusteredIndex: { key: { _id: 1 }, unique: true },
      })
      await timeline.insertMany([{ _id: 5 }, { _id: 1 }, { _id: 3 }])
      const bucket = db.gridFSBucket({ chunkSizeBytes: 3 })
      const upload = bucket.openUploadStream('browser', { metadata: { type: 'text' } })
      await new Blob(['apple 🍏']).stream().pipeTo(upload)
      if (Number(upload.gridFSFile.length) !== 10) throw Error('GridFS upload length')
    } finally {
      await db.close()
    }
  })
  await page.reload()
  await page.evaluate(async () => {
    const { MongoDB } = await import('/db.js')
    const db = await MongoDB.open({ indexedDB: 'grid', incremental: true })
    try {
      const selected = await db
        .collection('ordered')
        .find({ _id: { $gt: 1 } })
        .showRecordId()
        .next()
      if (selected._id !== 3 || selected.$recordId.value()[1] !== 6)
        throw Error('Clustered record reload')
      const file = db.gridFSBucket().openDownloadStreamByName('browser', { start: 6 })
      if ((await file.file).metadata.type !== 'text' || (await new Response(file).text()) !== '🍏')
        throw Error('GridFS download')
    } finally {
      await db.close()
    }
  })
  const peer = await context.newPage()
  await peer.goto(page.url())
  await page.evaluate(async () => {
    const { MongoDB } = await import('/db.js')
    const db = await MongoDB.open({ indexedDB: 'backup', incremental: true })
    await db.collection('log').insertOne({ _id: 1 })
    await db.fsync({ lock: true })
    window.locked = db
  })
  const peerWrite = () =>
    peer.evaluate(async () => {
      const { MongoDB } = await import('/db.js')
      const db = await MongoDB.open({ indexedDB: 'backup' })
      try {
        const rows = await db.collection('log').countDocuments()
        await db.collection('log').insertOne({ _id: 2 })
        return { rows, ok: true }
      } catch (error) {
        return { code: error.code }
      } finally {
        await db.close()
      }
    })
  assert.deepEqual(await peerWrite(), { code: 112 })
  await page.evaluate(async () => {
    await window.locked.fsyncUnlock()
    await window.locked.close()
    delete window.locked
  })
  assert.deepEqual(await peerWrite(), { rows: 1, ok: true })
  await peer.close()
  const id = await page.evaluate(async () => {
    const { MongoDB, Long } = await import('/db.js')
    const db = await MongoDB.open({ indexedDB: 'browser' })
    const stream = db.watch()
    localStorage.setItem('resume', JSON.stringify(stream.resumeToken))
    const result = await db.transaction(async (tx) => {
      await tx.createCollection('validated', {
        validator: {
          $jsonSchema: {
            required: ['pair'],
            properties: {
              pair: { items: [{ type: 'string' }, { bsonType: 'int' }], additionalItems: false },
            },
            dependencies: { pair: ['name'] },
          },
        },
      })
      const cache = tx.collection('cache')
      await cache.createIndex({ at: 1 }, { expireAfterSeconds: 0 })
      await cache.insertOne({ at: new Date(0) })
      const c = await tx.createCollection('people', { collation: { locale: 'en', strength: 2 } })
      await c.createIndex({ name: 1 }, { prepareUnique: true })
      const result = await c.insertOne({ name: 'Ada', created: new Date(1) })
      await c.updateOne({ name: 'Ada' }, { $bit: { flags: { or: Long.MIN_VALUE, xor: 3 } } })
      return result
    })
    const ticks = await db.createCollection('ticks', {
      timeseries: { timeField: 'at', metaField: 'sensor' },
    })
    await ticks.insertMany([
      { _id: 1, at: new Date(1), sensor: 'x' },
      { _id: 1, at: new Date(2), sensor: 'x' },
    ])
    localStorage.setItem('checksums', (await db.dbHash()).md5)
    await db.close()
    return result.insertedId.toHexString()
  })
  await page.reload()
  const { result, checkpoint } = await page.evaluate(async () => {
    let checkpoint
    const { MongoDB, EmbeddedClient } = await import('/db.js')
    const db = await MongoDB.open({ indexedDB: 'browser' })
    if ((await db.dbHash()).md5 !== localStorage.getItem('checksums'))
      throw Error('Checksum changed on IndexedDB reload')
    const { deletedCount } = await db.runTTLPass()
    if (deletedCount !== 1 || (await db.collection('cache').countDocuments()) !== 0)
      throw Error('Expected a persisted TTL deletion')
    const users = db.collection('people')
    const eqPlan = await users
      .aggregate([
        { $lookup: { from: 'people', as: 'hits', localField: 'name', foreignField: 'name' } },
      ])
      .explain('executionStats')
    if (
      eqPlan.strategy !== 'IndexedLoopJoin' ||
      eqPlan.totalKeysExamined !== 1 ||
      eqPlan.totalDocsExamined !== 2
    )
      throw Error('Expected indexed equality probes')
    const indexedView = await db.createCollection('indexedView', {
      viewOn: 'people',
      collation: { locale: 'en', strength: 2 },
      pipeline: [{ $match: { name: 'Ada' } }],
    })
    const viewRead = await indexedView.find().explain('executionStats')
    if (
      viewRead.nReturned !== 1 ||
      viewRead.totalKeysExamined !== 1 ||
      viewRead.view?.source !== 'people'
    )
      throw Error('Expected indexed view input')
    const explicitSession = db.startSession()
    db.refreshSessions([explicitSession.id])
    const activeSessions = await explicitSession
      .aggregate([{ $listLocalSessions: {} }, { $match: { '_id.id': explicitSession.id.id } }])
      .toArray()
    if (activeSessions.length !== 1 || activeSessions[0]._id.uid.length() !== 32)
      throw Error('Expected a logical session')
    db.endSessions([explicitSession.id])
    await db.refreshLogicalSessionCache()
    const cachedCollection = db.collection('cache')
    await cachedCollection.insertMany(
      Array.from({ length: 60 }, (_, i) => ({ _id: i, p: i % 3, q: i % 15 })),
    )
    await cachedCollection.createIndex({ p: 1 })
    await cachedCollection.createIndex({ q: 1 })
    for (const n of [1, 2]) await cachedCollection.find({ p: n, q: n }).toArray()
    const cachedEntry = await cachedCollection.planCacheStats().next()
    if (
      !cachedEntry?.isActive ||
      cachedEntry.planCacheKey !== '623A1017' ||
      cachedEntry.cachedPlan.inputStage.indexName !== 'q_1'
    )
      throw Error('Expected an active plan on q_1')
    await cachedCollection.planCacheSetFilter({ query: { p: 1, q: 1 }, indexes: ['p_1'] })
    if ((await cachedCollection.find({ p: 2, q: 2 }).explain()).indexName !== 'p_1')
      throw Error('Expected the filter to select p_1')
    const rule = await db.setQuerySettings(
      { find: 'cache', filter: { p: 1, q: 1 }, $db: db.databaseName },
      { indexHints: { ns: { db: db.databaseName, coll: 'cache' }, allowedIndexes: ['q_1'] } },
    )
    const policyPlan = await cachedCollection.find({ p: 2, q: 2 }).explain('executionStats')
    if (
      policyPlan.indexName !== 'q_1' ||
      policyPlan.queryShapeHash !== rule.queryShapeHash ||
      (await db.querySettings({ showDebugQueryShape: true }).next())?.debugQueryShape?.command !==
        'find'
    )
      throw Error('Expected a query setting to select q_1')
    await db.removeQuerySettings(rule.queryShapeHash)
    const watchedCache = cachedCollection.watch()
    const interrupted = watchedCache.next().then(
      () => 0,
      (e) => e.code,
    )
    const waitingOps = (await db.currentOp({ ns: db.databaseName + '.cache' })).inprog
    if (waitingOps.length !== 1 || !waitingOps[0].opid)
      throw Error('Expected one active change stream')
    await db.killOp(waitingOps[0].opid)
    if ((await interrupted) !== 11601 || !watchedCache.closed)
      throw Error('Expected the interrupted stream to close')
    const operationsAfter = await db.currentOperations().toArray()
    if (operationsAfter.some((r) => r.opid === waitingOps[0].opid))
      throw Error('Expected interrupted operation cleanup')
    const snapshotSource = db.collection('history')
    await snapshotSource.insertOne({ _id: 1 })
    const snapshotSession = db.startSession({ snapshot: true })
    const historical = snapshotSession.collection('history')
    if ((await historical.countDocuments()) !== 1)
      throw Error('Expected one document at snapshot start')
    const readTime = snapshotSession.snapshotTime
    await snapshotSource.insertOne({ _id: 2 })
    if (
      !readTime ||
      db.operationTime.compare(readTime) <= 0 ||
      (await historical.countDocuments()) !== 1 ||
      (await snapshotSource.countDocuments()) !== 2
    )
      throw Error('Expected an isolated snapshot')
    await snapshotSession.endSession()
    const asOf = { readConcern: { level: 'snapshot', atClusterTime: readTime } }
    if ((await snapshotSource.countDocuments({}, asOf)) !== 1)
      throw Error('Expected historical data')
    const samples = db.collection('samples')
    await samples.insertMany(Array.from({ length: 120 }, (_, i) => ({ _id: i })))
    const draw = () => samples.aggregate([{ $sample: { size: 6 } }])
    const samplePlan = await draw().explain('executionStats')
    if (
      samplePlan.stage !== 'MULTI_ITERATOR' ||
      new Set((await draw().toArray()).map((row) => row._id)).size !== 6
    )
      throw Error('Expected six distinct random records')
    const scored = await samples
      .aggregate([{ $sample: { size: 7 } }, { $project: { score: { $meta: 'randVal' } } }])
      .toArray()
    if (
      scored.length !== 7 ||
      !scored.every(
        (r, i) => Number(r.score) >= 0 && Number(r.score) <= (i ? Number(scored[i - 1].score) : 1),
      )
    )
      throw Error('Expected descending random scores')
    const foreignPlan = await users
      .aggregate([
        { $lookup: { from: 'indexedView', as: 'hits', localField: 'name', foreignField: 'name' } },
      ])
      .explain('executionStats')
    if (
      !foreignPlan.lookupStats?.[0].indexesUsed.length ||
      foreignPlan.lookupStats[0].collectionScans !== 0
    )
      throw Error('Expected indexed view join')
    const recursivePlan = await users
      .aggregate([
        {
          $graphLookup: {
            from: 'indexedView',
            as: 'hits',
            startWith: '$name',
            connectToField: 'name',
            connectFromField: 'name',
            maxDepth: 0,
          },
        },
      ])
      .explain('executionStats')
    if (
      !recursivePlan.graphStats?.[0].indexesUsed.length ||
      recursivePlan.graphStats[0].collectionScans !== 0
    )
      throw Error('Expected indexed view traversal')
    const unionPlan = await users
      .aggregate([{ $unionWith: 'people' }, { $match: { name: 'Ada' } }])
      .explain('executionStats')
    if (unionPlan.nReturned !== 2 || unionPlan.unionStats?.stages[0].plan?.totalKeysExamined !== 1)
      throw Error('Expected an indexed union branch')
    const graphRead = await users
      .aggregate([
        {
          $graphLookup: {
            from: 'people',
            as: 'hits',
            startWith: '$name',
            connectToField: 'name',
            connectFromField: 'name',
          },
        },
      ])
      .explain('executionStats')
    const reads = graphRead.graphStats?.[0]
    if (
      reads?.searches !== 1 ||
      reads.cacheHits !== 1 ||
      reads.totalDocsExamined !== 1 ||
      reads.collectionScans !== 0
    )
      throw Error('Expected indexed graph traversal and cached cycles')
    const rangeJoin = await users
      .aggregate([
        {
          $lookup: {
            from: 'people',
            as: 'neighbors',
            let: { cut: '$name' },
            pipeline: [{ $match: { $expr: { $gte: ['$name', '$$cut'] } } }, { $limit: 1 }],
          },
        },
      ])
      .explain('executionStats')
    if (
      rangeJoin.lookupStats?.[0].totalKeysExamined !== 1 ||
      rangeJoin.lookupStats[0].collectionScans !== 0
    )
      throw Error('Expected an indexed correlated range')
    const changePlan = await users.explainUpdate({ name: 'ADA' }, { $set: { preview: true } })
    const removalPlan = await users.explainDelete({ name: 'ADA' }, { multi: true })
    if (
      changePlan.nWouldModify !== 1 ||
      removalPlan.nWouldDelete !== 1 ||
      (await users.findOne({ preview: true }))
    )
      throw Error('Expected read-only write plans')
    const edit = await users.findOneAndUpdate(
      { name: 'ADA' },
      [
        { $set: { aliases: [{ name: 'A', temp: true }, { name: 'B' }] } },
        { $set: { 'aliases.owner': '$name' } },
        { $unset: 'aliases.temp' },
      ],
      { returnDocument: 'after', includeResultMetadata: true },
    )
    if (edit.lastErrorObject.n !== 1 || !edit.lastErrorObject.updatedExisting)
      throw Error('Expected a matched pipeline update')
    const updated = edit.value
    if (
      updated.aliases[1].owner !== 'Ada' ||
      updated.aliases[0].name !== 'A' ||
      updated.aliases[0].temp !== undefined
    )
      throw Error('Expected pipeline updates to array elements')
    const validated = db.collection('validated')
    await validated.insertOne({ name: 'A', pair: ['tea', 2] })
    const validation = await validated.insertOne({ pair: ['tea', '2'] }).then(
      () => null,
      (e) => e,
    )
    const problems = validation?.details?.errInfo?.details?.schemaRulesNotSatisfied
    if (
      validation?.code !== 121 ||
      problems?.[0].propertiesNotSatisfied[0].details[0].details[0].itemIndex.toBigInt() !== 1n ||
      problems?.[1].operatorName !== 'dependencies'
    )
      throw Error('Expected schema validation details')
    await db.aggregate([{ $documents: [{ _id: 1, n: 3 }] }, { $out: 'totals' }]).toArray()
    await db
      .aggregate([
        { $documents: [{ _id: 1, n: 4 }] },
        {
          $merge: {
            into: 'totals',
            let: { delta: '$n' },
            whenMatched: [{ $set: { n: { $add: ['$n', '$$delta'] } } }],
          },
        },
      ])
      .toArray()
    if ((await db.collection('totals').findOne()).n !== 7) throw Error('Expected merged total')
    if (
      (await db.collection('system.buckets.ticks').findOne()).control.count !== 2 ||
      (await db.collection('ticks').countDocuments({ _id: 1 })) !== 2
    )
      throw Error('Expected two measurements in one time-series bucket')
    const compressed = db.collection('system.buckets.ticks')
    const tickBucket = await compressed.findOne()
    const unpacked = await compressed
      .aggregate([
        {
          $_internalUnpackBucket: {
            timeField: 'at',
            metaField: 'sensor',
            bucketMaxSpanSeconds: 3600,
          },
        },
      ])
      .toArray()
    if (
      tickBucket.control.version !== 2 ||
      tickBucket.data.at.sub_type !== 7 ||
      unpacked.length !== 2 ||
      +unpacked[1].at !== 2
    )
      throw Error('Expected compressed measurements')
    const recent = await db.createCollection('recent', { capped: true, size: 1024, max: 2 })
    await recent.insertMany([{ _id: 1 }, { _id: 2 }, { _id: 3 }])
    const live = recent.find({}, { tailable: true, batchSize: 1 })
    if (
      (await live.next())._id !== 2 ||
      (await live.next())._id !== 3 ||
      (await live.tryNext()) !== null
    )
      throw Error('Expected a rolling log in insertion order')
    const pendingRecord = live.next()
    await recent.insertOne({ _id: 4 })
    if ((await pendingRecord)._id !== 4) throw Error('Expected the next committed record')
    await live.close()
    const coveredIds = recent.find({ _id: { $gte: 3 } }, { projection: { _id: 1 } })
    const coveredPlan = await coveredIds.explain('executionStats')
    if (
      !coveredPlan.covered ||
      coveredPlan.totalDocsExamined !== 0 ||
      (await coveredIds.toArray()).map((d) => d._id).join() !== '3,4'
    )
      throw Error('Expected record identifiers from a covered index scan')
    const pinned = recent.find().hint('_id_')
    if (!(await pinned.hasNext()) || (await pinned.next())._id !== 3)
      throw Error('Expected a pending index entry')
    await recent.insertMany([{ _id: 5 }, { _id: 6 }])
    if ((await pinned.next())._id !== 4 || (await pinned.hasNext()))
      throw Error('Expected a stable read across rollover')
    pinned.rewind()
    if ((await pinned.toArray()).map((row) => row._id).join() !== '5,6')
      throw Error('Expected fresh records after rewind')
    const ranked = db.collection('ranked')
    await ranked.insertMany([
      { _id: 1, g: 'b', n: 3 },
      { _id: 2, g: 'a', n: 1 },
      { _id: 3, g: 'b', n: 2 },
    ])
    await ranked.createIndex({ g: 1, n: 1 })
    const page = ranked
      .find({ g: { $in: ['a', 'b'] } })
      .sort({ n: 1 })
      .skip(1)
      .limit(1)
    const orderedPlan = await page.explain('executionStats')
    if (
      orderedPlan.stage !== 'SORT_MERGE' ||
      orderedPlan.totalDocsExamined !== 1 ||
      (await page.next())._id !== 3
    )
      throw Error('Expected the second ranked document across both groups')
    const ties = await ranked
      .aggregate([{ $unionWith: 'ranked' }, { $sort: { missing: 1 } }, { $limit: 5 }])
      .toArray()
    if (ties.map((row) => row._id).join() !== '1,2,2,1,3')
      throw Error('Expected heap order for five equal keys')
    const merged = ranked.find({ g: { $in: ['a', 'b'] } }).sort({ n: 1 })
    if ((await merged.next())._id !== 2) throw Error('Expected the first group leader')
    await ranked.updateOne({ _id: 3 }, { $set: { n: 0 } })
    if ((await merged.toArray()).map((row) => row.n).join() !== '2,3')
      throw Error('Expected stable merge candidates')
    merged.rewind()
    if ((await merged.next())._id !== 3) throw Error('Expected a fresh merge on rewind')
    await merged.close()
    await ranked.updateOne({ _id: 3 }, { $set: { n: 2 } })
    const distinctPlan = await ranked.explainDistinct('g')
    if (
      distinctPlan.stage !== 'DISTINCT_SCAN' ||
      distinctPlan.totalKeysExamined !== 2 ||
      distinctPlan.totalDocsExamined !== 0 ||
      (await ranked.distinct('g')).join() !== 'a,b'
    )
      throw Error('Expected two distinct groups from index keys')
    const countPlan = await ranked.explainCount({ g: 'b' })
    if (
      countPlan.stage !== 'COUNT_SCAN' ||
      countPlan.nCounted !== 2 ||
      countPlan.totalDocsExamined !== 0 ||
      (await ranked.countDocuments({ g: 'b' }, { skip: 1 })) !== 1 ||
      (await ranked.count()) !== 3
    )
      throw Error('Expected indexed and paginated counts')
    await ranked.createIndex({ n: 'hashed' })
    const hashed = await ranked.find({ n: 1 }).hint({ n: 'hashed' }).explain('executionStats')
    const keyRow = await ranked
      .aggregate([{ $match: { n: 1 } }, { $project: { key: { $toHashedIndexKey: '$n' } } }])
      .next()
    if (
      hashed.indexName !== 'n_hashed' ||
      hashed.totalDocsExamined !== 1 ||
      String(keyRow.key) !== '5902408780260971510'
    )
      throw Error('Expected a signed 64-bit hashed index key')
    const attributes = db.collection('attributes')
    await attributes.createIndex({ 'features.$**': 1 }, { name: 'features' })
    await attributes.insertOne({ _id: 1, features: { tags: ['red', 'red', 'green'] } })
    const dynamic = attributes.find({ 'features.tags': 'red' }).hint('features')
    const wildcard = await dynamic.explain('executionStats')
    if (
      wildcard.keyPattern['$_path'] !== 1 ||
      !wildcard.isMultiKey ||
      wildcard.totalKeysExamined !== 1 ||
      (await dynamic.next())._id !== 1
    )
      throw Error('Expected a wildcard index lookup')
    const bounded = ranked.find().hint({ g: 1, n: 1 }).min({ g: 'b', n: 2 }).max({ g: 'b', n: 3 })
    const boundedKey = await bounded.returnKey(true).next()
    const identified = await ranked.findOne({ _id: 3 }, { showRecordId: true })
    if (
      boundedKey.g !== 'b' ||
      boundedKey.n !== 2 ||
      Object.hasOwn(boundedKey, '_id') ||
      String(identified.$recordId) !== '3'
    )
      throw Error('Expected an index key and a record ID')
    const indexUsage = await ranked
      .aggregate([{ $indexStats: {} }, { $match: { name: 'g_1_n_1' } }])
      .next()
    const observed = await ranked
      .aggregate([{ $collStats: { count: {}, storageStats: {}, queryExecStats: {} } }])
      .next()
    if (
      Number(indexUsage?.accesses.ops) < 1 ||
      !indexUsage ||
      observed.count !== 3 ||
      observed.storageStats.totalIndexSize <= 0 ||
      Number((await db.stats()).objects) < 3
    )
      throw Error('Expected index usage, collection sizes and database counts')
    const visibleSections = await db
      .aggregate([
        { $documents: [{ sections: [{ private: true }, { label: 'visible' }] }] },
        { $redact: { $cond: ['$private', '$$PRUNE', '$$DESCEND'] } },
        { $set: { clock: { $type: '$$CLUSTER_TIME' }, roles: '$$USER_ROLES' } },
      ])
      .next()
    if (
      visibleSections.sections.length !== 1 ||
      visibleSections.sections[0].label !== 'visible' ||
      visibleSections.clock !== 'timestamp' ||
      visibleSections.roles.length !== 0
    )
      throw Error('Expected visible sections and operation variables')
    {
      const clientSource = { indexedDB: 'browser-client', incremental: { checkpointInterval: 2 } }
      const client = await EmbeddedClient.open(clientSource)
      const committed = client.watch()
      await client.transaction(async (tx) => {
        await tx.db('sales').collection('orders').insertOne({ _id: 1 })
        await tx.bulkWrite([{ name: 'insertOne', namespace: 'audit.log', document: { _id: 2 } }])
        if (await committed.tryNext()) throw Error('Expected private writes')
      })
      const order = await committed.tryNext(),
        audit = await committed.tryNext()
      if (
        order.ns.db !== 'sales' ||
        audit.ns.db !== 'audit' ||
        order.clusterTime.compare(audit.clusterTime) !== 0 ||
        order.lsid.id.toHexString() !== audit.lsid.id.toHexString()
      )
        throw Error('Expected one transaction across databases')
      await client.close()
      checkpoint = [order._id, audit._id]
      const sortDb = MongoDB.memory({ aggregationLimits: { sortBytes: 0 } })
      const sortItems = sortDb.collection('sortItems')
      await sortItems.insertMany([
        { _id: 1, k: 2 },
        { _id: 2, k: 1 },
      ])
      const orderByK = () => sortItems.find().sort({ k: 1 })
      if ((await orderByK().limit(1).next())._id !== 2) throw Error('Expected a one-row page')
      const code = await orderByK()
        .toArray()
        .then(
          () => 0,
          (err) => err.code,
        )
      if (code !== 292) throw Error('Expected a sort budget error')
      await sortDb.close()
      const scratch = MongoDB.memory()
      const entries = scratch.collection('chunks')
      const parts = Array(9).fill('$fullDocument.chunk')
      const steps = [{ $project: { a: parts, b: parts } }, { $changeStreamSplitLargeEvent: {} }]
      const feed = entries.aggregate([{ $changeStream: {} }, ...steps])
      if (await feed.tryNext()) throw Error('Expected a fresh change stream')
      await entries.insertOne({ _id: 1, chunk: 'x'.repeat(1024 * 1024) })
      const first = await feed.tryNext()
      await feed.close()
      const rest = entries.watch(steps, { resumeAfter: first._id })
      const last = await rest.tryNext()
      if (
        first.splitEvent.fragment !== 1 ||
        last.splitEvent.fragment !== 2 ||
        last.splitEvent.of !== 2 ||
        last.b[8].length !== 1024 * 1024 ||
        (await rest.tryNext())
      )
        throw Error('Expected exactly two resumable fragments')
      await rest.close()
      const raw = entries.watch([], { showRawUpdateDescription: true })
      await entries.updateOne({}, { $set: { 'nested.value': 3 } })
      const change = await raw.tryNext()
      if (
        change.rawUpdateDescription?.diff.i.nested.value !== 3 ||
        change.updateDescription !== undefined
      )
        throw Error('Expected a raw nested update')
      await raw.close()
      await scratch.close()
    }
    const articles = db.collection('searchArticles')
    await articles.insertMany([
      { _id: 1, title: 'Cafés à Paris' },
      { _id: 2, body: 'Café' },
      { _id: 3, title: 'Bibliothèque' },
    ])
    await articles.createIndex(
      { title: 'text', body: 'text' },
      { weights: { title: 4 }, default_language: 'french' },
    )
    const hits = await articles
      .find({ $text: { $search: 'café' } })
      .sort({ rank: { $meta: 'textScore' }, _id: 1 })
      .project({ _id: 1, rank: { $meta: 'textScore' } })
      .toArray()
    if (hits.length !== 2 || hits[0]._id !== 1 || !(hits[0].rank > hits[1].rank))
      throw Error('Expected French text search ranked by field weight')
    const places = db.collection('geoPlaces')
    await places.insertMany([
      { _id: 1, p: [1, 0] },
      { _id: 2, p: [30, 0] },
    ])
    await places.createIndex({ p: '2dsphere' })
    const nearby = await places
      .aggregate([
        { $geoNear: { near: { type: 'Point', coordinates: [0, 0] }, distanceField: 'meters' } },
        { $limit: 1 },
      ])
      .next()
    if (
      nearby?._id !== 1 ||
      !(Math.abs(nearby.meters - 111318.84502145) < 1e-5) ||
      (await places.countDocuments({ p: { $geoWithin: { $centerSphere: [[0, 0], 0.05] } } })) !== 1
    )
      throw Error('Expected a spherical distance and one nearby place')
    const sizes = await db
      .aggregate([
        { $documents: [{ s: '🍵É' }] },
        { $project: { bson: { $bsonSize: '$$ROOT' }, text: { $binarySize: '$s' } } },
      ])
      .next()
    if (sizes.bson !== 19 || sizes.text !== 6) throw Error('Expected UTF-8 byte counts')
    const amounts = await users
      .aggregate([
        {
          $project: {
            binary: { $round: [2.675, 2] },
            decimal: { $round: [{ $toDecimal: '2.675' }, 2] },
            exact: { $pow: [2, 62] },
            root: { $sqrt: { $toDecimal: '2' } },
            baseTwo: { $log: [{ $toDecimal: '8' }, 2] },
          },
        },
      ])
      .next()
    if (
      amounts.binary !== 2.67 ||
      String(amounts.decimal) !== '2.68' ||
      amounts.exact.toBigInt() !== 4611686018427387904n ||
      String(amounts.root) !== '1.414213562373095048801688724209698' ||
      String(amounts.baseTwo) !== '3'
    )
      throw Error('Expected BSON numeric precision')
    const words = await users
      .aggregate([
        {
          $project: {
            part: { $substrBytes: ['a🚀É', 1, 4] },
            size: { $strLenCP: 'a🚀É' },
            upper: { $toUpper: 'ßa' },
            hits: { $regexFindAll: { input: '🚀Ab aba', regex: '(?i)(a)b(a)?' } },
            clean: { $trim: { input: '🛒sale🛒', chars: '🛒' } },
          },
        },
      ])
      .next()
    if (
      words.part !== '🚀' ||
      words.clean !== 'sale' ||
      words.size !== 3 ||
      words.upper !== 'ßA' ||
      words.hits.length !== 2 ||
      words.hits[0].idx !== 1 ||
      words.hits[0].captures[1] !== null ||
      words.hits[1].idx !== 4
    )
      throw Error('Expected Unicode offsets and captures')
    const flags = await users
      .aggregate([
        { $match: { flags: { $bitsAllSet: [0, 1, 63, 64] } } },
        { $project: { low: { $bitAnd: ['$flags', 7] } } },
      ])
      .next()
    if (flags?.low.toBigInt() !== 3n) throw Error('Expected persisted signed flags')
    const index = { name: 'name_1', unique: true }
    await db.modifyCollection('people', { index, dryRun: true })
    if (!(await db.modifyCollection('people', { index })).unique_new)
      throw Error('Expected a converted index')
    const stream = users.watch([], { resumeAfter: JSON.parse(localStorage.getItem('resume')) })
    const event = await stream.tryNext()
    const row = await users.findOne({ name: 'ADA' })
    const calendar = await users
      .aggregate([
        {
          $project: {
            token: {
              $convert: {
                input: { $convert: { input: '_v8', to: 'binData', format: 'base64url' } },
                to: 'string',
                format: 'hex',
              },
            },
            decimal: { $toString: { $toDecimal: 2.55 } },
            formatted: {
              $dateToString: {
                date: '$created',
                timezone: 'America/New_York',
                format: '%Y-%m-%d %H:%M:%S.%L %z',
              },
            },
          },
        },
      ])
      .next()
    if (calendar.token !== 'FEFF' || calendar.decimal !== '2.55000000000000')
      throw Error('Expected binary and decimal conversions')
    if (calendar.formatted !== '1969-12-31 19:00:00.001 -0500')
      throw Error('Expected named timezone formatting')
    const linked = await users
      .aggregate([
        {
          $lookup: {
            as: 'teams',
            let: { owner: '$name' },
            pipeline: [{ $documents: [{ name: 'ADA', owner: '$$owner' }] }],
            localField: 'name',
            foreignField: 'name',
          },
        },
        { $unwind: { path: '$teams', includeArrayIndex: 'i' } },
      ])
      .next()
    if (linked?.teams.owner !== 'Ada' || linked.i.toBigInt() !== 0n)
      throw Error('Expected a collated join on a stored name')
    const graph = await users
      .aggregate([
        {
          $graphLookup: {
            from: 'people',
            startWith: 'ADA',
            connectFromField: 'name',
            connectToField: 'name',
            as: 'hit',
            depthField: 'depth',
          },
        },
        { $project: { ordered: { $sortArray: { input: '$hit', sortBy: { depth: 1 } } } } },
      ])
      .next()
    if (
      graph.ordered.length !== 1 ||
      graph.ordered[0].name !== 'Ada' ||
      Number(graph.ordered[0].depth) !== 0
    )
      throw Error('Expected case-insensitive self join')
    const grouped = await users
      .aggregate([
        {
          $project: {
            pairs: {
              $zip: {
                inputs: [{ $setUnion: [['$name'], ['ADA']] }, [1, 2]],
                useLongestLength: true,
              },
            },
          },
        },
      ])
      .next()
    if (
      JSON.stringify(grouped.pairs) !==
      JSON.stringify([
        ['Ada', 1],
        [null, 2],
      ])
    )
      throw Error('Expected case-insensitive tags and zip padding')
    const series = await users
      .aggregate([
        {
          $densify: {
            field: 'created',
            range: { bounds: [new Date(0), new Date(4)], step: 1, unit: 'millisecond' },
          },
        },
        { $sort: { created: 1 } },
      ])
      .toArray()
    if (series.length !== 4 || series[1].name !== 'Ada' || series[3].created.valueOf() !== 3)
      throw Error('Expected missing date rows')
    const bucket = await users
      .aggregate([
        {
          $bucket: {
            groupBy: '$created',
            boundaries: [new Date(0), new Date(5)],
            output: { earliest: { $top: { sortBy: { created: 1 }, output: '$name' } } },
          },
        },
      ])
      .next()
    if (bucket.earliest !== 'Ada') throw Error('Expected top result in date bucket')
    const window = await users
      .aggregate([
        {
          $setWindowFields: {
            sortBy: { created: 1 },
            output: { n: { $count: {}, window: { range: [-1, 1], unit: 'week' } } },
          },
        },
      ])
      .next()
    if (window.n !== 1) throw Error('Expected a date range count')
    const plan = await users.find({ name: 'ada' }).explain()
    await db.close()
    return {
      result: [
        row._id.toHexString(),
        +row.created,
        plan.stage,
        event.fullDocument._id.toHexString(),
      ],
      checkpoint,
    }
  })
  assert.deepEqual(result, [id, 1, 'IXSCAN', id])
  await page.reload()
  await page.evaluate(async ([order, audit]) => {
    const { EmbeddedClient } = await import('/db.js')
    const restoredClient = await EmbeddedClient.open({ indexedDB: 'browser-client' })
    const tail = restoredClient.watch([], { resumeAfter: order })
    const replayed = await tail.tryNext()
    if (
      replayed?._id._data !== audit._data ||
      (await restoredClient.db('sales').collection('orders').findOne())?._id !== 1 ||
      (await restoredClient.db('audit').collection('log').findOne())?._id !== 2
    )
      throw Error('Expected both databases and the saved change stream after reopening')
    const databases = await restoredClient.listDatabases({ filter: { name: /^(audit|sales)$/ } })
    const listed = await restoredClient
      .db('sales')
      .listCollections({ 'info.uuid': { $exists: true } })
      .next()
    if (
      databases.databases.map((item) => item.name).join(',') !== 'audit,sales' ||
      !(Number(databases.totalSize) > 0) ||
      listed?.idIndex?.name !== '_id_'
    )
      throw Error('Expected saved database and collection metadata')
    const movedOrders = await restoredClient.renameCollection('sales.orders', 'audit.orders')
    const movedInfo = await restoredClient.db('audit').listCollections({ name: 'orders' }).next()
    if (
      (await movedOrders.findOne())?._id !== 1 ||
      (await restoredClient.db('sales').listCollections().next()) !== null ||
      movedInfo.info.uuid.toHexString() === listed.info.uuid.toHexString()
    )
      throw Error('Expected a new destination identity for the moved orders')
    await restoredClient.close()
    const checkpointed = await EmbeddedClient.open({ indexedDB: 'browser-client' })
    const saved = checkpointed.db('audit').collection('orders')
    if ((await saved.findOne())._id !== 1) throw Error('Expected restored incremental changes')
    await saved.insertOne({ _id: 2 })
    await checkpointed.close()
    const final = await EmbeddedClient.open({ indexedDB: 'browser-client' })
    if ((await final.db('audit').collection('orders').countDocuments()) !== 2)
      throw Error('Expected a checkpoint with two orders')
    await final.close()
  }, checkpoint)
  console.log(
    'Browser',
    browser.version(),
    'IndexedDB reload, transaction, BSON conversions, unique indexes, schema validation, numeric expressions, strings, bitwise operations, arrays, pipeline updates, joins, graph, bucket, date, densify and window aggregation, TTL and change stream passed',
  )
} finally {
  await browser?.close()
  server.close()
}
