import assert from 'node:assert/strict'
import { mkdtemp, rm, mkdir, writeFile, utimes, readdir } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { MongoDB, Long, EmbeddedClient } from '../dist/index.js'
const dir = await mkdtemp(join(tmpdir(), 'mdbts-runtime-'))
try {
  const sortDb = MongoDB.memory({ aggregationLimits: { sortBytes: 0 } })
  const sortItems = sortDb.collection('sortItems')
  await sortItems.insertMany([
    { _id: 1, k: 2 },
    { _id: 2, k: 1 },
  ])
  const orderByK = () => sortItems.find().sort({ k: 1 })
  if ((await orderByK().limit(1).next())._id !== 2) throw Error('Expected a one-row page')
  assert.deepEqual(
    (await orderByK().toArray()).map((r) => r._id),
    [2, 1],
  )
  assert.equal((await orderByK().explain('executionStats')).sortStats.usedDisk, true)
  await sortDb.close()
  const path = join(dir, 'database')
  const db = await MongoDB.open(path)
  const token = db.watch().resumeToken
  await db.transaction(async (tx) => {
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
    const orders = await tx.createCollection('orders', {
      collation: { locale: 'en', strength: 2, numericOrdering: true },
    })
    await orders.createIndex({ 'lines.sku': 1, 'lines.qty': -1 }, { name: 'line' })
    await orders.insertMany([
      {
        _id: 1,
        lines: [
          { sku: 'item2', qty: 1 },
          { sku: 'item10', qty: 3 },
        ],
      },
      { _id: 2, lines: [{ sku: 'ITEM2', qty: 4 }] },
    ])
    await orders.updateOne({ _id: 2 }, { $bit: { flags: { or: Long.MIN_VALUE, xor: 3 } } })
    const codes = tx.collection('codes')
    await codes.insertMany([
      { _id: 'first', code: 42 },
      { _id: 'second', code: 42 },
    ])
    await codes.createIndex({ code: 1 }, { prepareUnique: true })
    const cache = tx.collection('cache')
    await cache.createIndex({ at: -1 }, { expireAfterSeconds: 5 })
    await cache.insertMany([{ at: new Date(0) }, { at: new Date(1) }])
    const c = tx.collection('docs')
    await c.insertMany([{ a: 1 }, { a: 2 }])
    await c.createIndex({ a: 1 }, { unique: true })
    await c.updateOne({ a: 2 }, { $inc: { a: 1 } })
  })
  const usage = await db.stats({ scale: 8, freeStorage: true })
  assert.ok(usage.objects.toNumber() >= 6)
  assert.ok(usage.dataSize > 0)
  assert.ok(usage.fsUsedSize >= 0 && usage.fsUsedSize <= usage.fsTotalSize)
  assert.equal(usage.totalFreeStorageSize, 0)
  const ticks = await db.createCollection('ticks', {
    timeseries: { timeField: 'at', metaField: 'sensor' },
  })
  await ticks.insertMany([
    { _id: 1, at: new Date(1), sensor: 'x' },
    { _id: 1, at: new Date(2), sensor: 'x' },
  ])
  const uploadId = await db
    .gridFSBucket({ chunkSizeBytes: 3 })
    .uploadFromStream('sample', new TextEncoder().encode('content'))
  const timeline = await db.createCollection('timeline', {
    clusteredIndex: { key: { _id: 1 }, unique: true, name: 'pk' },
  })
  await timeline.insertMany([{ _id: 3 }, { _id: 1 }, { _id: 2 }])
  const beforeClose = await db.dbHash()
  await db.close()
  const abandoned = join(
    path + '.lock',
    'active',
    'writer-' + process.pid + '-' + crypto.randomUUID(),
  )
  await mkdir(join(path + '.lock', 'active'), { recursive: true })
  await writeFile(abandoned, 'interrupted')
  await utimes(abandoned, new Date(0), new Date(0))
  const reader = await MongoDB.open({ path, ttlMonitorIntervalMS: 0 })
  const storedFile = reader.gridFSBucket().openDownloadStream(uploadId, { start: 1, end: 6 })
  assert.equal(await new Response(storedFile).text(), 'onten')
  const byId = reader.collection('timeline')
  assert.deepEqual(
    (
      await byId
        .find({ _id: { $gt: 1 } })
        .hint('pk')
        .toArray()
    ).map((d) => d._id),
    [2, 3],
  )
  const restoredHash = await reader.dbHash()
  assert.equal(restoredHash.md5, beforeClose.md5)
  assert.deepEqual(restoredHash.uuids, beforeClose.uuids)
  assert.deepEqual(await reader.runTTLPass(new Date(5000)), { deletedCount: 1 })
  assert.equal((await reader.collection('cache').findOne()).at.valueOf(), 1)
  const codes = reader.collection('codes')
  const index = { name: 'code_1', unique: true }
  await assert.rejects(reader.modifyCollection('codes', { index, dryRun: true }), (e) => {
    assert.equal(e.code, 359)
    assert.deepEqual(e.violations, [{ ids: ['first', 'second'] }])
    return true
  })
  await codes.updateOne({ _id: 'second' }, { $set: { code: 99 } })
  assert.equal((await reader.modifyCollection('codes', { index })).unique_new, true)
  await assert.rejects(codes.insertOne({ code: 42 }), { code: 11000 })
  const orders = reader.collection('orders')
  const validated = reader.collection('validated')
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
  await reader.aggregate([{ $documents: [{ _id: 1, n: 3 }] }, { $out: 'totals' }]).toArray()
  await reader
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
  if ((await reader.collection('totals').findOne()).n !== 7) throw Error('Expected merged total')
  if (
    (await reader.collection('system.buckets.ticks').findOne()).control.count !== 2 ||
    (await reader.collection('ticks').countDocuments({ _id: 1 })) !== 2
  )
    throw Error('Expected two measurements in one time-series bucket')
  const compressed = reader.collection('system.buckets.ticks')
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
  const recent = await reader.createCollection('recent', { capped: true, size: 1024, max: 2 })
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
  const ranked = reader.collection('ranked')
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
  const attributes = reader.collection('attributes')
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
    Number((await reader.stats()).objects) < 3
  )
    throw Error('Expected index usage, collection sizes and database counts')
  const visibleSections = await reader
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
    const clientSource = join(dir, 'client.db')
    const client = await EmbeddedClient.open({
      path: clientSource,
      incremental: { checkpointInterval: 2 },
    })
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
    const restoredClient = await EmbeddedClient.open(clientSource)
    const tail = restoredClient.watch([], { resumeAfter: order._id })
    const replayed = await tail.tryNext()
    if (
      replayed?._id._data !== audit._id._data ||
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
    const checkpointed = await EmbeddedClient.open(clientSource)
    const saved = checkpointed.db('audit').collection('orders')
    assert.equal((await saved.findOne())._id, 1)
    await saved.insertOne({ _id: 2 })
    await checkpointed.close()
    assert.equal((await readdir(clientSource + '.parts')).length, 1)
    const final = await EmbeddedClient.open(clientSource)
    assert.equal(await final.db('audit').collection('orders').countDocuments(), 2)
    await final.close()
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
  const articles = reader.collection('searchArticles')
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
  const places = reader.collection('geoPlaces')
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
  const sizes = await reader
    .aggregate([
      { $documents: [{ s: '🍵É' }] },
      { $project: { bson: { $bsonSize: '$$ROOT' }, text: { $binarySize: '$s' } } },
    ])
    .next()
  if (sizes.bson !== 19 || sizes.text !== 6) throw Error('Expected UTF-8 byte counts')
  const amounts = await orders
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
  const words = await orders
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
  const flags = await orders
    .aggregate([
      { $match: { flags: { $bitsAllSet: [0, 1, 63, 64] } } },
      { $project: { low: { $bitAnd: ['$flags', 7] } } },
    ])
    .next()
  assert.equal(flags.low.toBigInt(), 3n)
  const eqPlan = await orders
    .aggregate([
      { $lookup: { from: 'orders', as: 'hits', localField: '_id', foreignField: '_id' } },
    ])
    .explain('executionStats')
  if (
    eqPlan.strategy !== 'IndexedLoopJoin' ||
    eqPlan.totalKeysExamined !== 2 ||
    eqPlan.totalDocsExamined !== 4
  )
    throw Error('Expected indexed equality probes')
  const indexedView = await reader.createCollection('indexedView', {
    viewOn: 'docs',
    pipeline: [{ $match: { a: 1 } }],
  })
  const viewRead = await indexedView.find().explain('executionStats')
  if (
    viewRead.nReturned !== 1 ||
    viewRead.totalKeysExamined !== 1 ||
    viewRead.view?.source !== 'docs'
  )
    throw Error('Expected indexed view input')
  const explicitSession = reader.startSession()
  reader.refreshSessions([explicitSession.id])
  const activeSessions = await explicitSession
    .aggregate([{ $listLocalSessions: {} }, { $match: { '_id.id': explicitSession.id.id } }])
    .toArray()
  if (activeSessions.length !== 1 || activeSessions[0]._id.uid.length() !== 32)
    throw Error('Expected a logical session')
  reader.endSessions([explicitSession.id])
  await reader.refreshLogicalSessionCache()
  const cachedCollection = reader.collection('cache')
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
  const rule = await reader.setQuerySettings(
    { find: 'cache', filter: { p: 1, q: 1 }, $db: reader.databaseName },
    { indexHints: { ns: { db: reader.databaseName, coll: 'cache' }, allowedIndexes: ['q_1'] } },
  )
  const policyPlan = await cachedCollection.find({ p: 2, q: 2 }).explain('executionStats')
  if (
    policyPlan.indexName !== 'q_1' ||
    policyPlan.queryShapeHash !== rule.queryShapeHash ||
    (await reader.querySettings({ showDebugQueryShape: true }).next())?.debugQueryShape?.command !==
      'find'
  )
    throw Error('Expected a query setting to select q_1')
  await reader.removeQuerySettings(rule.queryShapeHash)
  const watchedCache = cachedCollection.watch()
  const interrupted = watchedCache.next().then(
    () => 0,
    (e) => e.code,
  )
  const waitingOps = (await reader.currentOp({ ns: reader.databaseName + '.cache' })).inprog
  if (waitingOps.length !== 1 || !waitingOps[0].opid)
    throw Error('Expected one active change stream')
  await reader.killOp(waitingOps[0].opid)
  if ((await interrupted) !== 11601 || !watchedCache.closed)
    throw Error('Expected the interrupted stream to close')
  const operationsAfter = await reader.currentOperations().toArray()
  if (operationsAfter.some((r) => r.opid === waitingOps[0].opid))
    throw Error('Expected interrupted operation cleanup')
  const snapshotSource = reader.collection('history')
  await snapshotSource.insertOne({ _id: 1 })
  const snapshotSession = reader.startSession({ snapshot: true })
  const historical = snapshotSession.collection('history')
  if ((await historical.countDocuments()) !== 1)
    throw Error('Expected one document at snapshot start')
  const readTime = snapshotSession.snapshotTime
  await snapshotSource.insertOne({ _id: 2 })
  if (
    !readTime ||
    reader.operationTime.compare(readTime) <= 0 ||
    (await historical.countDocuments()) !== 1 ||
    (await snapshotSource.countDocuments()) !== 2
  )
    throw Error('Expected an isolated snapshot')
  await snapshotSession.endSession()
  const asOf = { readConcern: { level: 'snapshot', atClusterTime: readTime } }
  if ((await snapshotSource.countDocuments({}, asOf)) !== 1) throw Error('Expected historical data')
  const samples = reader.collection('samples')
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
  const foreignPlan = await reader
    .collection('docs')
    .aggregate([
      { $lookup: { from: 'indexedView', as: 'hits', localField: 'a', foreignField: 'a' } },
    ])
    .explain('executionStats')
  if (
    !foreignPlan.lookupStats?.[0].indexesUsed.length ||
    foreignPlan.lookupStats[0].collectionScans !== 0
  )
    throw Error('Expected indexed view join')
  const recursivePlan = await reader
    .collection('docs')
    .aggregate([
      {
        $graphLookup: {
          from: 'indexedView',
          as: 'hits',
          startWith: '$a',
          connectToField: 'a',
          connectFromField: 'a',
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
  const unionPlan = await orders
    .aggregate([{ $unionWith: 'orders' }, { $match: { _id: 1 } }])
    .explain('executionStats')
  if (unionPlan.nReturned !== 2 || unionPlan.unionStats?.stages[0].plan?.totalKeysExamined !== 1)
    throw Error('Expected an indexed union branch')
  const graphRead = await orders
    .aggregate([
      {
        $graphLookup: {
          from: 'orders',
          as: 'hits',
          startWith: '$_id',
          connectToField: '_id',
          connectFromField: '_id',
        },
      },
    ])
    .explain('executionStats')
  const reads = graphRead.graphStats?.[0]
  if (
    reads?.searches !== 2 ||
    reads.cacheHits !== 2 ||
    reads.totalDocsExamined !== 2 ||
    reads.collectionScans !== 0
  )
    throw Error('Expected indexed graph traversal and cached cycles')
  const rangeJoin = await orders
    .aggregate([
      {
        $lookup: {
          from: 'orders',
          as: 'neighbors',
          let: { cut: '$_id' },
          pipeline: [{ $match: { $expr: { $gte: ['$_id', '$$cut'] } } }, { $limit: 1 }],
        },
      },
    ])
    .explain('executionStats')
  if (
    rangeJoin.lookupStats?.[0].totalKeysExamined !== 2 ||
    rangeJoin.lookupStats[0].collectionScans !== 0
  )
    throw Error('Expected an indexed correlated range')
  const changePlan = await orders.explainUpdate({ _id: 1 }, { $set: { preview: true } })
  const removalPlan = await orders.explainDelete({ _id: 1 }, { multi: true })
  if (
    changePlan.nWouldModify !== 1 ||
    removalPlan.nWouldDelete !== 1 ||
    (await orders.findOne({ preview: true }))
  )
    throw Error('Expected read-only write plans')
  const edit = await orders.findOneAndUpdate(
    { _id: 1 },
    [{ $set: { 'lines.owner': '$_id', audit: { status: 'ready' } } }, { $unset: 'audit.status' }],
    { returnDocument: 'after', includeResultMetadata: true },
  )
  if (edit.lastErrorObject.n !== 1 || !edit.lastErrorObject.updatedExisting)
    throw Error('Expected a matched pipeline update')
  const updated = edit.value
  assert.deepEqual(
    updated.lines.map((x) => x.owner),
    [1, 1],
  )
  assert.deepEqual(updated.audit, {})
  const pairs = await orders
    .aggregate([
      { $match: { _id: 1 } },
      {
        $project: {
          rows: { $zip: { inputs: [{ $setUnion: ['$lines.sku', ['ITEM2']] }, '$lines.qty'] } },
        },
      },
    ])
    .next()
  assert.deepEqual(pairs.rows, [
    ['item2', 1],
    ['item10', 3],
  ])
  const joined = await orders
    .aggregate([
      { $match: { _id: 1 } },
      {
        $lookup: {
          from: 'orders',
          localField: 'lines.sku',
          foreignField: 'lines.sku',
          let: { id: '$_id' },
          pipeline: [{ $match: { $expr: { $ne: ['$_id', '$$id'] } } }],
          as: 'related',
        },
      },
      { $unwind: { path: '$related', includeArrayIndex: 'position' } },
    ])
    .next()
  assert.equal(joined.related._id, 2)
  assert.equal(joined.position.toBigInt(), 0n)
  const filter = { lines: { $elemMatch: { sku: 'Item2', qty: { $gte: 3 } } } }
  assert.deepEqual(
    (await orders.find(filter).toArray()).map((x) => x._id),
    [2],
  )
  assert.equal((await orders.find(filter).explain('executionStats')).totalKeysExamined, 1)
  assert.equal((await orders.validate()).keysPerIndex.line, 3)
  assert.deepEqual(
    (await orders.find({ 'lines.sku': { $gt: 'item2' } }).toArray()).map((x) => x._id),
    [1],
  )
  const c = reader.collection('docs')
  const series = await c
    .aggregate([
      { $densify: { field: 'a', range: { bounds: 'full', step: 1 } } },
      { $sort: { a: 1 } },
    ])
    .toArray()
  assert.deepEqual(
    series.map((row) => row.a),
    [1, 2, 3],
  )
  assert.deepEqual(series[1], { a: 2 })
  const linked = await c
    .aggregate([
      { $limit: 1 },
      {
        $graphLookup: {
          from: 'docs',
          startWith: [3, 1],
          connectFromField: 'a',
          connectToField: 'a',
          as: 'hit',
        },
      },
      { $project: { ordered: { $sortArray: { input: '$hit.a', sortBy: 1 } } } },
    ])
    .next()
  assert.deepEqual(linked.ordered, [1, 3])
  const changes = c.watch([], { resumeAfter: token })
  assert.equal((await changes.tryNext()).fullDocument.a, 1)
  assert.equal((await changes.tryNext()).fullDocument.a, 2)
  assert.equal((await changes.tryNext()).updateDescription.updatedFields.a, 3)
  assert.equal(await changes.tryNext(), null)
  assert.deepEqual(
    await c.aggregate([{ $group: { _id: null, total: { $sum: '$a' } } }]).toArray(),
    [{ _id: null, total: 4 }],
  )
  const dates = await c
    .aggregate([
      {
        $project: {
          local: {
            $dateFromString: { dateString: '2024-11-03T01:30', timezone: 'America/New_York' },
          },
          token: {
            $convert: {
              input: { $convert: { input: 'FEFF', to: 5, format: 'hex' } },
              to: 'string',
              format: 'base64url',
            },
          },
          exact: { $toString: { $toLong: { $toDate: { $toLong: '-9223372036854775808' } } } },
          offset: { $dateToString: { date: new Date(0), timezone: 'Asia/Kolkata', format: '%z' } },
          leap: {
            $dateAdd: { startDate: new Date('2024-01-31T00:00Z'), unit: 'month', amount: 1 },
          },
        },
      },
    ])
    .next()
  assert.equal(dates.token, '_v8')
  assert.equal(dates.exact, '-9223372036854775808')
  assert.equal(dates.local.toISOString(), '2024-11-03T06:30:00.000Z')
  assert.equal(dates.offset, '+0530')
  assert.equal(dates.leap.toISOString(), '2024-02-29T00:00:00.000Z')
  const buckets = await c
    .aggregate([
      {
        $bucketAuto: {
          groupBy: '$a',
          buckets: 2,
          granularity: 'POWERSOF2',
          output: { max: { $maxN: { input: '$a', n: 2 } } },
        },
      },
    ])
    .toArray()
  assert.deepEqual(
    buckets.map((row) => row.max),
    [[1], [3]],
  )
  const running = await c
    .aggregate([
      {
        $setWindowFields: {
          sortBy: { a: 1 },
          output: { total: { $sum: '$a', window: { documents: ['unbounded', 'current'] } } },
        },
      },
    ])
    .toArray()
  assert.deepEqual(
    running.map((row) => row.total),
    [1, 4],
  )
  assert.equal((await c.find({ a: 1 }).explain()).stage, 'IXSCAN')
  await reader.close()
  assert.deepEqual((await readdir(dir)).sort(), ['client.db', 'client.db.parts', 'database'])
  console.log(
    'File recovery, transaction, BSON conversions, unique indexes, schema validation, numeric expressions, strings, bitwise operations, arrays, pipeline updates, joins, graph, bucket, date, densify and window aggregation, TTL and change stream passed',
  )
} finally {
  await rm(dir, { recursive: true, force: true })
}
