import { spawn, execFileSync } from 'node:child_process'
import { mkdtemp, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { once } from 'node:events'
import { createInterface } from 'node:readline'
import assert from 'node:assert/strict'
import { MongoClient } from 'mongodb'
const folder = await mkdtemp(join(tmpdir(), 'mongodb-typescript-consumer-'))
try {
  const [{ filename, size, unpackedSize }] = JSON.parse(
    execFileSync('npm', ['pack', '--json', '--pack-destination', folder], { encoding: 'utf8' }),
  )
  await writeFile(join(folder, 'package.json'), JSON.stringify({ private: true, type: 'module' }))
  execFileSync(
    'npm',
    ['install', '--offline', '--ignore-scripts', '--no-fund', '--no-audit', join(folder, filename)],
    { cwd: folder },
  )
  const tree = JSON.parse(
    execFileSync('npm', ['ls', '--all', '--json'], { cwd: folder, encoding: 'utf8' }),
  )
  assert.equal(
    tree.dependencies['@lakehouse-typescript/mongodb-typescript'].dependencies,
    undefined,
  )
  execFileSync(
    process.execPath,
    [
      '--input-type=module',
      '-e',
      `
    import {MongoDB,EmbeddedClient} from '@lakehouse-typescript/mongodb-typescript'
    import {NodeGridFSBucket,startConfigMember,startShardMember,startShardedCluster} from '@lakehouse-typescript/mongodb-typescript/server'
    assert.equal(typeof startConfigMember,'function')
    assert.equal(typeof startShardMember,'function')
    assert.equal(typeof startShardedCluster,'function')
    import assert from 'node:assert/strict'
    const db=MongoDB.memory()
    await db.collection('foo').insertOne({x:1})
    assert.equal(await db.collection('foo').countDocuments(),1)
    assert.equal((await db.listClusterCatalog().next()).ns, 'test.foo')
    db.configureQueryStats({samplesPerSecond:-1})
    await db.collection('foo').find({x:1}).toArray()
    db.configureQueryStats({samplesPerSecond:0})
    const [activity]=await db.queryStats().toArray()
    assert.deepEqual(activity.key.queryShape.filter,{x:{$eq:'?number'}})
    assert.equal(Number(activity.metrics.docsReturned.sum),1)
    await db.collection('foo').createIndex({x:'hashed'})
    assert.equal((await db.collection('foo').explainCount({x:1})).indexName,'x_hashed')
    assert.equal(String((await db.collection('foo').aggregate([{$project:{k:{$toHashedIndexKey:'$x'}}}]).next()).k),'5902408780260971510')
    await db.collection('foo').createIndex({'$**':1},{wildcardProjection:{x:1},name:'allX'})
    assert.equal((await db.collection('foo').find({x:1}).hint('allX').explain('executionStats')).keyPattern['$_path'],1)
    assert.deepEqual(await db.collection('foo').find().hint('x_hashed').min({x:0}).returnKey().toArray().then(rows=>rows.map(d=>String(d.x))),['5902408780260971510'])
    const usage=await db.collection('foo').aggregate([{$indexStats:{}},{$match:{name:'x_hashed'}}]).next()
    assert.equal(Number(usage.accesses.ops),1)
    assert.equal((await db.collection('foo').aggregate([{$collStats:{count:{}}}]).next()).count,1)
    assert.equal(Number((await db.stats()).objects),1)
    const portable=db.gridFSBucket({chunkSizeBytes:4})
    const file=await portable.uploadFromStream('data',Buffer.from('hello world'))
    const streamed=new NodeGridFSBucket(db).openDownloadStream(file,{start:3,end:8})
    assert.equal(Buffer.concat(await streamed.toArray()).toString(),'lo wo')
    await portable.drop()
    const timeline=await db.createCollection('time_log',{clusteredIndex:{key:{_id:1},unique:true}})
    await timeline.insertMany([{_id:5},{_id:2}])
    if ((await timeline.findOne())._id!==2)throw Error('Clustered key order')
    await timeline.drop()
    const visibleSections = await db.aggregate([
      {$documents:[{sections:[{private:true},{label:'visible'}]}]},
      {$redact:{$cond:['$private','$$PRUNE','$$DESCEND']}},
      {$set:{clock:{$type:'$$CLUSTER_TIME'},roles:'$$USER_ROLES'}}
    ]).next()
    if (visibleSections.sections.length!==1 || visibleSections.sections[0].label!=='visible' ||
        visibleSections.clock!=='timestamp' || visibleSections.roles.length!==0)
      throw Error('Expected visible sections and operation variables')
    {
      const clientSource='./client.db'
      const client = await EmbeddedClient.open(clientSource)
      const committed=client.watch()
      await client.transaction(async tx=>{
        await tx.db('sales').collection('orders').insertOne({_id:1})
        await tx.bulkWrite([{name:'insertOne',namespace:'audit.log',document:{_id:2}}])
        if(await committed.tryNext())throw Error('Expected private writes')
      })
      const order=await committed.tryNext(), audit=await committed.tryNext()
      if(order.ns.db!=='sales'||audit.ns.db!=='audit'||order.clusterTime.compare(audit.clusterTime)!==0 ||
          order.lsid.id.toHexString()!==audit.lsid.id.toHexString())throw Error('Expected one transaction across databases')
      await client.close()
      const restoredClient=await EmbeddedClient.open(clientSource)
      const tail=restoredClient.watch([],{resumeAfter:order._id})
      const replayed=await tail.tryNext()
      if(replayed?._id._data!==audit._id._data ||
         (await restoredClient.db('sales').collection('orders').findOne())?._id!==1 ||
         (await restoredClient.db('audit').collection('log').findOne())?._id!==2)
       throw Error('Expected both databases and the saved change stream after reopening')
      const databases=await restoredClient.listDatabases({filter:{name:/^(audit|sales)$/}})
      const listed=await restoredClient.db('sales').listCollections({'info.uuid':{$exists:true}}).next()
      if(databases.databases.map(item=>item.name).join(',')!=='audit,sales' ||
         !(Number(databases.totalSize)>0)||listed?.idIndex?.name!=='_id_')
       throw Error('Expected saved database and collection metadata')
      const movedOrders=await restoredClient.renameCollection('sales.orders','audit.orders')
      const movedInfo=await restoredClient.db('audit').listCollections({name:'orders'}).next()
      if((await movedOrders.findOne())?._id!==1 || (await restoredClient.db('sales').listCollections().next())!==null ||
       movedInfo.info.uuid.toHexString()===listed.info.uuid.toHexString())
       throw Error('Expected a new destination identity for the moved orders')
      await restoredClient.close()
      const scratch = MongoDB.memory()
      const entries = scratch.collection('chunks')
      const parts = Array(9).fill('$fullDocument.chunk')
      const steps = [{$project:{a:parts,b:parts}},{$changeStreamSplitLargeEvent:{}}]
      const feed = entries.aggregate([{$changeStream:{}}, ...steps])
      if(await feed.tryNext()) throw Error('Expected a fresh change stream')
      await entries.insertOne({_id:1,chunk:'x'.repeat(1024*1024)})
      const first = await feed.tryNext()
      await feed.close()
      const rest = entries.watch(steps, {resumeAfter:first._id})
      const last = await rest.tryNext()
      if (first.splitEvent.fragment!==1 || last.splitEvent.fragment!==2 ||
          last.splitEvent.of!==2 || last.b[8].length!==1024*1024 || await rest.tryNext())
        throw Error('Expected exactly two resumable fragments')
      await rest.close()
      const raw = entries.watch([], {showRawUpdateDescription: true})
      await entries.updateOne({}, {$set:{'nested.value':3}})
      const change = await raw.tryNext()
      if (change.rawUpdateDescription?.diff.i.nested.value!==3 || change.updateDescription!==undefined)
        throw Error('Expected a raw nested update')
      await raw.close()
      await scratch.close()
    }
    const articles = db.collection('searchArticles')
    await articles.insertMany([{_id:1,title:'Cafés à Paris'},{_id:2,body:'Café'},{_id:3,title:'Bibliothèque'}])
    await articles.createIndex({title:'text',body:'text'},{weights:{title:4},default_language:'french'})
    const hits = await articles.find({$text:{$search:'café'}})
      .sort({rank:{$meta:'textScore'},_id:1}).project({_id:1,rank:{$meta:'textScore'}}).toArray()
    if (hits.length!==2||hits[0]._id!==1||!(hits[0].rank>hits[1].rank))
      throw Error('Expected French text search ranked by field weight')
    const places=db.collection('places')
    await places.createIndex({p:'2d'})
    await places.insertMany([{_id:1,p:[0,2]},{_id:2,p:[1,0]}])
    assert.equal((await places.find({p:{$near:[0,0]}}).next())._id,2)
    assert.equal(String((await db.collection('foo').find().showRecordId().next()).$recordId),'1')
    await db.close()
  `,
    ],
    { cwd: folder },
  )
  if (process.argv.includes('--network-shards'))
    execFileSync(
      process.execPath,
      ['scripts/shard-network.mjs', join(folder, 'node_modules/.bin/mongodb-typescript')],
      { stdio: 'inherit' },
    )
  let shardCheckpoint
  for (const restart of [false, true]) {
    const child = spawn(
      join(folder, 'node_modules/.bin/mongodb-ts'),
      [
        '--port',
        '0',
        '--network-message-compressors',
        'zstd',
        '--shard-directory',
        './shards',
        '--balancer-interval-ms',
        '10000',
        ...(restart ? [] : ['--shards', '2', '--replicas-per-shard', '3', '--config-servers', '3']),
      ],
      { cwd: folder, stdio: ['ignore', 'pipe', 'inherit'] },
    )
    const exited = once(child, 'exit')
    let client
    try {
      const [uri] = await Promise.race([
        once(createInterface({ input: child.stdout }), 'line'),
        exited.then(() => {
          throw Error('Router exited early')
        }),
      ])
      client = new MongoClient(uri, {
        serverSelectionTimeoutMS: 5000,
        compressors: ['zlib', 'zstd'],
      })
      const admin = client.db('admin')
      const handshake = await admin.command({ hello: 1 })
      assert.equal(handshake.msg, 'isdbgrid')
      assert.deepEqual(handshake.compression, ['zstd'])
      const items = client.db('shop').collection('items')
      if (!restart) {
        await admin.command({ shardCollection: 'shop.items', key: { x: 1 } })
        await admin.command({ split: 'shop.items', middle: { x: 0 } })
        await items.insertMany([
          { _id: 1, x: -1 },
          { _id: 2, x: 1 },
        ])
        const stream = items.watch([], { maxAwaitTimeMS: 25 })
        assert.equal(await stream.tryNext(), null)
        shardCheckpoint = stream.resumeToken
        assert.ok(shardCheckpoint)
        await stream.close()
        await admin.command({ moveChunk: 'shop.items', to: 'shard1', find: { x: 1 } })
      } else {
        const resumed = items.watch([], {
          resumeAfter: shardCheckpoint,
          fullDocument: 'updateLookup',
          maxAwaitTimeMS: 25,
        })
        const row = await resumed.tryNext()
        assert.equal(row.operationType, 'update')
        assert.deepEqual(row.documentKey, { x: 1, _id: 2 })
        assert.equal(row.fullDocument.hits, 1)
        assert.equal(await resumed.tryNext(), null)
        await resumed.close()
      }
      const inventory = await admin
        .aggregate([
          { $listClusterCatalog: { shards: true, tracked: true } },
          { $match: { ns: 'shop.items' } },
        ])
        .next()
      assert.deepEqual(inventory.shards.sort(), ['shard0', 'shard1'])
      assert.equal(inventory.tracked, true)
      assert.deepEqual(inventory.shardKey, { x: 1 })
      const dbUsage = await client.db('shop').command({ dbStats: 1, freeStorage: true })
      assert.equal(dbUsage.objects, 2)
      assert.equal(dbUsage.collections, 2)
      assert.equal(dbUsage.raw.shard0.objects, 1)
      assert.equal(dbUsage.raw.shard1.objects, 1)
      assert.ok(dbUsage.fsTotalSize > 0)
      const catalog = await admin.command({ listDatabases: 1, filter: { name: 'shop' } })
      assert.equal(catalog.totalSize, dbUsage.totalSize)
      assert.deepEqual(Object.keys(catalog.databases[0].shards).sort(), ['shard0', 'shard1'])
      const owners = await admin
        .aggregate([{ $shardedDataDistribution: {} }, { $match: { ns: 'shop.items' } }])
        .next()
      assert.deepEqual(
        owners.shards.map((s) => s.numOwnedDocuments),
        [1, 1],
      )
      const sizes = await items.aggregate([{ $collStats: { count: {} } }]).toArray()
      assert.deepEqual(sizes.map((s) => s.shard).sort(), ['shard0', 'shard1'])
      if (restart) {
        const { keyCharacteristics } = await admin.command({
          analyzeShardKey: 'shop.items',
          key: { x: 1 },
          readWriteDistribution: false,
        })
        assert.equal(keyCharacteristics.numDistinctValues, 2)
        assert.equal(keyCharacteristics.numDocsTotal, 2)
        const key = { x: 1, hits: 1 }
        await items.createIndex(key)
        await admin.command({ refineCollectionShardKey: 'shop.items', key })
        await admin.command({
          reshardCollection: 'shop.items',
          key: { _id: 1 },
          numInitialChunks: 1,
          shardDistribution: [{ shard: 'shard0' }],
        })
        assert.equal((await items.findOne({ _id: 2 })).hits, 1)
        await admin.command({ unshardCollection: 'shop.items', toShard: 'shard1' })
        await admin.command({ moveCollection: 'shop.items', toShard: 'shard0' })
        const moved = await admin
          .aggregate([
            { $listClusterCatalog: { tracked: true, shards: true } },
            { $match: { ns: 'shop.items' } },
          ])
          .next()
        assert.deepEqual(moved.shards, ['shard0'])
        assert.equal(moved.sharded, false)
        assert.equal(moved.tracked, true)
      }
      assert.equal(await items.countDocuments(), 2)
      await items.updateOne({ x: 1 }, { $inc: { hits: 1 } }, { writeConcern: { w: 3 } })
      assert.equal(
        (await items.findOne({ x: 1 }, { readPreference: 'secondary' })).hits,
        restart ? 2 : 1,
      )
    } finally {
      await client?.close()
      child.kill('SIGTERM')
      assert.equal((await exited)[0], 0)
    }
  }
  for (const mode of ['single', 'multi', 'process']) {
    const multi = mode !== 'single'
    const isolated = mode === 'process'
    let resumeAfter, savedBucket
    for (const restart of [false, true]) {
      const child = spawn(
        join(folder, 'node_modules/.bin/mongodb-ts'),
        [
          '--database',
          'demo',
          '--port',
          '0',
          '--network-message-compressors',
          restart ? 'zlib' : 'disabled',
          isolated ? '--replica-directory' : multi ? '--client-path' : '--path',
          isolated ? './members' : multi ? './multi.db' : './test.db',
          ...(multi
            ? restart || isolated
              ? ['--replica-set', 'sales-rs', '--members', '3']
              : ['--transactions']
            : []),
          ...(!restart
            ? isolated
              ? ['--incremental', '--checkpoint-interval', '4']
              : ['--incremental']
            : []),
          '--max-bson-depth',
          '48',
          '--pipeline-length-limit',
          '45',
          '--ttl-interval-ms',
          restart ? '10' : '0',
        ],
        { cwd: folder, stdio: ['ignore', 'pipe', 'inherit'] },
      )
      const exited = once(child, 'exit')
      let client
      try {
        const lines = createInterface({ input: child.stdout })
        const [uri] = await Promise.race([
          once(lines, 'line'),
          exited.then(() => {
            throw Error('Server exited before listening')
          }),
        ])
        client = new MongoClient(uri, {
          serverSelectionTimeoutMS: 3000,
          compressors: ['zstd', 'zlib'],
        })
        const handshake = await client.db('admin').command({ hello: 1 })
        assert.deepEqual(handshake.compression, restart ? ['zlib'] : undefined)
        const limits = await client
          .db('admin')
          .command({ getParameter: 1, internalPipelineLengthLimit: 1, maxBSONDepth: 1 })
        assert.equal(limits.internalPipelineLengthLimit, 45)
        assert.equal(limits.maxBSONDepth, 48)
        await assert.rejects(
          client
            .db()
            .collection('items')
            .aggregate(Array(46).fill({ $match: {} }))
            .toArray(),
          { code: 7749501 },
        )
        if (multi) {
          const sales = client.db().collection('sales')
          const log = client.db('audit').collection('log')
          const queue = client.db().collection('queue')
          const moved = client.db('audit').collection('moved')
          if (!restart) {
            await client.withSession((session) =>
              session.withTransaction(async () => {
                await sales.insertOne({ _id: 1 }, { session })
                await log.insertOne({ _id: 2 }, { session })
              }),
            )
            await queue.insertOne({ _id: 3 })
            await client.db('admin').command({ renameCollection: 'demo.queue', to: 'audit.moved' })
          }
          assert.equal(await queue.findOne(), null)
          assert.deepEqual(await moved.findOne(), { _id: 3 })
          assert.deepEqual(await sales.findOne(), { _id: 1 })
          assert.deepEqual(await log.findOne(), { _id: 2 })
          if (restart) {
            const hello = await client
              .db('admin')
              .command({ hello: 1 }, { readPreference: 'secondary' })
            assert.equal(hello.setName, 'sales-rs')
            assert.equal(hello.secondary, true)
            assert.equal(hello.hosts.length, 3)
            assert.deepEqual(await moved.findOne({}, { readPreference: 'secondary' }), { _id: 3 })
            await sales.insertOne({ _id: 4 }, { writeConcern: { w: 3, wtimeoutMS: 3000 } })
            assert.deepEqual(await sales.findOne({ _id: 4 }, { readPreference: 'secondary' }), {
              _id: 4,
            })
          }
        }
        const items = client.db().collection('items')
        const cache = client.db().collection('cache')
        const temperatures = client.db().collection('temperatures')
        if (!restart) {
          await client.db().createCollection('temperatures', {
            timeseries: { timeField: 'time', metaField: 'sensor' },
          })
          await temperatures.insertMany([
            { _id: 1, time: new Date(0), sensor: 'west' },
            { _id: 1, time: new Date(1), sensor: 'west' },
          ])
          await cache.createIndex({ expires: 1 }, { expireAfterSeconds: 0 })
          await cache.insertOne({ _id: 1, expires: new Date(0) })
          assert.equal(await cache.countDocuments(), 1)
          const watch = items.watch([], { maxAwaitTimeMS: 50 })
          assert.equal(await watch.tryNext(), null)
          resumeAfter = watch.resumeToken
          assert(resumeAfter?._data)
          await items.createIndex({ status: 1 })
          await client
            .db()
            .command({ collMod: 'items', index: { name: 'status_1', prepareUnique: true } })
          await items.insertOne({ _id: 1, status: 'saved' })
          await watch.close()
        } else {
          const resumed = items.watch([], { resumeAfter, maxAwaitTimeMS: 50 })
          const event = await resumed.tryNext()
          assert.deepEqual(event.ns, { db: 'demo', coll: 'items' })
          assert.deepEqual(event.fullDocument, { _id: 1, status: 'saved' })
          await resumed.close()
          const index = { name: 'status_1', unique: true }
          await client.db().command({ collMod: 'items', index, dryRun: true })
          assert.equal((await client.db().command({ collMod: 'items', index })).unique_new, true)
          await assert.rejects(items.insertOne({ _id: 2, status: 'saved' }), { code: 11000 })
          const timeout = Date.now() + 5000
          while (await cache.countDocuments()) {
            assert(Date.now() < timeout, 'Expected TTL monitor on CLI restart')
            await new Promise((resolve) => setTimeout(resolve, 20))
          }
          assert.equal(
            (await client.db('admin').command({ serverStatus: 1 })).metrics.ttl.deletedDocuments,
            1,
          )
        }
        assert.equal(await temperatures.countDocuments({ _id: 1 }), 2)
        const bucket = await client.db().collection('system.buckets.temperatures').findOne()
        assert.equal(bucket.control.count, 2)
        assert.equal(bucket.control.version, 2)
        assert.equal(bucket.data.time.sub_type, 7)
        const unpacked = await client
          .db()
          .collection('system.buckets.temperatures')
          .aggregate([
            {
              $_internalUnpackBucket: {
                timeField: 'time',
                metaField: 'sensor',
                bucketMaxSpanSeconds: 3600,
              },
            },
          ])
          .toArray()
        assert.deepEqual(
          unpacked.map((v) => +v.time),
          [0, 1],
        )
        if (!restart) savedBucket = bucket._id
        else assert.ok(bucket._id.equals(savedBucket))
        assert.deepEqual(await items.findOne({ _id: 1 }), { _id: 1, status: 'saved' })
      } finally {
        await client?.close()
        child.kill('SIGTERM')
        const [code] = await exited
        assert.equal(code, 0)
      }
    }
  }
  console.log(
    'Offline install, public import, replicated configuration and sharded CLI migration and stream resumption after restart, incremental single and multi-database CLI storage, replica set discovery, cross-database transactions and moves, unique conversion, time series, TTL and restart passed',
    {
      size,
      unpackedSize,
    },
  )
} finally {
  await rm(folder, { recursive: true, force: true })
}
