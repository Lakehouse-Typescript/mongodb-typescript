import { createRequire } from 'node:module'
import { resolve } from 'node:path'
import { build } from 'esbuild'
import assert from 'node:assert/strict'
const { Miniflare } = createRequire(resolve(process.env.WORKER_MODULES ?? '.', 'package.json'))(
  'miniflare',
)
const bundle = await build({
  stdin: {
    contents: `
import {MongoDB,Long,EmbeddedClient} from './dist/index.js'
export default {async fetch(){
  const db=await MongoDB.open()
  const checksum=db.collection('checksum')
  await checksum.insertOne({_id:1})
  if((await db.dbHash({collections:['checksum']})).md5!=='06c537c7a8d9f0484918dfa91da0ddf6')throw Error('Unexpected BSON checksum')
  await checksum.drop()
  const bucket=db.gridFSBucket({chunkSizeBytes:3})
  const stored=await bucket.uploadFromStream('worker',new TextEncoder().encode('sample'))
  if(await new Response(bucket.openDownloadStream(stored,{start:2})).text()!=='mple')throw Error('GridFS range')
  await bucket.drop()
    const timeline=await db.createCollection('time_log',{clusteredIndex:{key:{_id:1},unique:true}})
    await timeline.insertMany([{_id:5},{_id:2}])
    if ((await timeline.findOne())._id!==2)throw Error('Clustered key order')
    await timeline.drop()
  await db.createCollection('validated',{validator:{$jsonSchema:{required:['pair'],properties:{pair:{items:[{type:'string'},{bsonType:'int'}],additionalItems:false}},dependencies:{pair:['name']}}}})
  const c=await db.createCollection('docs',{collation:{locale:'en',strength:2}})
  const token=c.watch().resumeToken
  await c.insertMany([{price:2,lines:[{item:'A',qty:1},{item:'B',qty:2}]},{price:4,lines:[{item:'a',qty:3}]}])
  await c.createIndex({'lines.item':1,'lines.qty':-1})
  const line=await c.findOne({lines:{$elemMatch:{item:'A',qty:{$gte:2}}}})
  await c.createIndex({price:1},{prepareUnique:true})
  const converted=await db.modifyCollection('docs',{index:{name:'price_1',unique:true}})
  if(!converted.unique_new) throw Error('Expected unique conversion')
  const eqPlan=await c.aggregate([{$lookup:{from:'docs',as:'hits',localField:'price',foreignField:'price'}}]).explain('executionStats')
 if(eqPlan.strategy!=='IndexedLoopJoin'||eqPlan.totalKeysExamined!==2||eqPlan.totalDocsExamined!==4)throw Error('Expected indexed equality probes')
 const indexedView = await db.createCollection('indexedView',{viewOn:'docs',collation:{locale:"en",strength:2},pipeline:[{$match:{price:2}}]})
 const viewRead=await indexedView.find().explain('executionStats')
 if(viewRead.nReturned!==1 || viewRead.totalKeysExamined!==1 || viewRead.view?.source!=='docs')throw Error('Expected indexed view input')
 const explicitSession=db.startSession()
 db.refreshSessions([explicitSession.id])
 const activeSessions=await explicitSession.aggregate([{$listLocalSessions:{}},{$match:{'_id.id':explicitSession.id.id}}]).toArray()
 if(activeSessions.length!==1||activeSessions[0]._id.uid.length()!==32)throw Error('Expected a logical session')
 db.endSessions([explicitSession.id])
 await db.refreshLogicalSessionCache()
 const cachedCollection=db.collection('cache')
 await cachedCollection.insertMany(Array.from({length:60},(_,i)=>({_id:i,p:i%3,q:i%15})))
 await cachedCollection.createIndex({p:1})
 await cachedCollection.createIndex({q:1})
 for(const n of [1,2]) await cachedCollection.find({p:n,q:n}).toArray()
 const cachedEntry=await cachedCollection.planCacheStats().next()
 if(!cachedEntry?.isActive||cachedEntry.planCacheKey!=='623A1017'||cachedEntry.cachedPlan.inputStage.indexName!=='q_1') throw Error('Expected an active plan on q_1')
 await cachedCollection.planCacheSetFilter({query:{p:1,q:1},indexes:['p_1']})
 if((await cachedCollection.find({p:2,q:2}).explain()).indexName!=='p_1') throw Error('Expected the filter to select p_1')
 const rule=await db.setQuerySettings(
   {find:'cache',filter:{p:1,q:1},$db:db.databaseName},
   {indexHints:{ns:{db:db.databaseName,coll:'cache'},allowedIndexes:['q_1']}}
 )
 const policyPlan=await cachedCollection.find({p:2,q:2}).explain('executionStats')
 if(policyPlan.indexName!=='q_1'||policyPlan.queryShapeHash!==rule.queryShapeHash||
    (await db.querySettings({showDebugQueryShape:true}).next())?.debugQueryShape?.command!=='find')
   throw Error('Expected a query setting to select q_1')
 await db.removeQuerySettings(rule.queryShapeHash)
 const watchedCache=cachedCollection.watch()
 const interrupted=watchedCache.next().then(()=>0,e=>e.code)
 const waitingOps=(await db.currentOp({ns:db.databaseName+'.cache'})).inprog
 if(waitingOps.length!==1 || !waitingOps[0].opid) throw Error('Expected one active change stream')
 await db.killOp(waitingOps[0].opid)
 if(await interrupted!==11601 || !watchedCache.closed)throw Error('Expected the interrupted stream to close')
 const operationsAfter=await db.currentOperations().toArray()
 if(operationsAfter.some(r=>r.opid===waitingOps[0].opid))throw Error('Expected interrupted operation cleanup')
 const snapshotSource=db.collection('history')
 await snapshotSource.insertOne({_id:1})
 const snapshotSession=db.startSession({snapshot:true})
 const historical=snapshotSession.collection('history')
 if(await historical.countDocuments()!==1)throw Error('Expected one document at snapshot start')
 const readTime=snapshotSession.snapshotTime
 await snapshotSource.insertOne({_id:2})
 if(!readTime||db.operationTime.compare(readTime)<=0||await historical.countDocuments()!==1||await snapshotSource.countDocuments()!==2)throw Error('Expected an isolated snapshot')
 await snapshotSession.endSession()
 const asOf={readConcern:{level:'snapshot',atClusterTime:readTime}}
 if(await snapshotSource.countDocuments({},asOf)!==1)throw Error('Expected historical data')
 const samples=db.collection('samples')
 await samples.insertMany(Array.from({length:120},(_,i)=>({_id:i})))
 const draw=()=>samples.aggregate([{$sample:{size:6}}])
 const samplePlan=await draw().explain('executionStats')
 if(samplePlan.stage!=='MULTI_ITERATOR'||new Set((await draw().toArray()).map(row=>row._id)).size!==6)throw Error('Expected six distinct random records')
 const scored=await samples.aggregate([{$sample:{size:7}},{$project:{score:{$meta:'randVal'}}}]).toArray()
 if(scored.length!==7||!scored.every((r,i)=>Number(r.score)>=0&&Number(r.score)<=(i?Number(scored[i-1].score):1)))throw Error('Expected descending random scores')
 const foreignPlan=await c.aggregate([{$lookup:{from:'indexedView',as:'hits',localField:'price',foreignField:'price'}}]).explain('executionStats')
 if(!foreignPlan.lookupStats?.[0].indexesUsed.length || foreignPlan.lookupStats[0].collectionScans!==0)throw Error('Expected indexed view join')
 const recursivePlan=await c.aggregate([{$graphLookup:{from:'indexedView',as:'hits',startWith:'$price',connectToField:'price',connectFromField:'price',maxDepth:0}}]).explain('executionStats')
 if(!recursivePlan.graphStats?.[0].indexesUsed.length || recursivePlan.graphStats[0].collectionScans!==0)throw Error('Expected indexed view traversal')
 const unionPlan=await c.aggregate([{$unionWith:'docs'},{$match:{price:2}}]).explain('executionStats')
 if(unionPlan.nReturned!==2||unionPlan.unionStats?.stages[0].plan?.totalKeysExamined!==1)throw Error('Expected an indexed union branch')
 const graphRead=await c.aggregate([{$graphLookup:{from:'docs',as:'hits',startWith:'$price',connectToField:'price',connectFromField:'price'}}]).explain('executionStats')
 const reads=graphRead.graphStats?.[0]
 if(reads?.searches!==2||reads.cacheHits!==2||reads.totalDocsExamined!==2||reads.collectionScans!==0)throw Error('Expected indexed graph traversal and cached cycles')
 const rangeJoin=await c.aggregate([{$lookup:{from:'docs',as:'neighbors',let:{cut:'$price'},pipeline:[{$match:{$expr:{$gte:['$price','$$cut']}}},{$limit:1}]}}]).explain('executionStats')
  if(rangeJoin.lookupStats?.[0].totalKeysExamined!==2||rangeJoin.lookupStats[0].collectionScans!==0)throw Error('Expected an indexed correlated range')
  const changePlan=await c.explainUpdate({price:2},{$set:{preview:true}})
  const removalPlan=await c.explainDelete({price:2},{multi:true})
  if(changePlan.nWouldModify!==1 || removalPlan.nWouldDelete!==1 || await c.findOne({preview:true}))throw Error('Expected read-only write plans')
  const edit=await c.findOneAndUpdate({price:2},[{$set:{lines:{price:'$price'}}},{$set:{'lines.temp':1}},{$unset:'lines.temp'}],{returnDocument:'after',includeResultMetadata:true})
  if(edit.lastErrorObject.n!==1||!edit.lastErrorObject.updatedExisting)throw Error('Expected a matched pipeline update')
  const updated=edit.value
  if(updated.lines[1].price!==2||updated.lines[0].temp!==undefined||updated.lines[0].item!=='A')throw Error('Expected nested assignments')
  const result=await c.aggregate([{$group:{_id:null,total:{$sum:'$price'}}}]).toArray()
  const joined=await c.aggregate([{$match:{price:2}},{$lookup:{from:'docs',as:'out',localField:'lines.item',foreignField:'lines.item',let:{min:'$price'},pipeline:[{$match:{$expr:{$gt:['$price','$$min']}}}]}},{$unwind:{path:'$out',includeArrayIndex:'i'}}]).next()
  if(joined?.out.price!==4||joined.i.toBigInt()!==0n)throw Error('Expected a correlated join')
  const graph=await c.aggregate([{$graphLookup:{from:'docs',startWith:'B',connectToField:'lines.item',connectFromField:'lines.item',as:'hit',depthField:'d'}},{$project:{ordered:{$sortArray:{input:'$hit',sortBy:{d:1}}}}}]).next()
  if(graph.ordered.length!==2 || graph.ordered[1].price!==4 || Number(graph.ordered[1].d)!==1)throw Error('Expected nested graph links')
  await c.updateOne({price:2},{$bit:{flags:{or:Long.MIN_VALUE,xor:3}}})
  const validated=db.collection('validated')
  await validated.insertOne({name:'A',pair:['tea',2]})
  const validation=await validated.insertOne({pair:['tea','2']}).then(()=>null,e=>e)
  const problems=validation?.details?.errInfo?.details?.schemaRulesNotSatisfied
  if(validation?.code!==121||problems?.[0].propertiesNotSatisfied[0].details[0].details[0].itemIndex.toBigInt()!==1n||problems?.[1].operatorName!=='dependencies')throw Error('Expected schema validation details')
  await db.aggregate([{$documents:[{_id:1,n:3}]},{$out:'totals'}]).toArray()
  await db.aggregate([{$documents:[{_id:1,n:4}]},{$merge:{into:'totals',let:{delta:'$n'},whenMatched:[{$set:{n:{$add:['$n','$$delta']}}}]}}]).toArray()
  if ((await db.collection('totals').findOne()).n !== 7) throw Error('Expected merged total')
const ticks=await db.createCollection('ticks',{timeseries:{timeField:'at',metaField:'sensor'}})
await ticks.insertMany([{_id:1,at:new Date(1),sensor:'x'},{_id:1,at:new Date(2),sensor:'x'}])
if ((await db.collection('system.buckets.ticks').findOne()).control.count!==2||await db.collection('ticks').countDocuments({_id:1})!==2)throw Error('Expected two measurements in one time-series bucket')
  const compressed=db.collection('system.buckets.ticks')
 const tickBucket=await compressed.findOne()
 const unpacked=await compressed.aggregate([{$_internalUnpackBucket:{timeField:'at',metaField:'sensor',bucketMaxSpanSeconds:3600}}]).toArray()
 if(tickBucket.control.version!==2||tickBucket.data.at.sub_type!==7||unpacked.length!==2||+unpacked[1].at!==2)throw Error('Expected compressed measurements')
 const recent = await db.createCollection('recent', { capped:true, size:1024, max:2 })
  await recent.insertMany([{ _id:1 }, { _id:2 }, { _id:3 }])
  const live = recent.find({}, { tailable:true, batchSize:1 })
  if ((await live.next())._id!==2 || (await live.next())._id!==3 || await live.tryNext()!==null)
    throw Error('Expected a rolling log in insertion order')
  const pendingRecord = live.next()
  await recent.insertOne({_id:4})
  if ((await pendingRecord)._id!==4) throw Error('Expected the next committed record')
  await live.close()
  const coveredIds=recent.find({_id:{$gte:3}},{projection:{_id:1}})
  const coveredPlan=await coveredIds.explain('executionStats')
  if (!coveredPlan.covered || coveredPlan.totalDocsExamined!==0 || (await coveredIds.toArray()).map(d=>d._id).join()!=='3,4')
    throw Error('Expected record identifiers from a covered index scan')
  const pinned = recent.find().hint('_id_')
  if(!await pinned.hasNext() || (await pinned.next())._id!==3)throw Error('Expected a pending index entry')
  await recent.insertMany([{_id:5},{_id:6}])
  if((await pinned.next())._id!==4 || await pinned.hasNext())throw Error('Expected a stable read across rollover')
  pinned.rewind()
  if((await pinned.toArray()).map(row=>row._id).join()!=='5,6')throw Error('Expected fresh records after rewind')
  const ranked = db.collection('ranked')
  await ranked.insertMany([{_id:1,g:'b',n:3},{_id:2,g:'a',n:1},{_id:3,g:'b',n:2}])
  await ranked.createIndex({g:1,n:1})
  const page = ranked.find({g:{$in:['a','b']}}).sort({n:1}).skip(1).limit(1)
  const orderedPlan = await page.explain('executionStats')
  if (orderedPlan.stage !== 'SORT_MERGE' || orderedPlan.totalDocsExamined !== 1 || (await page.next())._id!==3)
    throw Error('Expected the second ranked document across both groups')
  const ties = await ranked.aggregate([{$unionWith:'ranked'},{$sort:{missing:1}},{$limit:5}]).toArray()
  if(ties.map(row=>row._id).join()!=='1,2,2,1,3')throw Error('Expected heap order for five equal keys')
  const merged=ranked.find({g:{$in:['a','b']}}).sort({n:1})
  if((await merged.next())._id!==2) throw Error('Expected the first group leader')
  await ranked.updateOne({_id:3},{$set:{n:0}})
  if((await merged.toArray()).map(row=>row.n).join()!=='2,3')throw Error('Expected stable merge candidates')
  merged.rewind()
  if((await merged.next())._id!==3)throw Error('Expected a fresh merge on rewind')
  await merged.close()
  await ranked.updateOne({_id:3},{$set:{n:2}})
  const distinctPlan = await ranked.explainDistinct('g')
  if(distinctPlan.stage!=='DISTINCT_SCAN'||distinctPlan.totalKeysExamined!==2||distinctPlan.totalDocsExamined!==0||
    (await ranked.distinct('g')).join()!=='a,b') throw Error('Expected two distinct groups from index keys')
  const countPlan=await ranked.explainCount({g:'b'})
  if(countPlan.stage!=='COUNT_SCAN'|| countPlan.nCounted!==2 || countPlan.totalDocsExamined!==0 ||
    (await ranked.countDocuments({g:'b'},{skip:1}))!==1 || (await ranked.count())!==3)throw Error('Expected indexed and paginated counts')
  await ranked.createIndex({n:'hashed'})
  const hashed=await ranked.find({n:1}).hint({n:'hashed'}).explain('executionStats')
  const keyRow=await ranked.aggregate([{$match:{n:1}},{$project:{key:{$toHashedIndexKey:'$n'}}}]).next()
  if(hashed.indexName!=='n_hashed'||hashed.totalDocsExamined!==1||String(keyRow.key)!=='5902408780260971510')throw Error('Expected a signed 64-bit hashed index key')
  const attributes = db.collection('attributes')
  await attributes.createIndex({'features.$**': 1}, {name:'features'})
  await attributes.insertOne({_id:1,features:{tags:['red','red','green']}})
  const dynamic = attributes.find({'features.tags':'red'}).hint('features')
  const wildcard = await dynamic.explain('executionStats')
  if(wildcard.keyPattern['$_path']!==1 || !wildcard.isMultiKey || wildcard.totalKeysExamined!==1 || (await dynamic.next())._id!==1) throw Error('Expected a wildcard index lookup')
  const bounded = ranked.find().hint({g:1,n:1}).min({g:'b',n:2}).max({g:'b',n:3})
  const boundedKey=await bounded.returnKey(true).next()
  const identified=await ranked.findOne({_id:3},{showRecordId:true})
  if(boundedKey.g!=='b'||boundedKey.n!==2||Object.hasOwn(boundedKey,'_id')||String(identified.$recordId)!=='3')throw Error('Expected an index key and a record ID')
  const indexUsage=await ranked.aggregate([{$indexStats:{}},{$match:{name:'g_1_n_1'}}]).next()
  const observed=await ranked.aggregate([{$collStats:{count:{},storageStats:{},queryExecStats:{}}}]).next()
  if(Number(indexUsage?.accesses.ops)<1 || !indexUsage || observed.count!==3 ||
    observed.storageStats.totalIndexSize<=0 || Number((await db.stats()).objects)<3)
    throw Error('Expected index usage, collection sizes and database counts')
  const visibleSections = await db.aggregate([
    {$documents:[{sections:[{private:true},{label:'visible'}]}]},
    {$redact:{$cond:['$private','$$PRUNE','$$DESCEND']}},
    {$set:{clock:{$type:'$$CLUSTER_TIME'},roles:'$$USER_ROLES'}}
  ]).next()
  if (visibleSections.sections.length!==1 || visibleSections.sections[0].label!=='visible' ||
      visibleSections.clock!=='timestamp' || visibleSections.roles.length!==0)
    throw Error('Expected visible sections and operation variables')
  {
    let savedClient
    const clientSource={storage:{
     async load(){return savedClient},
     async save(data,previous){if(savedClient!==previous) throw Error('Unexpected revision');savedClient=data}
    }}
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
    const sortDb = MongoDB.memory({aggregationLimits:{sortBytes:0}})
    const sortItems=sortDb.collection('sortItems')
    await sortItems.insertMany([{_id:1,k:2},{_id:2,k:1}])
    const orderByK=()=>sortItems.find().sort({k:1})
    if((await orderByK().limit(1).next())._id!==2)throw Error('Expected a one-row page')
    const code=await orderByK().toArray().then(()=>0,err=>err.code)
    if(code!==292)throw Error('Expected a sort budget error')
    await sortDb.close()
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
  const places = db.collection('geoPlaces')
  await places.insertMany([{_id:1,p:[1,0]}, {_id:2,p:[30,0]}])
  await places.createIndex({p:'2dsphere'})
  const nearby = await places.aggregate([
    {$geoNear:{near:{type:'Point',coordinates:[0,0]},distanceField:'meters'}},
    {$limit:1}
  ]).next()
  if (nearby?._id !== 1 || !(Math.abs(nearby.meters-111318.84502145)<1e-5) ||
      await places.countDocuments({p:{$geoWithin:{$centerSphere:[[0,0],0.05]}}}) !== 1)
    throw Error('Expected a spherical distance and one nearby place')
  const sizes = await db.aggregate([{$documents:[{s:'🍵É'}]},{$project:{bson:{$bsonSize:'$$ROOT'},text:{$binarySize:'$s'}}}]).next()
  if(sizes.bson!==19||sizes.text!==6) throw Error('Expected UTF-8 byte counts')
  const amounts = await c.aggregate([{$project:{
    binary:{$round:[2.675,2]},decimal:{$round:[{$toDecimal:'2.675'},2]},
    exact:{$pow:[2,62]},root:{$sqrt:{$toDecimal:'2'}},baseTwo:{$log:[{$toDecimal:'8'},2]}
  }}]).next()
  if (amounts.binary!==2.67 || String(amounts.decimal)!=='2.68' ||
    amounts.exact.toBigInt()!==4611686018427387904n ||
    String(amounts.root)!=='1.414213562373095048801688724209698'||String(amounts.baseTwo)!=='3')
    throw Error('Expected BSON numeric precision')
  const words=await c.aggregate([{$project:{
    part:{$substrBytes:['a🚀É',1,4]}, size:{$strLenCP:'a🚀É'}, upper:{$toUpper:'ßa'},
    hits:{$regexFindAll:{input:'🚀Ab aba',regex:'(?i)(a)b(a)?'}},
    clean:{$trim:{input:'🛒sale🛒',chars:'🛒'}}
  }}]).next()
  if(words.part!=='🚀'||words.clean!=='sale'||words.size!==3||words.upper!=='ßA'||words.hits.length!==2||words.hits[0].idx!==1||words.hits[0].captures[1]!==null||words.hits[1].idx!==4)throw Error('Expected Unicode offsets and captures')
  const flags=await c.aggregate([{$match:{flags:{$bitsAllSet:[0,1,63,64]}}},{$project:{low:{$bitAnd:['$flags',7]}}}]).next()
  if(flags?.low.toBigInt()!==3n)throw Error('Expected signed flags')
  const pairs=await c.aggregate([{$match:{price:2}},{$project:{rows:{$zip:{inputs:[{$setUnion:['$lines.item',['a']]},'$lines.qty']}}}}]).next()
  if(JSON.stringify(pairs.rows)!==JSON.stringify([['A',1],['B',2]]))throw Error('Expected distinct line items with quantities')
  const sequence=await c.aggregate([{$densify:{field:'price',range:{bounds:[2,1000000000],step:1}}},{$limit:4},{$count:'n'}]).next()
  if(sequence.n!==4)throw Error('Expected a bounded sequence preview')
  const hist=await c.aggregate([{$bucketAuto:{groupBy:'$price',buckets:1,granularity:'R5',output:{best:{$topN:{n:1,sortBy:{price:-1},output:'$price'}}}}}]).next()
  if(hist.best[0]!==4 || Number(hist._id.max)!==6.300000000000001)throw Error('Expected a rounded price bucket')
  const zoned=await c.aggregate([{$project:{date:{$dateFromParts:{year:2024,month:3,day:31,hour:2,minute:30,timezone:'Europe/Berlin'}}}}]).next()
  if(zoned.date.toISOString()!=='2024-03-31T01:30:00.000Z')throw Error('Expected DST gap handling')
  const casts=await c.aggregate([{$project:{text:{$convert:{input:{$convert:{input:'🌍',to:5,format:'utf8'}},to:2,format:'base64'}},ms:{$toString:{$toLong:{$toDate:{$toLong:'9223372036854775807'}}}}}}]).next()
  if(casts.text!=='8J+MjQ==' || casts.ms!=='9223372036854775807')throw Error('Expected base64 and exact date conversions')
  const ranks=await c.aggregate([{$setWindowFields:{sortBy:{price:-1},output:{place:{$rank:{}}}}}]).toArray()
  if(ranks.length!==2 || ranks.find(row=>row.price===2).place!==2)throw Error('Expected window ranks')
  const {stage}=await c.find({price:4}).explain()
  const event=await c.watch([],{resumeAfter:token}).tryNext()
  const cache=db.collection('cache')
  await cache.createIndex({at:1},{expireAfterSeconds:0})
  await cache.insertOne({at:new Date(0)})
  const {deletedCount}=await db.runTTLPass()
  await db.close()
  return Response.json({result,stage,match:line.price,price:event.fullDocument.price,deletedCount})
}}`,
    resolveDir: process.cwd(),
  },
  bundle: true,
  platform: 'browser',
  format: 'esm',
  write: false,
})
const worker = new Miniflare({
  cf: false,
  workers: [
    {
      config: {
        name: 'db',
        compatibilityDate: '2025-12-01',
        manifest: {
          mainModule: 'worker.mjs',
          modules: { 'worker.mjs': { type: 'esm', contents: bundle.outputFiles[0].text } },
        },
      },
    },
  ],
})
try {
  const response = await worker.dispatchFetch('http://localhost/')
  assert.deepEqual(await response.json(), {
    result: [{ _id: null, total: 6 }],
    stage: 'IXSCAN',
    match: 4,
    deletedCount: 1,
    price: 2,
  })
  console.log('Workers runtime passed')
} finally {
  await worker.dispose()
}
