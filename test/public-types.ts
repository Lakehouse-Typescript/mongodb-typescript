import {
  MongoDB,
  BSONDate,
  EmbeddedClient,
  IndexConversionError,
  type DbHashOptions,
  type ValidateDBMetadataOptions,
  type ValidateDBMetadataResult,
  type ApiVersionError,
  GridFSBucket,
  type GridFSFile,
  type GridFSUploadStream,
  type GridFSDownloadStream,
  type DbHashResult,
  type RawUpdateDescription,
  type ReIndexOptions,
  type ReIndexResult,
  type ValidationReport,
  type FsyncLockResult,
  type FsyncUnlockResult,
  type FsyncOptions,
  type FsyncResult,
  type ValidateOptions,
  type MetadataValidation,
  type ClientOpenOptions,
  type IncrementalOptions,
  type ClientOptions,
  type AggregationLimits,
  type EmbeddedSession,
  type ReadConcern,
  type SessionOptions,
  type SnapshotHistoryOptions,
  Timestamp,
  type SessionId,
  type SessionRecord,
  type RenameOptions,
  type CollectionReader,
  type CollectionIdentity,
  type InsertOptions,
  type Collection,
  type DatabaseNamesResult,
  type ListDatabasesOptions,
  type ListDatabasesResult,
  type CollectionName,
  type CollectionInfo,
  type ClusterCatalogEntry,
  type ListClusterCatalogOptions,
  type ListCollectionsOptions,
  type ClientTransaction,
  type TransactionClient,
  type AggregateOptions,
  type QuerySettings,
  type CurrentOpOptions,
  type CurrentOperation,
  type CursorInfo,
  type RepresentativeQuery,
  type QueryConfiguration,
  type DatabaseStatsOptions,
  type DataSizeOptions,
  type DataSizeResult,
  type SplitVectorOptions,
  type SplitVectorResult,
  type CountOptions,
  type CountPlan,
  type WritePlan,
  type IndexKey,
  type TimeSeriesOptions,
  type TimeSeriesModification,
  type ModifyCollectionResult,
  type ModifyResult,
  type ModifyOptions,
  ObjectId,
  Long,
  Binary,
  type WithId,
  type Cursor,
} from '@lakehouse-typescript/mongodb-typescript'
import {
  startServer,
  type WireCompressor,
  NodeGridFSBucket,
  type GridFSBucketReadStream,
  type GridFSBucketWriteStream,
  startReplicaSet,
  startProcessReplicaSet,
  startShardedCluster,
  startConfigMember,
  type ConfigMemberOptions,
  startShardMember,
  type ShardNetwork,
  type ShardEndpoint,
  type ShardMemberOptions,
  type ShardServer,
  type ShardOwnership,
  type ShardDatabaseStats,
  type ShardedDatabaseStats,
  type ShardedListDatabasesResult,
  type ShardedDataDistribution,
  type ConfigReplicaSet,
  type ConfigServer,
  type ConfigStatus,
  type ShardReplicaMember,
  startReplicaMember,
  type ReplicaMemberOptions,
  type ReplicaPeer,
  type ProcessReplicaMember,
  type ReplicaSetMember,
  type ReplicaSetOptions,
  type ServerTLS,
  type ServerAuth,
  type ServerRole,
  type RoleResource,
  type RolePrivilege,
  type AuthenticationRestriction,
  type StoredServerAuth,
  type X509User,
  type ServerUser,
} from '@lakehouse-typescript/mongodb-typescript/server'
interface User {
  name: string
  score: number
}
const aggregationLimits: AggregationLimits = {
  sortBytes: 0,
  pushBytes: 1024,
  addToSetBytes: 2048,
  topNBytes: 1024,
  rangeBytes: 512,
  mapReduceBytes: 1024,
  lookupBytes: 33554432,
  facetBytes: 1024,
}
const db = await MongoDB.open({
  maxBSONDepth: 200,
  pipelineLengthLimit: 1000,
  aggregationLimits,
  allowDiskUseByDefault: false,
})
await EmbeddedClient.open({
  maxBSONDepth: 200,
  pipelineLengthLimit: 1000,
  aggregationLimits,
  allowDiskUseByDefault: true,
})
await startServer({
  requireApiVersion: true,
  maxBSONDepth: 200,
  pipelineLengthLimit: 1000,
  aggregationLimits,
  allowDiskUseByDefault: false,
})
db.collection('pages').find({}, { allowDiskUse: true }).sort({ k: 1 }).allowDiskUse(false)
db.collection('pages')
  .aggregate([{ $sort: { k: 1 } }])
  .allowDiskUse()
// @ts-expect-error Cursor overrides are booleans.
db.collection('pages').find().allowDiskUse(1)
// @ts-expect-error BSON depth is a numeric level count.
MongoDB.memory({ maxBSONDepth: '200' })
// @ts-expect-error A pipeline length is a stage count.
MongoDB.memory({ pipelineLengthLimit: '1000' })
// @ts-expect-error Limits are byte counts.
MongoDB.memory({ aggregationLimits: { rangeBytes: '100MiB' } })
const tls: ServerTLS = {
  cert: Buffer.alloc(0),
  key: 'key',
  ca: 'ca',
  requireClientCertificate: true,
}
interface NamedAccount extends ServerUser {
  label: string
}
const loopbacks: readonly AuthenticationRestriction[] = [
  { clientSource: ['127.0.0.1'], serverAddress: ['127.0.0.0/8'] },
  { serverAddress: ['::1/128'] },
]
const certificateAccount: X509User = {
  authenticationRestrictions: loopbacks,
  user: 'CN=Analytics',
  db: '$external',
  roles: [{ role: 'read', db: 'shop' }],
}
const passwordAccount: NamedAccount = {
  user: 'test',
  pwd: 'example',
  roles: ['read'],
  authenticationRestrictions: loopbacks,
  label: 'Reports',
}
const itemResource: RoleResource = { db: 'shop', collection: 'items' }
const bucketReader: ServerRole = {
  db: 'admin',
  role: 'bucketReader',
  roles: [],
  privileges: [
    { resource: { db: 'shop', system_buckets: 'events' }, actions: ['find'] },
    { resource: { system_buckets: '' }, actions: ['collStats'] },
  ],
}
const findItems: RolePrivilege = { resource: itemResource, actions: ['find'] }
const itemReader: ServerRole = {
  role: 'itemReader',
  db: 'shop',
  roles: [],
  privileges: [findItems],
  authenticationRestrictions: loopbacks,
}
const auth: ServerAuth = {
  roles: [itemReader, bucketReader],
  users: [
    passwordAccount,
    certificateAccount,
    { user: 'inventory', db: 'shop', pwd: 'example', roles: ['itemReader'] },
    { user: 'CN=Reports', db: '$external', roles: [{ role: 'read', db: 'shop' }] },
  ],
}
const compressors: readonly WireCompressor[] = ['zlib', 'snappy', 'zstd']
await startServer({ tls, auth, host: '::1', compressors })
// @ts-expect-error The server accepts MongoDB wire codecs.
await startServer({ compressors: ['gzip'] })
// @ts-expect-error Listeners bind to loopback addresses.
await startServer({ host: '0.0.0.0' })
// @ts-expect-error Each address rule supplies a client source or server address.
const invalidRule: AuthenticationRestriction = {}
const savedAuth: StoredServerAuth = { storePath: './accounts.bson' }
await startServer({ tls, auth: savedAuth })
await startServer({ tls, auth: { ...auth, storePath: savedAuth.storePath } })
// @ts-expect-error Provide users or a stored account path.
await startServer({ auth: {} })
// @ts-expect-error A server certificate requires its key.
await startServer({ tls: { cert: 'cert' } })
// @ts-expect-error Password-free accounts use the external authentication database.
await startServer({ auth: { users: [{ user: 'name', db: 'shop', roles: ['read'] }] } })
const snapshotHistory: SnapshotHistoryOptions = { maxVersions: 12, maxBytes: 4096 }
const snapshotDb = MongoDB.memory({ snapshotHistory })
const snapshotOptions: SessionOptions = { snapshot: true }
const snapshotSession: EmbeddedSession = snapshotDb.startSession(snapshotOptions)
const readTime: Timestamp = snapshotSession.snapshotTime ?? snapshotDb.operationTime
const asOf: ReadConcern = { level: 'snapshot', atClusterTime: readTime }
await snapshotDb.collection('books').find({}, { readConcern: asOf }).toArray()
snapshotDb.startSession().advanceOperationTime(readTime)
await startServer({ transactions: true, snapshotHistory, retryWrites: true })
// @ts-expect-error Version enforcement takes a boolean.
await startServer({ requireApiVersion: '1' })
// @ts-expect-error Retry negotiation takes a boolean.
await startServer({ transactions: true, retryWrites: 'yes' })
// @ts-expect-error Snapshot times use BSON timestamps.
snapshotSession.advanceOperationTime(new Date())
// @ts-expect-error Read concern levels have a fixed vocabulary.
snapshotDb.collection('books').aggregate([], { readConcern: { level: 'stale' } })
const operationOptions: CurrentOpOptions = { idleCursors: true, idleSessions: false }
const opCursor: Cursor<CurrentOperation> = db.currentOperations(operationOptions)
const cursorDetails: CursorInfo | undefined = (await opCursor.next())?.cursor
cursorDetails?.nDocsReturned.toNumber()
const matchingOps: CurrentOperation[] = (await db.currentOp({ 'command.comment': 'waiting' }))
  .inprog
if (matchingOps[0]?.opid) await db.killOp(matchingOps[0].opid)
// @ts-expect-error Operation identifiers are numeric.
await db.killOp('123')
// @ts-expect-error Cursor visibility is a boolean.
db.currentOperations({ idleCursors: 1 })
const representative: RepresentativeQuery = {
  find: 'users',
  filter: { name: 'Ada' },
  $db: db.databaseName,
}
const queryRule: QuerySettings = {
  indexHints: {
    ns: { db: db.databaseName, coll: 'users' },
    allowedIndexes: ['name_1', { name: 1 }],
  },
}
const configuration: QueryConfiguration = await db.setQuerySettings(representative, queryRule)
configuration.settings.indexHints?.[0].allowedIndexes
const rules: Cursor<QueryConfiguration> = db.querySettings({ showDebugQueryShape: true })
;(await rules.next())?.debugQueryShape?.cmdNs
await db.removeQuerySettings(configuration.queryShapeHash)
// @ts-expect-error A representative query includes the database name.
await db.setQuerySettings({ find: 'users' }, queryRule)
// @ts-expect-error The server recognizes classic and sbe.
await db.setQuerySettings(representative, { queryFramework: 'auto' })
const sessionHandle: EmbeddedSession = db.startSession()
const explicit: SessionId = sessionHandle.id
const scoped: Collection<User> = sessionHandle.collection<User>('users')
await scoped.findOne()
await sessionHandle.withTransaction<number>((tx) => tx.collection('users').countDocuments())
await sessionHandle.endSession()
db.refreshSessions([explicit])
const recentSessions: SessionRecord[] = await db
  .aggregate<SessionRecord>([{ $listLocalSessions: {} }])
  .toArray()
recentSessions[0]._id.id.toHexString()
db.endSessions([explicit])
await db.refreshLogicalSessionCache()
const users = db.collection<User>('users')
const id: ObjectId = (await users.insertOne({ name: 'Ana', score: 42 })).insertedId
const ordinary: WithId<User> | null = await users.findOneAndUpdate(
  { _id: id },
  { $inc: { score: 1 } },
)
const withMetadata: ModifyResult<User> = await users.findOneAndReplace(
  { _id: id },
  { name: 'Ana', score: 42 },
  { includeResultMetadata: true },
)
const generated: ObjectId | undefined = withMetadata.lastErrorObject?.upserted
const removed: ModifyResult<User> = await users.findOneAndDelete(
  { _id: id },
  { includeResultMetadata: true },
)
const updatedName: string | undefined = removed.value?.name
const before: WithId<User> | null = await users.findOneAndDelete(
  {},
  { includeResultMetadata: false },
)
const dynamic: ModifyOptions = { includeResultMetadata: Math.random() > 0.5 }
const either: WithId<User> | ModifyResult<User> | null = await users.findOneAndUpdate(
  {},
  { $inc: { score: 1 } },
  dynamic,
)
void [generated, updatedName, before, either]
// @ts-expect-error Metadata is opt-in.
ordinary?.lastErrorObject
// @ts-expect-error The result wraps the document in value.
withMetadata.name
const writeOptions: AggregateOptions = { bypassDocumentValidation: true }
await users.aggregate([{ $out: 'backup' }], writeOptions).toArray()
await db
  .aggregate([{ $documents: [{ name: 'Eva', score: 4 }] }, { $merge: 'backup' }], writeOptions)
  .toArray()
const cursor: Cursor<WithId<User>> = users.find({ _id: id })
const user = await cursor.next()
if (user) user.name.toUpperCase()
const events = db.collection<{ _id: string; ts: Long }>('events')
const stringId: string = (await events.insertOne({ _id: 'a', ts: Long.ONE })).insertedId
await events.updateOne({ _id: stringId }, { $inc: { ts: 1 } })
const archived = db.collection<{ at: Date }>('archived')
await archived.insertOne({ at: new BSONDate(Long.MAX_VALUE.toBigInt()) })
const at = (await archived.findOne({}))?.at
if (at instanceof BSONDate) {
  const millis: bigint = at.toBigInt()
  if (millis !== Long.MAX_VALUE.toBigInt()) throw Error('Changed timestamp')
}
// @ts-expect-error Exact milliseconds require a bigint.
new BSONDate(1)
const opts: ClientOptions = { ttlMonitorIntervalMS: 0 }
const client = new EmbeddedClient(opts)
const pinned: FsyncLockResult = await client.fsync({ lock: true, maxTimeMS: 5000 })
const released: FsyncUnlockResult = await client.fsyncUnlock()
if (pinned.lockCount > released.lockCount) (await db.fsync()).numFiles.toFixed()
const backupMode: FsyncOptions = { lock: false }
const flushed: FsyncResult = await db.fsync(backupMode)
if ('lockCount' in flushed) await db.fsyncUnlock()
// @ts-expect-error lock is a boolean in the embedded API
await client.fsync({ lock: 1 })
// @ts-expect-error a regular flush returns a file count
void (await db.fsync()).lockCount
const catalogOptions: ListDatabasesOptions = { filter: { name: /foo/ } }
const catalog: ListDatabasesResult = await client.listDatabases({ filter: catalogOptions.filter })
const totals: Long = catalog.totalSize
const databaseNames: DatabaseNamesResult = await client.listDatabases({ nameOnly: true })
const metadataRequest: ValidateDBMetadataOptions = {
  apiParameters: { version: '1', strict: true, deprecationErrors: true },
  collection: 'items',
}
const dbMetadata: ValidateDBMetadataResult = await db.validateDBMetadata(metadataRequest)
const catalogMetadata: ValidateDBMetadataResult = await client.validateDBMetadata({
  ...metadataRequest,
  db: 'shop',
})
const firstError: ApiVersionError | undefined = catalogMetadata.apiVersionErrors.at(0)
firstError?.ns.toUpperCase()
void dbMetadata.hasMoreErrors
// @ts-expect-error Each validation request specifies its target API version.
await db.validateDBMetadata({ apiParameters: { strict: true } })
// @ts-expect-error Database handles already select the target database.
await db.validateDBMetadata({ ...metadataRequest, db: 'shop' })
// @ts-expect-error Strict mode is boolean.
await client.validateDBMetadata({ apiParameters: { version: '1', strict: 1 } })
const lists: ListCollectionsOptions = { authorizedCollections: true }
const infoCursor: Cursor<CollectionInfo> = db.listCollections(
  {},
  { authorizedCollections: lists.authorizedCollections },
)
const guard: CollectionIdentity = {
  collectionUUID: (await db.listCollections({ name: 'items' }).next())?.info.uuid,
}
if (guard.collectionUUID) {
  const reader: CollectionReader<{ sku: string }> = db.collectionByUUID<{ sku: string }>(
    guard.collectionUUID,
  )
  const skus: string[] = await reader.distinct('sku')
  const item: string | undefined = (await reader.findOne())?.sku
  const snapshot = db.startSession({ snapshot: true })
  const count: number = await snapshot.collectionByUUID(guard.collectionUUID).countDocuments()
  await snapshot.endSession()
  // @ts-expect-error UUID readers only expose read operations.
  await reader.deleteMany({})
  // @ts-expect-error UUID readers require a BSON UUID.
  db.collectionByUUID('items')
  void [skus, item, count]
}
const guarded = db.collection('items')
const literalTimestamp: InsertOptions = { bypassEmptyTsReplacement: true }
const stamp = { value: new Timestamp(0n) }
await guarded.insertOne(stamp, literalTimestamp)
await guarded.insertMany([stamp], { ...literalTimestamp, ordered: false })
await guarded.replaceOne({}, stamp, literalTimestamp)
await guarded.findOneAndReplace({}, stamp, literalTimestamp)
await guarded.bulkWrite([{ insertOne: { document: stamp } }], literalTimestamp)
await client.bulkWrite(
  [{ name: 'insertOne', namespace: 'shop.items', document: stamp }],
  literalTimestamp,
)
// @ts-expect-error Timestamp replacement uses a boolean flag.
await guarded.insertOne(stamp, { bypassEmptyTsReplacement: 1 })
await guarded.find({}, guard).next()
await guarded.aggregate([], guard).next()
await guarded.countDocuments({}, guard)
await guarded.insertOne({ sku: 'pencil' }, guard)
await guarded.insertMany([{ sku: 'mug' }], guard)
await guarded.updateOne({}, { $inc: { n: 1 } }, guard)
await guarded.findOneAndDelete({}, guard)
await guarded.deleteMany({}, guard)
await guarded.createIndex({ n: 1 }, guard)
await guarded.createIndexes([{ key: { sku: 1 } }], guard)
await guarded.dropIndex('n_1', guard)
await guarded.dropIndexes(guard)
await db.modifyCollection('items', { ...guard, validationLevel: 'moderate' })
await client.bulkWrite([
  { ...guard, name: 'insertOne', namespace: 'shop.items', document: { sku: 'pen' } },
])
await db.dropCollection('items', guard)
// @ts-expect-error The identity precondition is a BSON UUID.
await guarded.insertOne({}, { collectionUUID: 'items' })
// @ts-expect-error A UUID is a command option, not a stored index attribute.
await guarded.createIndexes([{ key: { x: 1 }, collectionUUID: guard.collectionUUID }])
const clusterOptions: ListClusterCatalogOptions = {
  shards: true,
  tracked: true,
  balancingConfiguration: true,
}
const inventory: Cursor<ClusterCatalogEntry> = db.listClusterCatalog(clusterOptions)
const entry = await inventory.next()
if (entry) {
  entry.ns.toUpperCase()
  entry.shards?.[0]?.toUpperCase()
  entry.balancingEnabledReason?.allowMigrations.valueOf()
  // @ts-expect-error Catalog entries use a fully qualified namespace.
  entry.name
}
// @ts-expect-error Catalog options use booleans.
db.listClusterCatalog({ shards: 1 })
const nameCursor: Cursor<CollectionName> = db.listCollections(
  { type: 'collection' },
  { nameOnly: true },
)
void [totals, infoCursor, nameCursor, databaseNames]
if (false) {
  // @ts-expect-error Name-only listings omit storage totals.
  databaseNames.totalSize
  // @ts-expect-error Name-only collection entries omit catalog metadata.
  ;(await nameCursor.next())?.info
}
const incremental: IncrementalOptions = { checkpointInterval: 32 }
const clientOptions: ClientOpenOptions = { ...opts, indexedDB: 'sample', incremental }
await MongoDB.open({ path: './sample', incremental: true })
const persisted: EmbeddedClient = await EmbeddedClient.open(clientOptions)
await startServer({ client: persisted, transactions: true })
await startServer({ clientPath: './store.client', transactions: true, incremental })
await client.bulkWrite([{ name: 'insertOne', namespace: 'shop.people', document: { _id: 1 } }])
const renameOptions: RenameOptions = { dropTarget: true }
const archivedPeople: Collection<User> = await client.renameCollection<User>(
  'shop.people',
  'archive.people',
  renameOptions,
)
const original: Collection<User> = await archivedPeople.rename('previous', {
  collectionUUID: (await infoCursor.next())?.info.uuid,
})
void original
const transfer: ClientTransaction = await client.beginTransaction()
await transfer.db('books').collection<User>('users').insertOne({ name: 'Ana', score: 10 })
await transfer.abort()
const score: number = await client.transaction(async (tx: TransactionClient) => {
  const users = tx.db('books').collection<User>('users')
  const current = await users.findOne({})
  await tx.bulkWrite([
    { name: 'insertOne', namespace: 'audit.log', document: { score: current?.score } },
  ])
  // @ts-expect-error The callback scope owns data operations only.
  if (false) await tx.commit()
  return current?.score ?? 0
})
score.toFixed()
const change = await users.watch().tryNext()
if (change?.lsid && change.txnNumber) {
  change.lsid.id.toHexString()
  change.txnNumber.toBigInt()
}
if (change?.fullDocument) {
  const itemId: ObjectId = change.fullDocument._id
  change.fullDocument.name.toLowerCase()
  users.watch([], { resumeAfter: change._id })
  // @ts-expect-error User identifiers are ObjectIds.
  const wrongId: string = itemId
}
const raw = await users.watch([], { showRawUpdateDescription: true }).tryNext()
if (raw?.rawUpdateDescription) {
  const description: RawUpdateDescription = raw.rawUpdateDescription
  const version: 2 = description.$v
  if (version === 2) Object.keys(description.diff)
}
const part = await users.watch([{ $changeStreamSplitLargeEvent: {} }]).tryNext()
if (part?.splitEvent) {
  const fragment: number = part.splitEvent.fragment
  const total: number = part.splitEvent.of
  if (fragment > total) throw Error('Invalid fragment number')
  part.operationType?.toUpperCase()
  // @ts-expect-error A fragment may only contain the full document.
  part.operationType.toUpperCase()
  users.watch([{ $changeStreamSplitLargeEvent: {} }], { resumeAfter: part._id })
} else if (part) {
  part.operationType.toUpperCase()
  part.fullDocument?.name.toLowerCase()
}
const indexName = await users.createIndex(
  { name: 1 },
  { hidden: true, collation: { locale: 'en', strength: 2 } },
)
await db.modifyCollection('users', { index: { name: indexName, hidden: false } })
const stats = await users
  .find({ name: 'Ada' })
  .collation({ locale: 'en', strength: 2 })
  .hint(indexName)
  .explain('executionStats')
stats.multiKeyPaths?.name.includes('name')
const equalityPlan = await users
  .aggregate(
    [{ $lookup: { from: 'teams', localField: 'team', foreignField: '_id', as: 'team' } }],
    { allowDiskUse: false },
  )
  .explain('executionStats')
const strategy: import('../dist/index.js').JoinStrategy | undefined = equalityPlan.strategy
if (strategy === 'IndexedLoopJoin') equalityPlan.indexKeyPattern?._id.toString()
equalityPlan.inputStage?.totalDocsExamined.toFixed()
const graphPlan = await users
  .aggregate([
    {
      $graphLookup: {
        from: 'users',
        startWith: '$manager',
        connectFromField: 'manager',
        connectToField: '_id',
        as: 'chain',
      },
    },
  ])
  .explain('executionStats')
graphPlan.graphStats?.[0].searches.toFixed()
graphPlan.graphStats?.[0].cacheHits.toFixed()
graphPlan.graphStats?.[0].indexesUsed.map((name) => name.toLowerCase())
const shape: import('../dist/index.js').PlanCacheShape = { query: { name: 'Ada' } }
const filterSpec: import('../dist/index.js').IndexFilter = {
  ...shape,
  indexes: ['name_1', { name: 1 }],
}
await users.planCacheSetFilter(filterSpec)
const cached: import('../dist/index.js').PlanCacheEntry[] = await users.planCacheStats().toArray()
cached[0]?.solutionHash.toBigInt()
cached[0]?.estimatedSizeBytes.toBigInt()
cached[0]?.candidatePlanScores.map((n) => n.toFixed())
const cachedExplanation = await users.find(shape.query).explain('allPlansExecution')
cachedExplanation.planCacheShapeHash?.toLowerCase()
cachedExplanation.isCached?.valueOf()
const filters = await users.planCacheListFilters()
await users.planCacheClearFilters(filters[0])
await users.planCacheClear(shape)
// @ts-expect-error An index filter includes a query shape.
await users.planCacheSetFilter({ indexes: ['name_1'] })
const samplingPlan = await users.aggregate([{ $sample: { size: 2 } }]).explain('executionStats')
samplingPlan.sample?.size.toBigInt()
samplingPlan.sample?.pipeline?.executorReturned.toFixed()
if (samplingPlan.stage === 'MULTI_ITERATOR') samplingPlan.sample?.randomCursor.valueOf()
const viewPlan = await users.find().explain('executionStats')
viewPlan.view?.source.toUpperCase()
viewPlan.view?.pipeline?.executorReturned.toFixed()
const unionPlan = await users.aggregate([{ $unionWith: 'previous' }]).explain('executionStats')
unionPlan.unionStats?.stages[0].plan?.totalKeysExamined?.toFixed()
unionPlan.unionStats?.executorReturned.toFixed()
const joinedPlan = await users
  .aggregate([
    {
      $lookup: {
        from: 'teams',
        let: { n: '$score' },
        pipeline: [{ $match: { $expr: { $gte: ['$minimum', '$$n'] } } }],
        as: 'teams',
      },
    },
  ])
  .explain('executionStats')
joinedPlan.lookupStats?.[0].indexesUsed.map((name) => name.toUpperCase())
joinedPlan.lookupStats?.[0].totalDocsExamined.toFixed()
const covered: boolean | undefined = stats.covered
const projectionStage:
  'PROJECTION_COVERED' | 'PROJECTION_DEFAULT' | 'PROJECTION_SIMPLE' | undefined =
  stats.projectionStage
if (covered && projectionStage) stats.totalKeysExamined?.toFixed()
const rebuildOptions: ReIndexOptions = {
  signal: new AbortController().signal,
  maxTimeMS: 30000,
  comment: 'maintenance',
}
const rebuilt: ReIndexResult = await users.reIndex(rebuildOptions)
const rebuiltVersion: 2 = rebuilt.indexes[0].v
const rebuiltName: string = rebuilt.indexes[0].name
void [rebuiltVersion, rebuiltName, rebuilt.nIndexesWas, rebuilt.nIndexes]
// @ts-expect-error reIndex rebuilds every secondary index in a single operation.
await users.reIndex('sku_1')
const integrity: ValidationReport = await users.validate({ full: true })
const valid: boolean = integrity.valid
integrity.keysPerIndex._id_.toFixed()
integrity.indexDetails._id_.valid.valueOf()
const catalogCheck: MetadataValidation = await users.validate({ metadata: true })
catalogCheck.uuid.toString()
const validateMode: ValidateOptions = { metadata: valid }
const checked = await users.validate(validateMode)
if ('nrecords' in checked) checked.nrecords.toFixed()
// @ts-expect-error catalog checks skip record counts
void (await users.validate({ metadata: true })).nrecords
// @ts-expect-error full requires a boolean
await users.validate({ full: 1 })
if (valid) await users.dropIndex({ name: 1 })
await events.createIndex({ expiresAt: 1 }, { expireAfterSeconds: 0 })
const ttl = await db.modifyCollection('events', {
  index: { keyPattern: { expiresAt: 1 }, expireAfterSeconds: 30 },
})
const seconds: number | undefined = ttl.expireAfterSeconds_new
const deleted: number = (await db.runTTLPass()).deletedCount
const total: number = db.ttlStats.deletedDocuments
if (seconds !== 30 || total < deleted) throw new Error('Invalid TTL counters')
const pending = await users.createIndex({ score: 1 }, { prepareUnique: true })
try {
  const result: ModifyCollectionResult = await db.modifyCollection('users', {
    index: { name: pending, unique: true },
    dryRun: true,
  })
  if (result.unique_new) throw Error('Expected a dry run')
} catch (error) {
  if (error instanceof IndexConversionError) error.violations.map((group) => group.ids)
}
const logs = await db.createCollection('clustered_logs', {
  clusteredIndex: { key: { _id: 1 }, unique: true },
  expireAfterSeconds: 60,
})
const locator = (await logs.find().showRecordId().next())?.$recordId
if (locator instanceof Binary) locator.value()
else locator?.toBigInt()
await db.createCollection('invalid_cluster', {
  // @ts-expect-error Only the ascending _id key supports clustering.
  clusteredIndex: { key: { createdAt: 1 }, unique: true },
})
const documents = new GridFSBucket(db, { bucketName: 'docs', chunkSizeBytes: 64 })
const writeFile: GridFSUploadStream = documents.openUploadStream('notes')
const downloadFile: GridFSDownloadStream = db
  .gridFSBucket()
  .openDownloadStream(writeFile.id, { start: 1 })
const info: GridFSFile = await downloadFile.file
const objectId: ObjectId = info._id
const customBucket = db.gridFSBucket<string>({ bucketName: 'custom' })
const customId: string = await customBucket.uploadFromStreamWithId('a', 'item', new Uint8Array())
const firstFile: GridFSFile<string> | null = await customBucket.find({}).next()
const nodeFiles = new NodeGridFSBucket(db)
const nodeWrite: GridFSBucketWriteStream = nodeFiles.openUploadStream('entry')
const nodeRead: GridFSBucketReadStream = nodeFiles.openDownloadStream(objectId)
nodeRead.start(1).end(2).pipe(nodeWrite)
void [customId, firstFile]
const server = await startServer({ db })
await server.close()
await db.close()
// @ts-expect-error A score must be numeric.
await users.insertOne({ name: 'Ada', score: 'high' })
// @ts-expect-error Events use string identifiers.
await events.insertOne({ _id: 1, ts: Long.ONE })

const timeseries: TimeSeriesOptions = {
  timeField: 'at',
  metaField: 'sensor',
  granularity: 'seconds',
}
const sensor = await db.createCollection<{ at: Date; sensor: string; value: number }>('readings', {
  timeseries,
  expireAfterSeconds: Long.ONE,
})
await sensor.insertOne({ at: new Date(), sensor: 'west', value: 1 })
const coarser: TimeSeriesModification = { granularity: 'minutes' }
await db.modifyCollection('readings', { timeseries: coarser, expireAfterSeconds: 'off' })
// @ts-expect-error The time field is fixed when the collection is created.
await db.modifyCollection('readings', { timeseries: { timeField: 'other' } })

const recent = await db.createCollection<User>('recent', {
  capped: true,
  size: Long.fromNumber(1024),
  max: 20,
})
const live = recent.find({}, { tailable: true, awaitData: true }).batchSize(1).maxAwaitTimeMS(50)
const item: WithId<User> | null = await live.tryNext()
if (item) item.score.toFixed()
await live.close()
await db.modifyCollection('recent', { cappedSize: 2048, cappedMax: 40 })
await db.cloneCollectionAsCapped('recent', 'snapshot', 4096)
await db.convertToCapped('snapshot', 1024)
const capped: boolean = await recent.isCapped()
if (capped) await recent.stats({ scale: 1024 })
const statsOptions: DatabaseStatsOptions = { scale: Long.fromNumber(1024), freeStorage: true }
const sizeOptions: DataSizeOptions = {
  keyPattern: { name: 1 },
  min: { name: 'A' },
  max: { name: 'M' },
  maxObjects: Long.fromNumber(100),
  maxTimeMS: Long.fromNumber(1000),
}
const measured: DataSizeResult = await users.dataSize(sizeOptions)
if (measured.maxReached) measured.size.toFixed()
const splitOptions: SplitVectorOptions = {
  keyPattern: { name: 1 },
  maxChunkSize: 64,
  maxChunkObjects: 50000,
}
const points: SplitVectorResult = await users.splitVector(splitOptions)
points.splitKeys.map((point) => point.name)
// @ts-expect-error split planning needs a key pattern
await users.splitVector({ force: true })
// @ts-expect-error estimates are selected with a boolean
await users.dataSize({ estimate: 'yes' })
const dbHashOptions: DbHashOptions = {
  collections: ['users'] as const,
  readConcern: { level: 'local' },
  maxTimeMS: 1000,
}
const hashes: DbHashResult = await db.dbHash(dbHashOptions)
hashes.uuids.users.toString()
hashes.collections.users.toUpperCase()
// @ts-expect-error dbHash accepts a list of collection names
await db.dbHash({ collections: [1] })
// @ts-expect-error dbHash requires local read concern
await db.dbHash({ readConcern: { level: 'snapshot' } })
const databaseStats = await db.stats(statsOptions)
databaseStats.fsTotalSize.toFixed()
databaseStats.fsUsedSize.toFixed()
const objectCount: Long = databaseStats.objects
if (objectCount.toBigInt() > 0n) databaseStats.dataSize.toFixed(2)
const indexUsage = await users
  .aggregate<{ accesses: { ops: Long; since: Date } }>([{ $indexStats: {} }])
  .next()
indexUsage?.accesses.since.toISOString()
const indexSizes: Record<string, number | Long> = (await users.stats()).indexSizes
Object.keys(indexSizes)
const sample = await users.stats()
sample.count?.toFixed()
sample.timeseries?.bucketCount.toFixed()

const categories = db.collection<{ labels: readonly string[]; rank: number }>('categories')
const labels: string[] = await categories.distinct('labels')
const ranks: number[] = await categories.distinct('rank', {}, { hint: { rank: 1 } })
const ids: ObjectId[] = await categories.distinct('_id')
const distinctPlan = await categories.explainDistinct('labels')
if (distinctPlan.stage === 'DISTINCT_SCAN') distinctPlan.indexName?.toUpperCase()
// @ts-expect-error Array-valued fields contribute individual elements.
const nestedLabels: string[][] = await categories.distinct('labels')
void [labels, ranks, ids, nestedLabels]

const updatePlan: WritePlan = await categories.explainUpdate(
  { rank: 1 },
  { $inc: { rank: 1 } },
  { multi: true, hint: { rank: 1 } },
)
updatePlan.nWouldModify.toFixed()
const deletePlan: WritePlan = await categories.explainDelete({}, { multi: true })
deletePlan.input.indexName?.toUpperCase()
// @ts-expect-error Delete statements accept a filter and query options.
await categories.explainDelete({}, { upsert: true })

const countOptions: CountOptions = {
  skip: 2,
  limit: 10,
  hint: { rank: 1 },
}
const categoryCount: number = await categories.count({ rank: 1 }, countOptions)
const countPlan: CountPlan = await categories.explainCount({ rank: 1 }, countOptions)
if (countPlan.stage === 'COUNT_SCAN') countPlan.nCounted.toFixed()
const pageSize: number = await categories.countDocuments({}, countOptions)
void [categoryCount, pageSize]

const hashPattern: IndexKey = { rank: 'hashed' }
await categories.createIndex(hashPattern)
await categories.find({ rank: 2 }).hint(hashPattern).sort({ rank: 1 }).toArray()
await categories.countDocuments({ rank: 2 }, { hint: hashPattern })
await categories.dropIndex(hashPattern)
// @ts-expect-error Sort fields require a numeric direction.
categories.find().sort({ rank: 'hashed' })

const dynamicPattern: IndexKey = { rank: 1, '$**': -1 }
await categories.createIndex(dynamicPattern, { wildcardProjection: { rank: 0 } })
await categories.find({ rank: 1, labels: 'green' }).hint(dynamicPattern).toArray()
await categories.dropIndex(dynamicPattern)

const bounded = users.find().hint({ score: 1 }).min({ score: 10 }).max({ score: 20 }).showRecordId()
const boundedId: Long | Binary | undefined = (await bounded.next())?.$recordId
const foundId: Long | Binary | undefined = (await users.findOne({}, { showRecordId: true }))
  ?.$recordId
const keysOnly = await users
  .find({}, { hint: 'score_1', min: { score: 3 } })
  .returnKey(true)
  .toArray()
void [boundedId, foundId, keysOnly]
// @ts-expect-error An index bound contains named fields.
users.find().min(42)
// @ts-expect-error Record ID visibility takes a boolean flag.
users.find().showRecordId(1)

const geoPlaces = db.collection<{ position: [number, number] }>('geoPlaces')
const globe: IndexKey = { position: '2dsphere' }
await geoPlaces.createIndex(globe, { '2dsphereIndexVersion': 3 })
await geoPlaces.createIndex({ position: '2d' }, { bits: 25, min: -512, max: 512 })
await geoPlaces
  .find({ position: { $nearSphere: [1, 2] } })
  .limit(10)
  .toArray()

const searchable = db.collection<{ title: string; description: string }>('articles')
const textKey: IndexKey = { title: 'text', description: 'text' }
await searchable.createIndex(textKey, {
  weights: { title: 6 },
  default_language: 'english',
  language_override: 'lang',
  textIndexVersion: 3,
})
const ranked = await searchable
  .find({ $text: { $search: 'search engine' } })
  .sort({ rank: { $meta: 'textScore' }, _id: 1 })
  .project<{ title: string; rank: number }>({ title: 1, rank: { $meta: 'textScore' } })
  .toArray()
ranked[0].rank.valueOf()

const setOptions: ReplicaSetOptions = {
  elections: true,
  members: 3,
  database: 'sales',
  setName: 'sales0',
}
const replica = await startReplicaSet(setOptions)
const node: ReplicaSetMember = replica.members[1]
node.pauseReplication()
node.resumeReplication()
if (node.online && node.secondary) {
  await node.stop()
  await node.restart()
}
replica.primary?.host.toLowerCase()
await replica.client.db('sales').collection<User>('users').findOne()
await replica.close()

const routerGroup = new ObjectId().toHexString()
const memberSettings: ShardMemberOptions = {
  routerGroup,
  directory: './east-0',
  clusterId: new ObjectId().toHexString(),
  shard: 'east',
  member: 0,
  tls: { ca: 'ca', key: 'member-key', cert: 'member-cert' },
  routerFingerprint256: 'router-pin',
}
const service = await startShardMember(memberSettings)
const endpoint: ShardEndpoint = {
  host: service.host,
  port: service.port,
  fingerprint256: service.fingerprint256,
}
const configOptions: ConfigMemberOptions = {
  routerGroup,
  clusterId: memberSettings.clusterId,
  directory: './config-0',
  id: 0,
  members: [{ port: 28021, peerPort: 28022, fingerprint256: 'config-pin' }],
  tls: { ca: 'ca', cert: 'config-cert', key: 'config-key' },
  routerFingerprint256: memberSettings.routerFingerprint256,
}
const configService = await startConfigMember(configOptions)
if (!configService.needsRepair) {
  const current: ConfigStatus = await configService.status()
  current.revision.toLowerCase()
}
const networkShards: ShardNetwork = {
  routerGroup,
  configServers: configOptions.members,
  clusterId: memberSettings.clusterId,
  tls: { ca: 'ca', cert: 'router-cert', key: 'router-key' },
  shards: { east: [endpoint] as const },
  connectTimeoutMS: 5000,
  reconnectIntervalMS: 250,
}
const networkRouter = await startShardedCluster({ directory: './router', networkShards })
networkRouter.shards[0].members[0].address?.toLowerCase()
await networkRouter.close()
await configService.close()
await service.close()
// @ts-expect-error Each remote voter has its own certificate pin.
const unpinnedShard: ShardEndpoint = { host: 'db1', port: 28017 }
void unpinnedShard
const routed = await startShardedCluster({
  directory: './cluster',
  shards: ['east', 'west'] as const,
  balancerIntervalMS: 30000,
  replicasPerShard: 3,
  configServers: 3,
  replicaTags: [{ region: 'east' }, { region: 'east' }, { region: 'west' }] as const,
  writeConcernModes: { dual: { region: 2 } },
  onBalancerError(error: unknown) {
    void error
  },
})
const movements: number = await routed.runBalancerRound()
void movements
const clusterStats: ShardedDatabaseStats = await routed.dbStats('shop', statsOptions)
const rawStats: ShardDatabaseStats = clusterStats.raw.east
rawStats.objects.toBigInt()
clusterStats.objects.toFixed()
const routedMetadata: ValidateDBMetadataResult = await routed.validateDBMetadata(metadataRequest)
routedMetadata.apiVersionErrors.at(0)?.shard?.toLowerCase()
const dbInventory: ShardedListDatabasesResult = await routed.listDatabases({
  filter: { name: 'shop' },
})
dbInventory.databases[0].shards.east.toBigInt()
const visibleNames: DatabaseNamesResult = await routed.listDatabases({ nameOnly: true })
visibleNames.databases[0].name.toUpperCase()
// @ts-expect-error a names-only reply omits shard sizes
visibleNames.databases[0].shards
const ownership: ShardedDataDistribution[] = await routed.shardedDataDistribution()
const partition: ShardOwnership = ownership[0].shards[0]
partition.shardName.toLowerCase()
partition.numOwnedDocuments.toFixed()
partition.ownedSizeBytes.toFixed()
const configGroup: ConfigReplicaSet | undefined = routed.config
if (configGroup) {
  const configVoter: ConfigServer = configGroup.members[0]
  const configStatus: ConfigStatus = await configVoter.status()
  configStatus.revision.toLowerCase()
  await configGroup.stepDown()
  await configVoter.stop()
  await configVoter.restart()
}
const shard: ShardServer = routed.shards[0]
const usage: number = (await shard.stats())[0].bytes
void usage
const shardVoter: ShardReplicaMember = shard.members[0]
const elected: ShardReplicaMember | undefined = shard.primary
const electionTerm: number = shard.term
const region: string = shardVoter.tags.region
void [region, elected, electionTerm]
await shard.stepDown()
await shardVoter.stop()
await shardVoter.restart()
await shard.stop()
await shard.restart()
await routed.close()
// @ts-expect-error independent shards own their database files
await startShardedCluster({ directory: './cluster', client: persisted })
const isolated = await startProcessReplicaSet({
  incremental: { checkpointInterval: 32 },
  directory: './data',
  setName: 'shop',
  ports: [0, 0, 0],
})
const child: ProcessReplicaMember = isolated.members[0]
child.pid?.toFixed()
child.directory.toLowerCase()
await isolated.close()
// @ts-expect-error Each server process owns its embedded client
await startProcessReplicaSet({ directory: './data', client: persisted })

declare const peer: ReplicaPeer
declare const voterOptions: ReplicaMemberOptions
const voter = await startReplicaMember({
  ...voterOptions,
  initialMembers: [0],
  bindHost: '127.0.0.1',
  peerBindHost: '::1',
  members: [
    { ...peer, host: 'localhost', peerHost: '::1' },
    { ...peer, arbiterOnly: true },
  ],
})
voter.term.toFixed()
voter.directUri.toLowerCase()
voter.isPrimary.valueOf()
await voter.close()
// @ts-expect-error Each voter has an authenticated peer endpoint
await startReplicaMember({
  setName: 'inventory',
  setId: '012345678901234567890123',
  id: 0,
  directory: './member',
  members: [peer],
})

const shardKey: import('../dist/index.js').ShardKeyPattern = { 'customer.id': 1, region: 'hashed' }
const analysis: import('../dist/index.js').AnalyzeShardKeyResult = await db.analyzeShardKey(
  'orders',
  shardKey,
  { readWriteDistribution: false },
)
analysis.keyCharacteristics?.numDistinctValues.toFixed()
analysis.readDistribution?.sampleSize.find.toFixed()
const sampling: import('../dist/index.js').QueryAnalyzerResult = await db.configureQueryAnalyzer(
  'orders',
  { mode: 'full', samplesPerSecond: 3 },
)
sampling.oldConfiguration?.samplesPerSecond.toFixed()
const sampled: import('../dist/index.js').SampledQuery[] = await db
  .listSampledQueries({ namespace: 'shop.orders' })
  .toArray()
sampled[0].collectionUuid.toHexString()
// @ts-expect-error Full mode requires a sampling rate
await db.configureQueryAnalyzer('orders', { mode: 'full' })
// @ts-expect-error Shard keys use ascending or hashed fields
await db.analyzeShardKey('orders', { customer: -1 })

db.configureQueryStats({ samplesPerSecond: 5, cacheSize: '8MB' })
const queryEntries: import('../dist/index.js').QueryStatsEntry[] = await db.queryStats().toArray()
queryEntries[0].metrics.docsReturned.sumOfSquares.toString()
queryEntries[0].metrics.firstSeenTimestamp.getTime()
queryEntries[0].metrics.hasSortStage.true.toBigInt()
// @ts-expect-error Statistics use a sensitive BSON binary key.
db.queryStats({ transformIdentifiers: { algorithm: 'hmac-sha-256', hmacKey: 'text' } })
