export type { ReIndexOptions, ReIndexResult } from './catalog/reindex.js'
export type { CollectionIdentity } from './catalog/collection-uuid.js'
export type {
  ValidateDBMetadataOptions,
  ValidateDBMetadataResult,
  ApiVersionError,
} from './commands/api-metadata.js'
export type { ClusteredIndex } from './catalog/clustered.js'
export * from './storage/gridfs.js'
export type {
  QueryStatsConfiguration,
  QueryStatsOptions,
  QueryStatsEntry,
  QueryStatsMetrics,
} from './query/query-stats.js'
export type {
  AnalyzeShardKeyOptions,
  AnalyzeShardKeyResult,
  KeyCharacteristics,
  ShardKeyPattern,
  ShardKeyMonotonicity,
} from './sharding/analyze-shard-key.js'
export type {
  QueryAnalyzerOptions,
  QueryAnalyzerResult,
  SampledQuery,
} from './query/query-sampling.js'
export type { ListClusterCatalogOptions, ClusterCatalogEntry } from './cluster/cluster-catalog.js'
export type { DbHashOptions, DbHashResult } from './storage/db-hash.js'
export type {
  DataSizeOptions,
  DataSizeResult,
  SplitVectorOptions,
  SplitVectorResult,
} from './query/planning/range-stats.js'
export type {
  FsyncOptions,
  FsyncResult,
  FsyncLockResult,
  FsyncUnlockResult,
} from './storage/backup.js'
export type { ValidateOptions, MetadataValidation, ValidationReport } from './catalog/validate.js'
export type { AggregationLimits } from './aggregation/aggregation-memory.js'
export type { ReadConcern, SnapshotHistoryOptions } from './replication/read-concern.js'
export type { CurrentOpOptions, CurrentOperation, CursorInfo } from './operations.js'
export type {
  QuerySettings,
  QueryIndexHints,
  RepresentativeQuery,
  SettingsTarget,
  QueryConfiguration,
} from './query/query-settings.js'
export type { PlanCacheEntry, IndexFilter } from './query/planning/plan-cache.js'
export type { PlanCacheShape } from './query/planning/plan-shape.js'
export type { EmbeddedSession, SessionOptions } from './write/embedded-session.js'
export type { SessionId, SessionRecord } from './write/sessions.js'
export type { JoinStrategy } from './aggregation/equality-join.js'
export type { WritePlan } from './query/explain.js'
export type { IncrementalOptions } from './aggregation/incremental.js'
export type { RenameOptions } from './catalog/rename.js'
export type {
  ListDatabasesOptions,
  ListDatabasesResult,
  DatabaseNamesResult,
  ListCollectionsOptions,
  CollectionName,
  CollectionInfo,
} from './catalog/catalog.js'
export type { ClientTransactionOptions, TransactionIdentity } from './write/transaction-state.js'
export type { DatabaseStatsOptions } from './aggregation/window/statistics.js'
export type { CountOptions, CountPlan } from './commands/count.js'
export type { CappedLimit } from './catalog/capped.js'
export type { TimeSeriesOptions, TimeSeriesModification } from './timeseries/timeseries.js'
export * from './bson/public-bson.js'
export {
  ChangeStream,
  type ChangeEvent,
  type ChangeStreamFragment,
  type SplitChangeEvent,
  type SplitPipeline,
  type ResumeToken,
  type ChangeStreamOptions,
  type UpdateDescription,
  type RawUpdateDescription,
  type HistoryOptions,
} from './change-streams/changes.js'
export { MongoDB, type OpenOptions, type MemoryOptions } from './database.js'
export {
  Collection,
  type CollectionReader,
  BulkWriteError,
  type CollectionOptions,
  type BulkResult,
  type ModifyOptions,
  type ModifyResult,
  type InsertOptions,
  type UpdateOptions,
  type WithId,
  type Id,
} from './catalog/collection.js'
export { Cursor, type FindOptions } from './query/cursor.js'
export { MongoError, MongoInvalidArgumentError, type Sort, type IndexKey } from './values.js'
export type { IndexOptions, IndexSpec, Plan } from './indexes/indexes.js'
export type { Storage } from './storage/storage.js'
export { EJSON } from './bson/ejson.js'
export type { AggregateOptions } from './aggregation/aggregate.js'
export type { QueryOptions, Collation } from './query/options.js'
export {
  EmbeddedClient,
  ClientBulkWriteError,
  type ClientOptions,
  type ClientOpenOptions,
  type ClientBulkResult,
  type ClientTransaction,
  type TransactionClient,
  type ClientWriteModel,
  type ClientBulkOptions,
} from './client.js'
export type { CreateOptions } from './indexes/indexes.js'
export type { TTLStats, Expiration } from './catalog/ttl.js'
export {
  IndexConversionError,
  type IndexViolation,
  type ModifyCollectionOptions,
  type ModifyCollectionResult,
} from './commands/collmod.js'
export { FileCommitError } from './storage/file.js'
export { isMongoError } from './error-catalog.js'
