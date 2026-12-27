export type { ReIndexOptions, ReIndexResult } from './reindex.js'
export type { CollectionIdentity } from './collection-uuid.js'
export type {
  ValidateDBMetadataOptions,
  ValidateDBMetadataResult,
  ApiVersionError,
} from './api-metadata.js'
export type { ClusteredIndex } from './clustered.js'
export * from './gridfs.js'
export type {
  QueryStatsConfiguration,
  QueryStatsOptions,
  QueryStatsEntry,
  QueryStatsMetrics,
} from './query-stats.js'
export type {
  AnalyzeShardKeyOptions,
  AnalyzeShardKeyResult,
  KeyCharacteristics,
  ShardKeyPattern,
} from './analyze-shard-key.js'
export type { QueryAnalyzerOptions, QueryAnalyzerResult, SampledQuery } from './query-sampling.js'
export type { ListClusterCatalogOptions, ClusterCatalogEntry } from './cluster-catalog.js'
export type { DbHashOptions, DbHashResult } from './db-hash.js'
export type {
  DataSizeOptions,
  DataSizeResult,
  SplitVectorOptions,
  SplitVectorResult,
} from './range-stats.js'
export type { FsyncOptions, FsyncResult, FsyncLockResult, FsyncUnlockResult } from './backup.js'
export type { ValidateOptions, MetadataValidation, ValidationReport } from './validate.js'
export type { AggregationLimits } from './aggregation-memory.js'
export type { ReadConcern, SnapshotHistoryOptions } from './read-concern.js'
export type { CurrentOpOptions, CurrentOperation, CursorInfo } from './operations.js'
export type {
  QuerySettings,
  QueryIndexHints,
  RepresentativeQuery,
  SettingsTarget,
  QueryConfiguration,
} from './query-settings.js'
export type { PlanCacheEntry, IndexFilter } from './plan-cache.js'
export type { PlanCacheShape } from './plan-shape.js'
export type { EmbeddedSession, SessionOptions } from './embedded-session.js'
export type { SessionId, SessionRecord } from './sessions.js'
export type { JoinStrategy } from './equality-join.js'
export type { WritePlan } from './explain.js'
export type { IncrementalOptions } from './incremental.js'
export type { RenameOptions } from './rename.js'
export type {
  ListDatabasesOptions,
  ListDatabasesResult,
  DatabaseNamesResult,
  ListCollectionsOptions,
  CollectionName,
  CollectionInfo,
} from './catalog.js'
export type { ClientTransactionOptions } from './transaction-state.js'
export type { DatabaseStatsOptions } from './statistics.js'
export type { CountOptions, CountPlan } from './count.js'
export type { CappedLimit } from './capped.js'
export type { TimeSeriesOptions, TimeSeriesModification } from './timeseries.js'
export * from './public-bson.js'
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
} from './changes.js'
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
} from './collection.js'
export { Cursor, type FindOptions } from './cursor.js'
export { MongoError, MongoInvalidArgumentError, type Sort, type IndexKey } from './values.js'
export type { IndexOptions, IndexSpec, Plan } from './indexes.js'
export type { Storage } from './storage.js'
export { EJSON } from './ejson.js'
export type { AggregateOptions } from './aggregate.js'
export type { QueryOptions, Collation } from './options.js'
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
export type { CreateOptions } from './indexes.js'
export type { TTLStats, Expiration } from './ttl.js'
export {
  IndexConversionError,
  type IndexViolation,
  type ModifyCollectionOptions,
  type ModifyCollectionResult,
} from './collmod.js'
export { FileCommitError } from './file.js'
export { isMongoError } from './error-catalog.js'
