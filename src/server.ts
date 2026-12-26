export { NodeGridFSBucket, GridFSBucketReadStream, GridFSBucketWriteStream } from './gridfs-node.js'
export type {
  ShardedDatabaseStats,
  ShardDatabaseStats,
  ShardedListDatabasesResult,
} from './shard-databases.js'
export type { ShardOwnership, ShardedDataDistribution } from './shard-distribution.js'
export { startConfigMember, type ConfigMemberOptions } from './config-member.js'
export { startShardMember, type ShardMemberOptions } from './shard-member.js'
export type { ShardNetwork, ShardEndpoint } from './shard-network.js'
export type { ConfigReplicaSet, ConfigServer } from './config-servers.js'
export type { ConfigStatus } from './config-engine.js'
export {
  startShardedCluster,
  type ShardedClusterOptions,
  type ShardServer,
  type ShardReplicaMember,
} from './sharded-cluster.js'
export { startReplicaMember, type ReplicaMemberOptions } from './replica-member.js'
export type { PeerTLS, ReplicaPeer } from './peer-transport.js'
export { startReplicaSet, type ReplicaSetOptions, type ReplicaSetMember } from './replica-set.js'
export type { AuthenticationRestriction } from './restrictions.js'
export type { ServerTLS } from './tls.js'
export type { ServerAuth, StoredServerAuth, ServerUser, X509User } from './scram.js'
export type { DatabaseRole, ServerRole, RoleResource, RolePrivilege } from './roles.js'
import { listen, type ServerOptions } from './listener.js'
export type { WireCompressor } from './wire-compression.js'
export type { ServerOptions }
export function startServer(options: ServerOptions = {}) {
  return listen(options)
}
export {
  startProcessReplicaSet,
  type ProcessReplicaSetOptions,
  type ProcessReplicaMember,
} from './process-replica-set.js'
