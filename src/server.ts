export {
  NodeGridFSBucket,
  GridFSBucketReadStream,
  GridFSBucketWriteStream,
} from './storage/gridfs-node.js'
export type {
  ShardedDatabaseStats,
  ShardDatabaseStats,
  ShardedListDatabasesResult,
} from './sharding/shard-databases.js'
export type { ShardOwnership, ShardedDataDistribution } from './sharding/shard-distribution.js'
export { startConfigMember, type ConfigMemberOptions } from './cluster/config-member.js'
export { startShardMember, type ShardMemberOptions } from './sharding/shard-member.js'
export type { ShardNetwork, ShardEndpoint } from './sharding/shard-network.js'
export type { ConfigReplicaSet, ConfigServer } from './cluster/config-servers.js'
export type { ConfigStatus } from './cluster/config-engine.js'
export {
  startShardedCluster,
  type ShardedClusterOptions,
  type ShardServer,
  type ShardReplicaMember,
} from './sharding/sharded-cluster.js'
export { startReplicaMember, type ReplicaMemberOptions } from './replication/replica-member.js'
export type { PeerTLS, ReplicaPeer } from './replication/peer-transport.js'
export {
  startReplicaSet,
  type ReplicaSetOptions,
  type ReplicaSetMember,
} from './replication/replica-set.js'
export type { AuthenticationRestriction } from './query/restrictions.js'
export type { ServerTLS } from './security/tls.js'
export type { ServerAuth, StoredServerAuth, ServerUser, X509User } from './security/scram.js'
export type { DatabaseRole, ServerRole, RoleResource, RolePrivilege } from './security/roles.js'
import { listen, type ServerOptions } from './network/listener.js'
export type { WireCompressor } from './network/wire-compression.js'
export type { ServerOptions }
export function startServer(options: ServerOptions = {}) {
  return listen(options)
}
export {
  startProcessReplicaSet,
  type ProcessReplicaSetOptions,
  type ProcessReplicaMember,
} from './replication/process-replica-set.js'
