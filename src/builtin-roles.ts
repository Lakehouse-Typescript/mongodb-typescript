import type { DatabaseRole, RolePrivilege, RoleResource } from './roles.js'

// Built-in roles expose flattened grants in rolesInfo. Keep shared grants
// together so a role composed from several others has one row per resource.
export function mergePrivileges(grants: RolePrivilege[]) {
  const combined = new Map<string, { resource: RoleResource; actions: Set<string> }>()
  for (const { resource, actions } of grants) {
    const key = JSON.stringify(resource)
    const entry = combined.get(key) ?? { resource, actions: new Set<string>() }
    for (const action of actions) {
      if (action === 'anyAction') entry.actions.clear()
      if (!entry.actions.has('anyAction')) entry.actions.add(action)
    }
    combined.set(key, entry)
  }
  return [...combined.values()].map(({ resource, actions }) => ({
    resource,
    actions: [...actions].sort(),
  }))
}
const privilege = (resource: RoleResource, actions: string[]): RolePrivilege => ({
  resource,
  actions,
})
const scope = (db: string, actions: string[], collection = '') =>
  privilege({ db, collection }, actions)
const cluster = (actions: string[]) => privilege({ cluster: true }, actions)
const buckets = (actions: string[]) => privilege({ system_buckets: '' }, actions)
const any = (actions: string[]) => privilege({ anyResource: true }, actions)

const read = [
  'changeStream',
  'collStats',
  'dbHash',
  'dbStats',
  'find',
  'killCursors',
  'listCollections',
  'listIndexes',
  'listSearchIndexes',
  'planCacheRead',
]
const writeActions = [
  'cleanupStructuredEncryptionData',
  'compactStructuredEncryptionData',
  'convertToCapped',
  'createCollection',
  'createIndex',
  'createSearchIndexes',
  'dropCollection',
  'dropIndex',
  'dropSearchIndex',
  'insert',
  'updateSearchIndex',
  'remove',
  'renameCollectionSameDB',
  'update',
]
const readWrite = [...read, ...writeActions]
const administration = [
  'analyze',
  'bypassDocumentValidation',
  'collMod',
  'collStats',
  'compact',
  'configureQueryAnalyzer',
  'convertToCapped',
  'createCollection',
  'createIndex',
  'createSearchIndexes',
  'dbStats',
  'dropCollection',
  'dropDatabase',
  'dropIndex',
  'dropSearchIndex',
  'enableProfiler',
  'listCollections',
  'listIndexes',
  'listSearchIndexes',
  'updateSearchIndex',
  'planCacheIndexFilter',
  'planCacheRead',
  'planCacheWrite',
  'reIndex',
  'renameCollectionSameDB',
  'storageDetails',
  'validate',
]
const profile = [...read, 'createCollection', 'dropCollection', 'convertToCapped']
const users = [
  'changeCustomData',
  'changePassword',
  'createRole',
  'createUser',
  'dropRole',
  'dropUser',
  'grantRole',
  'revokeRole',
  'setAuthenticationRestriction',
  'viewRole',
  'viewUser',
]
const sharding = [
  'analyzeShardKey',
  'enableSharding',
  'moveCollection',
  'refineCollectionShardKey',
  'reshardCollection',
  'unshardCollection',
]
function data(db: string, actions: string[]) {
  return [scope(db, actions), scope(db, actions, 'system.js')]
}
function dbAdmin(db: string) {
  return [scope(db, administration), scope(db, profile, 'system.profile')]
}
const databaseRoles = new Map<string, (db: string) => RolePrivilege[]>([
  ['read', (db) => data(db, read)],
  ['readWrite', (db) => data(db, readWrite)],
  ['dbAdmin', dbAdmin],
  ['userAdmin', (db) => [scope(db, users)]],
  ['dbOwner', (db) => [...data(db, readWrite), ...dbAdmin(db), scope(db, users)]],
  ['enableSharding', () => [scope('', sharding)]],
])
const globalData = (actions: string[]) => [
  ...data('', actions),
  cluster(['listDatabases']),
  buckets(actions),
]
const globalAdmin = [
  ...dbAdmin(''),
  cluster(['listDatabases', 'applyOps']),
  buckets(administration.filter((a) => a !== 'configureQueryAnalyzer')),
]
const indexes = ['createIndex', 'createSearchIndexes', 'dropIndex', 'dropSearchIndex']
const globalUsers = [
  scope('', [...users, 'listCachedAndActiveUsers']),
  scope('local', users),
  scope('config', users),
  cluster(['authSchemaUpgrade', 'invalidateUserCache', 'listDatabases', 'viewUser']),
  ...['system.users', 'system.roles'].map((name) => scope('admin', [...read, ...indexes], name)),
  scope('', read, 'system.users'),
  scope('admin', read, 'system.version'),
  scope('admin', read, 'system.backup_users'),
]
const host = [
  cluster([
    'applicationMessage',
    'auditConfigure',
    'compact',
    'connPoolSync',
    'dropConnections',
    'flushRouterConfig',
    'fsync',
    'invalidateUserCache',
    'killAnyCursor',
    'killAnySession',
    'killop',
    'logRotate',
    'oidcListKeys',
    'oidcRefreshKeys',
    'oidReset',
    'replSetResizeOplog',
    'resync',
    'rotateCertificates',
    'setParameter',
    'shutdown',
    'touch',
    'trafficRecord',
    'unlock',
  ]),
  scope('', ['killCursors']),
]
const stats = ['collStats', 'dbStats', 'getDatabaseVersion', 'getShardVersion', 'indexStats']
const election = ['replset.election', 'replset.minvalid']
const monitor = [
  ...data('config', read),
  ...data('local', read),
  cluster([
    'listClusterCatalog',
    'allCollectionStats',
    'connPoolStats',
    'getDefaultRWConcern',
    'getCmdLineOpts',
    'getLog',
    'getParameter',
    'getShardMap',
    'hostInfo',
    'inprog',
    'listDatabases',
    'listSampledQueries',
    'listSessions',
    'listShards',
    'netstat',
    'operationMetrics',
    'queryStatsRead',
    'queryStatsReadTransformed',
    'replSetGetConfig',
    'replSetGetStatus',
    'serverStatus',
    'shardedDataDistribution',
    'shardingState',
    'top',
    'useUUID',
  ]),
  scope('', stats),
  buckets(stats),
  scope('config', stats),
  scope('local', stats),
  scope('config', stats, 'system.sessions'),
  ...['system.replset', ...election].map((n) => scope('local', ['find'], n)),
  scope('', ['find'], 'system.profile'),
]
const shardActions = [
  ...sharding,
  'clearJumboFlag',
  'configureQueryAnalyzer',
  'moveChunk',
  'splitChunk',
  'splitVector',
]
const writes = ['insert', 'remove', 'update']
const manager = [
  ...data('config', read),
  cluster([
    'addShard',
    'appendOplogNote',
    'applicationMessage',
    'checkMetadataConsistency',
    'cleanupOrphaned',
    'flushRouterConfig',
    'getClusterParameter',
    'getDefaultRWConcern',
    'listSessions',
    'listShards',
    'querySettings',
    'removeShard',
    'replSetConfigure',
    'replSetGetConfig',
    'replSetGetStatus',
    'replSetStateChange',
    'resync',
    'runTenantMigration',
    'setClusterParameter',
    'setDefaultRWConcern',
    'setFeatureCompatibilityVersion',
    'transitionFromDedicatedConfigServer',
    'transitionToDedicatedConfigServer',
    'setChangeStreamState',
    'getChangeStreamState',
  ]),
  scope('', shardActions),
  buckets(shardActions),
  scope('config', [...shardActions, ...writes]),
  scope('local', [...shardActions, ...writes]),
  scope('local', read, 'system.replset'),
  scope('local', read, 'system.healthlog'),
  any(['dbCheck']),
  ...election.map((n) => scope('local', writes, n)),
]
const clusterAdmin = [
  ...monitor,
  ...manager,
  ...host,
  scope('', ['dropDatabase']),
  any(['exportCollection', 'importCollection']),
]
const backupRead = [
  any(['collStats', 'listCollections', 'listIndexes', 'listSearchIndexes']),
  scope('', ['find']),
  buckets(['find']),
  cluster(['getParameter', 'listDatabases', 'useUUID']),
  scope('config', ['find']),
  scope('local', ['find']),
  ...election.map((n) => scope('local', ['find'], n)),
  ...['system.js', 'system.users', 'system.profile'].map((n) => scope('', ['find'], n)),
  ...['system.backup_users', 'system.roles', 'system.version'].map((n) =>
    scope('admin', ['find'], n),
  ),
  scope('config', ['find'], 'settings'),
]
const backup = [
  ...backupRead,
  cluster(['appendOplogNote', 'serverStatus', 'setUserWriteBlockMode']),
  scope('config', ['insert', 'update'], 'settings'),
]
const restoreActions = [
  'bypassDocumentValidation',
  'collMod',
  'convertToCapped',
  'createCollection',
  'createIndex',
  'createSearchIndexes',
  'dropCollection',
  'insert',
  'updateSearchIndex',
]
const restore = [
  cluster([
    'bypassWriteBlockingMode',
    'forceUUID',
    'getParameter',
    'setUserWriteBlockMode',
    'useUUID',
    'applyOps',
  ]),
  scope('local', restoreActions),
  scope('config', restoreActions),
  buckets(restoreActions),
  ...['system.replset', ...election].map((n) => scope('local', restoreActions, n)),
  any(['listCollections']),
  scope('', [...restoreActions, ...users]),
  scope('', restoreActions, 'system.js'),
  scope('admin', ['find'], 'tempusers'),
  scope('admin', ['find'], 'temproles'),
  scope('admin', restoreActions, 'system.backup_users'),
  scope('admin', [...restoreActions, 'find'], 'system.version'),
  scope('', [...restoreActions, 'find', 'remove', 'update'], 'system.users'),
  scope('admin', ['createIndex'], 'system.roles'),
  scope('', ['dropCollection'], 'system.views'),
]
const direct = [cluster(['issueDirectShardOperations'])]
const root = [
  ...globalData(readWrite),
  ...globalAdmin,
  ...globalUsers,
  ...clusterAdmin,
  ...backup,
  ...restore,
  ...direct,
  cluster(['bypassDefaultMaxTimeMS', 'useTenant']),
  any(['validate']),
  scope('config', ['find', 'remove'], 'system.preimages'),
  scope('config', ['find', ...writes], 'system.change_collection'),
]
const adminRoles = new Map<string, RolePrivilege[]>([
  ['readAnyDatabase', globalData(read)],
  ['readWriteAnyDatabase', globalData(readWrite)],
  ['dbAdminAnyDatabase', globalAdmin],
  ['userAdminAnyDatabase', globalUsers],
  ['clusterMonitor', monitor],
  ['clusterManager', manager],
  ['hostManager', host],
  ['clusterAdmin', clusterAdmin],
  ['directShardOperations', direct],
  ['backup', backup],
  ['restore', restore],
  ['root', root],
  ['__queryableBackup', backupRead],
  ['__system', [any(['anyAction'])]],
])
export function builtInNames(db: string) {
  return db === 'admin'
    ? [...databaseRoles.keys(), ...adminRoles.keys()]
    : [...databaseRoles.keys()]
}
export function builtIn({ db, role }: DatabaseRole) {
  return databaseRoles.has(role) || (db === 'admin' && adminRoles.has(role))
}
export function builtInPrivileges({ db, role }: DatabaseRole) {
  const grants =
    databaseRoles.get(role)?.(db) ?? (db === 'admin' ? adminRoles.get(role) : undefined)
  return grants && mergePrivileges(grants)
}
export const supportedActions = new Set(['changeOwnPassword', 'changeOwnCustomData'])
for (const role of builtInNames('admin'))
  for (const grant of builtInPrivileges({ role, db: 'admin' })!)
    for (const action of grant.actions) supportedActions.add(action)
