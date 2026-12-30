import { check, type Doc } from '../values.js'

type Options = {
  public?: boolean
  adminOnly?: boolean
  secondary?: 'always' | 'optIn'
  stable?: boolean
}

function catalog(router: boolean) {
  const entries = new Map<string, Doc>()
  function register(options: Options, commands: Record<string, string>) {
    for (const [name, help] of Object.entries(commands)) {
      entries.set(name, {
        help,
        requiresAuth: !options.public,
        secondaryOk: options.secondary === 'always',
        adminOnly: !!options.adminOnly,
        ...(options.secondary === 'optIn' && { secondaryOverrideOk: true }),
        apiVersions: options.stable ? ['1'] : [],
        deprecatedApiVersions: [],
      })
    }
  }
  const secondary = router ? 'always' : 'optIn'
  register(
    { public: true, secondary: 'always' },
    {
      buildInfo: 'Report server version and build details',
      connectionStatus: 'List the authenticated users and roles for this connection',
      isMaster: 'Report topology and connection limits using the legacy handshake',
      listCommands: 'Describe the commands available on this server',
    },
  )
  register(
    { public: true, secondary: 'always', stable: true },
    {
      hello: 'Report topology and negotiate connection capabilities',
      ping: 'Check that the server responds',
      authenticate: 'Authenticate with a client certificate',
      saslStart: 'Start a SASL conversation',
      saslContinue: 'Continue a SASL conversation',
    },
  )
  register(
    { stable: true },
    {
      collMod: 'Change collection or index options',
      create: 'Create a collection or view',
      createIndexes: 'Build indexes on a collection',
      delete: 'Remove documents matching the supplied filters',
      dropIndexes: 'Remove indexes from a collection',
      insert: 'Add documents to a collection',
      update: 'Modify documents matching the supplied filters',
    },
  )
  register(
    { stable: true, secondary: router ? 'always' : undefined },
    {
      drop: 'Remove a collection or view',
      dropDatabase: 'Remove the current database',
      findAndModify: 'Modify or remove a single document and return its value',
    },
  )
  register(
    { stable: true, secondary: 'optIn' },
    {
      explain: 'Describe how the server plans or executes an operation',
      find: 'Open a cursor for matching documents',
    },
  )
  register(
    { stable: true, secondary },
    {
      aggregate: 'Run an aggregation pipeline',
      count: 'Count matching documents',
      listCollections: 'List the collections and views in a database',
      listIndexes: 'List indexes on a collection',
    },
  )
  register(
    { stable: true, secondary: 'always' },
    {
      endSessions: 'Mark logical sessions for removal',
      getMore: 'Read the next batch from a cursor',
      killCursors: 'Close the specified cursors',
      refreshSessions: 'Refresh the last use time of logical sessions',
    },
  )
  register({ stable: true, adminOnly: true }, { bulkWrite: 'Apply writes across namespaces' })
  register(
    { stable: true, adminOnly: true, secondary: router ? 'always' : undefined },
    {
      abortTransaction: 'Discard changes in a transaction',
      commitTransaction: 'Commit changes in a transaction',
    },
  )
  register(
    { stable: true, adminOnly: true, secondary },
    {
      listDatabases: 'List databases visible to the caller',
    },
  )
  register(
    {},
    {
      convertToCapped: 'Convert a collection to a capped collection',
      createRole: 'Create a role',
      createUser: 'Create a database user',
      dropAllRolesFromDatabase: 'Remove all custom roles in a database',
      dropAllUsersFromDatabase: 'Remove all users in a database',
      dropRole: 'Remove a custom role',
      dropUser: 'Remove a database user',
      grantPrivilegesToRole: 'Add privileges to a role',
      grantRolesToRole: 'Add inherited roles to a role',
      grantRolesToUser: 'Grant roles to a user',
      revokePrivilegesFromRole: 'Remove privileges from a role',
      revokeRolesFromRole: 'Remove inherited roles from a role',
      revokeRolesFromUser: 'Revoke roles from a user',
      updateRole: 'Change a custom role',
      updateUser: 'Change a database user',
    },
  )
  register(
    { secondary: router ? 'always' : undefined },
    {
      splitVector: 'Suggest split points for a key range',
    },
  )
  register({ secondary }, { distinct: 'List distinct values of a field' })
  register(
    { secondary: 'optIn' },
    {
      planCacheClear: 'Clear cached query plans',
      planCacheClearFilters: 'Remove index filters',
      planCacheListFilters: 'List index filters',
      planCacheSetFilter: 'Limit index selection for a query shape',
      rolesInfo: 'Describe roles and their privileges',
      usersInfo: 'Describe database users',
    },
  )
  register(
    { secondary: 'always' },
    {
      collStats: 'Report collection statistics',
      dataSize: 'Estimate the size of a range of documents',
      dbStats: 'Report database statistics',
      killAllSessions: 'Terminate sessions for the supplied users',
      killAllSessionsByPattern: 'Terminate sessions matching a pattern',
      killSessions: 'Terminate the specified sessions',
      serverStatus: 'Report server metrics',
      startSession: 'Create a logical session',
      validate: 'Check collection and index consistency',
      validateDBMetadata: 'Check stored definitions against a Stable API version',
    },
  )
  register(
    { adminOnly: true },
    {
      configureQueryAnalyzer: 'Configure query sampling for a collection',
      removeQuerySettings: 'Remove settings for a query shape',
      renameCollection: 'Rename a collection',
      setDefaultRWConcern: 'Set default read and write concerns',
      setQuerySettings: 'Configure a query shape',
    },
  )
  register(
    { adminOnly: true, secondary: router ? undefined : 'always' },
    {
      analyzeShardKey: 'Report candidate shard key statistics',
      getDefaultRWConcern: 'Read default read and write concerns',
    },
  )
  const admin = { adminOnly: true, secondary: 'always' } as const
  register(admin, {
    currentOp: 'List current server operations',
    getParameter: 'Read server parameters',
    killOp: 'Interrupt an active operation',
    setParameter: 'Change runtime server parameters',
  })
  if (router) {
    register(admin, {
      addShardToZone: 'Assign a shard to a zone',
      clearJumboFlag: 'Clear the jumbo flag on a chunk',
      listShards: 'List shards in the cluster',
      moveChunk: 'Move a chunk to another shard',
      removeShardFromZone: 'Remove a shard from a zone',
      shardCollection: 'Partition a collection using a shard key',
      split: 'Split a chunk',
      updateZoneKeyRange: 'Assign or remove a zone for a key range',
    })
    register(
      { adminOnly: true },
      {
        balancerCollectionStatus: 'Report the balancing status of a collection',
        balancerStart: 'Start the balancer',
        balancerStatus: 'Report balancer activity',
        balancerStop: 'Stop the balancer',
        configureCollectionBalancing: 'Change balancing options for a collection',
        enableSharding: 'Initialize sharding for a database',
        mergeChunks: 'Combine adjacent chunks',
        moveCollection: 'Move an unsharded collection',
        movePrimary: 'Move the primary shard for a database',
        moveRange: 'Move a key range to another shard',
        refineCollectionShardKey: 'Extend a shard key',
        reshardCollection: 'Redistribute a collection using a new shard key',
        setAllowMigrations: 'Control migrations for a collection',
        unshardCollection: 'Consolidate a collection on one shard',
      },
    )
  } else {
    register({}, { cloneCollectionAsCapped: 'Copy a collection into a capped collection' })
    register(
      { secondary: 'always' },
      {
        dbHash: 'Compute collection and database hashes',
        reIndex: 'Rebuild the indexes of a standalone collection',
      },
    )
    register(admin, {
      fsync: 'Flush pending writes and optionally lock the server',
      fsyncUnlock: 'Release a backup lock',
      replSetFreeze: 'Suspend election candidacy',
      replSetGetConfig: 'Read the replica set configuration',
      replSetGetRBID: 'Read the rollback identifier',
      replSetGetStatus: 'Report replica set member status',
      replSetReconfig: 'Change the replica set configuration',
      replSetStepDown: 'Relinquish the primary role',
      replSetStepUp: 'Request election as primary',
    })
  }
  return Object.fromEntries([...entries].sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0)))
}

const serverCommands = catalog(false)
const routerCommands = catalog(true)

export function listCommands(cmd: Doc, router: boolean) {
  check(Object.keys(cmd)[0] === 'listCommands', 'Unknown command', 59)
  check(!Object.hasOwn(cmd, 'writeConcern'), 'Command does not support writeConcern', 72)
  return { commands: router ? routerCommands : serverCommands }
}

const aliases = new Map(
  ['isMaster', 'findAndModify', 'buildInfo', 'dbStats', 'collStats', 'dbHash', 'dataSize'].map(
    (name) => [name.toLowerCase(), name],
  ),
)

export function commandInfo(name: string, router: boolean) {
  const commands = router ? routerCommands : serverCommands
  const key = aliases.get(name) ?? name
  return Object.hasOwn(commands, key) ? commands[key] : undefined
}
