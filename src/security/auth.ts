import { authorizeUUID, uuidReads } from '../catalog/collection-uuid.js'
import { modelsFromCommand } from '../client.js'
import { manageRoles, roleCommand } from './role-commands.js'
import { permits } from './roles.js'
import { AsyncLocalStorage } from 'node:async_hooks'
import { roleContext } from '../query/options.js'
import { Binary, hex, UUID } from '../bson/bson.js'
import type { Socket } from 'node:net'
import type { Connection } from '../operations.js'
import { Authentication, type Principal } from './scram.js'
import type { AccountDirectory } from './user-store.js'
import { manageUsers, status, userCommand } from './user-commands.js'
import { check, object, MongoError, type Doc } from '../values.js'

export const grants = new AsyncLocalStorage<Doc[]>()
roleContext.current = () => grants.getStore()
const collectionActions = new Map(
  Object.entries({
    find: 'find',
    count: 'find',
    distinct: 'find',
    listIndexes: 'listIndexes',
    collStats: 'collStats',
    collstats: 'collStats',
    planCacheListFilters: 'planCacheRead',
    planCacheClear: 'planCacheWrite',
    planCacheSetFilter: 'planCacheIndexFilter',
    planCacheClearFilters: 'planCacheIndexFilter',
    insert: 'insert',
    update: 'update',
    delete: 'remove',
    create: 'createCollection',
    drop: 'dropCollection',
    createIndexes: 'createIndex',
    dropIndexes: 'dropIndex',
    collMod: 'collMod',
    convertToCapped: 'convertToCapped',
    validate: 'validate',
    reIndex: 'reIndex',
  }),
)
const publicCommands = new Set(['ping', 'buildinfo', 'listcommands'])
function requireAccess(ok: unknown): asserts ok {
  check(ok, 'Not authorized to execute this command', 13)
}
function access(p: Principal, action: string, db: string, name: unknown) {
  requireAccess(typeof db === 'string' && typeof name === 'string' && permits(p, action, db, name))
}
function namespace(value: unknown) {
  requireAccess(typeof value === 'string')
  const dot = value.indexOf('.')
  requireAccess(dot > 0 && dot < value.length - 1)
  return { db: value.slice(0, dot), coll: value.slice(dot + 1) }
}
function scopeNames(p: Principal, cmd: Doc, db?: string) {
  const names: string[] = []
  let wildcard = false,
    allBuckets = false
  for (const { resource: r } of p.privileges) {
    if ('anyResource' in r) return
    if ('system_buckets' in r) {
      if (db === undefined) {
        if (r.db) names.push(r.db)
        else return
      } else if (!r.db || r.db === db) {
        if (r.system_buckets) names.push('system.buckets.' + r.system_buckets)
        else allBuckets = true
      }
      continue
    }
    if (!('db' in r)) continue
    if (db === undefined) {
      if (r.db) names.push(r.db)
      else if (r.collection) return
      else wildcard = true
    } else if (r.db === db || (!r.db && (r.collection || (db !== 'local' && db !== 'config')))) {
      if (r.collection) names.push(r.collection)
      else wildcard = true
    }
  }
  const named = { name: { $in: names } }
  const exact = allBuckets ? { $or: [named, { name: /^system\.buckets\./ }] } : named
  const scope = wildcard
    ? {
        $or: [
          exact,
          db === undefined
            ? { name: { $nin: ['config', 'local'] } }
            : { name: { $not: /^system\./ } },
        ],
      }
    : exact
  cmd.filter = cmd.filter == null ? scope : { $and: [scope, cmd.filter] }
}
function sessions(account: Principal, spec: Doc) {
  const all = permits(account, 'listSessions')
  if (!object(spec) || spec.allUsers) {
    requireAccess(all)
    return
  }
  if (spec.users == null || (Array.isArray(spec.users) && !spec.users.length))
    spec.users = [{ user: account.user, db: account.db }]
  else if (!all)
    requireAccess(
      Array.isArray(spec.users) &&
        spec.users.every((p: Doc) => p?.user === account.user && p.db === account.db),
    )
}
function pipeline(p: Principal, db: string, source: unknown, stages: unknown, bypass = false) {
  if (!Array.isArray(stages)) return
  for (const stage of stages) {
    if (!object(stage)) continue
    for (const key of ['$listSessions', '$listLocalSessions'])
      if (Object.hasOwn(stage, key)) sessions(p, stage[key])
    if ('$currentOp' in stage) requireAccess(permits(p, 'inprog'))
    if ('$shardedDataDistribution' in stage) requireAccess(permits(p, 'shardedDataDistribution'))
    if ('$queryStats' in stage)
      requireAccess(
        permits(p, 'queryStatsRead') ||
          (stage.$queryStats?.transformIdentifiers?.algorithm === 'hmac-sha-256' &&
            permits(p, 'queryStatsReadTransformed')),
      )
    if ('$listSampledQueries' in stage) requireAccess(permits(p, 'listSampledQueries'))
    if ('$querySettings' in stage) requireAccess(permits(p, 'querySettings'))
    if ('$listClusterCatalog' in stage)
      requireAccess(
        db === 'admin' ? permits(p, 'listClusterCatalog') : permits(p, 'listCollections', db),
      )
    for (const [key, action] of [
      ['$indexStats', 'indexStats'],
      ['$collStats', 'collStats'],
      ['$planCacheStats', 'planCacheRead'],
    ])
      if (key in stage) access(p, action, db, source)
    if ('$changeStream' in stage) {
      if (stage.$changeStream?.allChangesForCluster) {
        access(p, 'changeStream', '', '')
        access(p, 'find', '', '')
      } else access(p, 'changeStream', db, source === 1 ? '' : source)
    }
    for (const key of ['$out', '$merge']) {
      if (!Object.hasOwn(stage, key)) continue
      const target = key === '$merge' && object(stage[key]) ? stage[key].into : stage[key]
      const targetDB = object(target) && target.db ? target.db : db,
        coll = object(target) ? target.coll : target
      access(p, 'insert', targetDB, coll)
      access(p, key === '$out' ? 'remove' : 'update', targetDB, coll)
      if (bypass) access(p, 'bypassDocumentValidation', targetDB, coll)
    }
    for (const join of [stage.$lookup, stage.$graphLookup, stage.$unionWith]) {
      if (typeof join === 'string') access(p, 'find', db, join)
      else if (object(join)) {
        for (const name of [join.from, join.coll]) if (name != null) access(p, 'find', db, name)
        pipeline(p, db, join.from ?? join.coll, join.pipeline, bypass)
      }
    }
    if (object(stage.$facet))
      for (const branch of Object.values(stage.$facet)) pipeline(p, db, source, branch, bypass)
  }
}
function bindSession(p: Principal, id: unknown) {
  if (!object(id)) return
  if (id.uid != null) {
    requireAccess(
      id.uid instanceof Binary &&
        id.uid.sub_type === 0 &&
        Buffer.from(id.uid.buffer).equals(p.uid.buffer),
    )
  }
  id.uid = p.uid
}

function authorize(account: Principal, cmd: Doc, db: string, op: string): void {
  const name = cmd[op]
  if (op === 'refreshSessions' || op === 'endSessions' || op === 'killSessions') {
    if (Array.isArray(name)) {
      if (op === 'killSessions' && !name.length) requireAccess(permits(account, 'killAnySession'))
      for (const id of name) bindSession(account, id)
    }
    return
  }
  if (name instanceof UUID && uuidReads.has(op)) {
    requireAccess(permits(account, 'useUUID'))
    // Authorize the name from the read snapshot, including after a rename.
    Reflect.set(cmd, authorizeUUID, (coll: string) =>
      access(account, collectionActions.get(op)!, db, coll),
    )
    return
  }
  const readableView =
    (op === 'create' || op === 'collMod') &&
    typeof name === 'string' &&
    permits(account, 'find', db, name)
  if (op === 'aggregate' || readableView)
    pipeline(account, db, name, cmd.pipeline, cmd.bypassDocumentValidation)
  if (op === 'validateDBMetadata') return access(account, 'validate', cmd.db ?? '', '')
  if (op === 'currentOp') return requireAccess(permits(account, 'inprog'))
  if (op === 'killOp') return requireAccess(permits(account, 'killop'))
  if (op === 'setQuerySettings' || op === 'removeQuerySettings')
    return requireAccess(permits(account, 'querySettings'))
  if (op === 'killAllSessions' || op === 'killAllSessionsByPattern')
    return requireAccess(permits(account, 'killAnySession'))
  if (op === 'getMore' || op === 'killCursors') return // Dispatch enforces cursor ownership.
  if (['startSession', 'commitTransaction', 'abortTransaction'].includes(op)) return
  if (op === 'listShards') return requireAccess(permits(account, 'listShards'))
  if (op === 'balancerStart' || op === 'balancerStop')
    return access(account, 'update', 'config', 'settings')
  if (op === 'balancerStatus') return access(account, 'find', 'config', 'settings')
  if (op === 'balancerCollectionStatus') {
    const target = namespace(name)
    return access(account, 'enableSharding', target.db, target.coll)
  }
  if (op === 'configureCollectionBalancing' || op === 'setAllowMigrations') {
    const target = namespace(name)
    if (op === 'configureCollectionBalancing') access(account, 'splitChunk', target.db, target.coll)
    if (
      op === 'setAllowMigrations' ||
      cmd.defragmentCollection ||
      Object.hasOwn(cmd, 'enableBalancing')
    )
      access(account, 'moveChunk', target.db, target.coll)
    return
  }
  if (op === 'moveRange' || op === 'clearJumboFlag') {
    const target = namespace(name)
    return access(account, op === 'moveRange' ? 'moveChunk' : op, target.db, target.coll)
  }
  if (['addShardToZone', 'removeShardFromZone', 'updateZoneKeyRange'].includes(op)) {
    if (permits(account, 'enableSharding')) return
    if (op === 'updateZoneKeyRange') {
      access(account, 'find', 'config', 'shards')
      for (const action of ['find', 'update', 'remove']) access(account, action, 'config', 'tags')
    } else {
      access(account, 'update', 'config', 'shards')
      if (op === 'removeShardFromZone') access(account, 'find', 'config', 'tags')
    }
    return
  }
  if (op === 'enableSharding') return access(account, 'enableSharding', name, '')
  if (op === 'movePrimary') return access(account, 'moveChunk', name, '')
  if (
    [
      'shardCollection',
      'analyzeShardKey',
      'configureQueryAnalyzer',
      'refineCollectionShardKey',
      'reshardCollection',
      'split',
      'moveChunk',
      'mergeChunks',
      'unshardCollection',
      'moveCollection',
    ].includes(op)
  ) {
    const target = namespace(name)
    const action =
      op === 'shardCollection'
        ? 'enableSharding'
        : op === 'split' || op === 'mergeChunks'
          ? 'splitChunk'
          : op
    return access(account, action, target.db, target.coll)
  }
  if (op === 'dataSize' || op === 'datasize' || op === 'splitVector') {
    const target = namespace(name)
    return access(account, op === 'splitVector' ? 'splitVector' : 'find', target.db, target.coll)
  }
  if (op === 'fsyncUnlock') return requireAccess(permits(account, 'unlock'))
  if (op === 'replSetReconfig') return requireAccess(permits(account, 'replSetConfigure'))
  if (['replSetStepUp', 'replSetStepDown', 'replSetFreeze'].includes(op))
    return requireAccess(permits(account, 'replSetStateChange'))
  if (op === 'replSetGetRBID') return requireAccess(permits(account, 'internal'))
  if (
    [
      'replSetGetStatus',
      'getDefaultRWConcern',
      'setDefaultRWConcern',
      'replSetGetConfig',
      'serverStatus',
      'getParameter',
      'setParameter',
      'fsync',
    ].includes(op)
  )
    return requireAccess(permits(account, op))
  if (op === 'listDatabases') {
    if (permits(account, 'listDatabases') && !cmd.authorizedDatabases) return
    requireAccess(cmd.authorizedDatabases !== false && cmd.authorizedDatabases !== 0)
    return scopeNames(account, cmd)
  }
  if (op === 'listCollections') {
    if (permits(account, op, db)) return
    requireAccess(cmd.nameOnly && cmd.authorizedCollections)
    return scopeNames(account, cmd, db)
  }
  if (op === 'dbHash' || op === 'dbhash') return access(account, 'dbHash', db, '')
  if (op === 'dbStats' || op === 'dbstats' || op === 'dropDatabase')
    return access(account, op === 'dbstats' ? 'dbStats' : op, db, '')
  if (op === 'bulkWrite') {
    requireAccess(Array.isArray(cmd.ops) && cmd.ops.every(object))
    for (const model of modelsFromCommand(cmd)) {
      const { db, coll } = namespace(model.namespace)
      const action =
        model.name === 'insertOne'
          ? 'insert'
          : model.name.startsWith('delete')
            ? 'remove'
            : 'update'
      access(account, action, db, coll)
      if ('upsert' in model && model.upsert) access(account, 'insert', db, coll)
      if (cmd.bypassDocumentValidation) access(account, 'bypassDocumentValidation', db, coll)
    }
    return
  }
  if (op === 'cloneCollectionAsCapped') {
    access(account, 'find', db, name)
    for (const action of ['insert', 'createIndex', 'convertToCapped'])
      access(account, action, db, cmd.toCollection)
    return
  }
  if (op === 'renameCollection') {
    const from = namespace(name),
      to = namespace(cmd.to)
    const local =
      from.db === to.db &&
      !from.coll.startsWith('system.') &&
      !to.coll.startsWith('system.') &&
      permits(account, 'renameCollectionSameDB', from.db)
    if (local) {
      if (permits(account, 'find', to.db, to.coll)) access(account, 'find', from.db, from.coll)
    } else {
      access(account, 'find', from.db, from.coll)
      access(account, 'dropCollection', from.db, from.coll)
      access(account, 'insert', to.db, to.coll)
      access(account, 'createIndex', to.db, to.coll)
    }
    if (cmd.dropTarget) access(account, 'dropCollection', to.db, to.coll)
    return
  }
  if (op === 'explain') {
    requireAccess(object(name))
    const operations = [
      'find',
      'distinct',
      'count',
      'aggregate',
      'update',
      'delete',
      'findAndModify',
      'findandmodify',
    ].filter((key) => Object.hasOwn(name, key))
    requireAccess(operations.length === 1 && operations[0] === Object.keys(name)[0])
    return authorize(account, name, db, operations[0])
  }
  if (op === 'aggregate') {
    const first = cmd.pipeline?.[0]
    if (
      (name === 1 &&
        (first?.$listLocalSessions ||
          first?.$currentOp ||
          first?.$querySettings ||
          Object.hasOwn(first ?? {}, '$shardedDataDistribution') ||
          Object.hasOwn(first ?? {}, '$queryStats') ||
          Object.hasOwn(first ?? {}, '$listSampledQueries') ||
          Object.hasOwn(first ?? {}, '$listClusterCatalog') ||
          Array.isArray(first?.$documents))) ||
      (name === 'system.sessions' && db === 'config' && first?.$listSessions)
    )
      return
    if (first?.$collStats || first?.$indexStats || first?.$planCacheStats) return
    return access(account, 'find', db, name === 1 ? '' : name)
  }
  if (cmd.bypassDocumentValidation) access(account, 'bypassDocumentValidation', db, name)
  if (op === 'findAndModify' || op === 'findandmodify') {
    access(account, 'find', db, name)
    access(account, cmd.remove ? 'remove' : 'update', db, name)
    if (cmd.upsert) access(account, 'insert', db, name)
    return
  }
  const action = collectionActions.get(op)
  requireAccess(action)
  access(account, action, db, name)
  if (op === 'update' && Array.isArray(cmd.updates) && cmd.updates.some((u: Doc) => u?.upsert))
    access(account, 'insert', db, name)
  if (readableView && cmd.viewOn != null) access(account, 'find', db, cmd.viewOn)
}

// One instance per socket. Authentication messages stay outside operation history.
export function connectionAuth(
  directory: AccountDirectory | undefined,
  connection: Connection,
  socket: Socket,
  subject?: string,
  secondary: () => boolean = () => false,
) {
  const auth =
    directory &&
    new Authentication(directory.users, {
      clientSource: socket.remoteAddress,
      serverAddress: socket.localAddress,
    })
  function signedIn(p?: Principal) {
    if (!p) {
      connection.uid = undefined
      connection.principal = undefined
      return
    }
    connection.uid = p.uid
    connection.principal = { user: p.user, db: p.db }
  }
  if (auth && directory) {
    const refresh = (revoked: Set<string>) => {
      const uid = connection.uid
      if (!uid) return
      signedIn(auth.principal)
      if (!connection.uid) revoked.add(hex(uid.buffer))
    }
    directory.connections.add(refresh)
    socket.once('close', () => directory.connections.delete(refresh))
  }
  return async (cmd: Doc, execute: (cmd: Doc) => Promise<Doc>) => {
    if (directory) await directory.refresh()
    const op = Object.keys(cmd)[0],
      key = op.toLowerCase()
    if (key === 'hello' || key === 'ismaster') {
      const { speculativeAuthenticate: spec, saslSupportedMechs: requested, ...hello } = cmd
      delete hello.lsid
      const result = await execute(hello)
      if (auth && typeof requested === 'string')
        result.saslSupportedMechs = auth.mechanisms(requested)
      if (auth && object(spec)) {
        try {
          if (spec.authenticate === 1) {
            result.speculativeAuthenticate = auth.x509(spec, spec.db ?? '$external', subject)
            signedIn(auth.principal)
          } else if (spec.saslStart === 1)
            result.speculativeAuthenticate = auth.start(spec, spec.db ?? 'admin')
        } catch (e) {
          if (!(e instanceof MongoError && e.code === 18)) throw e
        }
      }
      return result
    }
    if (op === 'saslStart' || op === 'saslContinue' || op === 'authenticate') {
      check(auth, 'Authentication failed.', 18)
      const result =
        op === 'authenticate'
          ? auth.x509(cmd, cmd.$db, subject)
          : op === 'saslStart'
            ? auth.start(cmd, cmd.$db)
            : auth.continue(cmd)
      signedIn(auth.principal)
      return result
    }
    const p = auth?.principal
    if (auth) signedIn(p)
    if (secondary() && (roleCommand(op) || userCommand(op)))
      check(op === 'rolesInfo' || op === 'usersInfo', 'not primary', 10107)
    if (roleCommand(op)) {
      check(directory && p, 'Role management requires authentication', 13)
      return manageRoles(directory, p, cmd, op, () => auth?.principal)
    }
    if (userCommand(op)) {
      check(directory && p, 'User management requires authentication', 13)
      return manageUsers(directory, p, cmd, op, () => auth?.principal)
    }
    if (op === 'connectionStatus') return status(p, cmd.showPrivileges === true)
    if (auth) {
      if (p) bindSession(p, cmd.lsid)
      else {
        check(
          publicCommands.has(key) &&
            cmd.autocommit === undefined &&
            cmd.txnNumber === undefined &&
            !cmd.startTransaction,
          'Command ' + op + ' requires authentication',
          13,
        )
        delete cmd.lsid
      }
      if (p && !publicCommands.has(key)) authorize(p, cmd, cmd.$db, op)
    }
    if (!p) return execute(cmd)
    const roles = p.inheritedRoles.map(({ role, db }) => ({ _id: db + '.' + role, role, db }))
    return grants.run(roles, () => execute(cmd))
  }
}
