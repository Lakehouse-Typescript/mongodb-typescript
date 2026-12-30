import { ApiMetrics, validateApi } from './stable-api.js'
import type { Topology } from '../replication/topology.js'
import { aggregationMemory } from '../aggregation/aggregation-memory.js'
import type { ServerAuth, StoredServerAuth } from '../security/scram.js'
import { AccountDirectory } from '../security/user-store.js'
import { sessionCache } from '../write/sessions.js'
import { connectionAuth } from '../security/auth.js'
import { Binary, Long } from '../bson/bson.js'
import { operationRegistry, type Connection } from '../operations.js'
import type { IncrementalOptions } from '../aggregation/incremental.js'
import type { HistoryOptions } from '../change-streams/changes.js'
import type { Socket } from 'node:net'
import { transport, type ServerTLS } from '../security/tls.js'
import { once } from 'node:events'
import { Commands } from '../commands/commands.js'
import { MongoDB } from '../database.js'
import { EmbeddedClient, clientGroup } from '../client.js'
import { frames, parse, reply } from './protocol.js'
import { WireTraffic, type WireCompressor } from './wire-compression.js'
import { check, MongoError, numeric, object, type Doc } from '../values.js'

const errorNames: Record<number, string> = {
  6: 'HostUnreachable',
  133: 'FailedToSatisfyReadPreference',
  189: 'PrimarySteppedDown',
  23: 'AlreadyInitialized',
  61: 'ShardKeyNotFound',
  70: 'ShardNotFound',
  118: 'NamespaceNotSharded',
  163: 'ZoneStillInUse',
  177: 'ZoneNotFound',
  178: 'RangeOverlapConflict',
  405: 'CannotCreateChunkDistribution',
  13388: 'StaleConfig',
  51261: 'Location51261',
  31368: 'Location31368',
  31372: 'Location31372',
  31382: 'Location31382',
  51764: 'Location51764',
  74: 'NodeNotFound',
  79: 'UnknownReplWriteConcern',
  100: 'UnsatisfiableWriteConcern',
  93: 'InvalidReplicaSetConfig',
  103: 'NewReplicaSetConfigurationIncompatible',
  104: 'NodeNotElectable',
  95: 'NotSecondary',
  125: 'CommandFailed',
  262: 'ExceededTimeLimit',
  76: 'NoReplicationEnabled',
  10107: 'NotWritablePrimary',
  13435: 'NotPrimaryNoSecondaryOk',
  13436: 'NotPrimaryOrSecondary',
  225: 'TransactionTooOld',
  217: 'IncompleteTransactionHistory',
  117: 'ConflictingOperationInProgress',
  40611: 'Location40611',
  7308305: 'Location7308305',
  7314600: 'Location7314600',
  50768: 'NotARetryableWriteCommand',
  123: 'NotAReplicaSet',
  239: 'SnapshotTooOld',
  2: 'BadValue',
  4: 'NoSuchKey',
  43: 'CursorNotFound',
  26823: 'Location26823',
  9: 'FailedToParse',
  12: 'UnsupportedFormat',
  11: 'UserNotFound',
  31: 'RoleNotFound',
  49: 'InvalidRoleModification',
  50: 'MaxTimeMSExpired',
  51002: 'Location51002',
  51003: 'Location51003',
  50687: 'Location50687',
  112: 'WriteConflict',
  13: 'Unauthorized',
  162: 'CollectionIsEmpty',
  18: 'AuthenticationFailed',
  16: 'InvalidLength',
  411: 'QueryRejectedBySettings',
  14: 'TypeMismatch',
  15: 'Overflow',
  26: 'NamespaceNotFound',
  27: 'IndexNotFound',
  96: 'OperationFailed',
  349: 'KeyPatternShorterThanBound',
  16634: 'Location16634',
  28539: 'Location28539',
  13280: 'Location13280',
  115: 'CommandNotSupported',
  166: 'CommandNotSupportedOnView',
  51183: 'Location51183',
  5729100: 'Location5729100',
  5984700: 'Location5984700',
  143: 'CursorInUse',
  146: 'ExceededMemoryLimit',
  4928900: 'Location4928900',
  4928901: 'Location4928901',
  207: 'InvalidUUID',
  291: 'NoQueryExecutionPlans',
  292: 'QueryExceededMemoryLimitNoDiskUseAllowed',
  232: 'MaxSubPipelineDepthExceeded',
  7749501: 'Location7749501',
  5054701: 'Location5054701',
  40323: 'Location40323',
  4031700: 'Location4031700',
  4568: 'Location4568',
  11601: 'Interrupted',
  322: 'APIVersionError',
  323: 'APIStrictError',
  324: 'APIDeprecationError',
  347: 'APIMismatchError',
  498870: 'Location498870',
  4886600: 'Location4886600',
  246: 'SnapshotUnavailable',
  263: 'OperationNotSupportedInTransaction',
  20: 'IllegalOperation',
  73: 'InvalidNamespace',
  261: 'TooManyLogicalSessions',
  52: 'DollarPrefixedFieldName',
  59: 'CommandNotFound',
  66: 'ImmutableField',
  72: 'InvalidOptions',
  224: 'QueryFeatureNotAllowed',
  11000: 'DuplicateKey',
  ...Object.fromEntries(
    [
      6007012, 6579000, 6876000, 7826505, 28747, 4952602, 4952606, 10065, 8727500, 8727501, 8705200,
      7746402, 7746604, 7746606, 7746608, 7746800, 8584900, 8584901, 8727502, 9646000, 9646001,
      40324, 16409, 15974, 15975, 16410, 17312, 31254, 40352, 31320, 31321, 40353, 40600, 40602,
      51144, 4390200, 4390201, 6789100, 6789101, 6789102, 9089302, 9621301, 9621302,
    ].map((code) => [code, 'Location' + code]),
  ),
  40414: 'IDLFailedToParse',
  40415: 'IDLUnknownField',
}

export interface ServerOptions {
  /** Require a Stable API version on every driver request, including the handshake. */
  requireApiVersion?: boolean
  compressors?: readonly WireCompressor[]
  tls?: ServerTLS
  auth?: ServerAuth | StoredServerAuth
  logicalSessionRefreshMillis?: number
  ttlMonitorIntervalMS?: number
  transactions?: boolean
  retryWrites?: boolean
  incremental?: boolean | IncrementalOptions
  changeHistory?: HistoryOptions
  pipelineLengthLimit?: number
  maxBSONDepth?: number
  allowDiskUseByDefault?: boolean
  aggregationLimits?: import('../aggregation/aggregation-memory.js').AggregationLimits
  snapshotHistory?: import('../replication/read-concern.js').SnapshotHistoryOptions
  host?: '127.0.0.1' | '::1'
  port?: number
  database?: string
  client?: EmbeddedClient
  clientPath?: string
  db?: MongoDB
  path?: string
}
interface FixtureHooks {
  beforeCommand(
    name: string,
    body: Doc,
    appName?: string,
  ):
    | {
        result?: Doc
        disconnect?: boolean
        disconnectAfterWrite?: boolean
        writeConcernError?: Doc
        errorLabels?: string[]
      }
    | undefined
  afterCheckout(): void
  disconnectAfter?(cmd: Doc, reply: Doc): boolean
}
export async function listen(
  {
    logicalSessionRefreshMillis,
    compressors,
    requireApiVersion = false,
    auth,
    tls,
    host = '127.0.0.1',
    port = 0,
    database = 'test',
    db,
    client,
    clientPath,
    path,
    transactions = false,
    retryWrites = transactions,
    incremental,
    changeHistory,
    aggregationLimits,
    allowDiskUseByDefault,
    pipelineLengthLimit,
    maxBSONDepth,
    snapshotHistory,
    ttlMonitorIntervalMS,
  }: ServerOptions,
  fixtures?: FixtureHooks,
  replica?: {
    topology: Topology
    users?: AccountDirectory
    ready?: () => boolean
    endpoint?: { bindHost: string; address: string }
  },
  route?: (cmd: Doc, execute: () => Promise<Doc>) => Promise<Doc>,
) {
  check(
    logicalSessionRefreshMillis === undefined ||
      (Number.isSafeInteger(logicalSessionRefreshMillis) &&
        logicalSessionRefreshMillis > 0 &&
        logicalSessionRefreshMillis <= 2147483647),
    'Expected a positive logical session refresh interval',
  )
  check(
    typeof retryWrites === 'boolean' && (!retryWrites || transactions),
    'Enable transactions for retryable writes',
    72,
  )
  check(host === '127.0.0.1' || host === '::1', 'Choose a loopback host of 127.0.0.1 or ::1')
  const bindHost = replica?.endpoint?.bindHost ?? host
  check(/^[\w-]+$/.test(database), 'Invalid database name')
  check(
    [db, client, path, clientPath].filter((value) => value !== undefined).length <= 1,
    'Choose one database or client source',
  )
  check(
    !(
      (db || client) &&
      (changeHistory ||
        aggregationLimits !== undefined ||
        allowDiskUseByDefault !== undefined ||
        pipelineLengthLimit !== undefined ||
        maxBSONDepth !== undefined ||
        snapshotHistory ||
        ttlMonitorIntervalMS !== undefined ||
        incremental !== undefined)
    ),
    'Set aggregation limits, TTL and history when opening the supplied database or client, along with storage options',
  )
  check(typeof requireApiVersion === 'boolean', 'Expected boolean requireApiVersion', 14)
  const apiMetrics = new ApiMetrics()
  const traffic = new WireTraffic(compressors)
  const encrypted = tls !== undefined
  const server = transport(tls, accept)
  const users = replica
    ? replica.users
    : auth === undefined
      ? undefined
      : await AccountDirectory.open(auth, tls?.ca !== undefined, clientPath ?? path)
  tls = undefined
  auth = undefined
  const owner =
    client ??
    (db || path !== undefined
      ? undefined
      : await EmbeddedClient.open({
          path: clientPath,
          incremental,
          changeHistory,
          aggregationLimits,
          allowDiskUseByDefault,
          pipelineLengthLimit,
          maxBSONDepth,
          snapshotHistory,
          ttlMonitorIntervalMS,
        }))
  const group = owner?.[clientGroup]
  const instance =
    db ??
    group?.db(database) ??
    (await MongoDB.open({
      path,
      incremental,
      databaseName: database,
      changeHistory,
      aggregationLimits,
      allowDiskUseByDefault,
      pipelineLengthLimit,
      maxBSONDepth,
      snapshotHistory,
      ttlMonitorIntervalMS,
    }))
  const databases = group?.databases ?? new Map([[database, instance]])
  if (users && !replica)
    users.onRevoke = (uids) =>
      instance[sessionCache].kill((key) => uids.has(key.slice(key.indexOf(':') + 1)))
  const commands = new Commands(
    databases,
    group,
    transactions,
    fixtures?.afterCheckout,
    logicalSessionRefreshMillis,
    retryWrites,
    replica?.topology,
    !!route,
  )
  async function closeDatabases() {
    if (client || db) return
    if (owner) await owner.close()
    else await instance.close()
  }
  const sockets = new Set<Socket>()
  let sequence = 0
  async function handle(socket: Socket, connection: Connection, subject?: string) {
    const authenticate = connectionAuth(
      users,
      connection,
      socket,
      subject,
      () => !!commands.member?.secondary,
    )
    let agreed: WireCompressor[] = []
    for await (const frame of frames(socket)) {
      const { bytes, codec } = await traffic.receive(frame, socket)
      if (socket.destroyed) return
      const request = await parse(bytes, instance[aggregationMemory].maxBSONDepth, socket)
      if (socket.destroyed) return
      if (encrypted) request.checksum = false
      const command = Object.keys(request.body)[0]?.toLowerCase()
      const hello = command === 'hello' || command === 'ismaster'
      do {
        let result: Doc
        try {
          if (request.overflow) throw new MongoError(15, request.overflow)
          // Routing and authorization both recognize the collectionless aggregate sentinel.
          const target = command === 'explain' ? request.body.explain : request.body
          if (
            (command === 'aggregate' || command === 'explain') &&
            object(target) &&
            Object.keys(target)[0] === 'aggregate' &&
            numeric(target.aggregate) &&
            Number(target.aggregate) === 1
          )
            target.aggregate = 1
          validateApi(request.body, !!route, requireApiVersion)
          apiMetrics.record(
            connection.clientMetadata?.application?.name ??
              (hello ? request.body.client?.application?.name : undefined),
            request.body.apiVersion,
          )
          const offer =
            hello && request.body.compression != null
              ? traffic.negotiate(request.body.compression)
              : undefined
          const fault = fixtures?.beforeCommand(
            Object.keys(request.body)[0],
            request.body,
            connection.clientMetadata?.application?.name,
          )
          if (fault?.disconnect) {
            socket.destroy()
            return
          }
          result =
            fault?.result ??
            (await authenticate(request.body, (cmd) =>
              route
                ? route(cmd, () => commands.execute(cmd, connection))
                : commands.execute(cmd, connection),
            ))
          if (fault?.disconnectAfterWrite || fixtures?.disconnectAfter?.(request.body, result)) {
            socket.destroy()
            return
          }
          if (socket.destroyed) return
          if (!Object.hasOwn(result, 'ok')) result = { ok: 1, ...result }
          if (hello && result.ok) {
            if (offer) agreed = offer
            if (agreed.length) result.compression = agreed
          }
          if (command === 'serverstatus' && result.ok) {
            if (Number(request.body.network ?? 1) !== 0) result.network = traffic.status()
            if (result.metrics) result.metrics.apiVersions = apiMetrics.status()
          }
          if (fault?.writeConcernError) result.writeConcernError = fault.writeConcernError
          if (fault?.errorLabels) result.errorLabels = fault.errorLabels
        } catch (e) {
          result =
            e instanceof MongoError
              ? {
                  ok: 0,
                  errmsg: e.message,
                  code: e.code,
                  ...(errorNames[e.code] && { codeName: errorNames[e.code] }),
                  ...e.details,
                }
              : { ok: 0, errmsg: e instanceof Error ? e.message : 'Command failed', code: 1 }
        }
        if (socket.destroyed) return
        if (result.code === 10107 && request.body.txnNumber != null && !result.errorLabels) {
          const body = request.body
          const work =
            body.autocommit === false && !body.commitTransaction && !body.abortTransaction
          result.errorLabels = [work ? 'TransientTransactionError' : 'RetryableWriteError']
        }
        if (transactions && !request.silent) {
          const operationTime = instance.operationTime
          result.operationTime = operationTime
          result.$clusterTime = {
            clusterTime: operationTime,
            signature: { hash: new Binary(new Uint8Array(20)), keyId: Long.ZERO },
          }
        }
        if (request.silent && result.code === 10107) {
          socket.destroy()
          return
        }
        if (result.code === 10107 && commands.member)
          result.topologyVersion = commands.member.version
        const more = !!(
          hello &&
          request.exhaust &&
          !request.silent &&
          result.topologyVersion &&
          Number(request.body.maxAwaitTimeMS) > 0 &&
          result.ok
        )
        if (request.silent) break
        // Preserve this response ID while compression or backpressure lets
        // other connections send replies.
        sequence = (sequence % 2147483647) + 1
        const responseId = sequence
        const response = await reply(request, responseId, result, more, socket)
        const output = await traffic.send(response, codec, socket)
        if (socket.destroyed) return
        if (!socket.write(output)) await once(socket, 'drain')
        if (!more) break
        request.requestId = responseId
        request.body = {
          hello: 1,
          $db: 'admin',
          topologyVersion: result.topologyVersion,
          maxAwaitTimeMS: request.body.maxAwaitTimeMS,
        }
      } while (!socket.destroyed && !socket.readableEnded)
    }
  }
  // Track TCP connections from acceptance, including pending TLS handshakes.
  server.on('connection', (socket) => {
    sockets.add(socket)
    socket.once('close', () => sockets.delete(socket))
  })
  function accept(socket: Socket, subject?: string) {
    if (replica?.ready && !replica.ready()) {
      socket.destroy()
      return
    }
    const registry = instance[operationRegistry]
    const connection = commands.connect(
      (socket.remoteFamily === 'IPv6' ? '[' + socket.remoteAddress + ']' : socket.remoteAddress) +
        ':' +
        socket.remotePort,
    )
    socket.once('close', () => registry.disconnect(connection))
    handle(socket, connection, subject).catch(() => socket.destroy())
  }
  try {
    server.listen(port, bindHost)
    await once(server, 'listening')
  } catch (e) {
    await commands.close()
    await closeDatabases()
    throw e
  }
  const address = server.address()
  check(address && typeof address === 'object', 'Could not start server')
  commands.host =
    replica?.endpoint?.address ?? (host === '::1' ? '[::1]' : host) + ':' + address.port
  async function stop(reset = false) {
    if (!server.listening) return
    const stopped = new Promise<void>((resolve) => server.close(() => resolve()))
    // A member outage must invalidate idle pooled connections too. A graceful
    // FIN can leave an unread, half-closed socket available during immediate restart.
    for (const socket of sockets) {
      if (reset && !socket.destroyed) socket.resetAndDestroy()
      else socket.destroy()
    }
    await stopped
    if (reset) await new Promise<void>((resolve) => setImmediate(() => setImmediate(resolve)))
  }
  if (replica && commands.member) {
    commands.member.stopListener = async () => {
      await new Promise<void>((resolve) => setImmediate(() => setImmediate(resolve)))
      await stop(true)
      await commands.reset()
    }
    commands.member.startListener = async () => {
      server.listen(address.port, bindHost)
      await once(server, 'listening')
    }
  }
  return {
    uri:
      'mongodb://' +
      commands.host +
      '/' +
      database +
      '?directConnection=true' +
      (encrypted ? '&tls=true' : ''),
    db: instance,
    port: address.port,
    async close() {
      await stop()
      await users?.pending
      await commands.close()
      await closeDatabases()
    },
  }
}
