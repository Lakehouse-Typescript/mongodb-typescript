import { strictApi } from '../commands/api-index.js'
import { strictExpression, strictFilter, strictPipeline } from '../commands/api-pipeline.js'
import { commandInfo } from '../commands/command-catalog.js'
import { check, object, type Doc } from '../values.js'

const generic = new Set([
  'apiVersion',
  'apiStrict',
  'apiDeprecationErrors',
  '$db',
  '$readPreference',
  '$clusterTime',
  'lsid',
  'txnNumber',
  'autocommit',
  'startTransaction',
  'startOrContinueTransaction',
  'readConcern',
  'writeConcern',
  'maxTimeMS',
  'comment',
  'clientOperationKey',
  'databaseVersion',
  'shardVersion',
  '$queryOptions',
  'tracking_info',
  'help',
  '$audit',
  '$client',
  'mayBypassWriteBlocking',
  'maxTimeMSOpOnly',
])

// Restrict fields only for commands whose parsers otherwise ignore extra options.
// Commands with dedicated schemas continue to validate their own request shapes.
const fields = new Map(
  Object.entries({
    ping: [],
    explain: ['verbosity'],
    find: [
      'filter',
      'encryptionInformation',
      'projection',
      'sort',
      'hint',
      'skip',
      'limit',
      'batchSize',
      'singleBatch',
      'allowDiskUse',
      'allowPartialResults',
      'collation',
      'let',
      'runtimeConstants',
      'term',
      'collectionUUID',
      'includeQueryStatsMetrics',
      'querySettings',
      '$_startAt',
    ],
    aggregate: [
      'pipeline',
      'encryptionInformation',
      'cursor',
      'hint',
      'allowDiskUse',
      'bypassDocumentValidation',
      'collation',
      'let',
      'runtimeConstants',
      'collectionUUID',
      'needsMerge',
      'exchange',
      'querySettings',
      'includeQueryStatsMetrics',
      'allowImplicitCollectionCreation',
    ],
    count: ['query', 'limit', 'skip', 'hint', 'collation', 'fields', 'querySettings'],
    insert: [
      'documents',
      'bypassEmptyTsReplacement',
      'encryptionInformation',
      'ordered',
      'bypassDocumentValidation',
      'stmtId',
      'stmtIds',
      'collectionUUID',
      'isTimeseriesNamespace',
    ],
    bulkWrite: [
      'ops',
      'bypassEmptyTsReplacement',
      'nsInfo',
      'ordered',
      'errorsOnly',
      'cursor',
      'bypassDocumentValidation',
      'stmtId',
      'stmtIds',
      'let',
    ],
    listIndexes: ['cursor'],
    createIndexes: ['indexes', 'commitQuorum', 'collectionUUID'],
    dropIndexes: ['index', 'collectionUUID'],
    create: [
      'capped',
      'size',
      'max',
      'storageEngine',
      'indexOptionDefaults',
      'validator',
      'validationLevel',
      'validationAction',
      'viewOn',
      'pipeline',
      'collation',
      'idIndex',
      'timeseries',
      'expireAfterSeconds',
      'clusteredIndex',
      'changeStreamPreAndPostImages',
      'encryptedFields',
      'flags',
      'temp',
    ],
    collMod: [
      'index',
      'validator',
      'validationLevel',
      'validationAction',
      'viewOn',
      'pipeline',
      'timeseries',
      'expireAfterSeconds',
      'changeStreamPreAndPostImages',
      'collectionUUID',
      'dryRun',
    ],
    drop: ['collectionUUID'],
    dropDatabase: [],
    killCursors: ['cursors'],
    abortTransaction: [],
    commitTransaction: ['recoveryToken'],
  }).map(([key, options]) => [key, new Set<string>(options)]),
)

const unstable = new Map<string, string[]>([
  [
    'find',
    [
      '$queryOptions',
      'returnKey',
      'showRecordId',
      'tailable',
      'awaitData',
      'noCursorTimeout',
      'oplogReplay',
      'readOnce',
      'min',
      'max',
      'allowSpeculativeMajorityRead',
      'mirrored',
      '$_requestResumeToken',
      '$_resumeAfter',
    ],
  ],
  [
    'aggregate',
    [
      'explain',
      'fromMongos',
      'isMapReduceCommand',
      '$_requestReshardingResumeToken',
      '$_requestResumeToken',
    ],
  ],
  ['listCollections', ['includePendingDrops']],
  ['listIndexes', ['includeBuildUUIDs', 'includeIndexBuildInfo']],
  ['create', ['autoIndexId', 'recordIdsReplicated']],
  ['createIndexes', ['ignoreUnknownIndexOptions']],
  ['collMod', ['recordIdsReplicated']],
])
function strictOptions(cmd: Doc) {
  const [name, ...options] = Object.keys(cmd)
  const allowed = fields.get(name)
  const excluded = unstable.get(name)
  for (const option of options) {
    check(!excluded?.includes(option), name + '.' + option + ' is outside API version 1', 323)
    if (allowed)
      check(
        generic.has(option) || allowed.has(option),
        'Unknown field ' + name + '.' + option,
        40415,
      )
  }
  if (['insert', 'update', 'delete', 'findAndModify', 'findandmodify'].includes(name))
    check(cmd[name] !== 'system.js', 'Cannot write to system.js in API version 1', 323)
  if (name === 'find') {
    strictFilter(cmd.filter)
    strictExpression(cmd.projection)
    strictExpression(cmd.sort)
  }
  if (name === 'count') strictFilter(cmd.query)
  if (name === 'aggregate' || name === 'create' || name === 'collMod') strictPipeline(cmd.pipeline)
  if (name === 'createIndexes' && Array.isArray(cmd.indexes))
    for (const index of cmd.indexes)
      if (object(index?.key))
        check(
          !Object.values(index.key).includes('text'),
          'Text indexes are outside API version 1',
          323,
        )
}

export function validateApi(cmd: Doc, router: boolean, required: boolean) {
  const { apiVersion, apiStrict, apiDeprecationErrors } = cmd
  if (!required && apiVersion == null && apiStrict == null && apiDeprecationErrors == null) return
  const name = Object.keys(cmd)[0]
  const info = commandInfo(name, router)
  check(info, 'Unknown command ' + name, 59)
  check(apiVersion == null || typeof apiVersion === 'string', 'Expected an API version string', 14)
  for (const field of ['apiStrict', 'apiDeprecationErrors'])
    check(cmd[field] == null || typeof cmd[field] === 'boolean', 'Expected boolean ' + field, 14)
  // MongoDB 8.0 routers parse movePrimary's API field types but skip version negotiation.
  if (router && name === 'movePrimary' && !required) return
  check(
    apiVersion != null || (apiStrict == null && apiDeprecationErrors == null),
    'API flags require apiVersion',
    4886600,
  )
  check(!required || apiVersion != null, 'The apiVersion parameter is required', 498870)
  check(apiVersion == null || apiVersion === '1', 'Unsupported API version', 322)
  if (apiStrict) {
    check(info.apiVersions.includes(apiVersion), name + ' is outside API version 1', 323)
    strictOptions(cmd)
    if (name === 'explain' && object(cmd.explain)) {
      strictOptions(cmd.explain)
      Reflect.set(cmd.explain, strictApi, true)
    }
  }
  if (apiDeprecationErrors)
    check(
      !info.deprecatedApiVersions.includes(apiVersion),
      name + ' is deprecated in API version 1',
      324,
    )
}

// An explicit false differs from an omitted flag for both kinds of continuation.
export interface ApiParameters {
  apiVersion?: string
  apiStrict?: boolean
  apiDeprecationErrors?: boolean
}
export function apiParameters(cmd: Doc): ApiParameters {
  return {
    apiVersion: cmd.apiVersion ?? undefined,
    apiStrict: cmd.apiStrict ?? undefined,
    apiDeprecationErrors: cmd.apiDeprecationErrors ?? undefined,
  }
}
export function matchApi(cmd: Doc, original: ApiParameters, source: string) {
  const current = apiParameters(cmd)
  check(
    current.apiVersion === original.apiVersion &&
      current.apiStrict === original.apiStrict &&
      current.apiDeprecationErrors === original.apiDeprecationErrors,
    'API parameter mismatch between ' + Object.keys(cmd)[0] + ' and ' + source,
    347,
  )
}

const day = 24 * 60 * 60 * 1000
const reportedApplications = 1000
const trackedApplications = 3 * reportedApplications
export class ApiMetrics {
  #apps = new Map<string, Map<string, number>>()
  record(application: unknown, version: string | null | undefined) {
    const name = typeof application === 'string' ? application : ''
    let versions = this.#apps.get(name)
    if (!versions) {
      if (this.#apps.size >= trackedApplications) return
      versions = new Map()
      this.#apps.set(name, versions)
    }
    versions.set(version === '1' ? '1' : 'default', Date.now())
  }
  #expire() {
    const cutoff = Date.now() - day
    for (const [app, versions] of this.#apps) {
      for (const [version, last] of versions) if (last < cutoff) versions.delete(version)
      if (!versions.size) this.#apps.delete(app)
    }
  }
  status() {
    this.#expire()
    const report: [string, string[]][] = []
    for (const [name, versions] of this.#apps) {
      if (report.length === reportedApplications) break
      report.push([name, ['default', '1'].filter((version) => versions.has(version))])
    }
    return Object.fromEntries(report)
  }
}
