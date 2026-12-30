import { validateArrayFilters } from '../write/update.js'
import { strictApi } from './api-index.js'
import { sampleOptions } from '../query/query-sampling.js'
import { explainModification } from '../query/explain.js'
import { Double, Timestamp } from '../bson/bson.js'
import { validateCommandOptions } from '../catalog/catalog.js'
import {
  explainModify,
  modifyRequest,
  type Collection,
  type ModifyOptions,
} from '../catalog/collection.js'
import { truth } from '../expressions/expressions.js'
import { check, numeric, object, type Doc, type as bsonType } from '../values.js'

const fields = [
  'query',
  'update',
  'fields',
  'sort',
  'remove',
  'new',
  'upsert',
  'hint',
  'let',
  'collation',
  'bypassDocumentValidation',
  'bypassEmptyTsReplacement',
  'arrayFilters',
  'runtimeConstants',
  'txnNumber',
  'stmtId',
  'autocommit',
  'startTransaction',
]

export function writeClock(spec: Doc) {
  check(object(spec), 'Expected runtimeConstants document', 14)
  for (const key of Object.keys(spec))
    check(
      ['localNow', 'clusterTime', 'jsScope', 'isMapReduce', 'userRoles'].includes(key),
      'Unknown runtime constant',
      40415,
    )
  check(spec.clusterTime != null && spec.localNow != null, 'Missing runtime constant', 40414)
  check(
    spec.localNow instanceof Date && spec.clusterTime instanceof Timestamp,
    'Invalid runtime constants',
    14,
  )
  check(spec.jsScope == null || object(spec.jsScope), 'Expected a scope document', 14)
  check(
    spec.isMapReduce == null || typeof spec.isMapReduce === 'boolean',
    'Expected a map-reduce flag',
    14,
  )
  check(
    spec.userRoles == null || (Array.isArray(spec.userRoles) && spec.userRoles.every(object)),
    'Expected user role documents',
    14,
  )
  return {
    NOW: spec.localNow,
    ...(!spec.clusterTime.isZero() && { CLUSTER_TIME: spec.clusterTime }),
    ...(spec.userRoles && { USER_ROLES: spec.userRoles }),
  }
}

export async function modifyCommand(
  c: Collection,
  cmd: Doc,
  transaction: boolean,
  verbosity?: string,
) {
  validateCommandOptions(cmd, fields, true, transaction)
  for (const name of ['query', 'sort', 'fields', 'let', 'collation'])
    check(cmd[name] == null || object(cmd[name]), 'Expected document for ' + name, 14)
  for (const name of ['new', 'upsert', 'remove', 'bypassDocumentValidation'])
    check(
      cmd[name] == null || typeof cmd[name] === 'boolean' || numeric(cmd[name]),
      'Expected boolean for ' + name,
      14,
    )
  if (cmd.stmtId != null) check(bsonType(cmd.stmtId) === 'int', 'Expected integer statement id', 14)
  if (Object.hasOwn(cmd, 'hint'))
    check(typeof cmd.hint === 'string' || object(cmd.hint), 'Hint must be a string or document', 9)
  validateArrayFilters(cmd.arrayFilters)
  const remove = truth(cmd.remove),
    after = truth(cmd.new),
    upsert = truth(cmd.upsert)
  const update = cmd.update
  check(remove !== Object.hasOwn(cmd, 'update'), 'Specify either an update or remove', 9)
  if (remove)
    check(
      !after && !upsert && cmd.arrayFilters == null,
      'Remove is incompatible with new, upsert and arrayFilters',
      9,
    )
  else {
    check(object(update) || Array.isArray(update), 'Expected update document or pipeline', 9)
    if (Array.isArray(update)) {
      check(update.every(object), 'Expected pipeline stage documents', 14)
      check(cmd.arrayFilters == null, 'Pipeline updates cannot use arrayFilters', 9)
    }
  }
  const options: ModifyOptions<true> = {
    ...((cmd.apiStrict || Reflect.has(cmd, strictApi)) && { [strictApi]: true }),
    includeResultMetadata: true,
    ...sampleOptions(cmd),
    [modifyRequest]: {
      retryable: !transaction && cmd.txnNumber != null,
      clock: cmd.runtimeConstants == null ? undefined : writeClock(cmd.runtimeConstants),
    },
    projection: cmd.fields ?? undefined,
    returnDocument: after ? 'after' : 'before',
    upsert,
    arrayFilters: cmd.arrayFilters ?? undefined,
    let: cmd.let ?? undefined,
    bypassDocumentValidation: truth(cmd.bypassDocumentValidation),
    bypassEmptyTsReplacement: cmd.bypassEmptyTsReplacement,
    hint: object(cmd.hint) && !Object.keys(cmd.hint).length ? undefined : cmd.hint,
    sort: cmd.sort ?? undefined,
    collation: cmd.collation && Object.keys(cmd.collation).length ? cmd.collation : undefined,
  }
  const filter = cmd.query ?? {}
  const replacement = object(update) && !Object.keys(update)[0]?.startsWith('$')
  if (verbosity !== undefined) {
    const plan = await c[explainModify](
      filter,
      update,
      options,
      'image',
      verbosity !== 'queryPlanner',
    )
    return explainModification(plan, verbosity)
  }
  const result = remove
    ? await c.findOneAndDelete(filter, options)
    : replacement
      ? await c.findOneAndReplace(filter, update, options)
      : await c.findOneAndUpdate(filter, update, options)
  const ok = new Double(1)
  return cmd.writeConcern?.w != null && !truth(cmd.writeConcern.w) ? { ok } : { ...result, ok }
}
