import { validateArrayFilters } from '../write/update.js'
import { strictApi } from './api-index.js'
import { statementIds } from '../write/retry-writes.js'
import { validateCommandOptions } from '../catalog/catalog.js'
import {
  explainModify,
  modifyRequest,
  type Collection,
  type ModifyOptions,
} from '../catalog/collection.js'
import { explainModification } from '../query/explain.js'
import { writeClock } from './modify-command.js'
import { check, numeric, object, type Doc } from '../values.js'

// UUID mismatches have a code name at the command level. In a write
// batch MongoDB sends just the numeric code and the namespace details.
export function writeErrorDetails(code: number, details: Doc) {
  if (code !== 361) return details
  const { codeName: _, ...fields } = details
  return fields
}

const fields = [
  'ordered',
  'bypassDocumentValidation',
  'txnNumber',
  'autocommit',
  'startTransaction',
  'stmtId',
  'stmtIds',
  'let',
  'runtimeConstants',
  'collectionUUID',
  'isTimeseriesNamespace',
  'encryptionInformation',
  'bypassEmptyTsReplacement',
]
const common = ['q', 'collation', 'hint', 'sampleId']
const updateFields = new Set([
  ...common,
  'u',
  'upsert',
  'multi',
  'arrayFilters',
  'sort',
  'c',
  'upsertSupplied',
])
const deleteFields = new Set([...common, 'limit'])

interface Write {
  filter: Doc
  update?: Doc | Doc[]
  replace: boolean
  multi: boolean
  options: ModifyOptions
}

// Parse the entire batch before starting a write. An invalid statement shape
// fails the command, while execution errors belong to individual operations.
function parse(cmd: Doc, transaction: boolean, explain: boolean): Write[] {
  const remove = Object.keys(cmd)[0] === 'delete'
  const key = remove ? 'deletes' : 'updates'
  validateCommandOptions(cmd, [...fields, key], true, transaction)
  const entries = cmd[key]
  check(entries != null, 'Missing ' + key, 40414)
  check(Array.isArray(entries), 'Expected an array of statements', 14)
  check(cmd.ordered == null || typeof cmd.ordered === 'boolean', 'Expected boolean ordered', 14)
  check(cmd.let == null || object(cmd.let), 'Expected a let document', 14)
  const bypass = cmd.bypassDocumentValidation
  check(
    bypass == null || typeof bypass === 'boolean' || numeric(bypass),
    'Expected boolean bypassDocumentValidation',
    14,
  )
  statementIds(cmd, entries.length)
  const clock = cmd.runtimeConstants == null ? undefined : writeClock(cmd.runtimeConstants)
  const allowed = remove ? deleteFields : updateFields
  const writes = entries.map((entry): Write => {
    check(object(entry), 'Expected a write statement', 14)
    for (const field of Object.keys(entry))
      check(allowed.has(field), 'Unknown statement field ' + field, 40415)
    check(entry.q != null, 'Missing write filter', 40414)
    check(object(entry.q), 'Expected a filter document', 14)
    if (Object.hasOwn(entry, 'hint'))
      check(
        typeof entry.hint === 'string' || object(entry.hint),
        'Hint must be a string or document',
        9,
      )
    check(entry.collation == null || object(entry.collation), 'Expected a collation document', 14)
    const options: ModifyOptions = {
      bypassEmptyTsReplacement: cmd.bypassEmptyTsReplacement,
      ...((cmd.apiStrict || Reflect.has(cmd, strictApi)) && { [strictApi]: true }),
      hint: object(entry.hint) && !Object.keys(entry.hint).length ? undefined : entry.hint,
      collation:
        entry.collation && Object.keys(entry.collation).length ? entry.collation : undefined,
      ...(clock && { [modifyRequest]: { retryable: false, clock } }),
    }
    if (remove) {
      check(Object.hasOwn(entry, 'limit'), 'Missing delete limit', 40414)
      const limit = numeric(entry.limit) ? Number(entry.limit) : 0
      check(limit === 1 || limit === 0, 'Delete limit must be zero or one', 9)
      return { filter: entry.q, multi: limit === 0, replace: false, options }
    }
    const update = entry.u
    check(Object.hasOwn(entry, 'u'), 'Missing update', 40414)
    check(object(update) || Array.isArray(update), 'Expected update document or pipeline', 9)
    if (Array.isArray(update)) check(update.every(object), 'Expected pipeline stages', 14)
    for (const field of ['multi', 'upsert', 'upsertSupplied'])
      check(
        entry[field] == null || typeof entry[field] === 'boolean',
        'Expected boolean ' + field,
        14,
      )
    check(entry.c == null || object(entry.c), 'Expected update constants', 14)
    if (entry.c != null || entry.upsertSupplied)
      options[modifyRequest] = {
        retryable: false,
        clock,
        constants: entry.c ?? undefined,
        upsertSupplied: entry.upsertSupplied,
      }
    check(entry.sort == null || object(entry.sort), 'Expected a sort document', 14)
    check(explain || !entry.multi || entry.sort == null, 'Multi-update cannot specify sort', 9)
    validateArrayFilters(entry.arrayFilters)
    options.sort = entry.sort && Object.keys(entry.sort).length ? entry.sort : undefined
    options.arrayFilters = entry.arrayFilters ?? undefined
    options.upsert = entry.upsert ?? false
    const replace = object(update) && !Object.keys(update)[0]?.startsWith('$')
    return { filter: entry.q, update, replace, multi: entry.multi ?? false, options }
  })
  check(
    writes.length > 0 && writes.length <= 100000 && (!explain || writes.length === 1),
    'Invalid write batch length',
    16,
  )
  return writes
}

export function writeOperations(cmd: Doc, transaction: boolean) {
  return parse(cmd, transaction, false).map(({ filter, update, replace, multi, options }) => {
    const args = { filter, ...options }
    if (update === undefined) return { [multi ? 'deleteMany' : 'deleteOne']: args }
    if (replace) return { replaceOne: { ...args, replacement: update, multi } }
    return { [multi ? 'updateMany' : 'updateOne']: { ...args, update } }
  })
}

export async function explainWrite(c: Collection, cmd: Doc, verbosity: string) {
  const [{ filter, update, multi, options }] = parse(cmd, false, true)
  const result = await c[explainModify](
    filter,
    update,
    { ...options, let: cmd.let ?? undefined },
    multi ? 'many' : 'one',
    verbosity !== 'queryPlanner',
  )
  return explainModification(result, verbosity)
}
