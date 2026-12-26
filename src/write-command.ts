import { statementIds } from './retry-writes.js'
import { validateCommandOptions } from './catalog.js'
import { explainModify, modifyRequest, type Collection, type ModifyOptions } from './collection.js'
import { explainModification } from './explain.js'
import { writeClock } from './modify-command.js'
import { check, numeric, object, type Doc } from './values.js'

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
  for (const flag of ['bypassDocumentValidation', 'bypassEmptyTsReplacement'])
    check(
      cmd[flag] == null || typeof cmd[flag] === 'boolean' || numeric(cmd[flag]),
      'Expected boolean ' + flag,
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
    if (entry.arrayFilters != null)
      check(
        Array.isArray(entry.arrayFilters) && entry.arrayFilters.every(object),
        'Expected array filter documents',
        14,
      )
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
