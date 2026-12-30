import { serialize, deserialize } from '../bson/bson.js'
import { expression } from '../expressions/expressions.js'
import { compile, isRegex } from '../query/query.js'
import { schemaDetails } from './schema.js'
import { check, clone, MongoError, numeric, object, type, values, type Doc } from '../values.js'

function checkExpression(v: any) {
  if (Array.isArray(v)) return v.forEach(checkExpression)
  if (!object(v) || Object.hasOwn(v, '$literal') || Object.hasOwn(v, '$const')) return
  check(!Object.hasOwn(v, '$rand'), '$rand not allowed inside collection validators', 3040500)
  Object.values(v).forEach(checkExpression)
}
function checkValidator(filter: Doc) {
  for (const [name, arg] of Object.entries(filter)) {
    if (name === '$expr') checkExpression(arg)
    if (!name.startsWith('$') && object(arg))
      check(
        !Object.hasOwn(arg, '$near') && !Object.hasOwn(arg, '$nearSphere'),
        'Near predicates cannot be used in a validator',
        5626500,
      )
    if (name === '$sampleRate' && numeric(arg) && Number(arg) > 0 && Number(arg) < 1)
      check(false, '$rand not allowed inside collection validators', 3040500)
    if (['$and', '$or', '$nor'].includes(name) && Array.isArray(arg))
      arg.filter(object).forEach(checkValidator)
  }
}
export function validator(filter: Doc | undefined, vars: Doc) {
  if (!filter) return () => true
  checkValidator(filter)
  const predicate = compile(filter, vars)
  return (row: Doc) => {
    try {
      return predicate(row)
    } catch (e) {
      if (!(e instanceof MongoError)) throw e
      return false
    }
  }
}

const reasons: Record<string, string> = {
  $ne: 'comparison succeeded',
  $in: 'no matching value found in array',
  $nin: 'matching value found in array',
  $regex: 'regular expression did not match',
  $type: 'type did not match',
  $size: 'array length was not equal to given size',
  $elemMatch: 'array did not satisfy the child predicate',
  $all: 'array did not contain all specified values',
  $mod: '$mod did not evaluate to expected remainder',
}
function fieldFailure(path: string, arg: any, row: Doc, matched: boolean): Doc {
  const specifiedAs = { [path]: arg }
  const operatorName = isRegex(arg)
    ? '$regex'
    : object(arg) && Object.keys(arg).some((k) => k.startsWith('$'))
      ? Object.keys(arg).find((k) => k !== '$options')!
      : '$eq'
  if (operatorName === '$not')
    return { operatorName, details: fieldFailure(path, arg.$not, row, !matched) }
  const header = { operatorName, specifiedAs }
  const found = values(row, path).filter((v) => v !== undefined)
  if (operatorName === '$exists')
    return { ...header, reason: found.length ? 'path does exist' : 'path does not exist' }
  if (!found.length) return { ...header, reason: 'field was missing' }
  const array = operatorName === '$size' || operatorName === '$elemMatch'
  const considered = array || operatorName === '$all' ? found : found.flat()
  const data =
    considered.length === 1
      ? { consideredValue: considered[0] }
      : {
          consideredValues: considered.slice(0, 10),
          ...(considered.length > 10 ? { consideredValuesTruncated: true } : {}),
        }
  const expected = array
    ? ['array']
    : operatorName === '$regex'
      ? ['regex', 'string', 'symbol']
      : operatorName === '$mod'
        ? ['decimal', 'double', 'int', 'long']
        : undefined
  if (expected || operatorName === '$type') {
    const types = [...new Set(considered.map(type))].sort()
    const actual =
      types.length === 1
        ? { consideredType: types[0] }
        : types.length
          ? { consideredTypes: types }
          : {}
    if (operatorName === '$type') return { ...header, reason: reasons.$type, ...data, ...actual }
    if (expected && !types.some((t) => expected.includes(t)))
      return {
        ...header,
        reason: 'type did not match',
        ...actual,
        ...(array ? { expectedType: 'array' } : { expectedTypes: expected }),
        ...data,
      }
  }
  return {
    ...header,
    reason: reasons[operatorName] ?? (matched ? 'comparison succeeded' : 'comparison failed'),
    ...data,
  }
}
function clauses(filter: Doc) {
  return Object.entries(filter).flatMap(([path, arg]) => {
    if (path.startsWith('$') || !object(arg) || !Object.keys(arg).some((k) => k.startsWith('$')))
      return [{ [path]: arg }]
    return Object.entries(arg)
      .filter(([k]) => k !== '$options')
      .map(([k, v]) => ({
        [path]:
          k === '$regex' && Object.hasOwn(arg, '$options')
            ? { $regex: v, $options: arg.$options }
            : { [k]: v },
      }))
  })
}
function explain(filter: Doc, row: Doc, vars: Doc, matched = false): Doc {
  const list = clauses(filter)
  const [name, arg] = Object.entries(list[0] ?? {})[0] ?? []
  if (list.length > 1 || ['$and', '$or', '$nor'].includes(name)) {
    const operatorName = list.length > 1 ? '$and' : name
    const parts: Doc[] = list.length > 1 ? list : arg
    const target = operatorName === '$nor' ? !matched : matched
    const entries = parts.flatMap((part, index) =>
      validator(part, vars)(row) === target
        ? [{ index, details: explain(part, row, vars, target) }]
        : [],
    )
    return { operatorName, [target ? 'clausesSatisfied' : 'clausesNotSatisfied']: entries }
  }
  if (name === '$jsonSchema') return schemaDetails(arg, row)
  if (name === '$sampleRate')
    return {
      operatorName: name,
      specifiedAs: filter,
      reason: 'expression did not match',
      expressionResult: false,
    }
  if (name === '$expr') {
    const header = { operatorName: name, specifiedAs: filter }
    try {
      return {
        ...header,
        reason: 'expression did not match',
        expressionResult: expression(arg, row, vars),
      }
    } catch (e) {
      if (!(e instanceof MongoError)) throw e
      const details: Doc = {
        code: e.code,
        codeName: e.code === 2 ? 'BadValue' : 'Location' + e.code,
        errmsg: e.message === 'Division by zero' ? "can't $divide by zero" : e.message,
      }
      return { ...header, reason: 'failed to evaluate aggregation expression', details }
    }
  }
  if (!name) return { operatorName: '$and', clausesNotSatisfied: [] }
  return fieldFailure(name, arg, row, matched)
}

const limit = 12 * 1024 * 1024
function compact(v: any): any {
  if (Array.isArray(v)) return v.map(compact)
  if (!object(v)) return v
  return Object.fromEntries(
    Object.entries(v)
      .filter(([k]) => !['specifiedAs', 'consideredValue', 'consideredValues'].includes(k))
      .map(([k, x]) => [k, compact(x)]),
  )
}
function tooDeep(v: any, depth = 1): boolean {
  if (!object(v) && !Array.isArray(v)) return false
  if (depth > 190) return true
  for (const child of Object.values(v)) if (tooDeep(child, depth + 1)) return true
  return false
}
export function validationError(filter: Doc, row: Doc, vars: Doc) {
  const details = explain(filter, row, vars)
  const info = { failingDocumentId: row._id, details }
  if (tooDeep(info)) return { reason: 'generated error was too deeply nested', truncated: true }
  // Detach diagnostic values from collection options and guard the wire reply.
  let bytes = serialize(info)
  if (bytes.length > limit) {
    bytes = serialize({ failingDocumentId: row._id, truncated: true, details: compact(details) })
    if (bytes.length > limit)
      return { failingDocumentId: clone(row._id), note: 'detailed error was too large' }
  }
  return deserialize(bytes, { promoteLongs: false, preserveDoubles: 'integral' })
}
