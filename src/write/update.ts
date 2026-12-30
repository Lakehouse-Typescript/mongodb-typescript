import { expression as matchTree, type Node } from '../query/match-tree.js'
import { positionalMatcher } from './positional.js'
import { storageDepth } from '../bson/bson-depth.js'
import { writeDepth } from '../limits.js'
import { checkPipeline } from '../aggregation/pipeline-limits.js'
import { arrayModifier } from './array-modifiers.js'
import {
  arrayFilterPart,
  dynamicPaths,
  registerPath,
  type PathNode,
  type ArrayFilters,
} from './update-paths.js'
import { comparePaths, identical, type Modifier, type ModifierLog } from './update-diff.js'
import { bitUpdate } from '../expressions/bitwise.js'
import { cmp, writeTimestamp } from '../query/options.js'
import { arithmetic } from '../expressions/arithmetic.js'
import { compile, isRegex } from '../query/query.js'
import { transform } from '../transform.js'
import {
  argument,
  arrayIndex,
  check,
  clone,
  copyValue,
  fail,
  get,
  numeric,
  object,
  own,
  pathParts,
  set,
  type as bsonType,
  type Doc,
} from '../values.js'

export function validateUpsertQuery(filter: Doc) {
  check(
    !Object.hasOwn(filter, '$expr'),
    '$expr is not allowed in the query predicate for an upsert',
    224,
  )
  for (const key of ['$and', '$or', '$nor']) {
    const clauses = own(filter, key)
    if (Array.isArray(clauses))
      for (const clause of clauses) if (object(clause)) validateUpsertQuery(clause)
  }
}

// Only conjunctive equalities supply fields for an upsert. A failed branch
// contributes nothing to an OR and makes an entire AND unsatisfiable.
function equalities(node: Node, vars: Doc): Node[] | undefined {
  if (node.op === 'af') return
  if (node.op === 'eq') return [node]
  if (
    node.op === 'in' &&
    !isRegex(node.value[0]) &&
    node.value.every((v: any) => !isRegex(v) && cmp(v, node.value[0], vars) === 0)
  )
    return [{ ...node, value: node.value[0] }]
  if (node.op !== 'an' && node.op !== 'or') return []
  let terms: Node[] | undefined
  for (const child of node.children!) {
    const sub = equalities(child, vars)
    if (node.op === 'or') {
      if (!sub) continue
      if (terms) return []
      terms = sub
    } else {
      if (!sub) return
      terms ??= []
      for (const term of sub) terms.push(term)
    }
  }
  return node.op === 'or' ? terms : (terms ?? [])
}

export function seed(filter: Doc, replace = false, vars: Doc = {}): Doc {
  const doc: Doc = {}
  const paths = new Set<string>()
  const parents = new Set<string>()
  for (const { path, value } of equalities(matchTree(filter, vars), vars) ?? []) {
    if (replace && path !== '_id') {
      check(!path.startsWith('_id.'), 'A replacement upsert requires an exact _id equality', 111)
      continue
    }
    const parts = pathParts(path)
    let prefix = ''
    for (const part of parts) {
      prefix = prefix ? prefix + '.' + part : part
      check(!paths.has(prefix), 'Conflicting equality predicates at ' + prefix, 54)
      if (prefix !== path) parents.add(prefix)
    }
    check(!parents.has(path), 'Conflicting equality predicates at ' + path, 54)
    paths.add(path)
    set(doc, path, clone(value))
  }
  return doc
}

// A missing source makes a rename a no-op, even inside an array. Only
// reject a source under an array once we find the actual field to move.
function traversable(doc: Doc, path: string, op: string) {
  if (!path.includes('.')) return true
  let value: any = doc,
    crossedArray = false
  for (let key of path.split('.')) {
    if (value === undefined) return op !== '$rename' && op !== '$unset'
    if (Array.isArray(value)) {
      check(op !== 'destination', 'Cannot rename into an array')
      crossedArray = true
      // A rename runs at its destination, so resolve the source separately.
      if (op === '$rename' && /^0[0-9]+$/.test(key)) key = key.replace(/^0+(?=\d)/, '')
      if (!arrayIndex(key)) {
        if (op === '$unset') return false
        fail(28, 'Cannot traverse array by field name')
      }
    } else if (!object(value)) {
      if (op === '$unset') return false
      fail(28, 'Cannot traverse scalar at ' + path)
    }
    value = own(value, key)
  }
  if (op === '$rename') {
    if (value === undefined) return false
    check(!crossedArray, 'Cannot rename an array element')
  }
  return true
}

function mutate(doc: Doc, { op, path, arg, applyArray }: Modifier, vars: Doc) {
  const old = get(doc, path)
  const write = (v: any) =>
    set(
      doc,
      path,
      v && typeof v === 'object' ? copyValue(v, writeDepth(storageDepth(vars), true)) : v,
    )
  if (applyArray) {
    check(
      old === undefined || Array.isArray(old),
      'Expected array for ' + op,
      op === '$pop' ? 14 : 2,
    )
    const result = applyArray(old)
    if (result !== undefined && result !== old) write(result)
    return
  }
  switch (op) {
    case '$set':
    case '$setOnInsert':
      return write(arg)
    case '$unset':
      return set(doc, path, null, true)
    case '$rename':
      if (old !== undefined) {
        traversable(doc, arg, 'destination')
        set(doc, path, null, true)
        set(doc, arg, old)
      }
      return
    case '$inc':
    case '$mul': {
      check(numeric(arg) && (old === undefined || numeric(old)), 'Expected number for ' + op, 14)
      if (old === undefined && op === '$inc') return write(arg)
      const value = arithmetic(op === '$inc' ? '$add' : '$multiply', old ?? 0, arg, true)
      // Numeric no-ops keep the stored decimal exponent and sign of zero.
      const kind = bsonType(value)
      if (kind === 'double' && bsonType(old) === kind && Number(old) === Number(value)) return
      if (
        kind === 'decimal' &&
        bsonType(old) === kind &&
        cmp(old, value, vars) === 0 &&
        !Number.isNaN(Number(value))
      )
        return
      return write(value)
    }
    case '$min':
    case '$max':
      if (old === undefined || cmp(old, arg, vars) * (op === '$min' ? 1 : -1) > 0) write(arg)
      return
    case '$currentDate':
      return write(arg.$type === 'timestamp' ? Reflect.get(vars, writeTimestamp)() : new Date())
    case '$bit':
      return write(arg(old))
    default:
      fail(9, 'Unknown update operator ' + op)
  }
}
const ops = new Set(
  '$set $setOnInsert $unset $rename $inc $mul $min $max $currentDate $pop $push $addToSet $pull $pullAll $bit'.split(
    ' ',
  ),
)
export function validateUpdate(update: unknown, replace = false) {
  if (replace)
    argument(object(update) && !Object.keys(update)[0]?.startsWith('$'), 'Invalid replacement')
  else
    argument(
      Array.isArray(update) || (object(update) && Object.keys(update)[0]?.startsWith('$')),
      'Expected update operators',
    )
}
export function validateArrayFilters(filters: unknown) {
  check(
    filters == null || (Array.isArray(filters) && filters.every(object)),
    'Expected an array of filter documents',
    14,
  )
}

// Logical operators can nest, but every path in one filter must bind
// the same array identifier. Field predicates describe the element itself.
function arrayFilterName(filter: Doc) {
  let identifier: string | undefined
  function visit(doc: Doc) {
    check(object(doc), 'Expected array filter document', 14)
    for (const [name, clause] of Object.entries(doc)) {
      if (['$and', '$or', '$nor'].includes(name)) {
        check(Array.isArray(clause) && clause.length, 'Expected nonempty logical expression')
        for (const child of clause) visit(child)
      } else if (name !== '$comment' && name !== '$sampleRate') {
        check(
          name !== '$expr' && name !== '$jsonSchema',
          name + ' is not allowed in array filters',
          224,
        )
        check(name !== '$text' && name !== '$where', name + ' is not allowed in array filters')
        const head = name.split('.')[0]
        check(/^[a-z][A-Za-z0-9]*$/.test(head), 'Invalid array filter identifier')
        check(
          identifier === undefined || identifier === head,
          'Expected one array filter identifier',
          9,
        )
        identifier = head
      }
    }
  }
  visit(filter)
  check(identifier, 'Cannot use an expression without a top-level field name in arrayFilters', 9)
  return identifier
}

// Replacement validation happens only when a document will be written.
// A DBRef is the one ordered sequence of dollar fields allowed at the root.
function validateReplacement(doc: Doc) {
  const names = Object.keys(doc)
  for (const name of names) if (name.startsWith('$')) validateDollar(doc, name, names)
}
function validateDollar(doc: Doc, name: string, names: string[]) {
  const i = names.indexOf(name)
  if (name === '$ref') {
    check(typeof doc.$ref === 'string' && names[i + 1] === '$id', 'Invalid DBRef $ref', 55)
  } else if (name === '$id') check(names[i - 1] === '$ref', 'Missing DBRef $ref', 55)
  else if (name === '$db')
    check(names[i - 1] === '$id' && typeof doc.$db === 'string', 'Invalid DBRef $db', 55)
  else fail(52, 'Invalid replacement field ' + name)
}

export function updater(
  update: Doc | Doc[],
  query: Doc,
  arrayFilters: Doc[] = [],
  replace = false,
  vars: Doc = { NOW: new Date() },
): (doc: Doc, insert: boolean, log?: ModifierLog) => Doc {
  validateUpdate(update, replace)
  const filters: ArrayFilters = new Map()
  validateArrayFilters(arrayFilters)
  for (const filter of arrayFilters ?? []) {
    const name = arrayFilterName(filter)
    check(!filters.has(name), 'Duplicate array filter ' + name, 9)
    const test = compile(filter, vars, undefined, false, 'arrayFilter')
    filters.set(name, (x) => test({ [name]: x }))
  }
  if (replace) {
    return (doc, insert) => {
      if (insert) check(!Array.isArray(doc._id), 'An upsert identifier cannot be an array', 54)
      validateReplacement(update)
      return {
        ...('_id' in doc ? { _id: doc._id } : {}),
        ...copyValue(update, writeDepth(storageDepth(vars), true, 1)),
      }
    }
  }
  if (Array.isArray(update)) {
    check(!filters.size, 'Pipeline updates cannot use arrayFilters', 9)
    checkPipeline(update, vars)
    const steps = update.map((stage) => transform(stage, vars, true))
    return (doc, insert) => {
      const out = steps.reduce((v, step) => step(v), doc)
      if (insert) {
        check(!Array.isArray(out._id), 'An upsert identifier cannot be an array', 54)
        if (Object.hasOwn(doc, '_id') && !Object.hasOwn(out, '_id')) return { _id: doc._id, ...out }
      }
      return out
    }
  }
  const used = new Set<string>()
  const tree: PathNode = {}
  let dynamic = false,
    needsPosition = false
  const actions: Modifier[] = []
  function register(path: string, action?: Modifier) {
    check(path !== '', 'Expected a nonempty update path', 56)
    const parts = pathParts(path)
    if (parts.includes('$')) {
      check(
        parts.indexOf('$') === parts.lastIndexOf('$'),
        "Too many positional (i.e. '$') elements found in path '" + path + "'",
      )
      check(
        parts[0] !== '$',
        "Cannot have positional (i.e. '$') element in the first position in path '" + path + "'",
      )
      needsPosition = true
    }
    check(
      !arrayFilterPart(parts[0]),
      "Cannot have array filter identifier (i.e. '$[<id>]') element in the first position in path '" +
        path +
        "'",
    )
    for (const part of parts) {
      if (part === '$' || /^0[0-9]+$/.test(part)) dynamic = true
      if (!arrayFilterPart(part)) continue
      dynamic = true
      if (part === '$[]') continue
      const id = part.slice(2, -1)
      check(
        filters.has(id),
        "No array filter found for identifier '" + id + "' in path '" + path + "'",
      )
      used.add(id)
    }
    registerPath(tree, parts, action)
  }
  for (const [op, fields] of Object.entries(update)) {
    check(ops.has(op) && object(fields), 'Invalid update ' + op, 9)
    for (const [path, arg] of Object.entries(fields)) {
      if (op === '$inc' || op === '$mul') check(numeric(arg), 'Expected number for ' + op, 14)
      if (op === '$currentDate' && typeof arg !== 'boolean')
        check(
          object(arg) &&
            Object.keys(arg).length === 1 &&
            (own(arg, '$type') === 'date' || own(arg, '$type') === 'timestamp'),
          'Expected a boolean or a $currentDate type of date or timestamp',
        )
      if (op === '$rename') {
        check(
          typeof arg === 'string' &&
            path !== arg &&
            !path.startsWith(arg + '.') &&
            !arg.startsWith(path + '.'),
          'Invalid rename destination',
        )
        check(
          ![path, arg].some((k) =>
            k.split('.').some((part: string) => part === '$' || arrayFilterPart(part)),
          ),
          'Cannot rename a positional path',
        )
      }
      const action = {
        op,
        path,
        arg: op === '$bit' ? bitUpdate(arg) : arg,
        applyArray: arrayModifier(op, arg, vars),
      }
      if (op === '$rename') {
        register(path)
        register(arg, action)
      } else register(path, action)
      actions.push(action)
    }
  }
  for (const name of filters.keys()) check(used.has(name), 'Unused array filter ' + name, 9)
  const target = (m: Modifier) => (m.op === '$rename' ? m.arg : m.path)
  const resolve = dynamic ? dynamicPaths(tree, filters) : undefined
  if (!resolve) actions.sort((a, b) => comparePaths(target(a), target(b)))
  const locate = needsPosition ? positionalMatcher(query, vars) : undefined
  return (doc, insert, log) => {
    const out = clone(doc)
    function apply(action: Modifier) {
      if (action.op === '$setOnInsert' && !insert) return
      if (!traversable(out, action.path, action.op)) return
      mutate(out, action, vars)
      const path = target(action)
      if (path.startsWith('$')) {
        const root = path.split('.')[0]
        if (
          Object.hasOwn(out, root) &&
          (!Object.hasOwn(doc, root) || (root === path && !identical(doc[root], out[root])))
        )
          validateDollar(out, root, Object.keys(out))
      }
      log?.push(action)
    }
    if (resolve) resolve(doc, insert ? undefined : locate?.(doc), apply, log)
    else for (const action of actions) apply(action)
    return out
  }
}
