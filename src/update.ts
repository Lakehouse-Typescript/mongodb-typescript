import { storageDepth } from './bson-depth.js'
import { writeDepth } from './limits.js'
import { checkPipeline } from './pipeline-limits.js'
import { sortValues } from './sorter.js'
import { comparePaths, type Modifier } from './update-diff.js'
import { bitUpdate } from './bitwise.js'
import { cmp } from './options.js'
import { arrayComparator } from './sort-array.js'
import { arithmetic } from './arithmetic.js'
import { Timestamp } from './bson.js'
import { compile, condition, element, isRegex } from './query.js'
import { transform } from './transform.js'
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
  type Doc,
} from './values.js'

export function seed(filter: Doc, doc: Doc = {}): Doc {
  for (const [path, v] of Object.entries(filter)) {
    if (path === '$and') v.forEach((f: Doc) => seed(f, doc))
    if (path.startsWith('$') || isRegex(v)) continue
    if (object(v) && Object.keys(v).some((k) => k.startsWith('$'))) {
      if (Object.hasOwn(v, '$eq')) set(doc, path, clone(v.$eq))
    } else set(doc, path, clone(v))
  }
  return doc
}
function positional(
  doc: Doc,
  path: string,
  filters: Map<string, (x: any) => boolean>,
  query: Doc,
  vars: Doc,
): string[] {
  const parts = pathParts(path)
  function walk(v: any, i: number, prefix: string[]): string[] {
    if (i === parts.length) return [prefix.join('.')]
    const part = parts[i]
    if (!part.startsWith('$')) {
      // A zero-padded index is canonicalized only when traversing an array.
      const key = Array.isArray(v) && /^0[0-9]+$/.test(part) ? part.replace(/^0+(?=\d)/, '') : part
      return walk(own(v, key), i + 1, [...prefix, key])
    }
    check(Array.isArray(v), 'Expected array at ' + prefix.join('.'))
    let match: (x: any) => boolean = () => true
    if (part === '$') {
      const base = prefix.join('.')
      const conditions = Object.entries(query).filter(
        ([k]) => k === base || k.startsWith(base + '.'),
      )
      check(conditions.length, 'Positional operator has no matching query')
      const index = v.findIndex((x) =>
        conditions.every(([k, c]) =>
          k === base
            ? c?.$elemMatch
              ? element(c.$elemMatch, vars)(x)
              : condition(c, vars)([x])
            : compile({ [k.slice(base.length + 1)]: c }, vars)(x),
        ),
      )
      check(index >= 0, 'Positional operator has no match')
      return walk(v[index], i + 1, [...prefix, String(index)])
    }
    if (part !== '$[]') {
      const id = part.slice(2, -1)
      check(filters.has(id), 'Missing array filter ' + id)
      match = filters.get(id)!
    }
    return v.flatMap((x, j) => (match(x) ? walk(x, i + 1, [...prefix, String(j)]) : []))
  }
  return walk(doc, 0, [])
}
// A missing source makes a rename a no-op, even inside an array. Only
// reject a source under an array once we find the actual field to move.
function traversable(doc: Doc, path: string, op: string) {
  if (!path.includes('.')) return true
  let value: any = doc,
    crossedArray = false
  for (const key of path.split('.')) {
    if (value === undefined) return op !== '$rename' && op !== '$unset'
    if (Array.isArray(value)) {
      check(op !== 'destination', 'Cannot rename into an array')
      crossedArray = true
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

function mutate(doc: Doc, op: string, path: string, arg: any, vars: Doc) {
  const old = get(doc, path)
  const write = (v: any) =>
    set(
      doc,
      path,
      v && typeof v === 'object' ? copyValue(v, writeDepth(storageDepth(vars), true)) : v,
    )
  const list = () => {
    check(
      old === undefined || Array.isArray(old),
      'Expected array for ' + op,
      op === '$pop' ? 14 : 2,
    )
    return old ?? []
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
      return write(arithmetic(op === '$inc' ? '$add' : '$multiply', old ?? 0, arg, true))
    }
    case '$min':
    case '$max':
      if (old === undefined || cmp(old, arg, vars) * (op === '$min' ? 1 : -1) > 0) write(arg)
      return
    case '$currentDate':
      check(arg === true || ['date', 'timestamp'].includes(arg?.$type), 'Invalid $currentDate')
      return write(
        arg.$type === 'timestamp'
          ? new Timestamp({ t: Math.floor(Date.now() / 1000), i: 1 })
          : new Date(),
      )
    case '$pop': {
      check(arg === 1 || arg === -1, 'Invalid $pop')
      if (old !== undefined) {
        const arr = list()
        if (arg === 1) arr.pop()
        else arr.shift()
      }
      return
    }
    case '$push':
    case '$addToSet': {
      let arr: any[] = list()
      const mod = object(arg) && Object.hasOwn(arg, '$each')
      const inputs = mod ? arg.$each : [arg]
      check(Array.isArray(inputs), '$each requires an array')
      if (op === '$addToSet') {
        for (const item of inputs) if (!arr.some((v) => cmp(v, item, vars) === 0)) arr.push(item)
      } else {
        const at = mod ? (arg.$position ?? arr.length) : arr.length
        check(Number.isInteger(at), 'Expected integer position')
        arr.splice(at, 0, ...inputs)
        if (mod && Object.hasOwn(arg, '$sort'))
          sortValues(arr, arrayComparator(arg.$sort, vars, true))
        if (mod && Object.hasOwn(arg, '$slice')) {
          const n = arg.$slice
          check(Number.isInteger(n), 'Expected integer slice')
          arr = n < 0 ? arr.slice(n) : arr.slice(0, n)
        }
      }
      return write(arr)
    }
    case '$pull':
    case '$pullAll': {
      if (old === undefined) return
      const match =
        op === '$pullAll'
          ? (x: any) => arg.some((v: any) => cmp(v, x, vars) === 0)
          : object(arg)
            ? element(arg, vars)
            : (x: any) => condition(arg, vars)([x])
      return write(list().filter((x: any) => !match(x)))
    }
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
// Validate literal paths at parse time and resolved positional paths for each
// matched document. A filtered array node and an object node cannot coexist.
interface PathNode {
  children?: Map<string, PathNode>
  filtered?: boolean
  terminal?: boolean
}
function registerPath(root: PathNode, path: string) {
  let node = root
  for (const key of path.split('.')) {
    const filtered = key.startsWith('$[')
    check(
      !node.terminal && (node.filtered === undefined || node.filtered === filtered),
      'Conflicting updates at ' + path,
      40,
    )
    node.filtered = filtered
    const children: Map<string, PathNode> = (node.children ??= new Map())
    let next = children.get(key)
    if (!next) children.set(key, (next = {}))
    node = next
  }
  check(!node.terminal && !node.children, 'Conflicting updates at ' + path, 40)
  node.terminal = true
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
      } else if (name !== '$comment') {
        check(name !== '$expr', '$expr is not allowed in array filters', 224)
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
  check(identifier, 'Missing array filter identifier', 9)
  return identifier
}

// Replacement validation happens only when a document will be written.
// A DBRef is the one ordered sequence of dollar fields allowed at the root.
function validateReplacement(doc: Doc) {
  const names = Object.keys(doc)
  for (const [i, name] of names.entries()) {
    if (!name.startsWith('$')) continue
    if (name === '$ref') {
      check(typeof doc.$ref === 'string' && names[i + 1] === '$id', 'Invalid DBRef $ref', 55)
    } else if (name === '$id') check(names[i - 1] === '$ref', 'Missing DBRef $ref', 55)
    else if (name === '$db')
      check(names[i - 1] === '$id' && typeof doc.$db === 'string', 'Invalid DBRef $db', 55)
    else fail(52, 'Invalid replacement field ' + name)
  }
}

export function updater(
  update: Doc | Doc[],
  query: Doc,
  arrayFilters: Doc[] = [],
  replace = false,
  vars: Doc = { NOW: new Date() },
): (doc: Doc, insert: boolean, log?: Modifier[]) => Doc {
  validateUpdate(update, replace)
  if (replace) {
    return (doc) => {
      validateReplacement(update)
      return {
        ...('_id' in doc ? { _id: doc._id } : {}),
        ...copyValue(update, writeDepth(storageDepth(vars), true, 1)),
      }
    }
  }
  if (Array.isArray(update)) {
    check(!arrayFilters.length, 'Pipeline updates cannot use arrayFilters', 9)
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
  const filters = new Map<string, (x: any) => boolean>()
  for (const filter of arrayFilters) {
    const name = arrayFilterName(filter)
    check(!filters.has(name), 'Duplicate array filter ' + name, 9)
    const test = compile(filter, vars)
    filters.set(name, (x) => test({ [name]: x }))
  }
  const paths: string[] = []
  const tree: PathNode = {}
  let dynamic = false
  const actions: Modifier[] = []
  function register(path: string) {
    check(path !== '', 'Expected a nonempty update path', 56)
    const parts = pathParts(path)
    if (parts.some((part) => part.startsWith('$') || /^0[0-9]+$/.test(part))) dynamic = true
    for (const part of parts)
      if (part.startsWith('$'))
        check(
          part === '$' ||
            part === '$[]' ||
            (/^\$\[[a-z][A-Za-z0-9]*\]$/.test(part) && filters.has(part.slice(2, -1))),
          'Invalid positional path',
        )
    registerPath(tree, path)
    paths.push(path)
  }
  for (const [op, fields] of Object.entries(update)) {
    check(ops.has(op) && object(fields), 'Invalid update ' + op, 9)
    for (const [path, arg] of Object.entries(fields)) {
      if (op === '$inc' || op === '$mul') check(numeric(arg), 'Expected number for ' + op, 14)
      if (op === '$rename') {
        check(
          typeof arg === 'string' &&
            path !== arg &&
            !path.startsWith(arg + '.') &&
            !arg.startsWith(path + '.'),
          'Invalid rename destination',
        )
        check(
          ![path, arg].some((k) => k.split('.').some((part: string) => part.startsWith('$'))),
          'Cannot rename a positional path',
        )
      }
      register(path)
      if (op === '$rename') register(arg)
      actions.push({ op, path, arg: op === '$bit' ? bitUpdate(arg) : arg })
    }
  }
  for (const name of filters.keys())
    check(
      paths.some((p) => p.split('.').includes('$[' + name + ']')),
      'Unused array filter ' + name,
      9,
    )
  const target = (m: Modifier) => (m.op === '$rename' ? m.arg : m.path)
  const order = (a: Modifier, b: Modifier) => comparePaths(target(a), target(b))
  actions.sort(order)
  function resolve(doc: Doc) {
    const changes: Modifier[] = []
    const resolved: PathNode = {}
    for (const action of actions) {
      const { op, path, arg } = action
      for (const key of positional(doc, path, filters, query, vars)) {
        registerPath(resolved, key)
        if (op === '$rename') registerPath(resolved, arg)
        changes.push(key === path ? action : { op, path: key, arg, template: path })
      }
    }
    return changes.sort(order)
  }
  return (doc, insert, log) => {
    const out = clone(doc)
    for (const action of dynamic ? resolve(doc) : actions) {
      if (action.op === '$setOnInsert' && !insert) continue
      if (!traversable(out, action.path, action.op)) continue
      mutate(out, action.op, action.path, action.arg, vars)
      log?.push(action)
    }
    return out
  }
}
