import { readMetadata } from './metadata.js'
import { aggregationPath } from './aggregation-path.js'
import { validateExpression, expression, truth } from './expressions.js'
import { compile, condition, element } from './query.js'
import { arrayIndex, check, clone, numeric, object, own, put, type Doc } from './values.js'

type Leaf =
  | { kind: 'include' | 'exclude' }
  | {
      kind: 'computed' | 'meta' | 'slice' | 'element' | 'position'
      run: (value: any, doc: Doc) => any
    }
interface Branch {
  children: Map<string, Branch>
  leaf?: Leaf
  computed: boolean
}
const branch = (): Branch => ({ children: new Map(), computed: false })

// A positional projection uses the array index selected by the query, before
// the projection removes any of the fields used in that query.
function positional(path: string, query: Doc, vars: Doc) {
  const tests: ((item: any) => boolean)[] = []
  function collect(filter: Doc) {
    for (const [name, cond] of Object.entries(filter)) {
      if (name === '$and') {
        cond.forEach(collect)
        continue
      }
      if (name !== path && !name.startsWith(path + '.')) continue
      if (
        object(cond) &&
        Object.keys(cond).some((k) => ['$ne', '$nin', '$not', '$size'].includes(k))
      )
        continue
      if (name === path) {
        if (object(cond) && Object.hasOwn(cond, '$elemMatch'))
          tests.push(element(cond.$elemMatch, vars))
        else {
          const match = condition(cond, vars)
          tests.push((item) => match([item]))
        }
      } else {
        const suffix = name.slice(path.length + 1)
        if (arrayIndex(suffix.split('.')[0])) continue
        const match = compile({ [suffix]: cond }, vars)
        tests.push((item) => object(item) && match(item))
      }
    }
  }
  collect(query)
  return (v: any) => {
    if (!Array.isArray(v)) return v
    const index = tests.length ? v.findIndex(tests.at(-1)!) : -1
    check(index >= 0, 'No matching element for positional projection', 51246)
    return [v[index]]
  }
}

function findSlice(arg: any) {
  if (numeric(arg)) {
    const n = Math.trunc(Number(arg))
    return (v: any) => (!Array.isArray(v) ? v : n < 0 ? v.slice(n) : v.slice(0, n))
  }
  if (Array.isArray(arg) && arg.length === 2 && arg.every(numeric) && Number(arg[1]) > 0) {
    const [start, size] = arg.map((x) => Math.trunc(Number(x)))
    return (v: any) => (Array.isArray(v) ? v.slice(start).slice(0, size) : v)
  }
}

export function projector(
  spec: Doc,
  vars: Doc = {},
  find: boolean | 'after' = false,
  query: Doc = {},
  optimize = !find,
): (doc: Doc) => Doc {
  check(object(spec), 'Invalid projection', find ? 2 : 15969)
  check(find || Object.keys(spec).length, 'Empty $project', 51272)
  return projection(Object.entries(spec), vars, find, query, optimize)
}
export function unsetFields(arg: unknown, vars: Doc) {
  check(
    typeof arg === 'string' || Array.isArray(arg),
    'Expected a string or array for $unset',
    31002,
  )
  const fields = Array.isArray(arg) ? arg : [arg]
  check(fields.length, 'Expected at least one $unset field', 31119)
  const entries = fields.map((k): [string, number] => {
    check(typeof k === 'string', 'Expected field names for $unset', 31120)
    check(!k.includes('\0'), 'Null byte in field name', 9527900)
    return [k, 0]
  })
  return projection(entries, vars, false, {})
}
function projection(
  entries: [string, any][],
  vars: Doc,
  find: boolean | 'after',
  query: Doc,
  optimize = false,
) {
  const root = branch()
  let include: boolean | undefined,
    hasMeta = false,
    hasPosition = false,
    hasElement = false,
    hasSlice = false
  function mode(on: boolean, computed = false) {
    check(
      include === undefined || include === on,
      'Conflicting projection fields',
      on ? (computed ? 31310 : 31253) : 31254,
    )
    include = on
  }
  function leaf(parts: string[], v: any, position: boolean): Leaf {
    const flag = typeof v === 'boolean' || numeric(v)
    if (position) {
      check(find, 'Positional projection requires find', 31324)
      check(flag, 'Invalid positional expression', 31271)
      check(truth(v), 'Positional projection requires inclusion', 31395)
      check(!hasPosition, 'Multiple positional projections', 31276)
      check(!hasElement, 'Cannot combine positional projection with $elemMatch', 31256)
      hasPosition = true
      mode(true)
      return { kind: 'position', run: positional(parts.join('.'), query, vars) }
    }
    if (flag) {
      const on = truth(v)
      if (parts.length !== 1 || parts[0] !== '_id') mode(on)
      return { kind: on ? 'include' : 'exclude' }
    }
    if (object(v) && Object.hasOwn(v, '$meta') && Object.keys(v).length === 1) {
      hasMeta = true
      const read = readMetadata(vars, v.$meta, parts.join('.'))
      return { kind: 'meta', run: (_, doc) => read(doc) }
    }
    if (object(v) && Object.hasOwn(v, '$elemMatch')) {
      check(find, '$elemMatch is unavailable in an aggregation projection', 168)
      check(!hasPosition, 'Cannot combine positional projection with $elemMatch', 31255)
      check(object(v.$elemMatch), 'Expected $elemMatch object', 31274)
      check(parts.length === 1, 'Expected top-level $elemMatch', 31275)
      hasElement = true
      const match = element(v.$elemMatch, vars)
      return {
        kind: 'element',
        run: (value) => {
          if (!Array.isArray(value)) return undefined
          const i = value.findIndex(match)
          return i < 0 ? undefined : [value[i]]
        },
      }
    }
    if (find && object(v) && Object.hasOwn(v, '$slice')) {
      const run = findSlice(v.$slice)
      if (run) {
        hasSlice = true
        return { kind: 'slice', run }
      }
    }
    validateExpression(v, vars, { projection: true, optimize })
    mode(true, true)
    return { kind: 'computed', run: (_, doc) => expression(v, doc, vars) }
  }
  function parse(selection: [string, any][], prefix: string[]) {
    for (const [name, v] of selection) {
      check(!name.includes('.$.'), 'Positional projection must end with $', 31394)
      const position = name.endsWith('.$')
      const parts = [
        ...prefix,
        ...aggregationPath(position ? name.slice(0, -2) : name, vars, prefix.length),
      ]
      if (!position && object(v) && !Object.keys(v)[0]?.startsWith('$')) {
        check(Object.keys(v).length, 'Empty sub-projection', 51270)
        parse(Object.entries(v), parts)
        continue
      }
      const action = leaf(parts, v, position)
      let node = root
      for (const key of parts) {
        check(!node.leaf, 'Projection path collision', 31249)
        if (action.kind === 'computed' || action.kind === 'meta') node.computed = true
        let child = node.children.get(key)
        if (!child) node.children.set(key, (child = branch()))
        node = child
      }
      check(!node.leaf && !node.children.size, 'Projection path collision', 31250)
      node.leaf = action
    }
  }
  parse(entries, [])
  check(find !== 'after' || !hasPosition, 'Positional projection cannot return the new document')
  const id = root.children.get('_id')?.leaf?.kind
  include ??= id === 'include' || (!hasSlice && hasElement) || (!find && hasMeta)
  if (include && !root.children.has('_id')) {
    root.children.set('_id', { ...branch(), leaf: { kind: 'include' } })
  }
  function project(node: Branch, source: any, doc: Doc): any {
    if (Array.isArray(source)) {
      const result = []
      for (const item of source) {
        const value = project(node, item, doc)
        if (value !== undefined) result.push(value)
      }
      return result
    }
    if (!object(source)) {
      if (!include) return source
      if (!node.computed) return undefined
      source = {}
    }
    const out: Doc = {}
    // Copy selected fields in input order, including existing parents of
    // nested computed fields. Evaluate expressions against the original row.
    for (const name of Object.keys(source)) {
      const child = node.children.get(name)
      const value = source[name]
      if (!child) {
        if (!include) put(out, name, clone(value))
        continue
      }
      const action = child.leaf
      if (!action) {
        const sub = project(child, value, doc)
        if (sub !== undefined) put(out, name, sub)
      } else if (action.kind === 'include') put(out, name, clone(value))
      else if (
        action.kind === 'slice' ||
        action.kind === 'position' ||
        (!include && (action.kind === 'element' || action.kind === 'meta'))
      ) {
        const selected = action.run(value, doc)
        if (selected !== undefined) put(out, name, clone(selected))
      }
    }
    if (include || node.computed)
      for (const [name, child] of node.children) {
        const action = child.leaf
        if (
          action?.kind === 'computed' ||
          (action?.kind === 'meta' && (include || !Object.hasOwn(source, name))) ||
          (include && action?.kind === 'element')
        ) {
          const result = action.run(own(source, name), doc)
          if (result !== undefined) put(out, name, clone(result))
        } else if (child.computed && !Object.hasOwn(source, name)) {
          put(out, name, project(child, {}, doc))
        }
      }
    return out
  }
  return (doc: Doc): Doc => project(root, doc, doc)
}
