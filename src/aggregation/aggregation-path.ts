import { internalDepth } from '../bson/bson-depth.js'
import { arrayIndex, check, object, own, put, type Doc } from '../values.js'

const specialNames = new Set([
  '$ref',
  '$id',
  '$db',
  '$sortKey',
  '$recordId',
  '$searchScore',
  '$searchSortValues',
])

export function aggregationPath(name: string, vars?: Doc, prefix = 0) {
  check(name.length, 'Empty field path', 40352)
  check(!name.endsWith('.'), 'Field path ends with a dot', 40353)
  const parts = name.split('.')
  check(parts.length + prefix <= internalDepth(vars), 'FieldPath is too long', 15)
  parts.forEach(aggregationField)
  return parts
}

// Some document operations need a traversal slot for the root as well.
export function checkTraversal(parts: string[], vars: Doc) {
  check(parts.length < internalDepth(vars), 'Field path exceeds path length limit', 5984700)
}
export function aggregationField(name: string) {
  check(name.length, 'Empty field name', 15998)
  check(!name.startsWith('$') || specialNames.has(name), 'Invalid field name', 16410)
  check(!name.includes('\0'), 'Field name contains null', 16411)
  check(!name.includes('.'), 'Expected one field name', 16412)
}

// Aggregation replaces scalar and array parents along the output path.
// Copy just the affected objects to keep source documents intact.
export function writePath(doc: Doc, parts: string[], value: any) {
  const out = { ...doc }
  let current = out
  for (const k of parts.slice(0, -1)) {
    const old = own(current, k)
    const next = object(old) ? { ...old } : {}
    put(current, k, next)
    current = next
  }
  if (value === undefined) delete current[parts.at(-1)!]
  else put(current, parts.at(-1)!, value)
  return out
}

// Local join paths expand terminal arrays once and skip missing children.
export function joinKeys(doc: Doc, parts: string[], emit: (v: any) => void) {
  function visit(v: any, i: number) {
    if (v === undefined) return
    if (i === parts.length) {
      if (Array.isArray(v)) v.forEach(emit)
      else emit(v)
    } else if (Array.isArray(v) && !arrayIndex(parts[i])) {
      for (const child of v) if (object(child)) visit(child, i)
    } else if (object(v) || Array.isArray(v)) visit(own(v, parts[i]), i + 1)
  }
  visit(doc, 0)
}
