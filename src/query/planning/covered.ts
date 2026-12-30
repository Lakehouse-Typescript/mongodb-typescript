import { truth } from '../../expressions/expressions.js'
import type { KeyPattern } from '../../indexes/keys.js'
import { condition, isRegex } from '../query.js'
import { arrayIndex, family, numeric, object, put, set, type Doc, type Sort } from '../../values.js'

export interface CoveredRead {
  stage: 'PROJECTION_COVERED' | 'PROJECTION_DEFAULT'
  matches(tuple: any[]): boolean
  materialize(tuple: any[]): Doc
}

// Return false when evaluating the expression can read the whole document.
export function expressionFields(value: any, fields: Set<string>) {
  function expression(value: any): boolean {
    if (typeof value === 'string' && value.startsWith('$')) {
      if (!value.startsWith('$$')) fields.add(value.slice(1))
      else if (/^\$\$(ROOT|CURRENT)(\.|$)/.test(value)) {
        const dot = value.indexOf('.')
        if (dot < 0) return false
        fields.add(value.slice(dot + 1))
      }
    } else if (Array.isArray(value)) return value.every(expression)
    else if (object(value)) {
      const op = Object.keys(value)[0]
      if (op === '$literal' || op === '$const') return true
      if (['$getField', '$setField', '$meta', '$elemMatch', '$slice'].includes(op)) return false
      return Object.values(value).every(expression)
    }
    return true
  }
  return expression(value)
}

// Collect only values consumed by an inclusion projection. A computed expression
// can also read fields which never appear in the final result.
export function dependencies(projection: Doc) {
  const fields = new Set<string>()
  let included = false
  let simple = true
  function visit(spec: Doc, prefix: string): boolean {
    for (const [key, value] of Object.entries(spec)) {
      const path = prefix + key
      if (path.endsWith('.$')) return false
      if (path.includes('.')) simple = false
      if (typeof value === 'boolean' || numeric(value)) {
        if (truth(value)) {
          fields.add(path)
          included = true
        } else if (path !== '_id') return false
      } else if (object(value) && Object.hasOwn(value, '$meta')) {
        simple = false
      } else if (object(value) && !Object.keys(value)[0]?.startsWith('$')) {
        if (!visit(value, path + '.')) return false
      } else {
        if (!expressionFields(value, fields)) return false
        included = true
        simple = false
      }
    }
    return true
  }
  if (!visit(projection, '') || !included) return
  if (!Object.hasOwn(projection, '_id')) fields.add('_id')
  return { fields, simple }
}

// An index represents both a missing field and a BSON null by a null key.
// Queries that need to distinguish them, or inspect an entire array, fetch rows.
function usable(clause: any, multikey: boolean): boolean {
  if (clause == null || Array.isArray(clause)) return false
  if (isRegex(clause)) return !multikey
  if (!object(clause) || !Object.keys(clause).some((k) => k.startsWith('$'))) return true
  const operators = Object.entries(clause)
  if (multikey && operators.length !== 1) return false
  return operators.every(([op, arg]) => {
    switch (op) {
      case '$eq':
      case '$gt':
      case '$lt':
      case '$gte':
      case '$lte':
        return arg != null && !Array.isArray(arg) && !['minKey', 'maxKey'].includes(family(arg))
      case '$in':
        return arg.every((v: any) => v != null && !Array.isArray(v) && (!multikey || !isRegex(v)))
      case '$type':
        return ![arg]
          .flat()
          .some((v) => ['null', 'undefined', 'array'].includes(v) || [4, 6, 10].includes(Number(v)))
      case '$ne':
      case '$nin':
      case '$regex':
      case '$options':
      case '$mod':
        return !multikey
      case '$not':
        return !multikey && usable(arg, false)
      default:
        return false
    }
  })
}

export function coveredRead(
  pattern: KeyPattern,
  multiKeyPaths: string[][],
  filter: Doc,
  projection: Doc,
  sort: Sort | undefined,
  vars: Doc,
  automaticId: boolean,
): CoveredRead | undefined {
  // MongoDB's direct _id equality fast path returns the stored document.
  if (
    automaticId &&
    Object.keys(filter).length === 1 &&
    Object.hasOwn(filter, '_id') &&
    (!object(filter._id) || Object.hasOwn(filter._id, '$eq'))
  )
    return
  const requirements = dependencies(projection)
  if (!requirements) return
  const { fields, simple } = requirements
  for (const path of Object.keys(sort ?? {})) fields.add(path)
  const paths = pattern.paths
  const columns: number[] = []
  for (const [i, path] of paths.entries()) {
    if (!fields.has(path)) continue
    if (i === pattern.hashed) return
    if (multiKeyPaths[i].length || pattern.parts[i].some(arrayIndex)) return
    if (columns.some((j) => paths[j].startsWith(path + '.') || path.startsWith(paths[j] + '.')))
      return
    columns.push(i)
  }
  if (columns.length !== fields.size) return
  const matches = keyMatcher(pattern, multiKeyPaths, filter, vars)
  if (!matches) return
  return {
    stage: simple ? 'PROJECTION_COVERED' : 'PROJECTION_DEFAULT',
    matches,
    materialize(tuple) {
      const doc: Doc = {}
      for (const i of columns) {
        if (pattern.parts[i].length === 1) put(doc, paths[i], tuple[i])
        else set(doc, paths[i], tuple[i])
      }
      return doc
    },
  }
}

export function keyMatcher(
  pattern: KeyPattern,
  multiKeyPaths: string[][],
  filter: Doc,
  vars: Doc,
  distinctField?: string,
  counting = false,
) {
  if (pattern.requiresDocument) return
  const paths = pattern.paths
  const tests: ((tuple: any[]) => boolean)[] = []
  const arrays = new Set<string>()
  let first = false
  function inspect(doc: Doc): boolean {
    for (const [key, clause] of Object.entries(doc)) {
      if (key === '$comment') continue
      if (key === '$and') {
        if (!clause.every(inspect)) return false
        continue
      }
      const i = paths.indexOf(key)
      if (
        i < 0 ||
        (pattern.wide && pattern.wildcard !== undefined && i === pattern.wildcard + 1) ||
        i === pattern.hashed
      )
        return false
      const roots = multiKeyPaths[i]
      // A count can use the null key for both missing and explicit null.
      // An empty array has its own undefined index key.
      const nullEquality =
        counting &&
        (!roots.length || pattern.parts[i].length === 1) &&
        (clause === null ||
          (object(clause) &&
            Object.keys(clause).length === 1 &&
            (clause.$eq === null ||
              clause.$gte === null ||
              clause.$lte === null ||
              (Array.isArray(clause.$in) &&
                clause.$in.includes(null) &&
                clause.$in.every(
                  (v: any) => v !== undefined && !Array.isArray(v) && !isRegex(v),
                )))))
      if (!nullEquality && key !== distinctField && pattern.parts[i].some(arrayIndex)) return false
      if (!nullEquality && !usable(clause, !!roots.length)) return false
      // Two predicates under a shared array may match different elements.
      for (const root of roots) {
        if (arrays.has(root)) return false
        arrays.add(root)
      }
      if (!i || (i === 1 && pattern.wildcard === 0)) first = true
      const test = condition(clause, vars)
      tests.push((tuple) => {
        const value = tuple[i]
        if (nullEquality && value === undefined) return false
        return test([value], Array.isArray(value) ? new Set([value]) : undefined)
      })
    }
    return true
  }
  if (!inspect(filter) || (tests.length && !first)) return
  return (tuple: any[]) => tests.every((test) => test(tuple))
}
