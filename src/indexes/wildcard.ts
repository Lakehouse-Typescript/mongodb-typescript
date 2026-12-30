import { aggregationPath } from '../aggregation/aggregation-path.js'
import type { queryTerms } from './bounds.js'
import type { Index, IndexOptions } from './indexes.js'
import { pattern } from './keys.js'
import { projector } from '../query/projection.js'
import { condition, isRegex } from '../query/query.js'
import { arrayIndex, check, numeric, object, own, type Doc, type IndexKey } from '../values.js'

type Terms = ReturnType<typeof queryTerms>
export interface Wildcard {
  column: number
  matches: (path: string) => boolean
  project: (row: Doc) => Doc
  excluded?: string[]
}

function within(path: string, parent: string) {
  return path === parent || path.startsWith(parent + '.')
}

export function wildcardSpec(
  key: IndexKey,
  options: IndexOptions,
  literal?: string,
): Wildcard | undefined {
  const fields = Object.keys(key)
  const names = fields.filter((k) => k !== literal && (k === '$**' || k.endsWith('.$**')))
  const projection = options.wildcardProjection
  if (projection !== undefined) {
    const valid = names.filter((name) => key[name] !== 'hashed')
    check(valid.length, 'wildcardProjection requires a wildcard index', 2)
    check(valid.includes('$**'), 'A scoped wildcard defines its own projection', 9)
  }
  check(names.length <= 1, 'Only one wildcard field is allowed', 7246201)
  for (const field of fields) {
    if (field === literal) continue
    const parts = field.split('.')
    check(
      parts.every(
        (p, i) =>
          !p.startsWith('$') ||
          ['$ref', '$id', '$db'].includes(p) ||
          (p === '$**' && i === parts.length - 1),
      ),
      'Invalid index field name',
      67,
    )
  }
  if (!names.length) return
  const name = names[0]
  const column = fields.indexOf(name)
  const regular = fields.filter((p) => p !== name)
  check(!Object.values(key).includes('hashed'), 'Incompatible index types', 67)
  check(
    !options.unique && !options.sparse && options.expireAfterSeconds === undefined,
    'Incompatible wildcard index option',
    67,
  )
  if (name !== '$**') {
    const root = name.slice(0, -4)
    check(root.length && !root.endsWith('.'), 'Invalid wildcard path', 67)
    check(
      regular.every((k) => !within(k, root) && !within(root, k)),
      'Wildcard overlaps a regular key',
      7246204,
    )
    return {
      column,
      matches: (path) => within(path, root),
      project: projector({ [root]: 1, ...(!within(root, '_id') && { _id: 0 }) }),
    }
  }
  if (projection === undefined) {
    check(!regular.length, 'Compound wildcard requires wildcardProjection', 67)
    return { column, matches: (path) => !within(path, '_id'), project: (row) => row }
  }
  check(object(projection), 'Expected a wildcard projection document', 14)
  check(Object.keys(projection).length, 'Expected a nonempty wildcard projection', 9)
  const rules = new Map<string, boolean>()
  function flatten(spec: Doc, prefix: string) {
    for (const [field, v] of Object.entries(spec)) {
      aggregationPath(field)
      const path = prefix + field
      if (object(v) && !Object.keys(v).some((k) => k.startsWith('$'))) {
        check(Object.keys(v).length, 'Empty wildcard subprojection', 51270)
        flatten(v, path + '.')
      } else {
        check(
          typeof v === 'boolean' || numeric(v),
          'Wildcard projections require inclusion or exclusion',
          51271,
        )
        rules.set(path, !!Number(v))
      }
    }
  }
  flatten(projection, '')
  const selectors = [...rules].filter(([path]) => path !== '_id')
  const inclusion = selectors[0]?.[1] ?? !!rules.get('_id')
  if (regular.length) {
    check(
      selectors.every(([, v]) => v === inclusion),
      'Mixed wildcard projection',
      7246211,
    )
    for (const k of regular) {
      if (inclusion)
        check(
          ![...rules].some(([p, v]) => v && within(k, p)),
          'Wildcard projection overlaps an ordinary field',
          7246208,
        )
      else if (selectors.length)
        check(
          selectors.some(([p]) => within(k, p)),
          'Exclude each ordinary field from the wildcard',
          7246209,
        )
    }
  }
  const project = projector({
    ...projection,
    ...(![...rules.keys()].some((k) => within(k, '_id')) && { _id: 0 }),
  })
  function matches(path: string) {
    for (const [k, enabled] of rules) if (within(path, k)) return enabled
    return !within(path, '_id') && !inclusion
  }
  const excluded = selectors.filter(([, on]) => !on).map(([path]) => path)
  return { column, matches, project, excluded }
}

// A wildcard key stores the path separately from its BSON value. One array
// expands into keys for its elements. Directly nested arrays remain values.
export function wildcardEntries(
  index: Index,
  row: Doc,
  emit: (tuple: any[]) => void,
  multikey: (path: string) => void,
  opaque: (path: string) => void,
) {
  const { column, matches, project } = index.wildcard!
  let present = false,
    emitted = false
  const tuple = index.pattern.parts.map((parts, i) => {
    if (i === column || i === column + 1) return null
    let v: any = row
    for (const k of parts) {
      v = object(v) ? own(v, k) : undefined
      check(!Array.isArray(v), 'An ordinary wildcard index field contains an array', 7246301)
    }
    if (v !== undefined) present = true
    return v ?? null
  })
  function add(path: string, v: any) {
    if (!matches(path)) return
    tuple[column] = path
    tuple[column + 1] = v
    emitted = true
    emit(tuple.slice())
  }
  function walk(path: string, v: any, insideArray = false) {
    if (Array.isArray(v) && !insideArray) {
      multikey(path)
      if (!v.length) add(path, undefined)
      for (const item of v) walk(path, item, true)
    } else if (object(v) && Object.keys(v).length) {
      for (const [key, value] of Object.entries(v)) {
        if (key.includes('.')) opaque(path)
        else walk(path + '.' + key, value)
      }
    } else {
      if (Array.isArray(v) && v.some(object)) opaque(path)
      add(path, v)
    }
  }
  for (const [k, v] of Object.entries(project(row))) {
    if (k.includes('.') || (k === '_id' && index.spec.key['$**'] && !index.spec.wildcardProjection))
      continue
    walk(k, v)
  }
  if (!emitted && present) emit(tuple)
}

function usable(clause: any, multi: boolean): boolean {
  if (clause === undefined || condition(clause)([undefined])) return false
  if (Array.isArray(clause)) return clause.length === 0
  if (!object(clause)) return true
  const fields = Object.keys(clause)
  if (!fields.some((f) => f.startsWith('$'))) return fields.length === 0
  return fields.some((op) => {
    const v = clause[op]
    switch (op) {
      case '$ne':
        return v === null && !multi
      case '$eq':
        return usable(v, multi)
      case '$in':
        return v.every((item: any) => item === null || usable(item, multi))
      case '$gt':
      case '$lt':
      case '$gte':
      case '$lte':
        return !object(v) && !Array.isArray(v)
      case '$exists':
        return !!v
      case '$type':
      case '$regex':
      case '$mod':
        return true
      default:
        return false
    }
  })
}

function subtree(clause: any) {
  if (!object(clause) || isRegex(clause)) return false
  return (
    !!clause.$exists ||
    clause.$ne === null ||
    [clause.$type].flat().some((t) => [3, 4, 'array', 'object'].includes(t))
  )
}

// Numeric path components may select an array position or a literal field.
// Look up both spellings when an array has been observed at the parent.
function spellings(path: string, arrays: string[], opaque?: ReadonlySet<string>) {
  let names = ['']
  const parts = path.split('.')
  for (const [i, part] of parts.entries()) {
    const next: string[] = []
    for (const prefix of names) {
      if (prefix && arrayIndex(part) && arrays.includes(prefix)) {
        // Consecutive positions and objects inside a nested array can reach
        // children stored only as part of the enclosing array key.
        if (i + 1 < parts.length && (arrayIndex(parts[i + 1]) || opaque?.has(prefix))) return []
        next.push(prefix)
      }
      next.push(prefix ? prefix + '.' + part : part)
    }
    if (next.length > 256) return []
    names = next
  }
  return names
}

export function* expandIndex(index: Index, terms: Terms): Generator<Index> {
  if (!index.wildcard) {
    yield index
    return
  }
  const { column, matches } = index.wildcard
  const base = index.pattern
  const arrays = index.multiKeyPaths[column + 1]
  const first = base.paths[0]
  if (column && !terms.get(first)?.some(({ clause }) => !condition(clause)([undefined]))) return
  for (const [path, group] of terms) {
    if (!matches(path) || base.paths.includes(path)) continue
    const routes = spellings(path, arrays, index.opaquePaths)
    if (!routes.length || routes.some((p) => !matches(p))) continue
    const roots = arrays.filter((a) => routes.some((p) => within(p, a)))
    const eligible = group.filter(({ clause }) => usable(clause, !!roots.length))
    if (!eligible.length) continue
    const wide = eligible.every(({ clause }) => subtree(clause))
    if (
      wide &&
      index.opaquePaths &&
      [...index.opaquePaths].some((p) => routes.some((r) => within(p, r)))
    )
      continue
    // Exclusion can leave an empty object in the index for a nonempty document.
    const requiresDocument = index.wildcard.excluded?.some((p) => routes.some((r) => within(p, r)))
    const paths = base.paths.slice()
    paths[column + 1] = path
    const parts = base.parts.slice()
    parts[column + 1] = path.split('.')
    const multiKeyPaths = paths.map((_, i) => (i === column + 1 ? roots : []))
    yield {
      ...index,
      pattern: { ...base, paths, parts, routes, wide, requiresDocument },
      multiKeyPaths,
    }
  }
  if (column)
    yield { ...index, pattern: { ...base, wide: true }, multiKeyPaths: base.paths.map(() => []) }
}
export function wildcardPattern(
  fields: IndexKey,
  wc: Wildcard,
  compareValues: Parameters<typeof pattern>[1],
) {
  const entries = Object.entries(fields)
  entries.splice(wc.column, 0, ['$_path', 1])
  return { ...pattern(Object.fromEntries(entries), compareValues), wildcard: wc.column }
}
export function wildcardTerms(index: Index, terms: Terms): Terms {
  const { routes, wide, wildcard } = index.pattern
  if (!routes || wildcard === undefined) return terms
  const result = new Map(terms)
  if (!wide) result.set('$_path', [{ clause: { $in: routes }, scopes: new Map() }])
  return result
}
