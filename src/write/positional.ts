import { positionalTerms } from '../query/match-tree.js'
import { condition, element } from '../query/query.js'
import { arrayIndex, check, object, own, pathParts, values, type Doc } from '../values.js'

// Positional projections reparse the filter with a restricted set of
// extensions. Updates use the original query and allow these predicates.
function projectionFilter(query: Doc) {
  for (const [key, value] of Object.entries(query)) {
    if (['$and', '$or', '$nor'].includes(key) && Array.isArray(value)) {
      for (const child of value) if (object(child)) projectionFilter(child)
    }
    check(key !== '$expr' && key !== '$jsonSchema', key + ' is not allowed in this context', 224)
    check(key !== '$text' && key !== '$where', key + ' is not allowed in this context')
  }
}

// A match records one position for the document. Each positive predicate
// can replace the previous position, even when it matched a different array.
export function positionalMatcher(query: Doc, vars: Doc, projection = false) {
  if (projection) projectionFilter(query)
  const terms = positionalTerms(query, vars)
    .reverse()
    .map(({ path, operator, value, options }) => {
      const parts = pathParts(path)
      const clause: Doc = { [operator]: value }
      if (operator === '$regex' && options !== undefined) clause.$options = options
      const elem = operator === '$elemMatch' ? element(value, vars) : undefined
      const matches = elem
        ? (xs: any[]) => xs.some((v) => Array.isArray(v) && v.some(elem))
        : condition(clause, vars)
      const item = elem ?? ((v: any) => matches([v], Array.isArray(v) ? new Set([v]) : undefined))

      // An explicit index can match without recording a position (null).
      // Only an actual miss (undefined) continues to later numbered fields.
      function locate(v: any, i: number, explicit = false): number | null | undefined {
        if (i === parts.length) {
          if (Array.isArray(v) && operator !== '$size' && (!explicit || elem)) {
            const index = v.findIndex(item)
            if (index >= 0) return index
          }
          return matches([v], Array.isArray(v) ? new Set([v]) : undefined) ? null : undefined
        }
        if (object(v)) return locate(own(v, parts[i]), i + 1)
        if (!Array.isArray(v)) return matches([undefined]) ? null : undefined
        // The first implicit array traversal owns the position. A numeric
        // component may also select an explicit child without binding it.
        const suffix = parts.slice(i).join('.')
        const offset = arrayIndex(parts[i]) ? Number(parts[i]) : -1
        for (let j = 0; j < v.length; j++) {
          const child = v[j]
          if (object(child)) {
            const fixed = new Set<any[]>()
            if (matches(values(child, suffix, fixed), fixed)) return j
          }
          if (j === offset && (i + 1 === parts.length || object(child) || Array.isArray(child))) {
            const nested = locate(child, i + 1, true)
            if (nested !== undefined) return nested
          }
        }
      }
      return locate
    })
  return (doc: Doc) => {
    for (const locate of terms) {
      const index = locate(doc, 0)
      if (typeof index === 'number') return index
    }
  }
}
