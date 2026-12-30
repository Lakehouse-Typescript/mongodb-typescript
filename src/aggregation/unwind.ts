import { carryMetadata } from '../metadata.js'
import { checkTraversal, aggregationPath, writePath } from './aggregation-path.js'
import { Long } from '../bson/bson.js'
import { check, object, own, type Doc } from '../values.js'

export function unwind(rows: Doc[], spec: any, vars: Doc): Doc[] {
  const result: Doc[] = []
  const expand = unwinder(spec, vars)
  for (const row of rows) expand(row, result)
  return result
}

export function unwinder(spec: any, vars: Doc) {
  const options = typeof spec === 'string' ? { path: spec } : spec
  check(object(options), 'Expected a path or options for $unwind', 15981)
  for (const [name, value] of Object.entries(options)) {
    switch (name) {
      case 'path':
        check(typeof value === 'string', 'Expected a string path', 28808)
        break
      case 'preserveNullAndEmptyArrays':
        check(typeof value === 'boolean', 'Expected a boolean for ' + name, 28809)
        break
      case 'includeArrayIndex':
        check(typeof value === 'string' && value.length, 'Expected a field name for ' + name, 28810)
        check(!value.startsWith('$'), 'Invalid array index field', 28822)
        break
      default:
        check(false, 'Unknown $unwind option ' + name, 28811)
    }
  }
  check(options.path, 'Missing $unwind path', 28812)
  check(options.path.startsWith('$'), 'Expected $ before unwind path', 28818)
  const parts = aggregationPath(options.path.slice(1), vars)
  const index = options.includeArrayIndex && aggregationPath(options.includeArrayIndex, vars)
  // Writing the index over the unwound path keeps its original BSON position.
  const replacesPath = index && parts.every((k, i) => index[i] === k)
  return (row: Doc, result: Doc[], limit = Infinity) => {
    checkTraversal(parts, vars)
    if (index) checkTraversal(index, vars)
    const emit = (source: Doc, row: Doc, i: number | null) => {
      result.push(
        carryMetadata(
          vars,
          source,
          index ? writePath(row, index, i === null ? null : Long.fromNumber(i)) : row,
        ),
      )
    }

    // Only the final component can expand. Intermediate arrays do not fan out.
    const v = parts.reduce<any>((parent, k) => (object(parent) ? own(parent, k) : undefined), row)
    if (Array.isArray(v)) {
      if (!v.length && options.preserveNullAndEmptyArrays)
        emit(row, replacesPath ? row : writePath(row, parts, undefined), null)
      for (let i = 0; i < v.length && result.length < limit; i++)
        emit(row, writePath(row, parts, v[i]), i)
    } else if (v != null || options.preserveNullAndEmptyArrays) emit(row, row, null)
  }
}
