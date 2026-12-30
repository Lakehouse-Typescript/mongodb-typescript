import { queryInteger } from '../expressions/numeric-predicates.js'
import { cmp } from '../query/options.js'
import { pullPredicate } from '../query/query.js'
import { arrayComparator } from '../expressions/sort-array.js'
import { sortValues } from '../query/planning/sorter.js'
import { TreeMap } from '../storage/tree.js'
import { check, fail, object, type Doc } from '../values.js'

export type ArrayModifier = (old: any[] | undefined) => any[] | undefined

// Parse in the signed 64-bit domain first. A position or slice outside
// an array's length clamps to an endpoint, including the Long extremes.
function integer(value: any, name: string) {
  const n = queryInteger(value)
  check(n !== undefined, name + ' requires an integer', name === '$pop' ? 9 : 2)
  return Number(n)
}

function push(arg: any, vars: Doc): ArrayModifier {
  if (!object(arg) || !Object.hasOwn(arg, '$each')) return (old = []) => old.concat([arg])
  const items = arg.$each
  check(Array.isArray(items), 'The argument to $each in $push must be an array')
  let position: number | undefined,
    slice: number | undefined,
    compare: ReturnType<typeof arrayComparator> | undefined
  for (const [name, value] of Object.entries(arg)) {
    if (name === '$each') continue
    if (name === '$position') position = integer(value, name)
    else if (name === '$slice') slice = integer(value, name)
    else if (name === '$sort') compare = arrayComparator(value, vars, true)
    else fail(2, 'Unrecognized clause in $push: ' + name)
  }
  return (old = []) => {
    const at = position ?? old.length
    // Concatenation keeps a large $each batch off the JS argument stack.
    const next =
      at >= old.length ? old.concat(items) : old.slice(0, at).concat(items, old.slice(at))
    if (compare) sortValues(next, compare)
    if (slice === undefined) return next
    return slice < 0 ? next.slice(slice) : next.slice(0, slice)
  }
}

// Retain the first representation of each input value. The same lookup is
// reused across all documents and selected arrays in the statement.
function membership(items: any[], vars: Doc) {
  const compare = (a: any, b: any) => cmp(a, b, vars)
  const unique: any[] = []
  const index = items.length > 16 ? new TreeMap<any, number>(compare) : undefined
  const find = (value: any) =>
    index ? (index.get(value) ?? -1) : unique.findIndex((item) => compare(item, value) === 0)
  for (const value of items)
    if (find(value) === -1) {
      index?.set(value, unique.length)
      unique.push(value)
    }
  return { unique, find }
}

function addToSet(arg: any, vars: Doc): ArrayModifier {
  // Only a leading $each introduces a modifier here. A later $each belongs
  // to a literal document, unlike the clauses accepted by $push.
  const each = object(arg) && Object.keys(arg)[0] === '$each'
  const items = each ? arg.$each : [arg]
  check(Array.isArray(items), 'The argument to $each in $addToSet must be an array', 14)
  check(!each || Object.keys(arg).length === 1, 'Found unexpected fields after $each in $addToSet')
  const { unique, find } = membership(items, vars)
  return (old = []) => {
    if (!old.length) return unique
    const present = new Set<number>()
    for (const value of old) {
      const i = find(value)
      if (i >= 0) present.add(i)
      if (present.size === unique.length) return old
    }
    return old.concat(unique.filter((_, i) => !present.has(i)))
  }
}

export function arrayModifier(op: string, arg: any, vars: Doc): ArrayModifier | undefined {
  switch (op) {
    case '$push':
      return push(arg, vars)
    case '$addToSet':
      return addToSet(arg, vars)
    case '$pop': {
      const n = integer(arg, op)
      check(n === 1 || n === -1, '$pop expects 1 or -1', 9)
      return (old) => (n === 1 ? old?.slice(0, -1) : old?.slice(1))
    }
    case '$pull': {
      const match = pullPredicate(arg, vars)
      return (old) => old?.filter((item) => !match(item))
    }
    case '$pullAll': {
      check(Array.isArray(arg), '$pullAll requires an array argument')
      const { find } = membership(arg, vars)
      return (old) => old?.filter((item) => find(item) < 0)
    }
  }
}
