import { internalDepth } from '../bson/bson-depth.js'
import { sortedEntries } from '../query/planning/sorter.js'
import { rowSortBytes, sortBudget, type SortTarget } from '../query/planning/sort-budget.js'
import { readMetadata } from '../metadata.js'
import {
  arrayIndex,
  check,
  compare,
  object,
  own,
  pathParts,
  type Doc,
  type Sort,
  type IndexKey,
} from '../values.js'

export interface KeyPattern {
  hashed?: number
  wildcard?: number
  routes?: string[]
  wide?: boolean
  requiresDocument?: boolean
  paths: string[]
  parts: string[][]
  directions: number[]
  compareValues: typeof compare
}
export function pattern(fields: IndexKey, compareValues = compare, literal?: string): KeyPattern {
  const paths = Object.keys(fields)
  const hashed = paths.findIndex((k) => fields[k] === 'hashed')
  return {
    paths,
    parts: paths.map((k) => (k === literal ? [k] : pathParts(k))),
    ...(hashed >= 0 && { hashed }),
    directions: Object.values(fields).map((d) => (typeof d === 'string' ? 1 : d)),
    compareValues,
  }
}
export function tupleOrder(
  { directions, compareValues, wildcard }: KeyPattern,
  comparator = compareValues,
) {
  return (a: any[], b: any[]) => {
    for (let i = 0; i < directions.length; i++) {
      const c = (i === wildcard ? compare : comparator)(a[i], b[i])
      if (c) return c * directions[i]
    }
    return 0
  }
}

// Missing paths become null, whereas an indexed empty array has its own BSON sort position.
const missing = Symbol('missing')
interface Cell {
  value: any
  offset: number
  done: boolean
}
export function expandKeys(
  row: Doc,
  { parts, hashed }: KeyPattern,
  sparse: boolean,
  emit: (tuple: any[]) => void,
  multikey?: (column: number, path: string) => void,
) {
  function walk(cells: Cell[]) {
    let array: any[] | undefined
    const expanding: number[] = []
    let perElement = false
    for (let i = 0; i < cells.length; i++) {
      const cell = cells[i]
      if (cell.done) continue
      const path = parts[i]
      while (cell.offset < path.length && object(cell.value)) {
        cell.value = own(cell.value, path[cell.offset++])
      }
      if (!Array.isArray(cell.value)) {
        if (cell.offset !== path.length || cell.value === undefined) cell.value = missing
        cell.done = true
        continue
      }
      check(
        hashed === undefined,
        'Hashed indexes cannot index an array at ' + path.slice(0, cell.offset).join('.'),
        16766,
      )
      // Expand every column rooted in this array together, preserving sibling pairs.
      check(!array || array === cell.value, 'Cannot index parallel arrays', 171)
      array = cell.value as any[]
      const component = path[cell.offset]
      if (component !== undefined && arrayIndex(component) && Object.hasOwn(array, component)) {
        check(
          !array.some((v) => object(v) && Object.hasOwn(v, component)),
          'Ambiguous numeric field name in array',
          16746,
        )
        cell.value = array[Number(component)]
        cell.offset++
        if (cell.offset === path.length) {
          cell.done = true
          if (Array.isArray(cell.value) && !cell.value.length) cell.value = undefined
        }
      } else {
        perElement = true
        expanding.push(i)
        multikey?.(i, path.slice(0, cell.offset).join('.'))
      }
    }
    if (!array) {
      if (!sparse || cells.some((cell) => cell.value !== missing))
        emit(cells.map((cell) => (cell.value === missing ? null : cell.value)))
      return
    }
    // A numeric position selects one value regardless of how many siblings the array has.
    if (!perElement) return walk(cells)
    for (let j = 0; j < Math.max(1, array.length); j++) {
      const branch = cells.map((cell) => (cell.done ? cell : { ...cell }))
      for (const i of expanding) {
        const cell = branch[i]
        cell.value = array[j]
        if (cell.offset === parts[i].length) cell.done = true
        else if (!object(cell.value)) {
          cell.value = missing
          cell.done = true
        }
      }
      walk(branch)
    }
  }
  walk(parts.map(() => ({ value: row, offset: 0, done: false })))
}

export function sortKeys(
  sort: Sort,
  comparator = compare,
  vars: Doc = {},
): { key: (row: Doc) => any[]; order: (a: any[], b: any[]) => number } {
  const parts = Object.entries(sort)
  for (const [path] of parts)
    check(path.split('.').length <= internalDepth(vars), 'FieldPath is too long', 15)
  const scores = parts.some(([, v]) => object(v))
  if (scores) {
    const directions = parts.map(([, value]) => (object(value) ? -1 : value))
    const plain = parts.filter(([, value]) => !object(value))
    const normal = plain.length ? sortKeys(Object.fromEntries(plain), comparator, vars) : undefined
    let at = 0
    const readers = parts.map(([, v]) => {
      if (!object(v)) return at++
      check(
        (v.$meta === 'textScore' || v.$meta === 'randVal') && Object.keys(v).length === 1,
        'Invalid metadata sort',
        31138,
      )
      return readMetadata(vars, v.$meta)
    })
    const key = (row: Doc) => {
      const values = normal?.key(row)
      return readers.map((reader) => (typeof reader === 'number' ? values![reader] : reader(row)))
    }
    const order = (a: any[], b: any[]) => {
      for (let i = 0; i < a.length; i++) {
        const c = comparator(a[i], b[i])
        if (c) return c * Number(directions[i])
      }
      return 0
    }
    return { key, order }
  }
  const fields = pattern(sort as IndexKey)
  check(
    fields.hashed === undefined &&
      fields.paths.length > 0 &&
      fields.directions.every((dir) => dir === 1 || dir === -1),
    'Invalid sort order',
  )
  const order = tupleOrder(fields, comparator)
  function key(doc: Doc) {
    let best: any[] | undefined
    expandKeys(doc, fields, false, (tuple) => {
      if (!best || order(tuple, best) < 0) best = tuple
    })
    return best!
  }
  return { key, order }
}
export function sortRows<T extends Doc>(
  docs: Iterable<T>,
  { key, order }: ReturnType<typeof sortKeys>,
  limit: number,
  vars: Doc,
  plan?: SortTarget,
  recordId = false,
) {
  let input = 0
  const candidate = (row: T) => ({ row, key: key(row) })
  function* candidates() {
    for (const row of docs) {
      input++
      yield candidate(row)
    }
  }
  const budget = sortBudget<ReturnType<typeof candidate>>(
    vars,
    (entry) => rowSortBytes(entry.row, entry.key, recordId),
    plan,
    {
      retain: (entry) => entry.row,
      restore: (row) => candidate(row as T),
    },
    recordId ? 'default' : 'simple',
  )
  const rows: T[] = []
  for (const entry of sortedEntries([candidates()], (a, b) => order(a.key, b.key), limit, budget))
    rows.push(entry.row)
  return { rows, input }
}

export function sorted<T extends Doc>(
  docs: T[],
  sort: Sort,
  comparator = compare,
  vars: Doc = {},
  limit = Infinity,
  plan?: SortTarget,
  recordId = false,
): T[] {
  return sortRows(docs, sortKeys(sort, comparator, vars), limit, vars, plan, recordId).rows
}
