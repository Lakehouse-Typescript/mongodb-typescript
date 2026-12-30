import { sortValues } from '../query/planning/sorter.js'
import { cmp } from '../query/options.js'
import { arrayIndex, check, numeric, object, own, type Doc } from '../values.js'

function sortValue(item: any, parts: string[]) {
  // Only a document contributes named sort keys. Once inside a document,
  // a numeric path component can select an element of a nested array.
  if (!object(item)) return null
  for (const name of parts) {
    if (!object(item) && !(Array.isArray(item) && arrayIndex(name))) return null
    item = own(item, name)
  }
  return item ?? null
}

export function sortArray(arg: Doc, ev: (arg: any) => any, vars: Doc) {
  check(object(arg), 'Expected $sortArray object', 2942500)
  check(
    Object.keys(arg).every((k) => k === 'input' || k === 'sortBy'),
    'Unknown $sortArray argument',
    2942501,
  )
  check(Object.hasOwn(arg, 'input'), 'Missing input', 2942502)
  check(Object.hasOwn(arg, 'sortBy'), 'Missing sortBy', 2942503)
  const compare = arrayComparator(arg.sortBy, vars)
  const input = ev(arg.input)
  if (input == null) return null
  check(Array.isArray(input), 'Expected array input', 2942504)
  return sortValues(input.slice(), compare)
}

export function arrayComparator(order: any, vars: Doc, update = false) {
  let compare: (a: any, b: any) => number
  if (numeric(order)) {
    check(Math.abs(Number(order)) === 1, 'Expected sort direction 1 or -1', update ? 2 : 2942506)
    compare = (a, b) => cmp(a, b, vars) * Number(order)
  } else {
    check(object(order), 'Expected sort pattern or direction', update ? 2 : 2942507)
    const fields = Object.entries(order).map(([name, v]) => {
      const parts = name.split('.')
      check(
        parts.every(Boolean) && numeric(v) && Math.abs(Number(v)) === 1,
        'Invalid sort field',
        update ? 2 : 2942505,
      )
      return { parts, direction: Number(v) }
    })
    check(fields.length, 'Empty sort pattern', update ? 2 : 2942505)
    // Each array-valued field is compared as a whole, unlike a pipeline $sort.
    compare = (a, b) => {
      for (const { parts, direction } of fields) {
        const c = cmp(sortValue(a, parts), sortValue(b, parts), vars)
        if (c) return c * direction
      }
      return 0
    }
  }
  return compare
}
