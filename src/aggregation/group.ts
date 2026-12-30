import { slotGroups } from './aggregation-memory.js'
import { expression, probabilities, validateExpression } from '../expressions/expressions.js'
import { cmp } from '../query/options.js'
import {
  basic,
  leaders,
  series,
  percentiles,
  leaderOrder,
  reducer,
  seriesSize,
  validateSeries,
} from './reducers.js'
import { TreeMap } from '../storage/tree.js'
import { check, numeric, object, put, type Doc } from '../values.js'

export function dependsOnRow(value: any): boolean {
  if (typeof value === 'string')
    return (
      value.startsWith('$') && (!value.startsWith('$$') || /^\$\$(ROOT|CURRENT)(\.|$)/.test(value))
    )
  if (Array.isArray(value)) return value.some(dependsOnRow)
  if (!object(value) || Object.hasOwn(value, '$literal') || Object.hasOwn(value, '$const'))
    return false
  return Object.hasOwn(value, '$rand') || Object.values(value).some(dependsOnRow)
}
const orderedInputs = new Set(['$first', '$last', '$firstN', '$lastN', '$push'])
export function outputs(spec: Doc, vars: Doc, auto = false, slots = false, stored = false) {
  // Parse once, including for collections with no matching documents.
  const columns = Object.entries(spec).map(([name, expr]) => {
    check(
      object(expr) && Object.keys(expr)[0]?.startsWith('$'),
      'Expected accumulator object',
      40234,
    )
    check(!name.includes('.'), 'Invalid accumulator name', 40235)
    check(!name.startsWith('$'), 'Accumulator name starts with $', 40236)
    check(Object.keys(expr).length === 1, 'Expected one accumulator per field', 40238)
    const [op, arg] = Object.entries(expr)[0]
    check(!Array.isArray(arg), 'Expected unary accumulator ' + op, 40237)
    let input = arg,
      order,
      fractions: number[] = []
    let limit = (_: any) => 1
    if (leaders.has(op) || series.has(op)) {
      input = validateSeries(op, arg)
      if (leaders.has(op)) order = leaderOrder(arg.sortBy, vars)
      if (op.endsWith('N')) {
        const dynamic = dependsOnRow(arg.n)
        check(!auto || !dynamic, 'Expected constant n in $bucketAuto', 4544714)
        const size = (id: any) =>
          seriesSize(
            expression(arg.n, object(id) ? id : {}, vars),
            auto ? undefined : dynamic ? 7548607 : 7548606,
          )
        if (dynamic || auto) limit = size
        else {
          const n = size(null)
          limit = () => n
        }
      }
    } else if (percentiles.has(op)) {
      fractions = probabilities(op, arg, vars)
      input = arg.input
    } else {
      check(basic.has(op), 'Unknown group operator ' + op, 15952)
      if (op === '$count') {
        check(object(arg) && !Object.keys(arg).length, 'Expected empty $count object', 14)
        input = null
      }
    }
    validateExpression(input, vars)
    return { name, op, input, limit, order, fractions, original: auto && orderedInputs.has(op) }
  })
  const original = columns.some((c) => c.original)
  return (id: any) => {
    const states = columns.map((c) =>
      reducer(
        c.op,
        vars,
        c.limit(id),
        c.order,
        c.fractions,
        auto ? 8745900 : 5911200,
        slots,
        stored && typeof c.input === 'string' && c.input.startsWith('$'),
      ),
    )
    return {
      original,
      add(row: Doc, inputOrder = false, position?: number) {
        for (let i = 0; i < columns.length; i++) {
          const c = columns[i]
          if (c.original === inputOrder)
            states[i].add(expression(c.input, row, vars), row, position)
        }
      },
      result() {
        const out: Doc = { _id: id }
        for (let i = 0; i < columns.length; i++) put(out, columns[i].name, states[i].result())
        return out
      },
    }
  }
}
export function collect(
  rows: Doc[],
  vars: Doc,
  key: (row: Doc) => any,
  init: ReturnType<typeof outputs>,
  sorted = false,
) {
  const lookup = new TreeMap<any, ReturnType<typeof init>>((a, b) => cmp(a, b, vars))
  const groups: ReturnType<typeof init>[] = []
  for (const row of rows) {
    const id = key(row)
    let group = lookup.get(id)
    if (!group) {
      group = init(id)
      lookup.set(id, group)
      if (!sorted) groups.push(group)
    }
    group.add(row)
  }
  return sorted ? Array.from(lookup, ([, g]) => g.result()) : groups.map((g) => g.result())
}
export function group(rows: Doc[], spec: Doc, vars: Doc) {
  check(object(spec), 'Group fields must be an object', 15947)
  const { _id, ...rest } = spec
  const stored = Reflect.get(vars, slotGroups)?.get(spec)
  const init = outputs(rest, vars, false, stored !== undefined, stored)
  check(Object.hasOwn(spec, '_id'), 'Group requires _id', 15955)
  validateExpression(_id, vars)
  const names = object(_id) ? Object.keys(_id) : []
  const compound = names.length > 0 && !names[0].startsWith('$')
  if (compound)
    for (const v of Object.values(_id))
      check(!numeric(v) && typeof v !== 'boolean', 'Group key requires expressions', 17390)
  return collect(
    rows,
    vars,
    (row) => {
      const key = expression(_id, row, vars) ?? null
      // With a single component the group key itself becomes null when missing.
      if (compound && names.length === 1 && !Object.hasOwn(key, names[0]))
        return { [names[0]]: null }
      return key
    },
    init,
  )
}
