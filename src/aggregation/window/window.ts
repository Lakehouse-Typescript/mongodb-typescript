import { internalDepth } from '../../bson/bson-depth.js'
import { accumulatorBudget } from '../aggregation-memory.js'
import { carryMetadata } from '../../metadata.js'
import {
  reducer,
  leaderOrder,
  series,
  leaders,
  percentiles,
  validateSeries,
  seriesSize,
} from '../reducers.js'
import { Percentiles } from './percentiles.js'
import { arithmetic, double } from '../../expressions/arithmetic.js'
import { Decimal128, Long } from '../../bson/bson.js'
import { dateMillis } from '../../bson/bson-date.js'
import {
  constant,
  constantOperand,
  probabilities,
  expression,
  validateExpression,
} from '../../expressions/expressions.js'
import { frameFactory, unitSize, type Frame } from './frames.js'
import { sortKeys } from '../../indexes/keys.js'
import { cmp } from '../../query/options.js'
import { sortPage } from '../../query/planning/sorter.js'
import { sortBudget, rowSortBytes } from '../../query/planning/sort-budget.js'
import {
  check,
  clone,
  compare,
  field,
  numeric,
  object,
  own,
  pathParts,
  put,
  type Doc,
} from '../../values.js'
import { integral, measures, ordered } from './window-accumulators.js'

const rankings = new Set(['$rank', '$denseRank', '$documentNumber'])
const implicit = new Set(['$shift', '$linearFill', '$locf', '$expMovingAvg'])
const basic = new Set([
  '$sum',
  '$avg',
  '$min',
  '$max',
  '$count',
  '$first',
  '$last',
  '$push',
  '$addToSet',
  '$stdDevPop',
  '$stdDevSamp',
  '$covariancePop',
  '$covarianceSamp',
])
function sortPattern(sort: Doc) {
  check(object(sort), 'Expected a sort object', 14)
  return Object.fromEntries(
    Object.entries(sort).map(([key, dir]) => {
      pathParts(key)
      if (object(dir) && dir.$meta === 'textScore' && Object.keys(dir).length === 1)
        return [key, dir]
      check(
        numeric(dir) && Math.abs(Number(dir)) === 1,
        'Expected ascending or descending sort',
        15975,
      )
      return [key, Number(dir) as 1 | -1]
    }),
  )
}
function distance(x: any, origin: any) {
  return x instanceof Date
    ? new Long(dateMillis(x) - dateMillis(origin))
    : arithmetic('$subtract', x, origin)
}
function linearFill(keys: any[], values: any[]) {
  const result = values.map((v) => v ?? null)
  let previous = -1
  for (let i = 0; i < values.length; i++) {
    const key = keys[i],
      v = values[i]
    check(numeric(key) || key instanceof Date, 'Expected numeric or date sort value', 14)
    check(v == null || numeric(v), 'Expected numeric values for linear fill', 14)
    if (i) {
      check(key instanceof Date === keys[i - 1] instanceof Date, 'Mismatched sort value types', 14)
      check(compare(key, keys[i - 1]) !== 0, 'Repeated sort value in linear fill', 6050106)
    }
    if (v == null) continue
    if (previous !== -1 && i > previous + 1) {
      // Subtract before conversion so adjacent Long and BSONDate values stay
      // distinct. Dividing the value delta first preserves the server's scale.
      const origin = keys[previous]
      const slope = arithmetic(
        '$divide',
        arithmetic('$subtract', v, values[previous]),
        distance(key, origin),
      )
      for (let j = previous + 1; j < i; j++) {
        const delta = arithmetic('$multiply', distance(keys[j], origin), slope)
        result[j] = arithmetic('$add', values[previous], delta)
      }
    }
    previous = i
  }
  return result
}
function derivative(keys: any[], values: any[], frame: Frame, unit?: number) {
  return keys.map((_, i) => {
    const [lo, hi] = frame(i)
    if (lo >= hi) return null
    const a = keys[lo],
      b = keys[hi - 1]
    if (unit)
      check(
        a instanceof Date && b instanceof Date,
        'Expected a date for derivative with unit',
        5624900,
      )
    else {
      check(
        !(a instanceof Date || b instanceof Date),
        'Derivative on dates requires a unit',
        5624901,
      )
      check(numeric(a) && numeric(b), 'Expected numeric derivative sort values', 5624902)
    }
    const x = unit ? +b - +a : arithmetic('$subtract', b, a)
    check(values[lo] != null && values[hi - 1] != null, 'Missing derivative input', 5624903)
    const y = arithmetic('$subtract', values[hi - 1], values[lo])
    if (!Number(x)) return null
    const result = arithmetic('$divide', y, x)
    return unit ? arithmetic('$multiply', result, unit) : result
  })
}

function compile(spec: Doc, sort: Doc, vars: Doc) {
  check(object(spec), 'Expected an output object', 9)
  const functions = Object.keys(spec).filter((k) => k !== 'window')
  const op = functions[0]
  check(functions.length === 1 && op.startsWith('$'), 'Expected one window function', 9)
  const arg = spec[op],
    hasWindow = Object.hasOwn(spec, 'window')
  const fields = Object.keys(sort)
  let input = arg,
    fallback: any = null,
    by = 0,
    alpha = 0,
    limit = 1,
    order: Doc = {},
    fractions: number[] = [],
    unit: number | undefined
  if (rankings.has(op)) {
    check(!hasWindow, 'Rank functions use an implicit window', 5371601)
    check(fields.length === 1, 'Rank requires exactly one sort field', 5371602)
    check(object(arg) && !Object.keys(arg).length, 'Expected empty rank arguments', 5371603)
  } else if (implicit.has(op)) {
    check(!hasWindow, 'Implicit window for ' + op, 9)
    if (op === '$linearFill')
      check(fields.length === 1, 'Linear fill requires one sort field', 605001)
    if (op === '$shift') {
      check(
        fields.length &&
          object(arg) &&
          Object.hasOwn(arg, 'output') &&
          Object.keys(arg).every((k) => ['output', 'default', 'by'].includes(k)),
        'Invalid shift specification',
        9,
      )
      check(
        numeric(arg.by) &&
          Number.isInteger(Number(arg.by)) &&
          Number(arg.by) >= -2147483648 &&
          Number(arg.by) <= 2147483647,
        'Expected integer shift',
        9,
      )
      input = arg.output
      by = Number(arg.by)
      if (Object.hasOwn(arg, 'default')) fallback = constant(arg.default, vars)
    }
    if (op === '$expMovingAvg') {
      check(
        fields.length &&
          object(arg) &&
          Object.hasOwn(arg, 'input') &&
          Object.keys(arg).length === 2,
        'Invalid exponential moving average',
        9,
      )
      input = arg.input
      if (Object.hasOwn(arg, 'N')) {
        check(
          numeric(arg.N) && Number.isSafeInteger(Number(arg.N)) && arg.N > 0,
          'Expected positive N',
          9,
        )
        alpha = 2 / (Number(arg.N) + 1)
      } else {
        check(
          numeric(arg.alpha) && arg.alpha > 0 && arg.alpha < 1,
          'Expected alpha between zero and one',
          9,
        )
        alpha = Number(arg.alpha)
      }
    }
  } else if (series.has(op) || leaders.has(op)) {
    input = validateSeries(op, arg)
    if (op.endsWith('N')) limit = seriesSize(expression(arg.n, {}, vars))
    if (leaders.has(op)) order = sortPattern(arg.sortBy)
  } else if (percentiles.has(op)) {
    fractions = probabilities(op, arg, vars)
    input = arg.input
  } else if (op === '$derivative' || op === '$integral') {
    check(
      fields.length === 1 &&
        object(arg) &&
        Object.hasOwn(arg, 'input') &&
        Object.keys(arg).every((k) => k === 'unit' || k === 'input'),
      'Invalid specification for ' + op,
      9,
    )
    check(op !== '$derivative' || hasWindow, 'Derivative requires a window', 9)
    if (Object.hasOwn(arg, 'unit')) unit = unitSize(arg.unit)
    input = arg.input
  } else {
    check(basic.has(op), 'Unknown window function ' + op, 9)
    if (op === '$count')
      check(object(arg) && !Object.keys(arg).length, 'Expected empty count arguments', 9)
  }
  const bounds = frameFactory(hasWindow ? spec.window : {}, sort, vars)
  return (rows: Doc[], keys: any[], sortValues: any[]) => {
    if (rankings.has(op)) {
      let rank = 1
      return rows.map((_, i) => {
        if (op === '$documentNumber') return i + 1
        if (i && cmp(sortValues[i - 1], sortValues[i], vars) !== 0)
          rank = op === '$rank' ? i + 1 : rank + 1
        return rank
      })
    }
    const frame = bounds(keys)
    if (op === '$count')
      return rows.map((_, i) => {
        const [a, b] = frame(i)
        return b - a
      })
    const values = rows.map((row) => expression(input, row, vars))
    const ends = spec.window?.documents ?? spec.window?.range
    // Growing windows retain the same accumulator as a classic group. A
    // removable frame uses a separate data structure with its own lifetime.
    if (
      (!ends || ends[0] === 'unbounded') &&
      (op === '$push' || series.has(op) || leaders.has(op))
    ) {
      const state =
        op === '$push'
          ? undefined
          : reducer(op, vars, limit, leaders.has(op) ? leaderOrder(order, vars) : undefined)
      const budget = accumulatorBudget(op, vars)
      let index = 0
      for (let i = 0; i < rows.length; i++) {
        const end = frame(i)[1]
        while (index < end) {
          const value = values[index]
          if (state) state.add(value, rows[index])
          else if (value !== undefined) budget(value)
          index++
        }
      }
    }
    switch (op) {
      case '$shift':
        return values.map((_, i) =>
          i + by < 0 || i + by >= rows.length || values[i + by] === undefined
            ? fallback
            : values[i + by],
        )
      case '$locf': {
        let last: any = null
        return values.map((v) => (last = v ?? last))
      }
      case '$linearFill':
        return linearFill(keys, values)
      case '$expMovingAvg': {
        let current: any = null
        const weight = Object.hasOwn(arg, 'N')
          ? arithmetic('$divide', Decimal128.fromString('2'), Number(arg.N) + 1)
          : arg.alpha instanceof Decimal128
            ? arg.alpha
            : Decimal128.fromString(alpha.toPrecision(15))
        const remaining = arithmetic('$subtract', 1, weight)
        return values.map((v) => {
          if (numeric(v)) {
            if (current === null) current = v instanceof Decimal128 ? v : double(Number(v))
            else if (v instanceof Decimal128 || current instanceof Decimal128)
              current = arithmetic(
                '$add',
                arithmetic('$multiply', v, weight),
                arithmetic('$multiply', current, remaining),
              )
            else current = double(Number(v) * alpha + Number(current) * (1 - alpha))
          }
          return current
        })
      }
      case '$integral':
        return integral(keys, values, frame, unit)
      case '$derivative':
        return derivative(keys, values, frame, unit)
      case '$first':
      case '$last':
        return rows.map((_, i) => {
          const [a, b] = frame(i)
          return a === b ? null : (values[op === '$first' ? a : b - 1] ?? null)
        })
      case '$firstN':
      case '$lastN':
      case '$push': {
        // Share immutable intermediate arrays when adjacent rows have identical bounds.
        // The cursor clones each returned document at the public API boundary.
        let start = -1,
          end = -1,
          items: any[] = []
        return rows.map((_, i) => {
          let [a, b] = frame(i)
          if (op === '$firstN') b = Math.min(b, a + limit)
          if (op === '$lastN') a = Math.max(a, b - limit)
          if (a !== start || b !== end) {
            start = a
            end = b
            items = []
            for (let j = a; j < b; j++) {
              const value = values[j]
              if (value !== undefined || op !== '$push') items.push(value ?? null)
            }
          }
          return items
        })
      }
    }
    if (percentiles.has(op) && (!ends || ends[0] === 'unbounded')) {
      let digest = new Percentiles()
      let next = 0,
        previous = -1,
        last: any
      return rows.map((_, i) => {
        const end = frame(i)[1]
        if (end === previous) return last
        // Month-end clamping can move an upper time boundary backward.
        if (end < next) {
          digest = new Percentiles()
          next = 0
        }
        while (next < end) digest.add(values[next++])
        previous = end
        return (last = digest.result(op, fractions))
      })
    }
    if (op === '$addToSet' || leaders.has(op) || series.has(op) || percentiles.has(op))
      return ordered(
        op,
        rows,
        values,
        frame,
        vars,
        limit,
        order,
        fractions,
        !ends || ends[0] === 'unbounded',
      )
    return measures(op, values, frame, vars, !!ends && ends[0] !== 'unbounded')
  }
}

function assign(doc: Doc, parts: string[], value: any, index = 0) {
  const key = parts[index]
  if (index === parts.length - 1) {
    if (value === undefined) delete doc[key]
    else put(doc, key, value)
    return
  }
  const current = own(doc, key)
  if (Array.isArray(current)) {
    for (let i = 0; i < current.length; i++) {
      if (!object(current[i])) current[i] = {}
      assign(current[i], parts, value, index + 1)
    }
  } else {
    if (!object(current)) put(doc, key, {})
    assign(doc[key], parts, value, index + 1)
  }
}
// A field partition can use a compound index directly. Computed partitions
// need their expression evaluated before ordering.
export function windowSort(spec: Doc) {
  if (!object(spec)) return
  const part =
    typeof spec.partitionBy === 'string'
      ? spec.partitionBy.replace(/^\$\$(ROOT|CURRENT)\./, '$')
      : spec.partitionBy
  const sort = spec.sortBy ?? {}
  if (!object(sort) || Object.values(sort).some((v) => v !== 1 && v !== -1)) return
  if (!constantOperand(part)) {
    if (
      typeof part !== 'string' ||
      !part.startsWith('$') ||
      part.startsWith('$$') ||
      part.length < 2
    )
      return
    const key = part.slice(1)
    const combined = { [key]: 1, ...sort }
    combined[key] = 1
    return combined
  }
  if (Object.keys(sort).length) return sort
}

export function setWindowFields(rows: Doc[], spec: Doc, vars: Doc, presorted = false): Doc[] {
  check(object(spec), 'Expected a window stage object', 9)
  check(
    spec.partitionBy !== '$$ROOT' && spec.partitionBy !== '$$CURRENT',
    'FieldPath::tail() called on single element path',
    16409,
  )
  check(
    Object.keys(spec).every((k) => ['partitionBy', 'sortBy', 'output'].includes(k)),
    'Unknown window stage option',
    40415,
  )
  check(Object.hasOwn(spec, 'output'), 'Expected window output', 40414)
  check(object(spec.output), 'Expected output object', 14)
  const sort = Object.hasOwn(spec, 'sortBy') ? sortPattern(spec.sortBy) : {}
  if (typeof spec.partitionBy === 'string') validateExpression(spec.partitionBy, vars)
  // Window sort keys are also read as expressions from the current document.
  for (const key of Object.keys(sort))
    check(pathParts(key).length < internalDepth(vars), 'FieldPath is too long', 15)
  const compare = (a: any, b: any) => cmp(a, b, vars)
  const sortField = Object.keys(sort)[0]
  const sorter = sortField ? sortKeys(sort, compare, vars) : undefined
  const paths = Object.keys(spec.output)
  const outputs = paths.map((path) => {
    const parts = pathParts(path)
    check(parts.length <= internalDepth(vars), 'FieldPath is too long', 15)
    check(
      parts.every((k) => !k.startsWith('$')),
      'Invalid output field',
      16410,
    )
    check(!paths.some((p) => path.startsWith(p + '.')), 'Conflicting window output fields', 6307900)
    return { parts, run: compile(spec.output[path], sort, vars) }
  })
  // Partition and sort keys participate in one global ordering. Sorting
  // each partition separately changes document numbers when keys tie.
  function* inputs() {
    for (const row of rows) {
      const partition = expression(spec.partitionBy, row, vars) ?? null
      check(!Array.isArray(partition), 'Partition key cannot be an array', 14)
      yield { row, partition, tuple: sorter?.key(row) }
    }
  }
  type Entry = { row: Doc; partition: any; tuple?: any[] }
  const partitioned = !constantOperand(spec.partitionBy)
  const ordered =
    !presorted && (sorter || partitioned)
      ? sortPage(
          [inputs()],
          (a, b) =>
            compare(a.partition, b.partition) || (sorter ? sorter.order(a.tuple!, b.tuple!) : 0),
          Infinity,
          sortBudget<Entry>(
            vars,
            ({ row, partition, tuple = [] }) =>
              rowSortBytes(row, partitioned ? [partition, ...tuple] : tuple),
            undefined,
            {
              retain: ({ row, partition }) => ({ row, partition }),
              restore: (value) => {
                const { row, partition } = value as Entry
                return { row, partition, tuple: sorter?.key(row) }
              },
            },
          ),
        )
      : Array.from(inputs())
  const result: Doc[] = []
  for (let i = 0; i < ordered.length;) {
    const start = i++
    while (i < ordered.length && !compare(ordered[start].partition, ordered[i].partition)) i++
    const group = ordered.slice(start, i).map((entry) => entry.row)
    const values = group.map((_, j) => ordered[start + j].tuple?.[0])
    const keys = group.map((row, j) =>
      object(sort[sortField]) ? values[j] : sortField ? field(row, sortField) : undefined,
    )
    // Sibling outputs read the same input, even when a field is overwritten.
    const docs = group.map((row) => carryMetadata(vars, row, clone(row)))
    for (const { parts, run } of outputs) {
      const output = run(group, keys, values)
      for (let i = 0; i < docs.length; i++) assign(docs[i], parts, output[i])
    }
    for (const doc of docs) result.push(doc)
  }
  return result
}

export function fill(rows: Doc[], spec: Doc, vars: Doc) {
  check(object(spec), 'Expected a fill stage object', 9)
  check(
    Object.keys(spec).every((k) =>
      ['sortBy', 'partitionBy', 'partitionByFields', 'output'].includes(k),
    ),
    'Unknown fill option',
    40415,
  )
  check(Object.hasOwn(spec, 'output'), 'Missing fill output', 40414)
  check(object(spec.output), 'Expected fill output object', 14)
  check(Object.keys(spec.output).length, 'Expected at least one field to fill', 6050203)
  if (Object.hasOwn(spec, 'sortBy')) check(object(spec.sortBy), 'Expected sort object', 14)
  let partitionBy = spec.partitionBy
  if (Object.hasOwn(spec, 'partitionByFields')) {
    check(!Object.hasOwn(spec, 'partitionBy'), 'Conflicting fill partition options', 6050204)
    const fields = spec.partitionByFields
    check(
      Array.isArray(fields) && fields.every((k) => typeof k === 'string'),
      'Expected partition field names',
      14,
    )
    // A compound partition keeps null and absent components distinct.
    partitionBy = Object.fromEntries(
      fields.map((key, i) => {
        check(key.length, 'Empty partition path', 40352)
        check(
          pathParts(key).every((k) => !k.startsWith('$')),
          'Invalid partition path',
          16410,
        )
        return ['key' + i, '$' + key]
      }),
    )
  }
  const methods: Doc = {}
  const values: { parts: string[]; path: string; fallback: any }[] = []
  for (const [path, option] of Object.entries(spec.output)) {
    check(object(option), 'Expected a fill specification', 6050200)
    check(
      Object.keys(option).every((k) => k === 'method' || k === 'value'),
      'Unknown fill field',
      40415,
    )
    check(Object.keys(option).length <= 1, 'Choose one fill rule per field', 6050201)
    const parts = pathParts(path)
    check(parts.length < internalDepth(vars), 'FieldPath is too long', 15)
    check(
      parts.every((k) => !k.startsWith('$')),
      'Invalid fill field',
      16410,
    )
    if (Object.hasOwn(option, 'method')) {
      const method = option.method
      check(typeof method === 'string', 'Expected a fill method', 14)
      check(method === 'linear' || method === 'locf', 'Unknown fill method', 6050202)
      put(methods, path, { [method === 'linear' ? '$linearFill' : '$locf']: '$' + path })
    } else if (Object.hasOwn(option, 'value')) {
      check(
        !values.some((v) => path.startsWith(v.path + '.') || v.path.startsWith(path + '.')),
        'Conflicting fill paths',
        31249,
      )
      values.push({ parts, path, fallback: option.value })
    }
  }
  // The value stage sees the filled observations. Other value rules run in parallel.
  if (Object.keys(methods).length)
    rows = setWindowFields(rows, { partitionBy, sortBy: spec.sortBy ?? {}, output: methods }, vars)
  if (!values.length) return rows
  return rows.map((row) => {
    const out = carryMetadata(vars, row, clone(row))
    for (const { parts, path, fallback } of values) {
      const v = field(row, path)
      if (v == null) assign(out, parts, expression(fallback, row, vars))
    }
    return out
  })
}
