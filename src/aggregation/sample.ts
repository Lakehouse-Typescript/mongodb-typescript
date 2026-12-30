import { Decimal128, Long } from '../bson/bson.js'
import { decimalInteger } from '../expressions/convert-numeric.js'
import type { Plan, Table } from '../indexes/indexes.js'
import { carryMetadata, randomMetadata } from '../metadata.js'
import { check, numeric, object, type Doc } from '../values.js'

export function sampleSize(spec: unknown) {
  check(object(spec), 'Expected $sample options', 28745)
  for (const k of Object.keys(spec)) check(k === 'size', 'Unknown $sample option', 28748)
  check(Object.hasOwn(spec, 'size'), 'Expected $sample size', 28749)
  const value = spec.size
  check(numeric(value), 'Expected numeric sample size', 28746)
  const n = Number(value)
  const size =
    value instanceof Long
      ? value.toBigInt()
      : typeof value === 'bigint'
        ? value
        : value instanceof Decimal128 && Number.isFinite(n)
          ? decimalInteger(value, 'nearest', 28746)
          : n === Infinity
            ? Long.MAX_VALUE.toBigInt()
            : n === -Infinity
              ? -1n
              : BigInt(Math.trunc(n) || 0)
  check(size >= 0n, 'Negative sample size', 28747)
  return size >= Long.MAX_VALUE.toBigInt() ? Long.MAX_VALUE : Long.fromBigInt(size)
}

const movable = new Set([
  '$set',
  '$addFields',
  '$project',
  '$unset',
  '$replaceRoot',
  '$replaceWith',
])
export function orderSamples(stages: Doc[]) {
  if (!stages.some((s) => object(s) && Object.hasOwn(s, '$sample'))) return stages
  const result: Doc[] = []
  for (const step of stages) {
    let at = result.length
    if (object(step) && Object.keys(step).length === 1) {
      if (step.$skip === 0 || (object(step.$match) && !Object.keys(step.$match).length)) continue
      if (Object.hasOwn(step, '$sample')) {
        sampleSize(step.$sample)
        while (
          at &&
          object(result[at - 1]) &&
          Object.keys(result[at - 1]).length === 1 &&
          movable.has(Object.keys(result[at - 1])[0])
        )
          at--
      }
    }
    result.splice(at, 0, step)
  }
  return result
}

export function requestsRandom(value: any): boolean {
  if (Array.isArray(value)) return value.some(requestsRandom)
  if (!object(value) || Object.hasOwn(value, '$literal') || Object.hasOwn(value, '$const'))
    return false
  if (value.$meta === 'randVal') return true
  if (value.$lookup) return requestsRandom(value.$lookup.let)
  if (value.$unionWith) return false
  return Object.values(value).some(requestsRandom)
}

// Assigning independent uniform scores and retaining the largest produces a
// uniform permutation. Draw only its requested prefix, then generate its
// descending order statistics conditionally on the previous maximum.
export function sampleRows(rows: Doc[], spec: unknown, vars: Doc, tail: Doc[], limit: number) {
  const n = Math.min(Number(sampleSize(spec)), rows.length, limit)
  const scores = requestsRandom(tail) ? new WeakMap<Doc, number>() : undefined
  let high = 1
  for (let i = 0; i < n; i++) {
    const remaining = rows.length - i
    const j = i + Math.floor(Math.random() * remaining)
    ;[rows[i], rows[j]] = [rows[j], rows[i]]
    if (scores) {
      high *= Math.pow(Math.random(), 1 / remaining)
      const row = rows[i]
      if (scores.has(row)) rows[i] = carryMetadata(vars, row, { ...row })
      scores.set(rows[i], high)
    }
  }
  if (scores) Reflect.set(vars, randomMetadata, scores)
  return rows.slice(0, n)
}

// The random cursor reads by rank from the immutable record tree. A sparse
// Fisher-Yates permutation tracks only positions touched by this sample.
export function randomInput(
  table: Table | undefined,
  steps: Doc[],
  limit: number,
  plannerOnly: boolean,
) {
  if (!table || table.series || table.docs.size <= 100) return
  const size = sampleSize(steps[0].$sample)
  const total = table.docs.size
  if (Number(size) > total / 20) return
  check(!requestsRandom(steps.slice(1)), 'Random cursor cannot provide randVal metadata', 40218)
  const count = plannerOnly ? 0 : Math.min(Number(size), limit)
  const swaps = new Map<number, number>()
  const rows: Doc[] = []
  let batch = 32,
    advanced = 0
  while (advanced < count) {
    const end = Math.min(total, advanced + batch)
    for (; advanced < end; advanced++) {
      const j = advanced + Math.floor(Math.random() * (total - advanced))
      const rank = swaps.get(j) ?? j
      swaps.set(j, swaps.get(advanced) ?? advanced)
      swaps.delete(advanced)
      const row = table.docs.at(rank)!
      if (advanced < count) rows.push(row)
    }
    batch *= 2
  }
  const plan: Plan = {
    stage: 'MULTI_ITERATOR',
    totalDocsExamined: 0,
    totalKeysExamined: 0,
    nReturned: advanced,
    sample: { size, randomCursor: true },
  }
  return { plan, rows }
}
