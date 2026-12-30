import { diskUse, memoryLimits, classicBytes } from '../../aggregation/aggregation-memory.js'
import { calculateObjectSize } from '../../bson/bson.js'
import type { RunCodec } from './sort-runs.js'
import type { Doc } from '../../values.js'

export interface SortTarget {
  sortStats?: SortStats
}
const explainSort = Symbol('sort explain')
export function setupSort(vars: Doc, explain: boolean, plannerOnly: boolean) {
  if (explain || plannerOnly) Reflect.set(vars, explainSort, plannerOnly ? 'plan' : 'stats')
}
export interface SortStats {
  type: 'simple' | 'default'
  memLimit: number
  totalDataSizeSorted: number
  usedDisk: boolean
  spills: number
  spilledDataStorageSize: number
  failed?: boolean
}
export interface SortBudget<T> {
  stats: SortStats
  allowDiskUse: boolean
  plannerOnly: boolean
  captureFailure: boolean
  measure(value: T): number
  codec?: RunCodec<T>
}
export function sortBudget<T>(
  vars: Doc,
  measure: (value: T) => number,
  plan?: SortTarget,
  codec?: RunCodec<T>,
  type: SortStats['type'] = 'simple',
): SortBudget<T> {
  const stats: SortStats = {
    type,
    memLimit: memoryLimits(vars).sortBytes,
    totalDataSizeSorted: 0,
    usedDisk: false,
    spills: 0,
    spilledDataStorageSize: 0,
  }
  if (plan) plan.sortStats = stats
  const mode = Reflect.get(vars, explainSort)
  return {
    plannerOnly: mode === 'plan',
    stats,
    measure,
    codec,
    allowDiskUse: Reflect.get(vars, diskUse) !== false,
    captureFailure: !!plan && 'stage' in plan && mode === 'stats',
  }
}
export function sortMessage(limit: number) {
  return (
    'Sort exceeded memory limit of ' + limit + ' bytes, but did not opt in to external sorting.'
  )
}
function keyBytes(key: any[]) {
  return classicBytes(key.length === 1 ? key[0] : key)
}
export function rowSortBytes(row: Doc, key: any[], recordId = false) {
  return calculateObjectSize(row) + (recordId ? 144 : 16) + keyBytes(key)
}
export function indexSortBytes(tuple: any[], columns: number[]) {
  // Index BSON uses empty field names for every component.
  let size = 5 + 32
  for (const value of tuple) size += calculateObjectSize({ '': value }) - 5
  return size + keyBytes(columns.map((i) => tuple[i]))
}
