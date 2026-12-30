import { Binary, Long } from '../bson/bson.js'
import { constantOperand } from './expressions.js'
import { nonnegativeIndex, queryInteger } from './numeric-predicates.js'
import { check, numeric, object, type } from '../values.js'

function bytes(v: Binary | Uint8Array) {
  if (v instanceof Uint8Array) return v
  if (v.sub_type !== 2) return v.value()
  // The legacy binary subtype includes the inner length in its stored bit sequence.
  const data = new Uint8Array(4 + v.length())
  new DataView(data.buffer).setInt32(0, v.length(), true)
  data.set(v.value(), 4)
  return data
}

export function bitPredicate(op: string, arg: any) {
  const all = op === '$bitsAllSet' || op === '$bitsAllClear'
  const set = op === '$bitsAllSet' || op === '$bitsAnySet'
  let mask = 0n
  let dense: Uint8Array | undefined
  let sparse: Map<number, number> | undefined
  if (Array.isArray(arg)) {
    sparse = new Map()
    for (const entry of arg) {
      const bit = nonnegativeIndex(entry)
      const index = bit >>> 3
      sparse.set(index, (sparse.get(index) ?? 0) | (1 << (bit & 7)))
      // All numeric bits above the signed 64-bit range repeat the sign bit.
      mask |= 1n << BigInt(Math.min(63, bit))
    }
  } else if (arg instanceof Binary || arg instanceof Uint8Array) {
    dense = bytes(arg)
    for (let i = 0; i < dense.length; i++) {
      if (i < 8) mask |= BigInt(dense[i]) << BigInt(8 * i)
      else if (dense[i]) {
        mask |= 1n << 63n
        break
      }
    }
  } else {
    check(numeric(arg), 'Expected a numeric mask, binary mask or bit positions')
    const n = queryInteger(arg)
    check(n !== undefined && n >= 0n, 'Expected a nonnegative 64-bit mask', 9)
    mask = n
    dense = new Uint8Array(8)
    new DataView(dense.buffer).setBigUint64(0, mask, true)
  }
  return (v: any) => {
    if (v instanceof Binary || v instanceof Uint8Array) {
      const data = bytes(v)
      // Stop at the first decisive byte. Sparse positions can be as large as
      // INT32_MAX, so allocating through the largest position is unnecessary.
      const decisive = (index: number, selected: number) => {
        const byte = data[index] ?? 0
        const hits = (set ? byte : ~byte) & selected
        return all ? hits !== selected : hits !== 0
      }
      if (sparse) {
        for (const [i, bits] of sparse) if (decisive(i, bits)) return !all
      } else if (dense) {
        for (let i = 0; i < dense.length; i++) if (decisive(i, dense[i])) return !all
      }
      return all
    }
    const n = queryInteger(v)
    if (n === undefined) return false
    const hits = (set ? n : ~n) & mask
    return all ? hits === mask : hits !== 0n
  }
}

function operand(v: any, code: number) {
  const kind = type(v)
  check(kind === 'int' || kind === 'long', 'Expected an int32 or int64 operand', code)
  return kind === 'long'
    ? BigInt.asIntN(64, v instanceof Long ? v.toBigInt() : v)
    : BigInt(Number(v))
}
function combine(op: string, a: bigint, b: bigint) {
  if (op === 'and' || op === '$bitAnd') return a & b
  if (op === 'or' || op === '$bitOr') return a | b
  return a ^ b
}
export function bitUpdate(arg: any) {
  check(object(arg) && Object.keys(arg).length, 'Expected at least one operation for $bit')
  const actions = Object.entries(arg).map(([op, v]) => {
    check(op === 'and' || op === 'or' || op === 'xor', 'Unsupported $bit operation')
    return { op, mask: operand(v, 2), wide: type(v) === 'long' }
  })
  return (old: any) => {
    let result = old === undefined ? 0n : operand(old, 2)
    let wide = type(old) === 'long'
    for (const action of actions) {
      result = combine(action.op, result, action.mask)
      wide ||= action.wide
    }
    return wide ? new Long(result) : Number(result)
  }
}

export function bitExpression(op: string, list: any[], ev: (v: any) => any) {
  if (op === '$bitNot') {
    const value = ev(list[0])
    if (value == null) return null
    check(numeric(value), 'Expected numeric input for $bitNot', 28765)
    const result = ~operand(value, 14)
    return type(value) === 'long' ? new Long(result) : Number(result)
  }
  function reduce(inputs: Iterable<any>) {
    let result = op === '$bitAnd' ? -1n : 0n,
      wide = false
    for (const value of inputs) {
      if (value == null) return null
      result = combine(op, result, operand(value, 14))
      wide ||= type(value) === 'long'
    }
    return wide ? new Long(result) : Number(result)
  }
  const constants: any[] = [],
    dynamic: any[] = []
  for (const arg of list) {
    if (constantOperand(arg)) constants.push(ev(arg))
    else dynamic.push(arg)
  }
  if (!dynamic.length) return reduce(constants)
  const folded = constants.length > 1 ? reduce(constants) : constants[0]
  function* inputs() {
    for (const arg of dynamic) yield ev(arg)
    if (constants.length) yield folded
  }
  return reduce(inputs())
}
