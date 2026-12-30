import { BSONType, Decimal128, Long } from '../bson/bson.js'
import { check, matchesType, numberParts, numeric } from '../values.js'

// An invalid stored value is a non-match. Invalid query operands are reported
// while compiling the predicate, even on an empty collection.
export function queryInteger(v: any, truncate = false): bigint | undefined {
  if (!numeric(v)) return
  let n: bigint
  if (v instanceof Long) n = v.toBigInt()
  else if (typeof v === 'bigint') n = v
  else if (v instanceof Decimal128) {
    if (!Number.isFinite(Number(v))) return
    const { digits, exp } = numberParts(v)
    if (digits === 0n) return 0n
    if (exp > 18) return
    if (exp < -34) return truncate ? 0n : undefined
    if (exp >= 0) n = digits * 10n ** BigInt(exp)
    else {
      const scale = 10n ** BigInt(-exp)
      if (!truncate && digits % scale !== 0n) return
      n = digits / scale
    }
  } else {
    const f = truncate ? Math.trunc(Number(v)) : Number(v)
    if (!Number.isInteger(f) || f < -(2 ** 63) || f >= 2 ** 63) return
    n = BigInt(f)
  }
  return n >= -9223372036854775808n && n <= 9223372036854775807n ? n : undefined
}

export function nonnegativeIndex(v: any) {
  const n = queryInteger(v)
  check(n !== undefined && n >= 0n && n <= 2147483647n, 'Expected a nonnegative 32-bit integer')
  return Number(n)
}

export function moduloPredicate(arg: any) {
  check(Array.isArray(arg) && arg.length === 2, 'Expected a divisor and remainder for $mod')
  const divisor = queryInteger(arg[0], true),
    remainder = queryInteger(arg[1], true)
  check(divisor !== undefined && divisor !== 0n && remainder !== undefined, 'Invalid $mod operands')
  return (v: any) => {
    const n = queryInteger(v, true)
    return n !== undefined && n % divisor === remainder
  }
}

const typeCodes = new Set<number>(Object.values(BSONType))
export function typePredicate(arg: any) {
  const list = Array.isArray(arg) ? arg : [arg]
  check(list.length, 'Expected at least one BSON type', 9)
  const types = list.map((t) => {
    if (typeof t === 'string') {
      check(t === 'number' || Object.hasOwn(BSONType, t), 'Unknown BSON type ' + t)
      return t
    }
    check(numeric(t), 'Expected a BSON type name or number', 14)
    const code = Number(queryInteger(t))
    check(typeCodes.has(code), 'Invalid BSON type code')
    return code
  })
  return (v: any) => v !== undefined && matchesType(v, types)
}
