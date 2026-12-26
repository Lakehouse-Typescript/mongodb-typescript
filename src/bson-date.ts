import { BSONDate, validate } from './bson-types.js'

export function dateMillis(value: Date) {
  if (value instanceof BSONDate) return value.toBigInt()
  validate(Number.isFinite(+value), 'Invalid date')
  return BigInt(+value)
}

export function fromMillis(value: bigint) {
  return value < -8640000000000000n || value > 8640000000000000n
    ? new BSONDate(value)
    : new Date(Number(value))
}
