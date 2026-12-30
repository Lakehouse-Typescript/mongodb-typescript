import { Decimal128, Long, type Double, type Int32 } from '../bson/bson.js'
import { decimalInteger } from '../expressions/convert-numeric.js'
import type { CreateOptions } from '../indexes/indexes.js'
import { check, numeric, type Doc } from '../values.js'

export type CappedLimit = number | Long | Int32 | Double | Decimal128

function integer(value: number) {
  return value > 0x7fffffff ? Long.fromNumber(value) : value
}

function limit(value: CappedLimit, size: boolean) {
  check(numeric(value), 'Expected a numeric capped limit', 14)
  const n =
    value instanceof Decimal128
      ? Number(decimalInteger(value, 'nearest', 2))
      : Math.trunc(Number(value)) || 0
  if (size) {
    check(n >= 1 && n <= 2 ** 50, 'Invalid capped size')
    return integer(n)
  }
  check(n < 2 ** 31, 'Invalid capped document count')
  return n <= 0 ? 0x7fffffff : n
}

export function cappedOptions(options: CreateOptions) {
  const { capped, size, max } = options
  check(
    capped == null || typeof capped === 'boolean' || numeric(capped),
    'Invalid capped option',
    14,
  )
  const limits = {
    size: size == null ? undefined : limit(size, true),
    max: max == null ? undefined : limit(max, false),
  }
  if (!Number(capped)) {
    check(size == null && max == null, 'Size and max require a capped collection', 72)
    return {}
  }
  check(size != null, 'A capped collection requires a size', 72)
  check((options as Doc).autoIndexId !== false, 'A capped collection requires an _id index', 50001)
  return options.viewOn
    ? {}
    : {
        capped: true,
        ...limits,
        ...((options as Doc).autoIndexId === true && { autoIndexId: true }),
      }
}

export function resizeCapped(previous: CreateOptions, options: Doc) {
  for (const field of ['capped', 'size', 'max'])
    check(!Object.hasOwn(options, field), 'Unknown collMod option ' + field, 40415)
  const { cappedSize, cappedMax } = options
  const size = cappedSize == null ? previous.size : limit(cappedSize, true)
  const max = cappedMax == null ? previous.max : limit(cappedMax, false)
  check(
    previous.capped || (cappedSize == null && cappedMax == null),
    'Collection must be capped',
    72,
  )
  return { size, max }
}
