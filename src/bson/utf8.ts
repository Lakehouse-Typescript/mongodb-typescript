// Match TextEncoder, including the replacement character for lone surrogates.
// Count the two UTF-16 units of a surrogate pair together as four bytes.
export function byteLength(value: string, until = value.length) {
  if (until === value.length && value.length > 64 && !/[\u0080-\uffff]/.test(value))
    return value.length
  let size = until
  for (let i = 0; i < until; i++) {
    const point = value.codePointAt(i)!
    if (point < 0x80) continue
    size += point < 0x800 ? 1 : 2
    if (point > 0xffff) i++
  }
  return size
}
