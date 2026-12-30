import { validate } from './bson-types.js'

// Each 64-bit word packs a fixed number of unsigned deltas. All ones in a
// slot represents an absent value. Extended selectors store a zero suffix.
export type Delta = bigint | undefined
interface Layout {
  tag: number
  offset: number
  count: number
  width: bigint
  mask: bigint
  shift: bigint
  unit: bigint
}
const byTag = new Map<number, Layout>()
function layouts(tags: number[], counts: number[], shift = 0n, unit = 0n) {
  return counts.map((count, i) => {
    const tag = tags[i]
    const offset = tag >= 16 || tag === 7 || tag === 8 ? 8 : 4
    const width = BigInt(Math.floor((64 - offset) / count))
    const layout = { tag, offset, count, width, mask: (1n << width) - 1n, shift, unit }
    byTag.set(tag, layout)
    return layout
  })
}
const tags = (n: number, step = 1, start = 1) =>
  Array.from({ length: n }, (_, i) => start + step * i)
const families = [
  layouts(tags(14), [60, 30, 20, 15, 12, 10, 8, 7, 6, 5, 4, 3, 2, 1]),
  layouts(tags(9, 16, 0x17), [9, 8, 7, 6, 5, 4, 3, 2, 1], 4n, 1n),
  layouts(tags(7, 16, 0x18), [7, 6, 5, 4, 3, 2, 1], 4n, 4n),
  layouts(tags(6, 16, 0x88), [6, 5, 4, 3, 2, 1], 5n, 4n),
]
function slot(n: bigint, { shift, unit }: Layout) {
  if (!shift || !n) return n
  const suffix = BigInt((n & -n).toString(2).length - 1) / unit
  const max = (1n << shift) - 1n
  const zeros = suffix > max ? max : suffix
  return ((n >> (zeros * unit)) << shift) | zeros
}
export function packable(n: bigint) {
  return families.some((group) => {
    const last = group[group.length - 1]
    return slot(n, last) < last.mask
  })
}

// Prefer ordinary words when several formats can hold the same pending
// prefix. On a partial final word use a selector with no unused slots.
function select(values: Delta[], start: number) {
  let chosen: Layout | undefined,
    longest = 0
  for (const group of families) {
    if (longest >= group[0].count || start + longest === values.length) break
    let i = 0,
      pending = 0
    for (; start + pending < values.length; pending++) {
      const n = values[start + pending]
      const code = n === undefined ? 0n : slot(n, group[0])
      while (i < group.length && code >= group[i].mask) i++
      if (i === group.length || group[i].count <= pending) break
    }
    if (pending > longest) {
      longest = pending
      chosen = group.find((layout) => layout.count <= pending)
    }
  }
  validate(chosen, 'Delta exceeds Simple8b capacity')
  return chosen
}
export function* packWords(values: Delta[], previous: Delta) {
  let i = 0
  while (i < values.length) {
    if (values[i] === previous && i + 120 <= values.length) {
      let end = i
      while (end < values.length && end - i < 1920 && values[end] === previous) end++
      const runs = Math.floor((end - i) / 120)
      if (runs) {
        i += 120 * runs
        yield { word: BigInt(16 * runs - 1), count: 120 * runs }
        continue
      }
    }
    const format = select(values, i)
    let word = BigInt(format.tag)
    let shift = BigInt(format.offset)
    for (let j = 0; j < format.count; j++) {
      previous = values[i++]
      const code = previous === undefined ? format.mask : slot(previous, format)
      word |= code << shift
      shift += format.width
    }
    yield { word, count: format.count }
  }
}
export function* unpackWord(word: bigint, previous: Delta): Generator<Delta> {
  const selector = Number(word & 15n)
  if (selector === 15) {
    const repeat = 120 * (Number((word >> 4n) & 15n) + 1)
    for (let i = 0; i < repeat; i++) yield previous
    return
  }
  const layout = byTag.get(selector === 7 || selector === 8 ? Number(word & 255n) : selector)
  validate(layout, 'Invalid Simple8b selector')
  word >>= BigInt(layout.offset)
  for (let i = 0; i < layout.count; i++) {
    const code = word & layout.mask
    if (code === layout.mask) yield undefined
    else {
      const zeros = code & ((1n << layout.shift) - 1n)
      yield (code >> layout.shift) << (layout.unit * zeros)
    }
    word >>= layout.width
  }
}
