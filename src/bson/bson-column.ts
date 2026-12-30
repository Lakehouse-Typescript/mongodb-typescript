import { Binary, validate } from './bson.js'
import { BSONReader } from './bson-reader.js'
import { Predictor, literal, scaleFor } from '../storage/column-values.js'
import { packable, packWords, unpackWord, type Delta } from './simple8b.js'
import { object, own, put, type, type Doc } from '../values.js'

interface Frame {
  data: Uint8Array
  count: number
}
function scalarFrames(values: any[], initial?: any) {
  const frames: Frame[] = []
  let prev = new Predictor(initial)
  let pending: Delta[] = []
  let last: Delta = 0n,
    scale = 0
  function flush() {
    if (!pending.length) return
    const words = [...packWords(pending, last)]
    for (let i = 0; i < words.length; i += 16) {
      const group = words.slice(i, i + 16)
      const data = new Uint8Array(1 + 8 * group.length)
      data[0] = 0x80 + scale * 16 + group.length - 1
      const view = new DataView(data.buffer)
      let count = 0
      for (const [j, word] of group.entries()) {
        view.setBigUint64(1 + j * 8, word.word, true)
        count += word.count
      }
      frames.push({ data, count })
    }
    last = pending[pending.length - 1]
    pending = []
  }
  for (const [i, v] of values.entries()) {
    if (v === undefined) {
      pending.push(undefined)
      continue
    }
    const doubles = prev.kind === 'double' && type(v) === 'double'
    const nextScale = doubles ? scaleFor(Number(prev.value), Number(v)) : 0
    if (nextScale !== scale) {
      // When precision increases, re-encode the pending word at the new
      // scale if every delta still fits. This also preserves signed zero.
      if (
        doubles &&
        pending.length &&
        pending.length < 60 &&
        scale &&
        (!nextScale || nextScale > scale)
      ) {
        const start = i - pending.length
        const base = start === 0 ? initial : values[start - 1]
        const candidate = new Predictor(base)
        const deltas: Delta[] = []
        for (let j = start; j <= i; j++) {
          if (values[j] === undefined) {
            deltas.push(undefined)
            continue
          }
          const d = candidate.delta(values[j], nextScale)
          if (d === undefined || !packable(d)) break
          deltas.push(d)
        }
        if (
          deltas.length === pending.length + 1 &&
          packWords(deltas, last).next().value?.count === deltas.length
        ) {
          scale = nextScale
          prev = candidate
          pending = deltas
          continue
        }
      }
      flush()
      scale = nextScale
    }
    const delta = prev.delta(v, scale)
    if (delta !== undefined && packable(delta)) pending.push(delta)
    else {
      flush()
      frames.push({ data: literal(v), count: 1 })
      prev = new Predictor(v)
      scale = 0
      last = 0n
    }
  }
  flush()
  return frames
}
const incompatible = Symbol()
const container = (v: any) => object(v) || Array.isArray(v)
function containsEmpty(v: any): boolean {
  return container(v) && (!Object.keys(v).length || Object.values(v).some(containsEmpty))
}
// A template represents an ordered union of the fields in a run. Empty
// subobjects have no scalar stream to carry a skip, so their presence is fixed.
function merge(a: any, b: any): any {
  if (a === undefined || b === undefined) {
    const v = a === undefined ? b : a
    return containsEmpty(v) ? incompatible : v
  }
  if (!container(a) && !container(b)) return a
  if (!container(a) || !container(b) || Array.isArray(a) !== Array.isArray(b)) return incompatible
  const left = Object.keys(a),
    right = Object.keys(b)
  if (!left.length || !right.length) return left.length === right.length ? a : incompatible
  const out: Doc = Array.isArray(a) ? [] : {}
  let i = 0,
    j = 0
  while (i < left.length || j < right.length) {
    const x = left[i],
      y = right[j]
    let k: string
    if (x === y) {
      k = x
      i++
      j++
    } else if (x !== undefined && !Object.hasOwn(b, x)) {
      k = x
      i++
    } else if (y !== undefined && !Object.hasOwn(a, y)) {
      k = y
      j++
    } else return incompatible
    const v = merge(own(a, k), own(b, k))
    if (v === incompatible) return incompatible
    put(out, k, v)
  }
  return out
}
function pathsOf(ref: any, arrays = true) {
  const leaves: { path: string[]; value: any }[] = []
  function walk(v: any, path: string[]) {
    if (object(v) || (arrays && Array.isArray(v))) {
      for (const k of Object.keys(v)) walk(own(v, k), [...path, k])
    } else leaves.push({ path, value: v })
  }
  walk(ref, [])
  return leaves
}
const end = Uint8Array.of(0)
function interleave(ref: any, rows: any[], parts: Uint8Array[]) {
  const leaves = pathsOf(ref)
  if (!leaves.length) return false
  parts.push(Uint8Array.of(Array.isArray(ref) ? 0xf2 : 0xf1), literal(ref).subarray(2))
  // A reader asks for a new frame when a leaf runs out of values. Sort by
  // the first row needing that frame, breaking ties by traversal order.
  const frames: { row: number; leaf: number; data: Uint8Array }[] = []
  for (const [leaf, { path, value }] of leaves.entries()) {
    let row = 0
    const column = rows.map((v) => path.reduce(own, v))
    for (const frame of scalarFrames(column, value)) {
      frames.push({ row, leaf, data: frame.data })
      row += frame.count
    }
  }
  frames.sort((a, b) => a.row - b.row || a.leaf - b.leaf)
  for (const frame of frames) parts.push(frame.data)
  parts.push(end)
  return true
}
export function encodeColumn(values: any[]): Binary {
  const parts: Uint8Array[] = []
  let start = 0
  function scalars(until: number) {
    for (const frame of scalarFrames(values.slice(start, until))) parts.push(frame.data)
  }
  for (let i = 0; i < values.length;) {
    let ref = values[i]
    if (!container(ref) || !pathsOf(ref).length) {
      i++
      continue
    }
    scalars(i)
    let j = i + 1
    for (; j < values.length; j++) {
      const next = merge(ref, values[j])
      if (next === incompatible) break
      ref = next
    }
    interleave(ref, values.slice(i, j), parts)
    start = i = j
  }
  scalars(values.length)
  const bytes = new Uint8Array(parts.reduce((n, p) => n + p.length, 1))
  let pos = 0
  for (const part of parts) {
    bytes.set(part, pos)
    pos += part.length
  }
  return new Binary(bytes, Binary.SUBTYPE_COLUMN)
}

class Stream {
  previous: Delta = 0n
  predictor: Predictor
  values: any[] = []
  pos = 0
  constructor(initial?: any) {
    this.predictor = new Predictor(initial)
  }
  exhausted() {
    return this.pos === this.values.length
  }
  read(reader: BSONReader, limit: number) {
    const tag = reader.byte()
    validate(tag !== 0 && limit > 0, 'Unexpected end of BSON column')
    this.values = []
    this.pos = 0
    if (tag <= 19 || tag === 127 || tag === 255) {
      validate(reader.byte() === 0, 'Expected an unnamed column value')
      const v = reader.value(tag, 0)
      this.predictor = new Predictor(v)
      this.previous = 0n
      this.values.push(v)
      return
    }
    validate(tag >= 0x80 && tag < 0xe0, 'Invalid BSON column control')
    const scale = (tag >> 4) - 8
    for (let i = 0; i <= (tag & 15); i++) {
      const word = reader.view.getBigUint64(reader.take(8), true)
      for (const code of unpackWord(word, this.previous)) {
        validate(this.values.length < limit, 'BSON column exceeds its measurement count')
        this.previous = code
        this.values.push(
          code === undefined || this.predictor.value === undefined
            ? undefined
            : this.predictor.read(code, scale),
        )
      }
    }
  }
}
function readObjects(reader: BSONReader, rows: any[], limit: number) {
  const mode = reader.byte()
  const arrays = mode !== 0xf0
  const ref = reader.doc(0, mode === 0xf2)
  const leaves = pathsOf(ref, arrays).map(({ value }) => new Stream(value))
  validate(leaves.length, 'Expected scalar fields in a BSON column')
  let index = 0
  function build(v: any): any {
    if (!object(v) && !(arrays && Array.isArray(v))) {
      const stream = leaves[index++]
      if (stream.exhausted()) stream.read(reader, limit - rows.length)
      return stream.values[stream.pos++]
    }
    const out: Doc = Array.isArray(v) ? [] : {}
    const keys = Object.keys(v)
    let present = keys.length === 0
    for (const k of keys) {
      const field = build(own(v, k))
      if (field === undefined) continue
      present = true
      if (Array.isArray(out)) out.push(field)
      else put(out, k, field)
    }
    return present ? out : undefined
  }
  const start = rows.length
  while (!leaves[0].exhausted() || reader.bytes[reader.offset] !== 0) {
    validate(rows.length < limit, 'Too many interleaved measurements')
    index = 0
    rows.push(build(ref))
  }
  validate(
    rows.length > start && leaves.every((x) => x.exhausted()),
    'Uneven interleaved BSON columns',
  )
  reader.byte()
}
export function decodeColumn(column: Binary, count?: number) {
  const limit = count ?? 1000
  validate(
    column instanceof Binary && column.sub_type === Binary.SUBTYPE_COLUMN,
    'Expected a BSON column',
  )
  const reader = new BSONReader(column.buffer, { promoteLongs: false, preserveDoubles: 'integral' })
  const values: any[] = []
  let stream = new Stream()
  while (reader.bytes[reader.offset] !== 0) {
    const tag = reader.bytes[reader.offset]
    if (tag >= 0xf0 && tag <= 0xf2) {
      readObjects(reader, values, limit)
      stream = new Stream(values.at(-1))
    } else {
      stream.read(reader, limit - values.length)
      for (const value of stream.values) values.push(value)
    }
  }
  validate(
    reader.offset + 1 === reader.limit && (count === undefined || values.length === count),
    'Invalid BSON column length',
  )
  return values
}
