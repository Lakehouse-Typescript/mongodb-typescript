import { check } from '../values.js'
import { yieldIO, type WirePeer } from './wire-work.js'

// One raw Snappy block has a single length prefix. Scheduling boundaries
// inside the block never change the format or reset the match history.
const sliceSize = 32 * 1024

function* decode(input: Buffer, expected: number, prefix: number) {
  let pos = 0,
    length = 0
  for (let shift = 0; ; shift += 7) {
    check(pos < input.length && shift <= 28, 'Invalid Snappy length')
    const b = input[pos++]
    length += (b & 127) * 2 ** shift
    if (b < 128) break
  }
  check(length === expected, 'Incorrect Snappy block size')
  const frame = Buffer.allocUnsafe(prefix + length)
  const out = frame.subarray(prefix)
  let written = 0,
    next = sliceSize
  while (pos < input.length) {
    if (written >= next) {
      yield
      next = written + sliceSize
    }
    const tag = input[pos++]
    const kind = tag & 3
    let count = (tag >>> 2) + 1
    if (!kind) {
      if (count > 60) {
        const bytes = count - 60
        count = input.readUIntLE(pos, bytes) + 1
        pos += bytes
      }
      check(pos + count <= input.length && written + count <= length, 'Invalid Snappy literal')
      // Other encoders may use one literal for an entire large message.
      while (written + count > next) {
        const n = next - written
        input.copy(out, written, pos, pos + n)
        written += n
        pos += n
        count -= n
        yield
        next += sliceSize
      }
      input.copy(out, written, pos, pos + count)
      pos += count
    } else {
      let distance: number
      if (kind === 1) {
        distance = ((tag & 224) << 3) + input.readUInt8(pos++)
        count = 4 + ((tag >>> 2) & 7)
      } else {
        const bytes = kind === 2 ? 2 : 4
        distance = input.readUIntLE(pos, bytes)
        pos += bytes
      }
      check(distance > 0 && distance <= written && written + count <= length, 'Invalid Snappy copy')
      // Reading forward also handles copies overlapping their own source.
      if (count <= 16 || distance < count) {
        for (let i = 0; i < count; i++) out[written + i] = out[written + i - distance]
      } else out.copyWithin(written, written - distance, written - distance + count)
    }
    written += count
  }
  check(written === length, 'Incomplete Snappy block')
  return frame
}

function* encode(input: Buffer, prefix: number) {
  const out = Buffer.allocUnsafe(prefix + 32 + input.length + Math.floor(input.length / 6))
  let pos = prefix,
    length = input.length
  while (length >= 128) {
    out[pos++] = 128 | (length & 127)
    length >>>= 7
  }
  out[pos++] = length
  const bits = Math.min(15, Math.max(8, 32 - Math.clz32(input.length)))
  const table = new Uint32Array(1 << bits)
  for (let start = 0; start < input.length; start += sliceSize) {
    if (start) yield
    pos = encodeSlice(
      input,
      start,
      Math.min(start + sliceSize, input.length),
      table,
      bits,
      out,
      pos,
    )
  }
  return out.subarray(0, pos)
}

function encodeSlice(
  input: Buffer,
  start: number,
  limit: number,
  table: Uint32Array,
  bits: number,
  out: Buffer,
  pos: number,
) {
  function literal(end: number) {
    if (end === start) return
    const n = end - start - 1
    if (n < 60) out[pos++] = n << 2
    else if (n < 256) {
      out[pos++] = 60 << 2
      out[pos++] = n
    } else {
      out[pos++] = 61 << 2
      pos = out.writeUInt16LE(n, pos)
    }
    input.copy(out, pos, start, end)
    pos += end - start
  }

  const view = new DataView(input.buffer, input.byteOffset, input.byteLength)
  const initial = pos,
    from = start
  let i = start,
    misses = 0
  while (i + 4 <= limit) {
    const word = view.getUint32(i, true)
    const slot = Math.imul(word, 0x1e35a7bd) >>> (32 - bits)
    const candidate = table[slot] - 1
    table[slot] = i + 1
    const distance = i - candidate
    if (candidate < 0 || distance > 65535 || view.getUint32(candidate, true) !== word) {
      // Probe less often on a long run of incompressible bytes.
      i += 1 + Math.min(15, misses++ >>> 5)
      continue
    }
    literal(i)
    let end = i + 4
    while (end < limit && input[end] === input[end - distance]) end++
    // Isolated short matches are common even in random hex and base64.
    // Resume probing every byte when a repeating region begins.
    if (end - i >= 6 || distance < 64) misses = 0
    while (i < end) {
      const count = Math.min(64, end - i)
      if (count >= 4 && count <= 11 && distance < 2048) {
        out[pos++] = ((distance >>> 8) << 5) | ((count - 4) << 2) | 1
        out[pos++] = distance & 255
      } else {
        out[pos++] = ((count - 1) << 2) | 2
        pos = out.writeUInt16LE(distance, pos)
      }
      i += count
    }
    start = end
  }
  literal(limit)
  if (pos - initial > limit - from + 3) {
    start = from
    pos = initial
    literal(limit)
  }
  return pos
}

function finish(work: Generator<void, Buffer>) {
  let part = work.next()
  while (!part.done) part = work.next()
  return part.value
}

export function snappy(input: Buffer) {
  return finish(encode(input, 0))
}

export function unsnappy(input: Buffer, expected: number) {
  return finish(decode(input, expected, 0))
}

// Reserve the header in the output allocation so the listener can send or
// parse it directly. Only a small view of a compressed block may be used.
export async function snappyFrame(
  input: Buffer,
  prefix: number,
  expected?: number,
  peer?: WirePeer,
) {
  const work = expected === undefined ? encode(input, prefix) : decode(input, expected, prefix)
  for (;;) {
    const part = work.next()
    if (part.done) return part.value
    await yieldIO(peer)
  }
}
