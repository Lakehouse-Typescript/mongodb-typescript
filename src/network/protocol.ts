import { WireDepthError } from '../bson/bson-reader.js'
import { deserialize, serializeEnvelope } from '../bson/bson.js'
import { yieldIO, type WirePeer } from './wire-work.js'
import { check, put, type Doc } from '../values.js'
export const maxMessage = 48000000
export interface Request {
  requestId: number
  legacy: boolean
  silent: boolean
  exhaust?: boolean
  checksum?: boolean
  body: Doc
  overflow?: string
}
export async function parse(bytes: Buffer, maxDepth?: number, peer?: WirePeer): Promise<Request> {
  const legacy = bytes.readInt32LE(12) === 2004
  const checksum = !legacy && !!(bytes.readUInt32LE(16) & 1)
  if (checksum) {
    const frame = bytes.subarray(0, -4)
    check(
      (await crc32c(frame, peer)) === bytes.readUInt32LE(frame.length),
      'Incorrect message checksum',
    )
    bytes = frame
  }
  try {
    const request = parseFrame(bytes, maxDepth)
    request.checksum = checksum
    return request
  } catch (error) {
    if (!(error instanceof WireDepthError)) throw error
    return {
      checksum,
      requestId: bytes.readInt32LE(4),
      legacy,
      silent: !legacy && !!(bytes.readUInt32LE(16) & 2),
      body: {},
      overflow: error.message,
    }
  }
}
function parseFrame(bytes: Buffer, maxDepth?: number): Request {
  const requestId = bytes.readInt32LE(4),
    opcode = bytes.readInt32LE(12)
  const legacy = opcode === 2004
  check(legacy || opcode === 2013, 'Unsupported message format')
  const flags = bytes.readUInt32LE(16)
  let offset = 20
  function string() {
    const end = bytes.indexOf(0, offset)
    check(end >= offset, 'Invalid string')
    const out = bytes.toString('utf8', offset, end)
    offset = end + 1
    return out
  }
  function document() {
    const size = bytes.readInt32LE(offset)
    check(size >= 5 && offset + size <= bytes.length, 'Invalid BSON length')
    const result = deserialize(
      bytes.subarray(offset, offset + size),
      {
        promoteLongs: false,
        preserveDoubles: 'integral',
      },
      maxDepth,
    )
    offset += size
    return result
  }
  if (legacy) {
    const ns = string()
    offset += 8
    const body = document()
    check(
      ['hello', 'ismaster'].includes(Object.keys(body)[0]?.toLowerCase()),
      'Expected legacy handshake',
    )
    body.$db = ns.split('.')[0]
    return { requestId, legacy, silent: false, body }
  }
  check((flags & 0xfffc) === 0, 'Unsupported message flags')
  let body: Doc | undefined
  const sequences = new Map<string, Doc[]>()
  while (offset < bytes.length) {
    const kind = bytes[offset++]
    if (kind === 0) {
      check(!body, 'Duplicate command body')
      body = document()
    } else {
      check(kind === 1, 'Unknown section type')
      const end = offset + bytes.readInt32LE(offset)
      check(end > offset + 4 && end <= bytes.length, 'Invalid sequence size')
      offset += 4
      const name = string()
      check(!sequences.has(name), 'Duplicate sequence')
      const docs = []
      while (offset < end) docs.push(document())
      check(offset === end, 'Truncated sequence')
      sequences.set(name, docs)
    }
  }
  check(body, 'Missing command body')
  for (const [k, docs] of sequences) {
    check(!Object.hasOwn(body, k), 'Duplicate section')
    put(body, k, docs)
  }
  return { requestId, legacy, silent: !!(flags & 2), exhaust: !!(flags & 65536), body }
}
export async function reply(
  request: Request,
  id: number,
  body: Doc,
  more = false,
  peer?: WirePeer,
) {
  const data = serializeEnvelope(body, request.legacy ? 36 : 21, request.checksum ? 4 : 0)
  const frame = Buffer.from(data.buffer, data.byteOffset, data.byteLength)
  frame.writeInt32LE(frame.length)
  frame.writeInt32LE(id, 4)
  frame.writeInt32LE(request.requestId, 8)
  frame.writeInt32LE(request.legacy ? 1 : 2013, 12)
  if (request.legacy) frame.writeInt32LE(1, 32)
  else frame.writeInt32LE((more ? 2 : 0) | (request.checksum ? 1 : 0), 16)
  if (request.checksum)
    frame.writeUInt32LE(await crc32c(frame.subarray(0, -4), peer), frame.length - 4)
  return frame
}

// Checksums cover the complete original header and sections before compression.
const crcTable = Uint32Array.from({ length: 256 }, (_, i) => {
  let c = i
  for (let bit = 0; bit < 8; bit++) c = (c >>> 1) ^ (c & 1 ? 0x82f63b78 : 0)
  return c
})
// Each additional table advances the byte's contribution one more
// position, letting the hot loop consume a whole little-endian word.
function advance(table: Uint32Array) {
  return table.map((c) => (c >>> 8) ^ crcTable[c & 255])
}
const crc1 = advance(crcTable)
const crc2 = advance(crc1)
const crc3 = advance(crc2)
export async function crc32c(bytes: Uint8Array, peer?: WirePeer) {
  let c = -1
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength)
  const slice = 256 * 1024
  for (let start = 0; start < bytes.length; start += slice) {
    if (start) await yieldIO(peer)
    const end = Math.min(bytes.length, start + slice)
    let i = start
    for (; i + 4 <= end; i += 4) {
      const word = c ^ view.getUint32(i, true)
      c =
        crc3[word & 255] ^
        crc2[(word >>> 8) & 255] ^
        crc1[(word >>> 16) & 255] ^
        crcTable[word >>> 24]
    }
    for (; i < end; i++) c = (c >>> 8) ^ crcTable[(c ^ bytes[i]) & 255]
  }
  return ~c >>> 0
}

// Keep packet fragments until the complete frame arrives. A contiguous
// message can pass straight through without a copy.
export async function* frames(chunks: AsyncIterable<Buffer>) {
  let parts: Buffer[] = []
  let received = 0,
    size = 0
  for await (let chunk of chunks) {
    while (chunk.length) {
      if (!size && received + chunk.length >= 4) {
        const prefix = received ? Buffer.concat([...parts, chunk.subarray(0, 4 - received)]) : chunk
        size = prefix.readInt32LE()
        check(size >= 21 && size <= maxMessage, 'Invalid message size')
      }
      if (!size || received + chunk.length < size) {
        parts.push(chunk)
        received += chunk.length
        break
      }
      const last = chunk.subarray(0, size - received)
      const frame = received ? Buffer.concat([...parts, last], size) : last
      chunk = chunk.subarray(last.length)
      parts = []
      received = size = 0
      yield frame
    }
  }
}
