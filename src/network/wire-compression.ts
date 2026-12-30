import { constants, deflate, inflate, zstdCompress, zstdDecompress } from 'node:zlib'
import { promisify } from 'node:util'
import { Long } from '../bson/bson.js'
import { maxMessage } from './protocol.js'
import { snappyFrame } from './snappy.js'
import type { WirePeer } from './wire-work.js'
import { check } from '../values.js'

const codecs = ['snappy', 'zlib', 'zstd'] as const
export type WireCompressor = (typeof codecs)[number]
const compressZlib = promisify(deflate)
const decompressZlib = promisify(inflate)
const compressZstd = promisify(zstdCompress)
const decompressZstd = promisify(zstdDecompress)

function counts() {
  return { bytesIn: 0n, bytesOut: 0n }
}
function report(c: ReturnType<typeof counts>) {
  return { bytesIn: new Long(c.bytesIn), bytesOut: new Long(c.bytesOut) }
}
export class WireTraffic {
  #stats = new Map<
    WireCompressor,
    { compressor: ReturnType<typeof counts>; decompressor: ReturnType<typeof counts> }
  >()
  #logical = counts()
  #physical = counts()
  #requests = 0n

  constructor(enabled: readonly WireCompressor[] = codecs) {
    check(Array.isArray(enabled), 'Expected a list of wire compressors')
    for (const name of enabled) {
      check(codecs.includes(name), 'Expected snappy, zlib or zstd for wire compression')
      this.#stats.set(name, { compressor: counts(), decompressor: counts() })
    }
  }

  negotiate(offer: unknown): WireCompressor[] {
    check(
      Array.isArray(offer) && offer.every((name) => typeof name === 'string'),
      'Expected an array of compression names',
      14,
    )
    return offer.filter((name): name is WireCompressor => this.#stats.has(name as WireCompressor))
  }

  status() {
    const compression = Object.fromEntries(
      Array.from(this.#stats, ([name, stats]) => [
        name,
        { compressor: report(stats.compressor), decompressor: report(stats.decompressor) },
      ]),
    )
    return {
      ...report(this.#logical),
      physicalBytesIn: new Long(this.#physical.bytesIn),
      physicalBytesOut: new Long(this.#physical.bytesOut),
      numRequests: new Long(this.#requests),
      compression,
    }
  }

  async receive(frame: Buffer, peer?: WirePeer) {
    const compressed = frame.readInt32LE(12) === 2012
    const codec = compressed ? codecs[frame[24] - 1] : undefined
    const bytes = compressed ? await this.#unpack(frame, codec, peer) : frame
    this.#physical.bytesIn += BigInt(frame.length)
    this.#logical.bytesIn += BigInt(bytes.length)
    this.#requests++
    return { bytes, codec }
  }

  async #unpack(frame: Buffer, codec?: WireCompressor, peer?: WirePeer) {
    check(codec, 'Unknown wire compressor')
    const stats = this.#stats.get(codec)
    check(stats && frame.length > 25, 'Unknown or disabled wire compressor')
    const opcode = frame.readInt32LE(16)
    check(opcode === 2013 || opcode === 2004, 'Expected a compressed request')
    const size = frame.readInt32LE(20)
    check(size >= 5 && size <= maxMessage - 16, 'Invalid uncompressed message size')
    const payload = frame.subarray(25)
    let bytes: Buffer
    if (codec === 'snappy') bytes = await snappyFrame(payload, 16, size, peer)
    else {
      const data =
        codec === 'zlib'
          ? await decompressZlib(payload, { maxOutputLength: size })
          : await decompressZstd(payload, {
              maxOutputLength: size,
              params: { [constants.ZSTD_d_windowLogMax]: 26 },
            })
      check(data.length === size, 'Incorrect uncompressed message size')
      bytes = Buffer.concat([frame.subarray(0, 16), data])
    }
    stats.decompressor.bytesIn += BigInt(payload.length)
    stats.decompressor.bytesOut += BigInt(size)
    frame.copy(bytes, 4, 4, 12)
    bytes.writeInt32LE(bytes.length)
    bytes.writeInt32LE(opcode, 12)
    return bytes
  }

  async send(bytes: Buffer, codec?: WireCompressor, peer?: WirePeer) {
    const frame = codec ? await this.#pack(bytes, codec, peer) : bytes
    this.#logical.bytesOut += BigInt(bytes.length)
    this.#physical.bytesOut += BigInt(frame.length)
    return frame
  }

  async #pack(bytes: Buffer, codec: WireCompressor, peer?: WirePeer) {
    const source = bytes.subarray(16)
    let frame: Buffer
    if (codec === 'snappy') frame = await snappyFrame(source, 25, undefined, peer)
    else {
      const payload =
        codec === 'zlib'
          ? await compressZlib(source)
          : await compressZstd(source, { pledgedSrcSize: source.length })
      frame = Buffer.concat([Buffer.alloc(25), payload])
    }
    if (frame.length > maxMessage) return bytes
    const { compressor } = this.#stats.get(codec)!
    compressor.bytesIn += BigInt(source.length)
    compressor.bytesOut += BigInt(frame.length - 25)
    frame.writeInt32LE(frame.length)
    bytes.copy(frame, 4, 4, 12)
    frame.writeInt32LE(2012, 12)
    frame.writeInt32LE(bytes.readInt32LE(12), 16)
    frame.writeInt32LE(source.length, 20)
    frame[24] = codecs.indexOf(codec) + 1
    return frame
  }
}
