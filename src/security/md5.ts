import { hex, Long } from '../bson/bson.js'

// Shared by MongoDB's hashed index format and dbHash. Both consume BSON
// incrementally, so each digest only keeps a single block in memory.
const rotation = [7, 12, 17, 22, 5, 9, 14, 20, 4, 11, 16, 23, 6, 10, 15, 21]
const constants = Int32Array.from({ length: 64 }, (_, i) =>
  Math.floor(2 ** 32 * Math.abs(Math.sin(i + 1))),
)
export class MD5 {
  private a = 0x67452301
  private b = 0xefcdab89
  private c = 0x98badcfe
  private d = 0x10325476
  private length = 0
  private block = new Uint8Array(64)
  private view = new DataView(this.block.buffer)
  private compress() {
    let { a, b, c, d } = this
    for (let i = 0; i < 64; i++) {
      const round = i >>> 4
      const f =
        round === 0
          ? (b & c) | (~b & d)
          : round === 1
            ? (b & d) | (c & ~d)
            : round === 2
              ? b ^ c ^ d
              : c ^ (b | ~d)
      const k = (round === 0 ? i : round === 1 ? 5 * i + 1 : round === 2 ? 3 * i + 5 : 7 * i) & 15
      const n = (a + f + constants[i] + this.view.getInt32(k * 4, true)) | 0
      const r = rotation[round * 4 + (i & 3)]
      a = d
      d = c
      c = b
      b = (b + ((n << r) | (n >>> (32 - r)))) | 0
    }
    this.a = (this.a + a) | 0
    this.b = (this.b + b) | 0
    this.c = (this.c + c) | 0
    this.d = (this.d + d) | 0
  }
  byte(n: number) {
    this.block[this.length++ & 63] = n
    if (!(this.length & 63)) this.compress()
  }
  int(n: number) {
    for (let i = 0; i < 4; i++) this.byte(n >>> (8 * i))
  }
  raw(data: Uint8Array) {
    for (let i = 0; i < data.length;) {
      const offset = this.length & 63
      const size = Math.min(data.length - i, 64 - offset)
      this.block.set(data.subarray(i, i + size), offset)
      i += size
      this.length += size
      if (offset + size === 64) this.compress()
    }
  }
  private finalize() {
    const bits = BigInt(this.length) * 8n
    this.byte(0x80)
    if ((this.length & 63) > 56) {
      this.block.fill(0, this.length & 63)
      this.compress()
      this.length = 0
    }
    this.block.fill(0, this.length & 63, 56)
    this.view.setBigUint64(56, bits, true)
    this.compress()
  }
  low64() {
    this.finalize()
    return new Long(this.a, this.b)
  }
  hex() {
    this.finalize()
    this.view.setInt32(0, this.a, true)
    this.view.setInt32(4, this.b, true)
    this.view.setInt32(8, this.c, true)
    this.view.setInt32(12, this.d, true)
    return hex(this.block.subarray(0, 16))
  }
}
