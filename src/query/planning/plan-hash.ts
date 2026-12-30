import type { QueryConfiguration } from '../query-settings.js'
// MongoDB 8.0 classic plans expose the low word of MurmurHash3 x64-128.
// These identifiers are diagnostic. Cache lookups use the full encoded shape.
const u64 = (v: bigint) => BigInt.asUintN(64, v)
const rotate = (v: bigint, n: bigint) => u64(v << n) | (v >> (64n - n))
const c1 = 0x87c37b91114253d5n,
  c2 = 0x4cf5ad432745937fn
function mix(v: bigint) {
  v = u64((v ^ (v >> 33n)) * 0xff51afd7ed558ccdn)
  v = u64((v ^ (v >> 33n)) * 0xc4ceb9fe1a85ec53n)
  return v ^ (v >> 33n)
}
function hash64(s: string, seed = 0n) {
  const bytes = new TextEncoder().encode(s)
  let a = BigInt.asUintN(32, seed),
    b = a
  for (let at = 0; at < bytes.length; at += 16) {
    let x = 0n,
      y = 0n
    const end = Math.min(at + 16, bytes.length)
    for (let i = end - 1; i >= at + 8; i--) y = (y << 8n) | BigInt(bytes[i])
    for (let i = Math.min(end, at + 8) - 1; i >= at; i--) x = (x << 8n) | BigInt(bytes[i])
    a ^= u64(rotate(u64(x * c1), 31n) * c2)
    if (end - at === 16) a = u64((rotate(a, 27n) + b) * 5n + 0x52dce729n)
    b ^= u64(rotate(u64(y * c2), 33n) * c1)
    if (end - at === 16) b = u64((rotate(b, 31n) + a) * 5n + 0x38495ab5n)
  }
  a ^= BigInt(bytes.length)
  b ^= BigInt(bytes.length)
  a = u64(a + b)
  return u64(mix(a) + mix(u64(a + b)))
}
function hash(s: string) {
  return BigInt.asUintN(32, hash64(s))
}
// Solution identifiers describe this engine's physical access path.
export function solutionHash(shape: string, index: string, direction: number, covered: boolean) {
  return BigInt.asIntN(64, hash64(JSON.stringify([shape, index, direction, covered])))
}
function combine(seed: bigint, value: bigint) {
  const factor = 0xc6a4a7935bd1e995n
  const k = u64(value * factor)
  return u64((seed ^ u64((k ^ (k >> 47n)) * factor)) * factor + 0xe6546b64n)
}
function stringKey(value: string, database = false) {
  const bytes = new TextEncoder().encode(value)
  // Database names carry a leading byte with their UTF-8 length.
  let key = database ? combine(0n, BigInt(bytes.length)) : 0n
  for (const byte of bytes) key = combine(key, BigInt(byte > 127 ? byte - 256 : byte))
  return key
}
function patternKey(value: Record<string, unknown>) {
  if (Object.hasOwn(value, '$natural')) return BigInt(Number(value.$natural))
  const bits = new DataView(new ArrayBuffer(8))
  let key = 0n
  for (const [path, dir] of Object.entries(value)) {
    key = hash64(path, combine(key, typeof dir === 'string' ? 15n : 10n))
    if (typeof dir === 'string') key = hash64(dir, key)
    else {
      bits.setFloat64(0, Number(dir))
      key = combine(key, bits.getBigUint64(0))
    }
  }
  return key
}
export function settingsKey(settings?: QueryConfiguration['settings']) {
  const none = 0x12345678n
  const framework = settings?.queryFramework
  let hints = none
  if (settings?.indexHints) {
    hints = 0n
    for (const { ns, allowedIndexes } of settings.indexHints) {
      const namespace = combine(combine(0n, stringKey(ns.db, true)), stringKey(ns.coll))
      let indexes = 0n
      for (const key of allowedIndexes)
        indexes = combine(indexes, typeof key === 'string' ? stringKey(key) : patternKey(key))
      hints = combine(hints, combine(indexes, namespace))
    }
  }
  return combine(
    combine(combine(0n, framework === 'classic' ? 0n : framework === 'sbe' ? 2n : none), hints),
    settings?.reject ? 1n : 0n,
  )
}
const defaults = settingsKey()
function label(n: bigint) {
  return BigInt.asUintN(32, n).toString(16).toUpperCase().padStart(8, '0')
}
export function planHashes(shape: string, discriminators: string, settings = defaults) {
  const value = hash(shape)
  const queryHash = label(value)
  return {
    queryHash,
    planCacheShapeHash: queryHash,
    planCacheKey: label(combine(discriminators ? hash(shape + discriminators) : value, settings)),
  }
}
