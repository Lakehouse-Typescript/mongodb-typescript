import { Binary } from '../bson/bson.js'
import { parseManifest, digest } from './replica-segments.js'
import { readSnapshot } from '../storage/storage.js'
import { check } from '../values.js'
import type { Membership } from './peer-membership.js'

type Header = ReturnType<typeof parseManifest>
export interface Window {
  start: number
  index: number
  at: Date
}
interface Position {
  index: number
  at: Date
  data?: Binary
}
export interface Frame extends Position {
  header?: Header
}
export function maxDelay(config?: Membership) {
  return Math.max(0, ...(config?.members.map((m) => (m.arbiter ? 0 : (m.delay ?? 0))) ?? []))
}
export function needsDelay(config?: Membership) {
  return maxDelay(config) > 0 || !!config?.previous?.some((m) => !m.arbiter && m.delay)
}
function valid(ok: unknown): asserts ok {
  check(ok, 'Invalid replica delay history', 14)
}
export function sameData(left?: Binary, right?: Binary) {
  return left === right || (!!left && !!right && digest(left.buffer) === digest(right.buffer))
}
// Only the newest position and the retention boundary travel on a heartbeat.
// A data segment links to its predecessor's manifest even across checkpoints.
export function extendWindow(
  history: Frame[] | undefined,
  base: { point: { index: number; data?: Binary }; header?: Header },
  index: number,
  seconds: number,
) {
  const frames = history ?? [
    { index: base.point.index, at: new Date(0), data: base.point.data, header: base.header },
  ]
  const last = frames.at(-1)!
  const at = new Date(Math.max(Date.now(), +last.at))
  const cutoff = +at - seconds * 1000
  const first = Math.max(
    0,
    frames.findLastIndex((f) => +f.at <= cutoff),
  )
  const window = { index, at, start: frames[first].index }
  return {
    window,
    previous: { index: last.index, at: last.at, data: last.data },
    append(data: Binary, header: Header): Frame[] {
      return [...frames.slice(first), { index, at, data, header }]
    },
  }
}
export async function recoverWindow(
  window: Window,
  index: number,
  data: Binary,
  header: Header,
  known: Frame[] | undefined,
  load: (header: Header, id: string) => Promise<Uint8Array>,
) {
  valid(
    Number.isSafeInteger(window.index) &&
      window.index <= index &&
      Number.isSafeInteger(window.start) &&
      window.start >= 0 &&
      window.start < window.index &&
      window.at instanceof Date &&
      +window.at > 0,
  )
  const frames: Frame[] = []
  let cursor: Frame = { index: window.index, at: window.at, data, header }
  for (;;) {
    const last = known?.at(-1)
    if (
      known &&
      last &&
      cursor.index === last.index &&
      sameData(cursor.data, last.data) &&
      +cursor.at === +last.at
    ) {
      const offset = known.findIndex((f) => f.index === window.start)
      if (offset >= 0) return [...known.slice(offset), ...frames.reverse()]
    }
    frames.push(cursor)
    const current = cursor.header
    if (cursor.index === window.start) {
      if (current) for (const part of current.parts) await load(current, part)
      return frames.reverse()
    }
    valid(current)
    const id = current.parts.at(-1)!
    const segment = await readSnapshot(await load(current, id))
    const previous: Position = segment.previousImage
    valid(
      segment.id === id &&
        previous &&
        Number.isSafeInteger(previous.index) &&
        previous.index < cursor.index &&
        previous.index >= window.start &&
        previous.at instanceof Date &&
        +previous.at >= 0 &&
        +previous.at <= +cursor.at &&
        (previous.data === undefined || previous.data instanceof Binary),
    )
    const prior = previous.data
      ? parseManifest(await readSnapshot(previous.data.buffer))
      : undefined
    valid(!prior || (prior.interval === header.interval && prior.time.compare(current.time) <= 0))
    if (segment.parent)
      valid(
        prior &&
          prior.parts.at(-1) === segment.parent &&
          prior.scope === current.scope &&
          prior.parts.length + 1 === current.parts.length &&
          prior.parts.every(
            (id, i) => current.parts[i] === id && current.hashes[i] === prior.hashes[i],
          ),
      )
    else valid(current.parts.length === 1)
    cursor = { ...previous, header: prior }
  }
}

// The first frame carries a complete manifest. Every successor contributes
// exactly one immutable segment, including the start of a new checkpoint.
export function retainedParts(frames: Frame[] | undefined) {
  const parts = new Map<string, string>()
  if (frames)
    for (const [i, frame] of frames.entries()) {
      const h = frame.header
      if (!h) continue
      if (i === 0) h.parts.forEach((id, j) => parts.set(id, h.hashes[j]))
      else parts.set(h.parts.at(-1)!, h.hashes.at(-1)!)
    }
  return parts
}
export function dueFrame(frames: Frame[], delay: number, applied: number, now = Date.now()) {
  const cutoff = now - delay * 1000
  // Increasing the delay never rolls an already visible operation back.
  let low = 0,
    high = frames.length
  while (low + 1 < high) {
    const mid = (low + high) >>> 1
    if (frames[mid].index <= applied || +frames[mid].at <= cutoff) low = mid
    else high = mid
  }
  return frames[low]
}
