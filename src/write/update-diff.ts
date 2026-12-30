import type { ArrayModifier } from './array-modifiers.js'
import { byteLength } from '../bson/utf8.js'
import { calculateObjectSize, serialize } from '../bson/bson.js'
import type { RawUpdateDescription, UpdateDescription } from '../change-streams/changes.js'
import { arrayIndex, compare, equal, get, object, own, put, type Doc } from '../values.js'

// Query equality treats numerically equal BSON types alike. Writes preserve their types.
export function identical(a: any, b: any) {
  if (Object.is(a, b)) return true
  if (!equal(a, b)) return false
  const left = serialize({ v: a }),
    right = serialize({ v: b })
  return left.length === right.length && left.every((byte, i) => byte === right[i])
}

export interface Modifier {
  op: string
  path: string
  arg: any
  applyArray?: ArrayModifier
}
export type ModifierLog = Modifier[] & { multiple?: Set<string> }

// The update tree walks field components in order. Array positions are numeric.
export function comparePaths(x: string, y: string) {
  const a = x.split('.'),
    b = y.split('.')
  for (let i = 0; i < Math.min(a.length, b.length); i++) {
    if (a[i] === b[i]) continue
    if (/^[1-9]/.test(a[i]) && /^[1-9]/.test(b[i])) {
      const delta = byteLength(a[i]) - byteLength(b[i])
      if (delta) return delta
    }
    return compare(a[i], b[i])
  }
  return a.length - b.length
}

function change(diff: Doc, array: boolean, key: string, before: any, after: any) {
  if (array) put(diff, 'u' + key, after)
  else {
    const group = after === undefined ? 'd' : before === undefined ? 'i' : 'u'
    put((diff[group] ??= {}), key, group === 'd' ? false : after)
  }
}

// Section order is part of the serialized delta. Array edits interleave whole
// element updates and nested edits in ascending order of the array index.
function ordered(diff: Doc): Doc {
  if (diff.a === true) {
    const out: Doc = { a: true }
    if (diff.l !== undefined) out.l = diff.l
    const keys = Object.keys(diff).filter((k) => k !== 'a' && k !== 'l')
    keys.sort((a, b) => Number(a.slice(1)) - Number(b.slice(1)))
    for (const key of keys) out[key] = key[0] === 's' ? ordered(diff[key]) : diff[key]
    return out
  }
  const out: Doc = {}
  for (const key of ['d', 'u', 'i']) if (diff[key]) out[key] = diff[key]
  for (const key of Object.keys(diff)) if (key[0] === 's') out[key] = ordered(diff[key])
  return out
}

// MongoDB records a push followed by a trim or sort even when the final
// array equals the original. Unsetting an existing null array slot also writes.
function writesSameValue({ op, path, arg }: Modifier, before: Doc, logging = false) {
  if (op === '$currentDate') return true
  // Arithmetic treats NaN as unequal to itself even when its bytes are identical.
  if (op === '$inc' || op === '$mul') {
    const value = get(before, path)
    return value !== undefined && Number.isNaN(Number(value))
  }
  if (op === '$push' && object(arg) && Object.hasOwn(arg, '$each'))
    // Sorting an empty array can be logged alongside another change, but
    // by itself it leaves the document untouched.
    return (
      arg.$each.length > 0 ||
      (Object.hasOwn(arg, '$sort') && (logging || !!get(before, path)?.length))
    )
  if (op === '$unset' && path.includes('.') && get(before, path) === null)
    return Array.isArray(get(before, path.slice(0, path.lastIndexOf('.'))))
  return false
}

export function changesDocument(before: Doc, after: Doc, update?: 'pipeline' | ModifierLog) {
  return (
    !identical(before, after) ||
    (Array.isArray(update) && update.some((m) => writesSameValue(m, before)))
  )
}

// When several array elements match an array filter, log the whole array if
// several changed, or the individual element if the others were no-ops.
function filteredPaths(actions: ModifierLog, changes: Set<Modifier>) {
  const whole = new Set<string>()
  if (!actions.multiple) return whole
  const first = new Map<string, string>()
  for (const action of changes) {
    const parts = action.path.split('.')
    let parent = parts[0]
    for (let i = 1; i < parts.length; i++) {
      if (actions.multiple.has(parent)) {
        const previous = first.get(parent)
        if (previous !== undefined && previous !== parts[i]) whole.add(parent)
        else first.set(parent, parts[i])
      }
      parent += '.' + parts[i]
    }
  }
  for (const [path, index] of first) if (!whole.has(path)) whole.add(path + '.' + index)
  return whole
}

function modifierDiff(before: Doc, after: Doc, actions: ModifierLog) {
  const diff: Doc = {}
  const changes = new Set(
    actions.filter(
      (action) =>
        writesSameValue(action, before, true) ||
        !identical(get(before, action.path), get(after, action.path)),
    ),
  )
  const whole = filteredPaths(actions, changes)
  function record(path: string) {
    const parts = path.split('.')
    let node = diff,
      a: any = before,
      b: any = after
    for (let i = 0; i < parts.length; i++) {
      const key = parts[i],
        old = own(a, key),
        value = own(b, key)
      const array = Array.isArray(a)
      if (
        i === parts.length - 1 ||
        old === undefined ||
        value === undefined ||
        (whole.size && whole.has(parts.slice(0, i + 1).join('.')))
      ) {
        change(node, array, key, old, value)
        return
      }
      node = node['s' + key] ??= Array.isArray(old) ? { a: true } : {}
      a = old
      b = value
    }
  }
  for (const { op, path, arg } of changes) {
    const previous = get(before, path),
      current = get(after, path)
    if (op === '$rename') {
      if (previous !== undefined) {
        record(arg)
        record(path)
      }
      continue
    }
    if (
      (op === '$push' || op === '$addToSet') &&
      Array.isArray(previous) &&
      Array.isArray(current)
    ) {
      const each = object(arg) && Object.hasOwn(arg, '$each')
      const appended =
        op === '$addToSet' ||
        (previous.length > 0 &&
          (!each ||
            (!Object.hasOwn(arg, '$sort') &&
              (arg.$position === undefined || arg.$position > previous.length) &&
              current.length === previous.length + arg.$each.length)))
      if (appended) {
        for (let i = previous.length; i < current.length; i++) record(path + '.' + i)
        continue
      }
    }
    record(path)
  }
  return diff
}

// Pipeline updates compare the BSON input and output in field order. Nested
// diffs must save space over the new value, and the root reserves 15 bytes
// for the oplog delta metadata used by MongoDB 8.0.
function pipelineDiff(before: Doc, after: Doc, root = false): Doc | undefined {
  const array = Array.isArray(after)
  const diff: Doc = array ? { a: true } : {}
  const bytes = array ? calculateObjectSize({ v: after }) - 8 : calculateObjectSize(after)
  const fits = () => calculateObjectSize(diff) + (root ? 15 : 0) < bytes
  function edit(key: string, old: any, value: any) {
    if (identical(old, value)) return
    if ((object(old) && object(value)) || (Array.isArray(old) && Array.isArray(value))) {
      const child = pipelineDiff(old, value)
      if (child) {
        diff['s' + key] = child
        return
      }
    }
    change(diff, array, key, old, value)
  }
  if (array) {
    if (after.length < before.length) diff.l = after.length
    for (let i = 0; i < after.length; i++) edit(String(i), before[i], after[i])
  } else {
    const prior = Object.keys(before),
      next = Object.keys(after)
    const deleted: string[] = []
    let i = 0,
      j = 0
    while (i < prior.length && j < next.length) {
      const key = prior[i++]
      if (key !== next[j]) {
        deleted.push(key)
        continue
      }
      j++
      edit(key, before[key], after[key])
    }
    for (; i < prior.length; i++) change(diff, false, prior[i], before[prior[i]], undefined)
    for (; j < next.length; j++) change(diff, false, next[j], undefined, after[next[j]])
    for (const key of deleted.sort(compare))
      if (!Object.hasOwn(after, key)) change(diff, false, key, before[key], undefined)
  }
  return fits() ? diff : undefined
}

export function updateDelta(
  before: Doc,
  after: Doc,
  update: 'pipeline' | ModifierLog,
): RawUpdateDescription | undefined {
  const diff =
    update === 'pipeline' ? pipelineDiff(before, after, true) : modifierDiff(before, after, update)
  if (diff) return { $v: 2, diff: ordered(diff) }
}

// Expand the stored delta at read time, keeping literal numeric object keys
// distinct from numeric array positions in disambiguatedPaths.
export function describeUpdate(raw: RawUpdateDescription): UpdateDescription {
  const result: UpdateDescription = { updatedFields: {}, removedFields: [], truncatedArrays: [] }
  function path(parts: (string | number)[]) {
    const field = parts.join('.')
    if (
      parts.some(
        (part, i) =>
          typeof part === 'string' && (part.includes('.') || (i > 0 && arrayIndex(part))),
      )
    )
      put((result.disambiguatedPaths ??= {}), field, parts)
    return field
  }
  function visit(node: Doc, parts: (string | number)[]) {
    if (node.a === true) {
      if (node.l !== undefined) result.truncatedArrays.push({ field: path(parts), newSize: node.l })
      for (const [name, value] of Object.entries(node)) {
        if (name === 'a' || name === 'l') continue
        const next = [...parts, Number(name.slice(1))]
        if (name[0] === 's') visit(value, next)
        else put(result.updatedFields, path(next), value)
      }
      return
    }
    for (const [group, fields] of Object.entries(node)) {
      if (group[0] === 's') visit(fields, [...parts, group.slice(1)])
      else
        for (const [name, value] of Object.entries(fields as Doc)) {
          const key = path([...parts, name])
          if (group === 'd') result.removedFields.push(key)
          else put(result.updatedFields, key, value)
        }
    }
  }
  visit(raw.diff, [])
  return result
}

// Historical post-images apply the delta to the pre-image. In particular,
// an insert-only section preserves existing key positions. A mixed
// section moves inserted keys to the end. Copy only the paths that were touched.
export function postImage(before: Doc, diff: Doc, root = true): Doc {
  if (diff.a === true) {
    const array = before.slice()
    if (diff.l !== undefined) array.length = diff.l
    for (const [key, value] of Object.entries(diff)) {
      if (key === 'a' || key === 'l') continue
      const index = Number(key.slice(1))
      while (array.length < index) array.push(null)
      array[index] = key[0] === 's' ? postImage(array[index], value, false) : value
    }
    return array
  }
  const row = { ...before }
  for (const key of Object.keys(diff.d ?? {})) if (!root || key !== '_id') delete row[key]
  if (diff.i && Object.keys(diff).length > 1) {
    for (const key of Object.keys(diff.i)) if (!root || key !== '_id') delete row[key]
  }
  for (const fields of [diff.u, diff.i]) {
    if (fields) for (const [key, value] of Object.entries(fields)) put(row, key, value)
  }
  for (const [name, child] of Object.entries(diff)) {
    if (name[0] !== 's') continue
    const key = name.slice(1)
    put(row, key, postImage(own(before, key), child, false))
  }
  return row
}
