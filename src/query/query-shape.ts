import {
  Code,
  DBPointer,
  Binary,
  BSONRegExp,
  BSONType,
  hex,
  ObjectId,
  serialize,
  Timestamp,
} from '../bson/bson.js'
import { family, object, own, put, type, type Doc } from '../values.js'
import { isRegex, patternParts } from './patterns.js'

const flags = [
  'singleBatch',
  'allowDiskUse',
  'returnKey',
  'showRecordId',
  'tailable',
  'awaitData',
  'mirrored',
  'oplogReplay',
]
const encoder = new TextEncoder()
const entries = (doc: Doc, fn: (v: any, key: string) => any) =>
  Object.fromEntries(Object.entries(doc).map(([k, v]) => [k, fn(v, k)]))

function hasReference(value: any): boolean {
  if (typeof value === 'string') return value.startsWith('$')
  if (Array.isArray(value)) return value.some(hasReference)
  if (!object(value) || Object.hasOwn(value, '$literal') || Object.hasOwn(value, '$const'))
    return false
  return Object.values(value).some(hasReference)
}

// Query settings distinguish BSON literal types and preserve predicate order.
// The plan cache has a separate, index-dependent encoding.
class Shape {
  #db = ''
  constructor(private debug: boolean) {}
  literal(v: any): any {
    const kind = family(v)
    if (Array.isArray(v)) {
      if (!v.length) return this.debug ? '[]' : []
      if (v.some((item) => type(item) !== type(v[0])))
        return this.debug ? '?array<>' : [2, 'or more types']
      return this.debug
        ? '?array<?' + family(v[0]) + '>'
        : [Array.isArray(v[0]) ? [] : this.literal(v[0])]
    }
    if (this.debug) return '?' + (kind === 'missing' ? 'undefined' : kind)
    switch (kind) {
      case 'javascript':
        return new Code('return ?;')
      case 'javascriptWithScope':
        return new Code('return ?;', {})
      case 'dbPointer':
        return new DBPointer('?.?', new ObjectId('ffffffffffffffffffffffff'))
      case 'string':
        return '?'
      case 'number':
        return 1
      case 'object':
        return { '?': '?' }
      case 'objectId':
        return new ObjectId('ffffffffffffffffffffffff')
      case 'bool':
        return true
      case 'binData':
        return new Binary(new Uint8Array())
      case 'date':
        return new Date(0)
      case 'timestamp':
        return new Timestamp(0n)
      case 'regex':
        return new BSONRegExp('/?/')
      default:
        return v
    }
  }
  expr(v: any): any {
    if (typeof v === 'string' && v.startsWith('$')) return v
    if (Array.isArray(v))
      return v.map((x) => {
        const arg = this.expr(x)
        return object(arg) && Object.hasOwn(arg, '$const') ? arg.$const : arg
      })
    if (object(v)) {
      if (Object.hasOwn(v, '$literal') || Object.hasOwn(v, '$const')) {
        const value = this.literal(Object.values(v)[0])
        return this.debug ? value : { $const: value }
      }
      return entries(v, (x) => this.expr(x))
    }
    const value = this.literal(v)
    return this.debug ? value : { $const: value }
  }
  operators(value: Doc): Doc[] {
    const parts: Doc[] = []
    for (const [op, arg] of Object.entries(value)) {
      if (op === '$options') continue
      if (op === '$ne' || op === '$nin' || (op === '$exists' && !arg)) {
        parts.push({
          $not: { [op === '$ne' ? '$eq' : op === '$nin' ? '$in' : '$exists']: this.literal(arg) },
        })
      } else if (op === '$not') parts.push({ $not: Object.assign({}, ...this.conditions(arg)) })
      else if (op === '$regex') {
        const options = value.$options ?? (isRegex(arg) ? patternParts(arg).options : '')
        parts.push({
          $regex: this.debug ? '?string' : '\\?',
          ...(options && { $options: this.debug ? '?string' : 'i' }),
        })
      } else if (op === '$type') {
        const types = (Array.isArray(arg) ? arg : [arg]).map((n) =>
          typeof n === 'string' ? (own(BSONType, n) ?? n) : n,
        )
        const sorted = [...new Set(types)].sort((a, b) =>
          a === 'number' ? -1 : b === 'number' ? 1 : Number(a) - Number(b),
        )
        parts.push({ $type: sorted })
      } else if (op.startsWith('$bits')) {
        // Bit predicates serialize the positions, regardless of the input mask format.
        const nonempty = Array.isArray(arg)
          ? arg.length
          : arg instanceof Binary
            ? arg.buffer.some(Boolean) || (arg.sub_type === 2 && arg.length())
            : arg instanceof Uint8Array
              ? arg.some(Boolean)
              : Number(arg) !== 0
        parts.push({ [op]: this.literal(nonempty ? [1] : []) })
      } else if (op === '$elemMatch' && object(arg)) {
        const leaf =
          Object.keys(arg)[0]?.startsWith('$') &&
          !['$and', '$or', '$nor'].includes(Object.keys(arg)[0])
        parts.push({
          $elemMatch: leaf ? Object.assign({}, ...this.operators(arg)) : this.filter(arg),
        })
      } else if (op === '$all' && Array.isArray(arg))
        parts.push(...arg.flatMap((v) => this.conditions(v)))
      else if (op === '$mod' && Array.isArray(arg))
        parts.push({ [op]: arg.map((v) => this.literal(v)) })
      else parts.push({ [op]: this.literal(arg) })
    }
    return parts
  }
  conditions(value: any): Doc[] {
    if (isRegex(value)) return this.operators({ $regex: value })
    if (object(value) && Object.keys(value)[0]?.startsWith('$')) return this.operators(value)
    return [{ $eq: this.literal(value) }]
  }
  field(path: string, v: any): Doc[] {
    if (!object(v) || !Object.keys(v)[0]?.startsWith('$') || !('$all' in v || '$not' in v))
      return this.conditions(v).map((cond) => ({ [path]: cond }))
    const parts: Doc[] = []
    for (const [op, arg] of Object.entries(v)) {
      if (op === '$all' && Array.isArray(arg)) {
        parts.push(
          arg.length
            ? { $and: arg.flatMap((x) => this.field(path, x)) }
            : { $alwaysFalse: this.literal(1) },
        )
      } else if (op === '$not' && object(arg) && this.conditions(arg).length > 1) {
        parts.push({ $nor: [{ $and: this.field(path, arg) }] })
      } else if (op !== '$options') {
        const ops = op === '$regex' ? { $regex: arg, $options: v.$options } : { [op]: arg }
        for (const cond of this.operators(ops)) parts.push({ [path]: cond })
      }
    }
    return parts
  }
  filter(doc: Doc): Doc {
    const parts: Doc[] = []
    for (const [k, v] of Object.entries(doc)) {
      if (k === '$comment') continue
      if (['$and', '$or', '$nor'].includes(k) && Array.isArray(v))
        parts.push({ [k]: v.map((child) => this.filter(child)) })
      else if (k === '$expr') parts.push({ [k]: this.expr(v) })
      else if (k === '$text')
        parts.push({
          $text: {
            $search: this.literal(''),
            $language: this.literal(''),
            $caseSensitive: this.literal(false),
            $diacriticSensitive: this.literal(false),
          },
        })
      else if (k.startsWith('$')) parts.push({ [k]: this.literal(v) })
      else parts.push(...this.field(k, v))
    }
    return parts.length > 1 ? { $and: parts } : (parts[0] ?? {})
  }
  projection(doc: Doc, aggregate = false) {
    const result: Doc = {}
    let include = false
    for (const [field, v] of Object.entries(doc)) {
      const parts = field.split('.')
      let target = result
      for (const part of parts.slice(0, -1)) {
        if (!object(own(target, part))) put(target, part, {})
        target = target[part]
      }
      const value = typeof v === 'boolean' || family(v) === 'number' ? !!Number(v) : this.expr(v)
      if (value !== false && field !== '_id') include = true
      put(target, parts.at(-1)!, value)
    }
    if (aggregate || include) {
      const id = result._id ?? true
      if (aggregate) {
        delete result._id
        // Aggregation emits inclusions before expressions and places an
        // included _id first. The serialization order participates in both hashes.
        const parts = Object.entries(result)
        const fields = Object.fromEntries([
          ...parts.filter(([, v]) => typeof v === 'boolean'),
          ...parts.filter(([, v]) => typeof v !== 'boolean'),
        ])
        return include && id === true ? { _id: id, ...fields } : { ...fields, _id: id }
      }
      result._id = id
    }
    return result
  }
  pipeline(steps: Doc[]): Doc[] {
    const out: Doc[] = []
    for (const stage of steps) {
      if (!object(stage) || !Object.keys(stage).length) continue
      const [op, v] = Object.entries(stage)[0]
      switch (op) {
        case '$queryStats':
          out.push({
            $queryStats: v?.transformIdentifiers
              ? {
                  transformIdentifiers: {
                    algorithm: v.transformIdentifiers.algorithm,
                    hmacKey: this.literal(v.transformIdentifiers.hmacKey),
                  },
                }
              : {},
          })
          break
        case '$documents': {
          // The server expands $documents into a single seed and three transforms.
          const docs =
            Array.isArray(v) && !hasReference(v) ? this.expr({ $const: v }) : this.expr(v)
          out.push(
            { $queue: this.literal([{}]) },
            { $project: { _id: true, _tempDocumentsField: docs } },
            { $unwind: { path: '$_tempDocumentsField' } },
            { $replaceRoot: { newRoot: '$_tempDocumentsField' } },
          )
          break
        }
        case '$match':
          out.push({ $match: this.filter(v ?? {}) })
          break
        case '$sort':
          out.push({ $sort: v })
          break
        case '$skip':
        case '$limit':
          out.push({ [op]: this.literal(v) })
          break
        case '$sample':
          out.push({ $sample: { size: this.literal(v?.size) } })
          break
        case '$project':
          out.push({ $project: this.projection(v ?? {}, true) })
          break
        case '$unset':
          out.push({
            $project: this.projection(
              Object.fromEntries((Array.isArray(v) ? v : [v]).map((k) => [k, 0])),
              true,
            ),
          })
          break
        case '$sortByCount':
          out.push(
            { $group: { _id: this.expr(v), count: { $sum: this.expr(1) } } },
            { $sort: { count: -1 } },
          )
          break
        case '$group':
          if (object(v)) {
            const { _id, ...fields } = v
            out.push({
              $group: {
                _id: this.expr(_id),
                ...entries(fields, (acc) =>
                  object(acc) && Object.hasOwn(acc, '$count')
                    ? { $sum: this.expr(1) }
                    : this.expr(acc),
                ),
              },
            })
          } else out.push(stage)
          break
        case '$count':
          out.push(
            { $group: { _id: this.expr(null), [v]: { $sum: this.expr(1) } } },
            { $project: { [v]: true, _id: false } },
          )
          break
        case '$set':
        case '$addFields':
          out.push({ [op]: this.expr(v) })
          break
        case '$unwind':
          out.push({
            $unwind: {
              path: typeof v === 'string' ? v : v?.path,
              ...(v?.preserveNullAndEmptyArrays && {
                preserveNullAndEmptyArrays: this.literal(true),
              }),
              ...(v?.includeArrayIndex && { includeArrayIndex: v.includeArrayIndex }),
            },
          })
          break
        case '$replaceWith':
          out.push({ $replaceRoot: { newRoot: this.expr(v) } })
          break
        case '$lookup':
          out.push({
            $lookup: {
              from: v?.from,
              as: v?.as,
              localField: v?.localField,
              foreignField: v?.foreignField,
              ...(Array.isArray(v?.pipeline) &&
                (!v.localField || v.pipeline.length) && {
                  let: this.expr(v.let ?? {}),
                  pipeline: this.pipeline(v.pipeline),
                }),
            },
          })
          break
        case '$facet':
          out.push({ $facet: entries(v ?? {}, (p) => (Array.isArray(p) ? this.pipeline(p) : [])) })
          break
        case '$unionWith':
          out.push({
            $unionWith: {
              coll: typeof v === 'string' ? v : v?.coll,
              pipeline: Array.isArray(v?.pipeline) ? this.pipeline(v.pipeline) : [],
            },
          })
          break
        case '$out': {
          const dest = typeof v === 'string' ? { coll: v } : v
          out.push({
            $out: {
              coll: dest.coll,
              db: dest.db ?? this.#db,
              ...(dest.timeseries && { timeseries: dest.timeseries }),
            },
          })
          break
        }
        case '$merge': {
          const spec = typeof v === 'string' ? { into: v } : v
          const dest = typeof spec.into === 'string' ? { coll: spec.into } : spec.into
          const when = spec.whenMatched ?? 'merge'
          const on = spec.on ?? '_id'
          out.push({
            $merge: {
              into: { db: dest.db ?? this.#db, coll: dest.coll },
              on: Array.isArray(on) && on.length === 1 ? on[0] : on,
              ...(Array.isArray(when) && { let: this.expr(spec.let ?? { new: '$$ROOT' }) }),
              whenMatched: Array.isArray(when) ? this.pipeline(when) : when,
              whenNotMatched: spec.whenNotMatched ?? 'insert',
            },
          })
          break
        }
        default:
          out.push({ [op]: this.expr(v) })
      }
    }
    return out
  }
  build(cmd: Doc): Doc {
    this.#db = cmd.$db
    const command = Object.keys(cmd)[0]
    const coll = cmd[command] === 1 ? '$cmd.aggregate' : cmd[command]
    const result: Doc = { cmdNs: { db: cmd.$db, coll } }
    if (cmd.collation && Object.keys(cmd.collation).length) result.collation = cmd.collation
    if (cmd.let)
      result.let = entries(cmd.let, (v) =>
        Array.isArray(v) && !hasReference(v) ? this.expr({ $const: v }) : this.expr(v),
      )
    result.command = command
    if (command === 'aggregate') {
      result.pipeline = this.pipeline(Array.isArray(cmd.pipeline) ? cmd.pipeline : [])
      if (cmd.allowDiskUse != null) result.allowDiskUse = cmd.allowDiskUse
    } else if (command === 'distinct') {
      result.key = cmd.key
      if (cmd.query && Object.keys(cmd.query).length) result.query = this.filter(cmd.query)
    } else {
      result.filter = this.filter(cmd.filter ?? {})
      if (cmd.projection && Object.keys(cmd.projection).length)
        result.projection = this.projection(cmd.projection)
      for (const k of ['max', 'min'])
        if (cmd[k] && Object.keys(cmd[k]).length)
          result[k] = entries(cmd[k], (v) => this.literal(v))
      if (cmd.sort && Object.keys(cmd.sort).length) result.sort = cmd.sort
      for (const k of ['limit', 'skip']) if (cmd[k] != null) result[k] = this.literal(cmd[k])
      for (const k of flags) if (cmd[k] != null) result[k] = cmd[k]
    }
    return result
  }
}
export function representativeShape(cmd: Doc) {
  return new Shape(false).build(cmd)
}
export function shapeLiteral(value: unknown, debug: boolean) {
  return new Shape(debug).literal(value)
}
export function debugShape(cmd: Doc) {
  return new Shape(true).build(cmd)
}
export async function queryHash(cmd: Doc) {
  const shaped = representativeShape(cmd)
  const { command, cmdNs } = shaped
  const ns = encoder.encode(cmdNs.db + '.' + cmdNs.coll)
  const parts: Uint8Array[] = []
  if (command === 'aggregate') parts.push(serialize(shaped))
  else if (command === 'distinct') {
    parts.push(
      encoder.encode(command),
      new Uint8Array(2),
      ns,
      encoder.encode('\0' + shaped.key + '\0'),
      serialize(shaped.collation ?? {}),
      serialize(shaped.query ?? {}),
    )
  } else {
    let fields = 0
    for (const k of flags) fields = (fields | (shaped[k] == null ? 0 : shaped[k] ? 3 : 2)) << 2
    fields |= Number(cmd.skip != null) | (Number(cmd.limit != null) << 1)
    const options = new Uint8Array(4)
    new DataView(options.buffer).setUint32(0, (fields << 1) | 1, true)
    parts.push(encoder.encode(command), options, ns)
    for (const field of ['min', 'max', 'sort', 'collation', 'let', 'filter', 'projection'])
      parts.push(serialize(shaped[field] ?? {}))
  }
  const bytes = new Uint8Array(parts.reduce((n, b) => n + b.length, 0))
  let at = 0
  for (const part of parts) {
    bytes.set(part, at)
    at += part.length
  }
  return hex(new Uint8Array(await crypto.subtle.digest('SHA-256', bytes))).toUpperCase()
}
