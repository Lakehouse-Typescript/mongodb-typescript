import { metadataPath, type TimeSeriesOptions } from '../timeseries/timeseries.js'
import {
  geometry,
  pair,
  validWorld,
  lowerBound,
  type Point,
  type Rect,
  type Region,
} from './geometry.js'
import { check, numeric, object, values, type Doc, type IndexKey } from '../values.js'
import type { Index, IndexOptions, IndexSpec } from './indexes.js'
import type { Near } from './geo-query.js'
import { TreeMap } from '../storage/tree.js'

export interface GeoIndex {
  kind: '2d' | '2dsphere'
  columns: number[]
  measurement: boolean
  min: number
  max: number
  bits: number
}
export function geoIndex(
  fields: IndexKey,
  opts: IndexOptions,
  wildcard: boolean,
  series?: TimeSeriesOptions,
) {
  const kinds = Object.values(fields)
  const columns = kinds.flatMap((v, i) => (v === '2d' || v === '2dsphere' ? [i] : []))
  if (!columns.length) return
  const kind = kinds[columns[0]] as GeoIndex['kind']
  check(
    !wildcard && kinds.every((v) => typeof v === 'number' || v === kind),
    'Cannot mix index plugins',
    67,
  )
  const spec: Partial<IndexSpec> = {}
  let min = -180,
    max = 180,
    bits = 26
  const paths = Object.keys(fields)
  const measurement = !!series && !metadataPath(paths[columns[0]], series.metaField)
  if (series) {
    check(
      columns.every(
        (i) =>
          paths[i] !== series.timeField && metadataPath(paths[i], series.metaField) !== measurement,
      ),
      'Invalid time-series spatial index',
      67,
    )
    check(!measurement || kind === '2dsphere', '2d requires a metadata field', 67)
  }
  if (kind === '2d') {
    check(columns.length === 1, 'Only one 2d field is allowed', 16800)
    check(columns[0] === 0, 'The 2d field must come first', 16801)
    for (const k of ['min', 'max', 'bits'] as const)
      if (opts[k] !== undefined) {
        check(numeric(opts[k]), 'Expected a numeric ' + k, 14)
        spec[k] = Number(opts[k])
      }
    min = spec.min ?? min
    max = spec.max ?? max
    bits = Math.trunc(spec.bits ?? bits)
    check(
      bits > 0 && bits <= 32 && min < max && Number.isFinite(max - min),
      'Invalid 2d index bounds',
      72,
    )
  } else {
    const version = opts['2dsphereIndexVersion'] ?? 3
    check(
      numeric(version) && [1, 2, 3].includes(Number(version)),
      'Unsupported sphere index version',
      67,
    )
    check(
      !measurement || Number(version) === 3,
      'Time-series measurement indexes require version 3',
      67,
    )
    // Bucket listings distinguish the original user options from engine defaults.
    if (!measurement || opts['2dsphereIndexVersion'] !== undefined)
      spec['2dsphereIndexVersion'] = Number(version)
  }
  return { geo: { kind, columns, measurement, min, max, bits }, spec }
}

// Interleave the coordinate bits. A quadrant and all its descendants occupy
// one contiguous range in the persistent tree. Retain the full cell coordinates
// after the 52-bit prefix for high precision and unique indexes.
function cell([x, y]: Point, { bits, min, max, kind }: GeoIndex) {
  check(x >= min && x <= max && y >= min && y <= max, 'Point outside the 2d index range', 13027)
  const scale = 2 ** bits
  const quantize = (v: number) => Math.min(scale - 1, Math.floor(((v - min) / (max - min)) * scale))
  const a = quantize(x),
    b = quantize(y)
  let code = 0
  for (let i = bits - 1; i >= Math.max(bits - 26, 0); i--)
    code = code * 4 + ((a >>> i) & 1) * 2 + ((b >>> i) & 1)
  return kind === '2d' ? [code, a, b] : [code, x, y]
}
function spatialValues(v: any, geo: GeoIndex, version?: number): any[][] {
  if (v == null || ((object(v) || Array.isArray(v)) && !Object.keys(v).length)) return []
  if (geo.kind === '2d') {
    if (!object(v) && !Array.isArray(v)) return []
    const items = Object.values(v)
    const locations = numeric(items[0]) ? [v] : items
    return locations.map((p) => {
      check(object(p) || Array.isArray(p), 'Expected a location object', 16804)
      check(Object.values(p).length >= 2, 'Expected two coordinates', 13068)
      return cell(pair(p, false, 13026), geo)
    })
  }
  if (geo.measurement) {
    const g = geometry(v, false, 183934)
    check(!g.json || v.type === 'Point', 'Time-series measurement indexes require points', 183493)
    const point = g.parts[0].rings[0][0]
    check(validWorld(point), 'Measurement coordinates out of range', 167551)
    return [cell(point, geo)]
  }
  const g = geometry(v, true, 16755)
  if (version === 1) check(g.parts.length === 1, 'Invalid geometry for index version 1', 16755)
  // Keep extended shapes in an overflow range. Exact arc and polygon checks
  // cover interiors and edges that cross cells without containing a vertex.
  if (g.parts.some((p) => p.kind !== 'point')) return [[-1, v]]
  return g.parts.map((p) => cell(p.rings[0][0], geo))
}
export function geoEntries(index: Index, row: Doc, markMultiKey: (column: number) => void) {
  const geo = index.geo!
  let present = false
  const columns = index.pattern.paths.map((path, i) => {
    const vs = values(row, path)
    if (geo.columns.includes(i)) {
      const keys = vs.flatMap((v) => spatialValues(v, geo, index.spec['2dsphereIndexVersion']))
      if (keys.length) present = true
      return keys.length ? keys : [[-1, null]]
    }
    const items = vs.flatMap((v) => (geo.kind === '2dsphere' && Array.isArray(v) ? v : [v ?? null]))
    return items.length ? items : [null]
  })
  if (!present && index.spec['2dsphereIndexVersion'] !== 1) return []
  let keys: any[][] = [[]]
  for (const [i, column] of columns.entries()) {
    // Extended spherical shapes can cover many cells in MongoDB even when
    // represented by a single overflow entry here.
    if (
      column.length > 1 ||
      (geo.columns.includes(i) && column[0][0] === -1 && column[0][1] != null)
    )
      markMultiKey(i)
    check(keys.length * column.length <= 100000, 'Too many index keys', 17280)
    keys = keys.flatMap((k) => column.map((v) => [...k, v]))
  }
  return keys
}
export function geoOrder(geo: GeoIndex, order: (a: any[], b: any[]) => number) {
  const i = geo.columns[0]
  return (a: any[], b: any[]) => a[i][0] - b[i][0] || order(a, b)
}
type Cell = Rect & { lo: number; span: number }
function* children(r: Cell): Generator<Cell> {
  const span = r.span / 4,
    mx = (r.x + r.right) / 2,
    my = (r.y + r.top) / 2
  for (let q = 0; q < 4; q++)
    yield {
      lo: r.lo + q * span,
      span,
      x: q & 2 ? mx : r.x,
      right: q & 2 ? r.right : mx,
      y: q & 1 ? my : r.y,
      top: q & 1 ? r.top : my,
    }
}
export function* spatialScan(
  index: Index,
  path: string,
  region?: Region,
  near?: Near,
  cutoff?: () => number,
): Generator<[number, any[]]> {
  const { columns, min, max, bits } = index.geo!,
    col = columns[0]
  const tree = index.buckets
  const bound = (lo: number, span: number) => (k: any[]) =>
    k[col][0] < lo ? -1 : k[col][0] >= lo + span ? 1 : 0
  function* visit(locate: (k: any[]) => number): Generator<[number, any[]]> {
    for (const [, ids] of tree.range(locate)) yield* ids
  }
  if ((!region && !near) || index.pattern.paths[col] !== path) {
    yield* visit(() => 0)
    return
  }
  yield* visit(bound(-1, 1))
  const queue = new TreeMap<[number, number], Cell>((a, b) => a[0] - b[0] || a[1] - b[1])
  const add = (r: Cell) => {
    if (region && !region.overlaps(r)) return
    const d = near ? lowerBound(r, near.point, near.spherical) * near.scale : 0
    if (d <= (cutoff?.() ?? Infinity) && tree.rangeSize(bound(r.lo, r.span)))
      queue.set([d, r.lo], r)
  }
  add({ lo: 0, span: 4 ** Math.min(bits, 26), x: min, right: max, y: min, top: max })
  while (queue.size) {
    const [key, r] = queue.seek(() => 0)!
    queue.delete(key)
    if (key[0] > (cutoff?.() ?? Infinity)) break
    const locate = bound(r.lo, r.span)
    if (r.span === 1 || tree.rangeSize(locate) <= 8) yield* visit(locate)
    else for (const child of children(r)) add(child)
  }
}
