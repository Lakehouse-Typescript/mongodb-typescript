import { check, object, numeric, type Doc } from '../values.js'

export type Point = [number, number]
type Vector = [number, number, number]
export type Part = { kind: 'point' | 'line' | 'polygon'; rings: Point[][]; strict?: boolean }
export interface Geometry {
  parts: Part[]
  value: any
  json: boolean
}
export const radians = Math.PI / 180
export const earthRadius = 6378100
const eps = 1e-12
const vertices = (part: Part) => part.rings.flat()
function unit([x, y]: Point): Vector {
  const lat = y * radians,
    lon = x * radians
  return [Math.cos(lat) * Math.cos(lon), Math.cos(lat) * Math.sin(lon), Math.sin(lat)]
}
function dot(a: Vector, b: Vector) {
  return a[0] * b[0] + a[1] * b[1] + a[2] * b[2]
}
function cross(a: Vector, b: Vector): Vector {
  return [a[1] * b[2] - a[2] * b[1], a[2] * b[0] - a[0] * b[2], a[0] * b[1] - a[1] * b[0]]
}
function scale(a: Vector, k: number): Vector {
  return [a[0] * k, a[1] * k, a[2] * k]
}
function length(a: Vector) {
  return Math.hypot(...a)
}
function angle(a: Vector, b: Vector) {
  return Math.atan2(length(cross(a, b)), dot(a, b))
}
export function arc(a: Point, b: Point) {
  const lat = ((a[1] - b[1]) * radians) / 2,
    lon = ((a[0] - b[0]) * radians) / 2
  const h =
    Math.sin(lat) ** 2 + Math.sin(lon) ** 2 * Math.cos(a[1] * radians) * Math.cos(b[1] * radians)
  return h > 0.99 ? angle(unit(a), unit(b)) : 2 * Math.asin(Math.sqrt(Math.max(0, h)))
}
function fromUnit(v: Vector): Point {
  return [Math.atan2(v[1], v[0]) / radians, Math.atan2(v[2], Math.hypot(v[0], v[1])) / radians]
}
function between(p: Vector, a: Vector, b: Vector, n: Vector) {
  const tol = -eps * length(n)
  return dot(cross(a, p), n) >= tol && dot(cross(p, b), n) >= tol
}
function segmentDistance(point: Point, start: Point, end: Point) {
  const p = unit(point),
    a = unit(start),
    b = unit(end),
    n = cross(a, b)
  const size = length(n)
  if (size > 0 && between(p, a, b, n)) return Math.asin(Math.min(1, Math.abs(dot(p, n)) / size))
  return Math.min(angle(a, p), angle(b, p))
}
type Edge = [Point, Point]
function* edges(part: Part): Generator<Edge> {
  if (part.kind === 'point') return
  for (const ring of part.rings) for (let i = 1; i < ring.length; i++) yield [ring[i - 1], ring[i]]
}
function crossing([start, end]: Edge, [left, right]: Edge): Point | undefined {
  const a = unit(start),
    b = unit(end),
    c = unit(left),
    d = unit(right)
  const n = cross(a, b),
    m = cross(c, d),
    axis = cross(n, m)
  const size = length(axis)
  if (size <= eps * length(n) * length(m)) return
  for (const sign of [1, -1]) {
    const p = scale(axis, sign / size)
    if (between(p, a, b, n) && between(p, c, d, m)) return fromUnit(p)
  }
}
function same(a: Point, b: Point) {
  return a[0] === b[0] && a[1] === b[1]
}
function planarInside([x, y]: Point, ring: Point[]) {
  let inside = false
  for (let i = 0, j = ring.length - 1; i < ring.length; j = i++) {
    const [ax, ay] = ring[j],
      [bx, by] = ring[i]
    if (
      (x - ax) * (by - ay) === (y - ay) * (bx - ax) &&
      x >= Math.min(ax, bx) &&
      x <= Math.max(ax, bx) &&
      y >= Math.min(ay, by) &&
      y <= Math.max(ay, by)
    )
      return true
    if (ay > y !== by > y && x < ax + ((bx - ax) * (y - ay)) / (by - ay)) inside = !inside
  }
  return inside
}
// Wind around the tangent plane at the query point. The signed area selects
// the smaller side of the sphere even across the date line or around a pole.
function ringPosition(point: Point, ring: Point[], strict = false) {
  const p = unit(point),
    base = unit(ring[0])
  let winding = 0,
    area = 0
  for (let i = 1; i < ring.length; i++) {
    if (segmentDistance(point, ring[i - 1], ring[i]) <= eps) return 0
    const a = unit(ring[i - 1]),
      b = unit(ring[i]),
      n = cross(a, b)
    winding += Math.atan2(dot(p, n), dot(a, b) - dot(a, p) * dot(b, p))
    area += 2 * Math.atan2(dot(base, n), 1 + dot(base, a) + dot(a, b) + dot(b, base))
  }
  if (Math.abs(area) > 2 * Math.PI) area -= Math.sign(area) * 4 * Math.PI
  const enclosed = Math.abs(winding) > Math.PI && winding * area > 0
  return enclosed !== (strict && area < 0) ? 1 : -1
}
function contains(part: Part, p: Point): boolean {
  if (part.kind === 'point') return same(part.rings[0][0], p)
  if (part.kind === 'line') {
    for (const [a, b] of edges(part)) if (segmentDistance(p, a, b) <= eps) return true
    return false
  }
  const side = ringPosition(p, part.rings[0], part.strict)
  if (side <= 0) return side === 0
  return !part.rings.slice(1).some((h) => ringPosition(p, h) > 0)
}
// Partition each great-circle edge at boundary crossings. Interior samples
// distinguish an overlap from two polygons sharing only an edge or vertex.
function* splitEdges(part: Part, area: Part[]) {
  for (const edge of edges(part)) {
    const [a, b] = edge,
      cuts = [a, b]
    for (const region of area)
      for (const boundary of edges(region)) {
        const hit = crossing(edge, boundary)
        if (hit) cuts.push(hit)
      }
    cuts.sort((l, r) => arc(a, l) - arc(a, r))
    for (let i = 1; i < cuts.length; i++) {
      const x = unit(cuts[i - 1]),
        y = unit(cuts[i]),
        normal = cross(x, y)
      if (length(normal) <= eps) continue
      const mid: Vector = [x[0] + y[0], x[1] + y[1], x[2] + y[2]]
      yield { mid, normal }
    }
  }
}
function* interiorSamples(part: Part, area: Part[]) {
  for (const { mid, normal } of splitEdges(part, area)) {
    const n = scale(normal, Math.min(1e-9, length(normal) / 16) / length(normal))
    for (const sign of [-1, 1]) {
      const p = fromUnit([mid[0] + sign * n[0], mid[1] + sign * n[1], mid[2] + sign * n[2]])
      if (contains(part, p)) yield p
    }
  }
}
function lineInside(region: Part, p: Point) {
  return (
    ringPosition(p, region.rings[0], region.strict) >= 0 &&
    region.rings.slice(1).every((h) => ringPosition(p, h) < 0)
  )
}
function intersects(a: Part, b: Part): boolean {
  if (a.kind === 'point') return contains(b, a.rings[0][0])
  if (b.kind === 'point') return contains(a, b.rings[0][0])
  if (a.kind === 'polygon' && b.kind === 'polygon') {
    for (const p of interiorSamples(a, [b])) if (contains(b, p)) return true
    for (const p of interiorSamples(b, [a])) if (contains(a, p)) return true
    return false
  }
  if (a.kind === 'polygon') return intersects(b, a)
  if (b.kind === 'polygon') {
    if (b.strict && vertices(a).some((p) => contains(b, p))) return true
    for (const { mid } of splitEdges(a, [b])) if (lineInside(b, fromUnit(mid))) return true
    return false
  }
  if (vertices(a).some((p) => contains(b, p)) || vertices(b).some((p) => contains(a, p)))
    return true
  for (const e of edges(a)) for (const f of edges(b)) if (crossing(e, f)) return true
  return false
}
function inside(part: Part, area: Part[]) {
  const covered = (p: Point) => area.some((region) => contains(region, p))
  if (!vertices(part).every(covered)) return false
  if (part.kind === 'line') {
    for (const { mid } of splitEdges(part, area))
      if (!area.some((r) => lineInside(r, fromUnit(mid)))) return false
  }
  if (part.kind === 'polygon') {
    for (const p of interiorSamples(part, area)) if (!covered(p)) return false
    for (const region of area)
      for (const hole of region.rings.slice(1)) {
        const omitted: Part = { kind: 'polygon', rings: [hole] }
        for (const p of interiorSamples(omitted, [part]))
          if (contains(part, p) && !covered(p)) return false
      }
  }
  return true
}

export function validWorld(p: Point) {
  return Math.abs(p[0]) <= 180 && Math.abs(p[1]) <= 90
}
export function pair(value: any, world = false, code = 2): Point {
  const coords = object(value) ? Object.values(value) : value
  check(
    Array.isArray(coords) && coords.length >= 2 && numeric(coords[0]) && numeric(coords[1]),
    'Expected a coordinate pair',
    code,
  )
  const p: Point = [Number(coords[0]), Number(coords[1])]
  check(p.every(Number.isFinite) && (!world || validWorld(p)), 'Coordinates out of bounds', code)
  return p
}
function point(p: Point): Part {
  return { kind: 'point', rings: [[p]] }
}
function jsonParts(value: Doc, code: number): Part[] {
  const crs = value.crs
  const strict = crs?.properties?.name === 'urn:x-mongodb:crs:strictwinding:EPSG:4326'
  if (crs !== undefined) {
    check(
      object(crs) &&
        crs.type === 'name' &&
        object(crs.properties) &&
        (['EPSG:4326', 'urn:ogc:def:crs:OGC:1.3:CRS84'].includes(crs.properties.name) ||
          (strict && value.type === 'Polygon' && code !== 16755)),
      'Invalid coordinate reference system',
      code,
    )
  }
  const list = (a: any) => {
    check(Array.isArray(a) && a.length, 'Expected nonempty coordinates', code)
    return a
  }
  const pos = (v: any) => {
    check(Array.isArray(v), 'Expected an array position', code)
    return pair(v, true, code)
  }
  const line = (v: any) => {
    const points = list(v)
      .map(pos)
      .filter((p, i, a) => !i || !same(p, a[i - 1]))
    check(points.length >= 2, 'Line requires distinct positions', code)
    return points
  }
  const polygon = (v: any): Part => {
    const rings = list(v).map(line)
    for (const [index, ring] of rings.entries()) {
      check(ring.length >= 4 && same(ring[0], ring.at(-1)!), 'Expected a closed linear ring', code)
      const keys = new Set(ring.slice(1).map((p) => p.join(',')))
      check(keys.size === ring.length - 1, 'Repeated polygon vertex', code)
      for (let i = 1; i < ring.length; i++)
        for (let j = i + 2; j < ring.length; j++) {
          if (i === 1 && j === ring.length - 1) continue
          check(
            !crossing([ring[i - 1], ring[i]], [ring[j - 1], ring[j]]),
            'Self-intersecting polygon',
            code,
          )
        }
      if (index) {
        check(!strict, 'Strict winding requires one ring', code)
        const inner: Part = { kind: 'polygon', rings: [ring] }
        check(inside(inner, [{ kind: 'polygon', rings: [rings[0]] }]), 'Hole outside polygon', code)
        for (let j = 1; j < index; j++)
          check(
            !intersects(inner, { kind: 'polygon', rings: [rings[j]] }),
            'Overlapping holes',
            code,
          )
      }
    }
    return { kind: 'polygon', rings, strict }
  }
  const c = value.coordinates
  switch (value.type) {
    case 'Point':
      return [point(pos(c))]
    case 'LineString':
      return [{ kind: 'line', rings: [line(c)] }]
    case 'Polygon':
      return [polygon(c)]
    case 'MultiPoint':
      return list(c).map((v) => point(pos(v)))
    case 'MultiLineString':
      return list(c).map((v) => ({ kind: 'line', rings: [line(v)] }))
    case 'MultiPolygon':
      return list(c).map(polygon)
    case 'GeometryCollection':
      return list(value.geometries).flatMap((v) => {
        check(object(v) && v.type !== 'GeometryCollection', 'Invalid geometry collection', code)
        return jsonParts(v, code)
      })
    default:
      check(false, 'Unrecognized GeoJSON type', code)
  }
}
export function geometry(value: any, world: boolean, code = 2): Geometry {
  const json = object(value) && typeof value.type === 'string'
  return { value, json, parts: json ? jsonParts(value, code) : [point(pair(value, world, code))] }
}
export function stored(value: any, world: boolean): Geometry[] {
  if (!object(value) && !Array.isArray(value)) return []
  const entries = Array.isArray(value) && !numeric(value[0]) ? value : [value]
  const out: Geometry[] = []
  for (const entry of entries) {
    if (!object(entry) && !Array.isArray(entry)) continue
    try {
      out.push(geometry(entry, world))
    } catch {
      continue
    }
  }
  return out
}
export function distance(g: Geometry, origin: Point, spherical: boolean) {
  let best = Infinity
  for (const part of g.parts) {
    if (part.kind === 'point') {
      const p = part.rings[0][0]
      best = Math.min(
        best,
        spherical ? arc(origin, p) : Math.hypot(p[0] - origin[0], p[1] - origin[1]),
      )
    } else if (spherical) {
      if (part.kind === 'polygon' && contains(part, origin)) return 0
      for (const [a, b] of edges(part)) best = Math.min(best, segmentDistance(origin, a, b))
    }
  }
  return best
}
export interface Rect {
  x: number
  y: number
  right: number
  top: number
}
export function lowerBound(r: Rect, p: Point, spherical: boolean) {
  const dx = Math.max(0, r.x - p[0], p[0] - r.right)
  const dy = Math.max(0, r.y - p[1], p[1] - r.top)
  if (!spherical) return Math.hypot(dx, dy)
  const lon = Math.min(
    dx,
    Math.abs(r.x - p[0] + 360),
    Math.abs(r.right - p[0] - 360),
    Math.abs(r.x - p[0] - 360),
    Math.abs(r.right - p[0] + 360),
  )
  const latitude =
    Math.atan2(Math.sin(p[1] * radians), Math.cos(p[1] * radians) * Math.cos(lon * radians)) /
    radians
  const low = Math.max(-90, r.y),
    high = Math.min(90, r.top)
  if (low > high) return Infinity
  // Beyond a quarter turn the stationary latitude can lie outside the
  // cell. Either pole-facing endpoint can then give the smaller distance.
  const at = (y: number) => arc(p, [p[0] + lon, y])
  const best = latitude >= low && latitude <= high ? at(latitude) : Math.min(at(low), at(high))
  return Math.max(0, best - eps)
}
export interface Region {
  spherical: boolean
  legacy: boolean
  matches: (g: Geometry) => boolean
  overlaps: (rect: Rect) => boolean
}
export function region(op: string, arg: any): Region {
  check(object(arg), 'Expected a geometry expression')
  const names = Object.keys(arg).filter((k) => k !== '$uniqueDocs')
  check(names.length === 1, 'Expected one region')
  const key = names[0],
    v = arg[key],
    intersect = op === '$geoIntersects'
  if (key === '$geometry') {
    const target = geometry(v, true)
    check(target.json || intersect, 'Expected GeoJSON')
    check(intersect || ['Polygon', 'MultiPolygon'].includes(v.type), 'Expected a polygon')
    const parts = target.parts
    const points = parts.flatMap(vertices)
    const origin = points[0]
    let radius = 0
    for (const p of points) radius = Math.max(radius, arc(origin, p))
    // A cap smaller than a hemisphere is geodesically convex.
    if (radius >= Math.PI / 2 || parts.some((p) => p.strict)) radius = Math.PI
    return {
      spherical: true,
      legacy: false,
      overlaps: (r) => lowerBound(r, origin, true) <= radius + eps,
      matches: (g) =>
        intersect
          ? g.parts.some((a) => parts.some((b) => intersects(a, b)))
          : g.parts.every((part) => inside(part, parts)),
    }
  }
  check(Array.isArray(v), 'Expected shape coordinates')
  const spherical = key === '$centerSphere'
  check(!intersect || spherical, 'Intersections require a spherical shape')
  if (spherical || key === '$center') {
    check(v.length === 2 && numeric(v[1]) && Number(v[1]) >= 0, 'Invalid radius')
    const center = pair(v[0], spherical),
      radius = Number(v[1])
    return {
      spherical,
      legacy: true,
      overlaps: (r) => lowerBound(r, center, spherical) <= radius + eps,
      matches: (g) =>
        !intersect &&
        g.parts.every((part) => {
          if (!spherical && (part.kind !== 'point' || (g.value?.type && g.value.type !== 'Point')))
            return false
          if (
            !vertices(part).every((p) =>
              spherical
                ? arc(center, p) <= radius + eps
                : Math.hypot(center[0] - p[0], center[1] - p[1]) <= radius,
            )
          )
            return false
          if (spherical && radius > Math.PI / 2 && radius < Math.PI) {
            const antipode: Point = [center[0] > 0 ? center[0] - 180 : center[0] + 180, -center[1]]
            if (part.kind === 'polygon' && contains(part, antipode)) return false
            for (const [a, b] of edges(part))
              if (segmentDistance(antipode, a, b) < Math.PI - radius - eps) return false
          }
          return true
        }),
    }
  }
  check(
    (key === '$box' && v.length === 2) || (key === '$polygon' && v.length >= 3),
    'Invalid planar shape',
  )
  let x = Infinity,
    right = -Infinity,
    y = Infinity,
    top = -Infinity
  const points = v.map((p) => {
    const point = pair(p)
    x = Math.min(x, point[0])
    right = Math.max(right, point[0])
    y = Math.min(y, point[1])
    top = Math.max(top, point[1])
    return point
  })
  return {
    spherical: false,
    legacy: true,
    overlaps: (r) => r.right >= x && r.x <= right && r.top >= y && r.y <= top,
    matches: (g) => {
      if (
        g.parts.length !== 1 ||
        g.parts[0].kind !== 'point' ||
        (g.json && g.value.type !== 'Point')
      )
        return false
      const p = g.parts[0].rings[0][0]
      return key === '$box'
        ? p[0] >= x && p[0] <= right && p[1] >= y && p[1] <= top
        : planarInside(p, points)
    },
  }
}
