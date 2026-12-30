import { check, numeric, object, own, values, type Doc } from '../values.js'
import {
  earthRadius,
  geometry,
  pair,
  region,
  stored,
  distance,
  type Point,
  type Region,
} from './geometry.js'

export interface Near {
  point: Point
  spherical: boolean
  json: boolean
  scale: number
  min: number
  max: number
}
export interface GeoFilter {
  path: string
  near?: Near
  region?: Region
  filter: Doc
}
export function origin(value: any, spherical: boolean): Omit<Near, 'min' | 'max'> {
  const json = object(value) && typeof value.type === 'string'
  if (json)
    check(value.type === 'Point' && Array.isArray(value.coordinates), 'Expected a GeoJSON point')
  const point = json ? geometry(value, true).parts[0].rings[0][0] : pair(value, spherical)
  return { point, json, spherical: spherical || json, scale: json ? earthRadius : 1 }
}
function parseNear(op: string, clause: Doc): Near {
  const value = clause[op]
  const wrapped = object(value) && Object.hasOwn(value, '$geometry')
  const opts = wrapped ? value : clause
  if (wrapped)
    check(
      Object.keys(clause).length === 1 && value.$geometry?.type === 'Point',
      'Expected a GeoJSON point in $geometry',
    )
  const start = origin(wrapped ? value.$geometry : value, op === '$nearSphere')
  for (const key of Object.keys(opts))
    check(
      [wrapped ? '$geometry' : op, '$maxDistance', '$minDistance', '$uniqueDocs'].includes(key),
      'Invalid near operator',
      wrapped ? 2 : 34413,
    )
  const read = (key: string, defaultValue: number, code: number) => {
    if (!Object.hasOwn(opts, key)) return defaultValue
    const v = opts[key]
    check(numeric(v), 'Expected a numeric distance', wrapped ? 2 : code)
    check(Number(v) >= 0, 'Expected a nonnegative distance', wrapped ? 2 : code + 1)
    return Number(v)
  }
  check(!Array.isArray(value) || value.length <= 3, 'Invalid near coordinates')
  const third = Array.isArray(value) && value.length === 3 ? value[2] : undefined
  check(third === undefined || numeric(third), 'Invalid distance')
  check(third === undefined || Number(third) >= 0, 'Negative maximum distance', 18522)
  return {
    ...start,
    min: read('$minDistance', 0, 16893),
    max: read('$maxDistance', Number(third ?? Infinity), 16895),
  }
}
export function geoFilter(filter: Doc): GeoFilter | undefined {
  let found: Omit<GeoFilter, 'filter'> | undefined
  function walk(doc: Doc, branch = false): Doc {
    if (!object(doc)) return doc
    let result = doc
    for (const [key, v] of Object.entries(doc)) {
      if (['$and', '$or', '$nor'].includes(key) && Array.isArray(v)) {
        const items = v.map((part) => walk(part, branch || key !== '$and'))
        if (items.some((x, i) => x !== v[i])) result = { ...result, [key]: items }
      } else if (!key.startsWith('$') && object(v)) {
        for (const op of ['$near', '$nearSphere', '$geoNear'])
          if (Object.hasOwn(v, op)) {
            check(!branch && !found?.near, 'Near must occur once at the top level')
            found = { path: key, near: parseNear(op, v) }
            if (result === doc) result = { ...doc }
            delete result[key]
          }
        if (!found && !branch)
          for (const op of ['$geoWithin', '$within', '$geoIntersects'])
            if (Object.hasOwn(v, op)) {
              found = { path: key, region: region(op, own(v, op)) }
              break
            }
      }
    }
    return result
  }
  const residual = walk(filter)
  return found && { ...found, filter: residual }
}
export function closest(row: Doc, path: string, near: Near) {
  let d = Infinity,
    location: any
  for (const value of values(row, path))
    for (const g of stored(value, near.spherical)) {
      const candidate = distance(g, near.point, near.spherical) * near.scale
      if (candidate < d) {
        d = candidate
        location = g.value
      }
    }
  if (location !== undefined && d >= near.min && d <= near.max) return { distance: d, location }
}
