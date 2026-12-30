import { implies, queryTerms } from './bounds.js'
import { FindMetadata } from '../query/find-options.js'
import type { FindOptions } from '../query/cursor.js'
import { spatialScan } from './geo-index.js'
import { closest, type GeoFilter } from './geo-query.js'
import { describeScan, type Index, type Table } from './indexes.js'
import { check, object, type Doc } from '../values.js'
import { TreeMap } from '../storage/tree.js'

export function spatialRead(
  t: Table,
  spatial: GeoFilter | undefined,
  forced: Index | undefined,
  match: (row: Doc) => boolean,
  vars: Doc,
  find?: FindOptions,
) {
  const near = spatial?.near,
    area = spatial?.region,
    path = spatial?.path ?? ''
  const candidates = [...t.indexes.values()].filter((index) => {
    if (!index.geo || index.spec.hidden || (forced && index !== forced)) return false
    const kind = index.spec.key[path]
    if (!near && forced) return true
    if (kind !== '2d' && kind !== '2dsphere') return false
    const prefix = index.pattern.paths[0]
    if (
      !forced &&
      prefix !== path &&
      !queryTerms(spatial!.filter)
        .get(prefix)
        ?.some(
          ({ clause }) =>
            !object(clause) ||
            !Object.keys(clause).some((k) => k.startsWith('$')) ||
            Object.keys(clause).some((k) =>
              ['$eq', '$gt', '$gte', '$lt', '$lte', '$in', '$regex', '$exists', '$type'].includes(
                k,
              ),
            ),
        )
    )
      return false
    if (
      index.spec.partialFilterExpression &&
      !implies(queryTerms(spatial!.filter), index.spec.partialFilterExpression, vars)
    )
      return false
    if (near) return kind === '2d' ? !near.json : near.spherical
    return area && (kind === '2d' ? area.legacy : area.spherical)
  })
  const index = candidates.find((i) => i.geo?.kind === '2d') ?? candidates[0]
  if (!index) {
    check(!near, 'Unable to find a geospatial index for the near query', 291)
    return
  }
  const plan = describeScan({ index, direction: 1 })
  const rows: Doc[] = [],
    metadata = new FindMetadata(false, !!t.options.clusteredIndex)
  if (near) {
    plan.stage = index.geo!.kind === '2d' ? 'GEO_NEAR_2D' : 'GEO_NEAR_2DSPHERE'
    metadata.near = true
  }
  if (find?.sort) plan.inMemorySort = true
  if (find?.returnKey) plan.returnKey = true
  if (find?.projection || find?.showRecordId) plan.projectionStage = 'PROJECTION_DEFAULT'
  const target = !find?.sort && find?.limit ? Math.abs(find.limit) + (find.skip ?? 0) : Infinity
  const seen = new Set<number>()
  const ordered = new TreeMap<[number, number], Doc>((a, b) => a[0] - b[0] || a[1] - b[1])
  let max = near?.max ?? Infinity
  for (const [id] of spatialScan(index, path, area, near, () => max)) {
    plan.totalKeysExamined!++
    if (seen.has(id)) continue
    seen.add(id)
    plan.totalDocsExamined++
    const row = t.docs.get(id)!
    if (!match(row)) continue
    if (near) {
      const result = closest(row, path, near)
      if (!result || result.distance > max) continue
      metadata.sources.set(row, { id, geo: result })
      ordered.set([result.distance, id], row)
      if (ordered.size >= target) {
        if (ordered.size > target) {
          const last = ordered.at(ordered.size - 1)!
          const source = metadata.sources.get(last)!
          ordered.delete([source.geo!.distance, source.id])
        }
        max = metadata.sources.get(ordered.at(ordered.size - 1)!)!.geo!.distance
      }
    } else {
      metadata.remember(row, id)
      rows.push(row)
      if (rows.length >= target) break
    }
  }
  if (near) for (const row of ordered.values()) rows.push(row)
  plan.nReturned = rows.length
  return { rows, metadata, plan, ordered: false, skipped: false }
}
