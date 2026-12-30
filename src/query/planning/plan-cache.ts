import { strictApi } from '../../commands/api-index.js'
import { policyOf, restrictedTable } from '../query-settings.js'
import { Long, calculateObjectSize } from '../../bson/bson.js'
import { variables, type QueryOptions } from '../options.js'
import { compile } from '../query.js'
import { findProjector, idEquality } from '../find-options.js'
import { scanKeys } from '../find-scan.js'
import {
  chooseIndex,
  describeScan,
  type Table,
  type Plan,
  type Scan,
  type Index,
} from '../../indexes/indexes.js'
import { check, clone, equal, object, type Doc, type IndexKey } from '../../values.js'
import { shapeOf, indexability, type PlanCacheShape } from './plan-shape.js'
import { solutionHash, settingsKey } from './plan-hash.js'
import type { FindOptions } from '../cursor.js'
import { tree } from '../explain.js'

export interface IndexFilter extends PlanCacheShape {
  indexes: (string | IndexKey)[]
}
export interface PlanCacheEntry {
  version: '1'
  queryHash: string
  planCacheShapeHash: string
  planCacheKey: string
  isActive: boolean
  works: number
  worksType: 'works'
  timeOfCreation: Date
  createdFromQuery: PlanCacheShape
  cachedPlan: Doc
  creationExecStats: Doc[]
  candidatePlanScores: number[]
  indexFilterSet: boolean
  estimatedSizeBytes: Long
  solutionHash: Long
  host: string
}
interface Entry {
  boundIdentity?: string
  nullBound?: boolean
  shape: string
  name: string
  record: Omit<PlanCacheEntry, 'host'>
}
class Cache {
  filters = new Map<string, IndexFilter>()
  entries = new Map<string, Entry>()
  indexes = new Map<string, Pick<Index, 'identity' | 'spec' | 'multiKeyPaths'>>()
  bytes = 0
  sync(table: Table) {
    if (
      table.indexes.size !== this.indexes.size ||
      [...table.indexes].some(([name, i]) => {
        const old = this.indexes.get(name)
        return (
          !old ||
          i.identity !== old.identity ||
          i.spec !== old.spec ||
          (i.multiKeyPaths !== old.multiKeyPaths && !equal(i.multiKeyPaths, old.multiKeyPaths))
        )
      })
    ) {
      this.clear()
      // Keep the catalog signatures, never a reference to the previous index tree.
      this.indexes = new Map(
        [...table.indexes].map(([name, { identity, spec, multiKeyPaths }]) => [
          name,
          { identity, spec, multiKeyPaths },
        ]),
      )
    }
  }
  remove(key: string) {
    const prior = this.entries.get(key)
    if (prior) this.bytes -= Number(prior.record.estimatedSizeBytes)
    this.entries.delete(key)
  }
  clear(shape?: string) {
    for (const [key, entry] of this.entries)
      if (shape === undefined || entry.shape === shape) this.remove(key)
  }
  publish(key: string, entry: Entry) {
    this.remove(key)
    this.entries.set(key, entry)
    this.bytes += Number(entry.record.estimatedSizeBytes)
    while (this.bytes > 32 * 1024 * 1024 || this.entries.size > 5000)
      this.remove(this.entries.keys().next().value!)
  }
}
const caches = new WeakMap<Table['metrics'], Cache>()
function cacheFor(t: Table) {
  let cache = caches.get(t.metrics)
  if (!cache) caches.set(t.metrics, (cache = new Cache()))
  cache.sync(t)
  return cache
}
export function cacheStats(t: Table, host: string): PlanCacheEntry[] {
  return [...cacheFor(t).entries.values()]
    .reverse()
    .map(({ record }) => ({ ...clone(record), host }))
}
function commandShape(cmd: Doc) {
  check(object(cmd.query), 'Expected a query document')
  for (const key of ['projection', 'sort', 'collation'])
    check(!Object.hasOwn(cmd, key) || object(cmd[key]), 'Expected a ' + key + ' document')
  const vars = variables(cmd)
  compile(cmd.query, vars)
  if (cmd.projection) findProjector(cmd, cmd.query, vars)
  for (const dir of Object.values(cmd.sort ?? {}))
    check(
      dir === 1 || dir === -1 || (object(dir) && dir.$meta === 'textScore'),
      'Invalid sort direction',
      15975,
    )
  return shapeOf(
    {
      query: cmd.query,
      projection: cmd.projection,
      sort: cmd.sort,
      collation: cmd.collation,
    },
    false,
    vars,
  )
}
export function manageCache(t: Table | undefined, op: string, cmd: Doc): IndexFilter[] {
  check(!t?.options.viewOn && !t?.series, 'Plan cache commands require an ordinary collection', 166)
  const cache = t && cacheFor(t)
  if (op === 'planCacheListFilters') return cache ? [...cache.filters.values()].map(clone) : []
  const all = !Object.hasOwn(cmd, 'query') && op !== 'planCacheSetFilter'
  if (all) {
    check(
      !['projection', 'sort', 'collation'].some((k) => Object.hasOwn(cmd, k)),
      'A query is required',
    )
    if (op === 'planCacheClearFilters') {
      if (cache)
        for (const [key, entry] of cache.entries)
          if (cache.filters.has(entry.shape)) cache.remove(key)
      cache?.filters.clear()
    } else cache?.clear()
    return []
  }
  const { shape, spec } = commandShape(cmd)
  if (op === 'planCacheSetFilter') {
    check(cache, 'Collection does not exist')
    check(Array.isArray(cmd.indexes) && cmd.indexes.length, 'Provide at least one index')
    const keys: IndexKey[] = [],
      names = new Set<string>()
    for (const allowed of cmd.indexes) {
      if (typeof allowed === 'string') names.add(allowed)
      else {
        check(object(allowed) && Object.keys(allowed).length, 'Expected an index key or name')
        if (!keys.some((k) => equal(k, allowed))) keys.push(allowed)
      }
    }
    cache.filters.set(shape, clone({ ...spec, indexes: [...keys, ...names] }))
  } else if (op === 'planCacheClearFilters') cache?.filters.delete(shape)
  cache?.clear(shape)
  return []
}
export type PlanningMode = 'execute' | 'explain'
function cacheable(query: Doc): boolean {
  return Object.entries(query).every(
    ([field, value]) =>
      !field.startsWith('$') ||
      (field === '$and' && Array.isArray(value) && value.every(cacheable)),
  )
}
export function prepareCache(
  t: Table | undefined,
  query: Doc,
  options: QueryOptions,
  vars: Doc,
  find: FindOptions | undefined,
  mode?: PlanningMode,
) {
  if (!mode || !t || t.series || t.options.viewOn || find?.min || find?.max) return
  const explain = mode === 'explain'
  const policy = policyOf(options)
  const direct = idEquality(query)
  const canTrial =
    !find?.returnKey &&
    !find?.showRecordId &&
    !find?.sort?.$natural &&
    !direct &&
    cacheable(query) &&
    !Object.hasOwn(vars, 'CURRENT')
  if (
    !explain &&
    !policy?.querySettings &&
    !caches.get(t.metrics)?.filters.size &&
    (options.hint || t.indexes.size <= 1 || !canTrial)
  )
    return
  const cache = cacheFor(t)
  const normalized = shapeOf(
    {
      query,
      sort: find?.sort,
      projection: find?.projection,
      collation: options.collation ?? t.options.collation,
    },
    Reflect.has(vars, strictApi),
    vars,
  )
  if (policy?.querySettings?.queryFramework === 'sbe')
    normalized.shape = normalized.shape.slice(0, -1) + 's'
  const { shape, spec } = normalized
  const allowed = policy?.allowedIndexes
  const filter = allowed ? undefined : cache.filters.get(shape)
  const patterns = allowed ?? filter?.indexes
  let table = t
  let hint = filter ? undefined : options.hint
  if (patterns && !direct) {
    const restricted = restrictedTable(t, patterns)
    const natural = allowed?.find((k) => object(k) && Object.hasOwn(k, '$natural'))
    // When an allowed index is missing or cannot cover a safe scan, MongoDB
    // retries ordinary planning. A classic index filter instead permits a scan.
    if (filter || chooseIndex(restricted, query, undefined, vars, find)) {
      table = restricted
      hint = undefined
    } else if (natural) hint = natural
  }
  const { suffix, hashes: encode } = indexability(t, normalized, vars)
  const signature = policy?.querySettings ? settingsKey(policy.querySettings) : undefined
  const hashes = () => encode(signature)
  const key = JSON.stringify([shape, suffix, signature?.toString()])
  const current = cache.entries.get(key)
  const report: Partial<Plan> = explain
    ? {
        ...hashes(),
        indexFilterSet: !!filter && !policy?.querySettings,
        isCached: false,
        rejectedPlans: [],
      }
    : {}
  const eligible = canTrial && !hint
  function choose(
    filterQuery: Doc,
    forced: Index | undefined,
    match: (row: Doc) => boolean,
    matchFor?: (scan: Scan) => ((row: Doc) => boolean) | undefined,
  ) {
    const run = (scan: Scan, budget: number) =>
      trial(table, scan, matchFor?.(scan) ?? match, find, budget)
    if (!eligible || forced) return chooseIndex(table, filterQuery, forced, vars, find)
    const active = current?.record.isActive
    // Distinct bounds on a single multikey index can have different fetch
    // predicates. Explain identifies the cached solution, not just the index.
    const cached = (scan?: Scan) =>
      !!active &&
      !!scan &&
      current.name === scan.index.spec.name &&
      current.boundIdentity === scan.boundIdentity &&
      (!scan.boundIdentity || current.nullBound === scan.bounds.prefixes.some((p) => p[0] === null))
    if (active && !explain) {
      const index = table.indexes.get(current.name)
      if (index) {
        // Rebuild bounds from the new literals and the current immutable snapshot.
        // Treating the cached index as a hint could admit a partial or sparse scan.
        const choices: Scan[] = []
        chooseIndex(
          { ...table, indexes: new Map([[current.name, index]]) },
          filterQuery,
          undefined,
          vars,
          find,
          choices,
        )
        // An index name alone cannot identify competing multikey bounds.
        const candidate = choices.find((scan) => scan.boundIdentity === current.boundIdentity)
        if (candidate && !candidate.merge && !candidate.index.wildcard) {
          const budget = current.record.works * 10
          if (
            (!find?.limit &&
              !find?.skip &&
              candidate.bounds.prefixes.every(
                (p) => p.length === candidate.index.pattern.paths.length,
              ) &&
              candidate.cost < budget) ||
            run(candidate, budget).done
          ) {
            cache.entries.delete(key)
            cache.entries.set(key, current)
            return candidate
          }
        }
      }
    }
    const candidates: Scan[] = []
    let best = chooseIndex(table, filterQuery, undefined, vars, find, candidates)
    if (!best || candidates.some((s) => s.merge || s.exceeded || s.index.wildcard)) return best
    if (explain) report.isCached = cached(best) && !find?.limit && !find?.skip
    if (candidates.length < 2) return best
    const budget = Math.max(10000, Math.floor(table.docs.size * 0.3))
    const first = run(best, budget)
    const trials = candidates.map((scan) => (scan === best ? first : run(scan, first.works)))
    const works = Math.min(...trials.map((t) => t.works))
    const ranked = trials.map((t) => (t.works > works ? run(t.scan, works) : t))
    const top = Math.max(...ranked.map((t) => t.score))
    const tied = ranked.filter((t) => t.score === top)
    if (tied.length > 1) {
      const minDocs = Math.min(...tied.map((t) => t.plan.totalDocsExamined))
      for (const t of tied) if (t.plan.totalDocsExamined === minDocs) t.score += 0.0001
      const width = Math.max(...tied.map((t) => t.scan.bounds.prefixes[0]?.length ?? 0))
      for (const t of tied)
        if ((t.scan.bounds.prefixes[0]?.length ?? 0) === width) t.score += 0.0002
    }
    ranked.sort((a, b) => b.score - a.score || Number(b.scan === best) - Number(a.scan === best))
    const winner = ranked[0]
    best = winner.scan
    const plans = ranked.map((t) => candidatePlan(t, spec, find))
    const stats = ranked.map((t, i) => execution(t, plans[i]))
    const scores = ranked.map((t) => t.score)
    const combined = intersection(table, candidates, match, find, spec, works)
    if (combined) {
      plans.push(combined.plan)
      stats.push(combined.stats)
      scores.push(combined.score)
    }
    if (explain) {
      report.isCached = cached(best) && !find?.limit && !find?.skip
      report.rejectedPlans = plans.slice(1).map((p, i) => ({
        ...p,
        isCached: cached(ranked[i + 1]?.scan),
      }))
      report.trialStats = stats
    } else {
      const threshold = current?.record.works
      const isActive = threshold !== undefined && works <= threshold
      const record: Entry['record'] = {
        version: '1',
        ...hashes(),
        isActive,
        works: threshold && !isActive ? threshold * 2 : works,
        worksType: 'works',
        timeOfCreation: new Date(),
        createdFromQuery: spec,
        cachedPlan: plans[0],
        creationExecStats: stats,
        candidatePlanScores: scores,
        indexFilterSet: !!filter && !policy?.querySettings,
        estimatedSizeBytes: Long.ZERO,
        solutionHash: Long.fromBigInt(
          solutionHash(shape, best.index.spec.name, best.direction, !!best.cover),
        ),
      }
      record.estimatedSizeBytes = Long.fromNumber(calculateObjectSize(record))
      if (Number(record.estimatedSizeBytes) < 8 * 1024 * 1024)
        cache.publish(key, {
          name: best.index.spec.name,
          boundIdentity: best.boundIdentity,
          nullBound: best.boundIdentity
            ? best.bounds.prefixes.some((p) => p[0] === null)
            : undefined,
          shape,
          record: clone(record),
        })
    }
    return best
  }
  return { table, hint, choose, report }
}

function trial(
  table: Table,
  scan: Scan,
  match: (row: Doc) => boolean,
  find: FindOptions | undefined,
  budget: number,
) {
  match = scan.residual ?? match
  const plan = describeScan({ ...scan, expression: true })
  const blocking = !!find?.sort && !scan.direction
  const size = Math.min(101, Math.abs(find?.limit || 101))
  const skip = find?.skip ?? 0
  let sorted = false,
    works = 0,
    hits = 0,
    done = false,
    eof = false
  const iterator = scanKeys(scan, plan)
  while (works < budget) {
    const before = plan.totalKeysExamined!
    const next = iterator.next()
    // A compound seek can skip several keys before producing a record.
    const work =
      scan.bounds.suffix || scan.bounds.prefixes.length > 1
        ? plan.totalKeysExamined! - before + Number(next.done === true)
        : 1
    if (works + work > budget) {
      works = budget
      break
    }
    works += work
    if (next.done) {
      const extra = blocking ? Math.min(hits, skip + size) + 1 : 0
      eof = done = works + extra <= budget
      if (blocking) {
        hits = Math.min(hits, budget - works)
        sorted = true
      }
      works += Math.min(budget - works, extra)
      break
    }
    if (!scan.cover) {
      plan.totalDocsExamined++
      if (!match(table.docs.get(next.value[0])!)) continue
    }
    hits++
    if (!blocking && hits >= skip + size) {
      done = true
      eof = !!find?.limit && size === Math.abs(find.limit)
      break
    }
  }
  const n = blocking && !sorted ? 0 : Math.min(Math.max(hits - skip, 0), size)
  plan.nReturned = n
  plan.inMemorySort = blocking
  if (find?.projection && !plan.projectionStage) plan.projectionStage = 'PROJECTION_SIMPLE'
  const bonus = Math.min(0.0001, 1 / (10 * Math.max(1, n)))
  const score = 1 + n / works + bonus * (1 + Number(!!scan.cover) + Number(!blocking)) + Number(eof)
  return { scan, plan, works, score, eof, done }
}
type Trial = ReturnType<typeof trial>
function candidatePlan(t: Trial, spec: PlanCacheShape, find?: FindOptions) {
  const plan = tree(t.plan, find ?? {}, false)
  const residual = Object.fromEntries(
    Object.entries(spec.query)
      .filter(([field]) => !t.scan.index.pattern.paths.includes(field))
      .map(([k, v]) => [k, object(v) || k.startsWith('$') ? v : { $eq: v }]),
  )
  if (Object.keys(residual).length)
    for (let node: Doc | undefined = plan; node; node = node.inputStage)
      if (node.stage === 'FETCH') node.filter = residual
  return plan
}
function execution(t: Trial, plan: Doc) {
  const { totalKeysExamined, totalDocsExamined, nReturned } = t.plan
  const stages = clone(plan)
  for (let node: Doc | undefined = stages; node; node = node.inputStage) {
    const scan = node.stage === 'IXSCAN'
    const advanced = scan ? t.plan.keysReturned! : nReturned
    Object.assign(
      node,
      trialCounters(t.works, advanced, t.eof),
      scan
        ? {
            keysExamined: totalKeysExamined,
            seeks: t.scan.bounds.prefixes.length,
            dupsTested: t.plan.dupsTested ?? 0,
            dupsDropped: t.plan.dupsDropped ?? 0,
          }
        : node.stage === 'FETCH'
          ? { docsExamined: totalDocsExamined, alreadyHasObj: 0 }
          : {},
    )
  }
  return {
    nReturned,
    executionTimeMillisEstimate: 0,
    totalKeysExamined,
    totalDocsExamined,
    executionStages: stages,
  }
}

// Point scans enumerate a single bucket in record-id order. Alternate the
// advancing side when the streams meet, so a trial can stop at any work unit.
function intersection(
  table: Table,
  scans: Scan[],
  match: (row: Doc) => boolean,
  find: FindOptions | undefined,
  spec: PlanCacheShape,
  budget: number,
) {
  const points = scans.filter(
    (s) =>
      s.index.pattern.paths.length === 1 &&
      s.direction !== -1 &&
      s.bounds.prefixes.length === 1 &&
      s.bounds.prefixes[0].length === 1 &&
      !s.index.multiKeyPaths[0].length &&
      !s.cover &&
      s.index.pattern.hashed === undefined,
  )
  if (points.length !== 2 || points[0].index.pattern.paths[0] === points[1].index.pattern.paths[0])
    return
  const inputs = points.map((scan) => {
    const plan = describeScan({ ...scan, expression: true })
    return { scan, plan, iterator: scanKeys(scan, plan), works: 0, eof: false, failed: 0 }
  })
  const skip = find?.skip ?? 0,
    size = Math.min(101, Math.abs(find?.limit || 101))
  let side = 0,
    target: number | undefined,
    works = 0,
    hits = 0,
    docs = 0,
    eof = false
  while (works < budget) {
    const input = inputs[side]
    const row = input.iterator.next()
    works++
    input.works++
    if (row.done) {
      eof = input.eof = true
      break
    }
    const id = row.value[0]
    if (target === undefined || id > target) {
      if (target !== undefined) inputs[1 - side].failed++
      target = id
      side = 1 - side
    } else if (id === target) {
      docs++
      if (match(table.docs.get(id)!)) hits++
      if (!find?.sort && hits >= skip + size) {
        eof = !!find?.limit && size === Math.abs(find.limit)
        break
      }
      target = undefined
      side = 0
    }
  }
  const nReturned = find?.sort ? 0 : Math.min(size, Math.max(0, hits - skip))
  const totalKeysExamined = inputs.reduce((sum, i) => sum + i.plan.totalKeysExamined!, 0)
  const conditions = Object.entries(spec.query).map(([k, v]) => ({
    [k]: object(v) || k.startsWith('$') ? v : { $eq: v },
  }))
  const filter = conditions.length === 1 ? conditions[0] : { $and: conditions }
  function build(stats: boolean) {
    const inputStages = inputs.map((i) => {
      const scan = tree(i.plan, {}, false).inputStage
      if (!stats) return scan
      return execution({ ...i, done: i.eof, score: 0 }, scan).executionStages
    })
    const counters = (n: number) => (stats ? trialCounters(works, n, eof) : {})
    const and = {
      stage: 'AND_SORTED',
      inputStages,
      ...counters(docs),
      ...(stats && { failedAnd_0: inputs[0].failed, failedAnd_1: inputs[1].failed }),
    }
    let node: Doc = {
      stage: 'FETCH',
      filter,
      inputStage: and,
      ...counters(hits),
      ...(stats && { docsExamined: docs, alreadyHasObj: 0 }),
    }
    const wrap = (stage: string, fields: Doc) => {
      node = { stage, ...fields, ...counters(nReturned), inputStage: node }
    }
    if (find?.sort)
      wrap('SORT', {
        sortPattern: find.sort,
        ...(find.limit && { limitAmount: skip + Math.abs(find.limit) }),
      })
    if (skip) wrap('SKIP', { skipAmount: skip })
    if (find?.projection) wrap('PROJECTION_SIMPLE', { transformBy: find.projection })
    if (find?.limit && !find.sort) wrap('LIMIT', { limitAmount: Math.abs(find.limit) })
    return node
  }
  return {
    plan: build(false),
    score: 1 + nReturned / works + (find?.sort ? 0 : 0.0001) + Number(eof),
    stats: {
      nReturned,
      executionTimeMillisEstimate: 0,
      totalKeysExamined,
      totalDocsExamined: docs,
      executionStages: build(true),
    },
  }
}
function trialCounters(works: number, advanced: number, eof: boolean) {
  return {
    nReturned: advanced,
    executionTimeMillisEstimate: 0,
    works,
    advanced,
    needTime: Math.max(0, works - advanced - Number(eof)),
    needYield: 0,
    saveState: 0,
    restoreState: 0,
    isEOF: Number(eof),
  }
}
