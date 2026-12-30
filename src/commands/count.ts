import { planningTable } from './api-index.js'
import { prepareCache } from '../query/planning/plan-cache.js'
import { readView } from '../aggregation/aggregate.js'
import { groupMatch } from '../expressions/expressions.js'
import { textFilter } from '../indexes/text-query.js'
import { geoFilter } from '../indexes/geo-query.js'
import { statsContext } from '../aggregation/window/statistics.js'
import type { Access } from '../database.js'
import { wildcardTerms } from '../indexes/wildcard.js'
import { MinKey, MaxKey, BSONDate, ObjectId, Timestamp } from '../bson/bson.js'
import { alternatives, emptyAll, nullPoints, position, queryTerms } from '../indexes/bounds.js'
import { keyMatcher } from '../query/planning/covered.js'
import { integer } from '../expressions/convert-numeric.js'
import {
  chooseIndex,
  withoutBound,
  select,
  describeScan,
  equalityList,
  resolveHint,
  scanKeys,
  unionScans,
  type Plan,
  type Scan,
  type State,
  type Table,
} from '../indexes/indexes.js'
import { collationKey, variables, type QueryOptions } from '../query/options.js'
import { checkSize, countField } from '../aggregation/pipeline.js'
import { group } from '../aggregation/group.js'
import { compile, isRegex } from '../query/query.js'
import { arrayIndex, check, family, numeric, object, type Doc } from '../values.js'
import { bucketSource, documents } from '../catalog/views.js'

export interface CountPlan extends Plan {
  nCounted: number
  nSkipped: number
  totalKeysExamined: number
}

export interface CountOptions extends QueryOptions {
  skip?: number
  limit?: number
}

// A key predicate can still discard entries inside its bounds. Only use
// subtree weights when each predicate is fully represented by the interval.
function exactInterval(scan: Scan, filter: Doc) {
  const { prefixes, range, intervals, overflowPrefix, residual } = scan.bounds
  if (prefixes.length !== 1 || intervals || overflowPrefix || residual) return false
  if (scan.index.pattern.wide || scan.bounds.suffix) return false
  const terms = wildcardTerms(scan.index, queryTerms(filter))
  const width = prefixes[0].length
  if (terms.size !== width + Number(!!range)) return false
  for (let i = 0; i < terms.size; i++) {
    const entries = terms.get(scan.index.pattern.paths[i])
    if (entries?.length !== 1) return false
    const { clause } = entries[0]
    const ops =
      object(clause) && Object.keys(clause).some((k) => k.startsWith('$'))
        ? Object.keys(clause)
        : ['$eq']
    if (i < width) {
      if (
        ops.length !== 1 ||
        (!['$eq', '$in'].includes(ops[0]) && clause?.$gte !== null && clause?.$lte !== null)
      )
        return false
    } else if (range) {
      if (ops.length === 1 && clause.$type === 'number') continue
      if (
        ops.length !== Number(!!range.lower) + Number(!!range.upper) ||
        !ops.every((op) => ['$lt', '$lte', '$gt', '$gte'].includes(op))
      )
        return false
      if (range.lower && range.upper) {
        const lo = range.lower.value,
          hi = range.upper.value
        if (family(lo) !== family(hi)) return false
        const c = scan.index.pattern.compareValues(lo, hi)
        if (c > 0 || (!c && !(range.lower.inclusive && range.upper.inclusive))) return false
      }
    }
  }
  return true
}

function describeBounds({ index: { pattern }, bounds: { prefixes, range } }: Scan) {
  const prefix = prefixes[0]
  const endpoint = (start: boolean) => {
    let inclusive = true
    const key = Object.fromEntries(
      pattern.paths.map((path, i) => {
        if (i < prefix.length) return [path, prefix[i]]
        const low = start === (pattern.directions[i] === 1)
        if (i === prefix.length && range) {
          const edge = low ? range.lower : range.upper
          if (edge) {
            inclusive = edge.inclusive
            return [path, edge.value]
          }
          const sample = range.typeSample ?? range.lower?.value ?? range.upper?.value
          if (numeric(sample))
            return [path, low ? (range.typeSample !== undefined ? NaN : -Infinity) : Infinity]
          if (sample instanceof Date)
            return [path, new BSONDate(low ? -(1n << 63n) : (1n << 63n) - 1n)]
          if (sample instanceof ObjectId)
            return [path, new ObjectId(new Uint8Array(12).fill(low ? 0 : 255))]
          if (sample instanceof Timestamp) return [path, new Timestamp(low ? 0n : (1n << 64n) - 1n)]
          if (typeof sample === 'boolean') return [path, !low]
          if (typeof sample === 'string') {
            inclusive = low
            return [path, low ? '' : {}]
          }
        }
        return [path, low === inclusive ? new MinKey() : new MaxKey()]
      }),
    )
    return { key, inclusive }
  }
  const start = endpoint(true),
    end = endpoint(false)
  return {
    startKey: start.key,
    startKeyInclusive: start.inclusive,
    endKey: end.key,
    endKeyInclusive: end.inclusive,
  }
}

function fromKeys(scan: Scan, filter: Doc, vars: Doc) {
  const { index } = scan
  if (index.series || index.collation !== collationKey(vars)) return
  if (index.spec.sparse) {
    const terms = queryTerms(filter)
    if (
      index.pattern.paths.some(
        (path, i) =>
          index.pattern.parts[i].some(arrayIndex) &&
          terms.get(path)?.some((t) => nullPoints(t.clause)),
      )
    )
      return
  }
  return keyMatcher(index.pattern, index.multiKeyPaths, filter, vars, undefined, true)
}

// A scalar position can prove a null equality for a count, even when a
// separate predicate still requires fetching the document.
function countResidual(scan: Scan, filter: Doc, vars: Doc) {
  const { index, bounds } = scan
  const { pattern } = index
  if (
    scan.residual ||
    index.spec.sparse ||
    index.wildcard ||
    bounds.overflowPrefix ||
    !bounds.prefixes[0]?.length ||
    pattern.hashed === 0 ||
    !pattern.parts[0].some(arrayIndex) ||
    index.multiKeyPaths[0].length ||
    !bounds.prefixes.some((p) => p[0] === null)
  )
    return
  const path = pattern.paths[0]
  const terms = queryTerms(filter).get(path)
  if (terms?.length !== 1 || terms[0].scopes.size) return
  const { clause } = terms[0]
  if (!keyMatcher(pattern, index.multiKeyPaths, { [path]: clause }, vars, undefined, true)) return
  return compile(withoutBound(filter, path), vars)
}

// Independent upper and lower bounds on an array create competing access
// paths. The classic planner can read a trial batch before COUNT sees its limit.
function trialSize(scan: Scan, filter: Doc) {
  const i = scan.bounds.prefixes[0]?.length
  if (!scan.bounds.range || !scan.index.multiKeyPaths[i]?.length) return 0
  const terms = queryTerms(filter).get(scan.index.pattern.paths[i]) ?? []
  return terms.some(
    ({ clause, scopes }) =>
      !scopes.size &&
      object(clause) &&
      ('$gt' in clause || '$gte' in clause) &&
      ('$lt' in clause || '$lte' in clause),
  )
    ? 101
    : 0
}

function countRows(
  t: Table | undefined,
  filter: Doc,
  options: QueryOptions,
  vars: Doc,
  skip: number,
  limit: number,
  aggregate: boolean,
  view?: Doc[],
  explain = false,
  planOnly = false,
): CountPlan {
  const spatial = geoFilter(filter)
  check(!aggregate || !spatial?.near, 'Near is unavailable in $match', 5626500)
  const text = textFilter(filter)
  const match = compile(spatial?.filter ?? filter, vars, text ? () => true : undefined)
  let hint = object(options.hint) && !Object.keys(options.hint).length ? undefined : options.hint
  check(hint === undefined || typeof hint === 'string' || object(hint), 'Invalid count hint', 9)
  const plan: CountPlan = {
    nCounted: 0,
    nSkipped: 0,
    stage: 'EOF',
    totalKeysExamined: 0,
    totalDocsExamined: 0,
    nReturned: 0,
  }
  const target = limit ? skip + limit : Infinity
  let matched = 0
  function finish() {
    plan.nSkipped = plan.stage === 'RECORD_STORE_FAST_COUNT' ? skip : Math.min(skip, matched)
    plan.nCounted = Math.max(0, Math.min(matched, target) - skip)
    plan.nReturned = aggregate && plan.nCounted ? 1 : 0
    if (aggregate) plan.countGroup = { skip, limit, ...(!t && { missing: true }) }
    return plan
  }
  if (text && !view) {
    const input = select(t, filter, options, vars, { hint, skip, limit })
    Object.assign(plan, input.plan)
    matched = input.rows.length
    return finish()
  }
  if (!t && !view) return finish()
  if (t) t = planningTable(t, vars)
  const cache =
    !view && !spatial
      ? prepareCache(
          t,
          filter,
          { ...options, hint },
          vars,
          { skip, limit },
          explain || planOnly ? 'explain' : 'execute',
        )
      : undefined
  if (cache) {
    t = cache.table
    hint = cache.hint
  }
  const { natural, forced } = resolveHint(t, view ? undefined : hint)
  if (t && !view && (spatial || forced?.geo || forced?.text)) {
    const input = select(t, filter, options, vars, { hint, skip, limit })
    Object.assign(plan, input.plan)
    matched = input.rows.length
    return finish()
  }
  const query = equalityList(filter)
  if (
    emptyAll(query) ||
    [...queryTerms(query).values()].some((terms) =>
      terms.some(
        ({ clause, scopes }) =>
          !scopes.size && object(clause) && Array.isArray(clause.$in) && !clause.$in.length,
      ),
    )
  )
    return finish()
  if (t && !view && !t.series && !aggregate && !Object.keys(query).length && hint === undefined) {
    plan.stage = 'RECORD_STORE_FAST_COUNT'
    matched = t.docs.size
    return finish()
  }
  if (t?.options.clusteredIndex && !view) {
    const input = select(t, filter, { ...options, hint }, vars, { hint }, true)
    Object.assign(plan, input.plan)
    if (!planOnly) {
      if (input.scan) while (matched < target && input.scan.next() !== undefined) matched++
      else matched = input.rows.length
      plan.totalDocsExamined = input.plan.totalDocsExamined
      plan.totalKeysExamined = input.plan.totalKeysExamined ?? 0
    }
    return finish()
  }
  const indexed = t && !view && !t.series && natural === undefined
  const scan =
    t && indexed
      ? cache
        ? cache.choose(query, forced, match, (scan) => countResidual(scan, query, vars))
        : chooseIndex(t, query, forced, vars)
      : undefined
  if (cache) Object.assign(plan, cache.report)
  const union =
    t && indexed && (!forced || forced.wildcard)
      ? unionScans(t, query, vars, scan, false, forced)
      : undefined
  check(!forced?.wildcard || scan || union, 'No query solutions for the hinted wildcard index', 291)
  if (t && union) {
    const branches = alternatives(query)!
    const seen = new Set<number>()
    const inputs = (plan.inputStages = union.map(describeScan))
    plan.stage = 'OR'
    plan.subplan = !aggregate && Object.hasOwn(query, '$or') && Object.keys(query).length === 1
    plan.dupsTested = plan.dupsDropped = 0
    const readers = union.map((branch, i) => {
      const exact = fromKeys(branch, branches[i], vars)
      if (exact) branch.accepts = exact
      else inputs[i].fetchBeforeMerge = true
      return exact
        ? undefined
        : (branch.residual ??
            countResidual(branch, branches[i], vars) ??
            compile(branches[i], vars))
    })
    if (planOnly) return finish()
    outer: for (const [i, branch] of union.entries()) {
      const input = inputs[i],
        test = readers[i]
      for (const [id] of scanKeys(branch, input, aggregate)) {
        if (test) {
          input.totalDocsExamined++
          if (!test(t.docs.get(id)!)) continue
        }
        input.nReturned++
        plan.dupsTested++
        if (seen.has(id)) {
          plan.dupsDropped++
          continue
        }
        seen.add(id)
        if (++matched >= target) break outer
      }
    }
    plan.covered = readers.every((r) => !r)
    plan.totalDocsExamined = inputs.reduce((n, p) => n + p.totalDocsExamined, 0)
    plan.totalKeysExamined = inputs.reduce((n, p) => n + p.totalKeysExamined!, 0)
    plan.keysReturned = matched
  } else if (t && scan) {
    Object.assign(plan, describeScan(scan))
    const exact = fromKeys(scan, query, vars)
    const direct = !!exact && exactInterval(scan, query)
    const idLookup =
      direct &&
      !forced &&
      plan.indexName === '_id_' &&
      scan.bounds.prefixes[0].length === 1 &&
      (!aggregate || !skip) &&
      !isRegex(query._id) &&
      (!object(query._id) || !Object.hasOwn(query._id, '$in'))
    if (idLookup) plan.stage = aggregate ? 'EXPRESS_IXSCAN' : 'IDHACK'
    else if (direct && (!aggregate || (!skip && !limit))) {
      plan.stage = 'COUNT_SCAN'
      plan.indexBounds = describeBounds(scan)
    }
    plan.covered = !!exact && !idLookup
    if (planOnly) return finish()
    if (direct && !plan.isMultiKey && !idLookup) {
      const { index, bounds } = scan
      const locate = position(index.pattern, bounds.prefixes[0], bounds.range)
      matched = Math.min(target, index.buckets.rangeSize(locate, true))
      // Explain reports the logical scan work even when ranks skip whole subtrees.
      plan.totalKeysExamined = plan.keysReturned = matched
    } else {
      if (exact) scan.accepts = exact
      const stop =
        !aggregate && explain && limit ? Math.max(target, trialSize(scan, query)) : target
      const test = scan.residual ?? countResidual(scan, query, vars) ?? match
      for (const [id] of scanKeys(scan, plan, aggregate)) {
        if (!plan.covered) {
          plan.totalDocsExamined++
          if (!test(t.docs.get(id)!)) continue
        }
        if (++matched >= stop) break
      }
    }
    if (plan.stage === 'COUNT_SCAN' && !aggregate && matched < target) plan.totalKeysExamined!++
    plan.fetchReturned = matched
  } else {
    plan.stage = 'COLLSCAN'
    plan.direction = natural === -1 ? 'backward' : 'forward'
    if (planOnly) return finish()
    const add = (row: Doc) => {
      plan.totalDocsExamined++
      return match(row) && ++matched >= target
    }
    if (view || t?.series) {
      for (const row of view ?? t!.series!.rows(t!.docs, natural === -1)) if (add(row)) break
    } else if (t) {
      for (const [, row] of t.docs.range(() => 0, natural === -1)) if (add(row)) break
    }
  }
  return finish()
}

export function countQuery(
  state: State,
  name: string,
  filter: Doc,
  options: CountOptions = {},
  explain = false,
  access?: Access,
) {
  check(object(filter ?? {}), 'Expected a count query document', 14)
  check(options.skip == null || numeric(options.skip), 'Expected a numeric skip', 14)
  const skip = Math.trunc(Number(options.skip)) || 0
  check(skip >= 0, 'Expected a nonnegative skip')
  check(options.limit === undefined || numeric(options.limit), 'Expected a numeric limit')
  const limit = options.limit === undefined ? 0 : Math.abs(Number(integer(options.limit, 9)))
  const table = state.get(name)
  const vars = variables(options, table?.options.collation, access?.constants())
  if (table?.options.viewOn && access) {
    const stages: Doc[] = []
    if (Object.keys(filter ?? {}).length) stages.push({ $match: filter })
    if (skip) stages.push({ $skip: skip })
    if (limit) stages.push({ $limit: limit })
    stages.push({ $count: 'count' })
    const view = readView(
      state,
      name,
      stages,
      options,
      vars,
      statsContext(access, options, explain),
    )
    if (view) {
      const { plan, rows } = view
      return {
        ...plan,
        nCounted: rows[0]?.count ?? 0,
        nSkipped: plan.nSkipped ?? Math.min(skip, plan.view?.pipeline?.executorReturned ?? skip),
        totalKeysExamined: plan.totalKeysExamined ?? 0,
      }
    }
  }
  const view =
    table?.options.viewOn || bucketSource(state, name)
      ? documents(state, name, [], vars, false, access && statsContext(access, options, explain))
      : undefined
  return countRows(table, filter ?? {}, options, vars, skip, limit, false, view, explain)
}

// Recognize the driver's countDocuments pipeline as well as a $count stage.
// Leave any later transformations and output stages to the pipeline executor.
export function countPrefix(
  t: Table | undefined,
  steps: Doc[],
  options: QueryOptions,
  vars: Doc,
  explain = false,
) {
  let at = 0
  const has = (op: string) =>
    object(steps[at]) && Object.keys(steps[at]).length === 1 && Object.hasOwn(steps[at], op)
  const filter = has('$match') ? steps[at++].$match : {}
  if (!object(filter)) return
  const skipAt = has('$skip') ? at++ : -1
  const limitAt = has('$limit') ? at++ : -1
  let field: string | undefined, spec: Doc | undefined
  if (has('$count')) {
    field = steps[at].$count
    countField(field)
  } else if (has('$group')) {
    const g = steps[at].$group
    if (!object(g) || !Object.hasOwn(g, '_id') || (g._id !== null && typeof g._id !== 'number'))
      return
    const names = Object.keys(g).filter((k) => k !== '_id')
    if (
      !names.length ||
      !names.every(
        (k) =>
          object(g[k]) &&
          Object.keys(g[k]).length === 1 &&
          (g[k].$sum === 1 || Object.hasOwn(g[k], '$count')),
      )
    )
      return
    group([], g, vars)
    spec = g
  } else return
  const skip = skipAt < 0 ? 0 : checkSize('$skip', steps[skipAt].$skip)
  const limit = limitAt < 0 ? 0 : checkSize('$limit', steps[limitAt].$limit)
  const plan = countRows(
    t,
    filter,
    options,
    { ...vars, [groupMatch]: true },
    skip,
    limit,
    true,
    undefined,
    explain,
  )
  if (field !== undefined) plan.countGroup!.field = field
  const n = plan.nCounted
  const rows: Doc[] = []
  if (n)
    rows.push(
      field !== undefined
        ? { [field]: n }
        : {
            _id: spec!._id,
            ...Object.fromEntries(
              Object.keys(spec!)
                .filter((k) => k !== '_id')
                .map((k) => [k, n]),
            ),
          },
    )
  return { plan, rows, consumed: at + 1 }
}

// A leading scan whose only consumer counts the concatenated rows can
// return its cardinality directly. The foreign branches keep their own plans.
export function countInput(
  t: Table | undefined,
  filter: Doc,
  options: QueryOptions,
  vars: Doc,
  planOnly = false,
  explain = false,
) {
  const { nCounted, nSkipped, countGroup, ...plan } = countRows(
    t,
    filter,
    options,
    vars,
    0,
    0,
    true,
    undefined,
    explain,
    planOnly,
  )
  if (!planOnly && plan.stage === 'COUNT_SCAN') plan.totalKeysExamined++
  plan.nReturned = nCounted
  return plan
}
