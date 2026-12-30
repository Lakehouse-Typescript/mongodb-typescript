import { policyOf, withPolicy } from '../query/query-settings.js'
import { prepareCache } from '../query/planning/plan-cache.js'
import { textFilter } from '../indexes/text-query.js'
import { geoFilter } from '../indexes/geo-query.js'
import type { Access } from '../database.js'
import { expandIndex, wildcardTerms } from '../indexes/wildcard.js'
import { checkTraversal, aggregationPath, joinKeys } from '../aggregation/aggregation-path.js'
import { calculateObjectSize } from '../bson/bson.js'
import {
  distinctIntervals,
  implies,
  prefixRanges,
  queryTerms,
  type DistinctInterval,
} from '../indexes/bounds.js'
import { keyMatcher } from '../query/planning/covered.js'
import {
  describeScan,
  equalityList,
  type Index,
  type Plan,
  type State,
  type Table,
} from '../indexes/indexes.js'
import { maxDocumentSize } from '../limits.js'
import { cmp, collationKey, variables, type QueryOptions } from '../query/options.js'
import { compile, isRegex } from '../query/query.js'
import { TreeMap } from '../storage/tree.js'
import { check, clone, equal, object, own, type Doc } from '../values.js'
import { bucketSource, readCollection } from '../catalog/views.js'

const maxReplySize = maxDocumentSize - 4096
type Terms = ReturnType<typeof queryTerms>

function choose(
  t: Table,
  key: string,
  filter: Doc,
  terms: Terms,
  options: QueryOptions,
  vars: Doc,
) {
  const empty = !Object.keys(filter).length
  const hint = options.hint
  const signature = collationKey(vars)
  let best: { index: Index; column: number; matches: (tuple: any[]) => boolean } | undefined
  for (const base of t.indexes.values())
    for (const index of expandIndex(base, terms)) {
      if (
        index.wildcard &&
        (index.pattern.wide ||
          index.collation !== 'simple' ||
          index.pattern.routes?.length !== 1 ||
          index.pattern.routes[0] !== key)
      )
        continue
      const { pattern, multiKeyPaths, spec } = index
      const column = pattern.paths.indexOf(key)
      if (
        index.text ||
        index.geo ||
        column < 0 ||
        column === pattern.hashed ||
        spec.hidden ||
        index.series ||
        signature !== index.collation
      )
        continue
      if (
        hint !== undefined &&
        !(typeof hint === 'string' ? hint === spec.name : equal(hint, spec.key))
      )
        continue
      if (spec.partialFilterExpression && !implies(terms, spec.partialFilterExpression, vars))
        continue
      // With a filter, one matching array element can admit every other
      // element in that document. A scan on the element alone loses values.
      if (empty ? column !== 0 : !!multiKeyPaths[column].length) continue
      const exists =
        spec.sparse &&
        pattern.paths.length === 1 &&
        Object.keys(filter).length === 1 &&
        object(own(filter, key)) &&
        Object.keys(filter[key]).length === 1 &&
        filter[key].$exists === true
      const matches = keyMatcher(pattern, multiKeyPaths, exists ? {} : filter, vars, key)
      if (!matches) continue
      if (
        spec.sparse &&
        !empty &&
        !exists &&
        !implies(terms, { [pattern.paths[0]]: { $exists: true } }, vars)
      )
        continue
      if (!best || (empty && pattern.paths.length < best.index.pattern.paths.length))
        best = { index, column, matches }
    }
  return best
}

function intervalAt(intervals: DistinctInterval[], value: any) {
  let lo = 0,
    hi = intervals.length
  while (lo < hi) {
    const mid = (lo + hi) >>> 1
    if (intervals[mid].locate(value) > 0) lo = mid + 1
    else hi = mid
  }
  return intervals[lo]
}

// After a match, advance past all keys sharing the prefix through the
// distinct field. A later filter component may require a narrower seek
// before the first qualifying tuple in that prefix is found.
function scanDistinct(
  index: Index,
  column: number,
  terms: Terms,
  matches: (tuple: any[]) => boolean,
  plan: Plan,
  emit: (id: number, tuple: any[]) => void,
) {
  const { buckets, pattern } = index
  const bounds = distinctIntervals(pattern, wildcardTerms(index, terms))
  const width = bounds.length
  const seek = (prefix: any[], size: number, interval?: DistinctInterval) =>
    buckets.seek((tuple) => {
      for (let i = 0; i < size; i++) {
        const c = pattern.compareValues(tuple[i], prefix[i])
        if (c) return c * pattern.directions[i]
      }
      if (!interval) return -1
      for (let i = size; i < width; i++) {
        const c = (i === size ? interval : bounds[i][0]).start(tuple[i])
        if (c) return c
      }
      return 0
    })
  let entry = seek([], 0, bounds[0][0])
  outer: while (entry) {
    const [key, bucket] = entry
    plan.totalKeysExamined!++
    for (let i = 0; i < width; i++) {
      const interval = intervalAt(bounds[i], key[i])
      if (!interval || interval.locate(key[i]) < 0) {
        // An exhausted suffix can only advance if some earlier
        // component has another permissible value.
        if (!interval && bounds.slice(0, i).every((list, j) => list.at(-1)!.endsAt(key[j]))) return
        entry = seek(key, i, interval)
        continue outer
      }
    }
    // The tree's comparator groups equal numbers of different BSON types.
    // The first live record supplies the actual value and type.
    const [id, tuple] = bucket.seek(() => 0)!
    if (matches(tuple)) {
      plan.nReturned++
      plan.keysReturned!++
      emit(id, tuple)
      entry = seek(key, column + 1)
    } else entry = seek(key, width)
  }
}

function eligible(terms: Terms, vars: Doc) {
  for (const group of terms.values())
    for (const { clause } of group) {
      if (isRegex(clause) || (object(clause) && Object.hasOwn(clause, '$regex'))) {
        if (collationKey(vars) !== 'simple' || !prefixRanges(clause)) return false
        continue
      }
      if (!object(clause)) continue
      for (const [op, arg] of Object.entries(clause)) {
        if (op === '$type' && arg !== 'number') return false
        if (
          op === '$not' &&
          (!object(arg) || !Object.keys(arg).every((k) => k === '$eq' || k === '$in'))
        )
          return false
        if (['$mod', '$regex', '$options'].includes(op)) return false
        if (op === '$in' && arg.some(isRegex)) return false
      }
    }
  return true
}

// Grouping a single scalar field without accumulators can skip straight
// to each new index prefix. A multikey group key must keep the whole array,
// and a sparse index can omit the null group for missing values.
export function distinctGroupPrefix(
  table: Table | undefined,
  steps: Doc[],
  options: QueryOptions,
  vars: Doc,
) {
  if (!table || table.series || collationKey(vars) !== 'simple') return
  const at = object(steps[0]?.$match) && Object.keys(steps[0]).length === 1 ? 1 : 0
  const stage = steps[at],
    spec = stage?.$group
  if (
    !object(stage) ||
    Object.keys(stage).length !== 1 ||
    !object(spec) ||
    Object.keys(spec).length !== 1
  )
    return
  const path = spec._id
  if (typeof path !== 'string' || !/^\$[^.$\0]+$/.test(path)) return
  const key = path.slice(1),
    filter = at ? steps[0].$match : {}
  if (Object.keys(filter).some((k) => k !== key) || geoFilter(filter)) return
  compile(filter, vars)
  const terms = queryTerms(filter)
  if (
    !eligible(terms, vars) ||
    terms
      .get(key)
      ?.some(({ clause }) => object(clause) && Array.isArray(clause.$in) && !clause.$in.length)
  )
    return
  const scan = choose(table, key, filter, terms, options, vars)
  if (
    !scan ||
    scan.column !== 0 ||
    scan.index.multiKeyPaths[0].length ||
    scan.index.spec.sparse ||
    scan.index.wildcard
  )
    return
  const { index, matches } = scan
  const plan: Plan = {
    ...describeScan({ index, direction: 1 }),
    stage: 'DISTINCT_SCAN',
    distinctKey: key,
    covered: true,
    projectionStage: 'PROJECTION_COVERED',
  }
  const rows: Doc[] = []
  scanDistinct(index, 0, terms, matches, plan, (_, tuple) => rows.push({ _id: tuple[0] ?? null }))
  return { rows, plan, consumed: at + 1 }
}

export function distinctQuery(
  state: State,
  name: string,
  key: string,
  query: Doc,
  options: QueryOptions = {},
  explain = false,
  access?: Access,
) {
  check(key != null, 'Distinct requires a key', 40414)
  check(typeof key === 'string', 'Expected a string for the distinct key', 14)
  check(!key.includes('\0'), 'Key field cannot contain an embedded null byte', 31032)
  const clock = access?.constants()
  const parts = key.split('.')
  // A numeric array position requires the containing field in a projection.
  const position = parts.findIndex((p, i) => i > 0 && /^\d+$/.test(p))
  const projected = position < 0 ? key : parts.slice(0, position).join('.')
  check(!projected.includes('.$.'), 'Positional operator must end the path', 31394)
  const projectionPath = aggregationPath(
    projected.endsWith('.$') ? projected.slice(0, -2) : projected,
    clock,
  )
  check(query == null || object(query), 'Expected a document for the distinct query', 14)
  if (object(options.hint) && !Object.keys(options.hint).length)
    options = { ...options, hint: undefined }
  const table = state.get(name)
  const vars = variables(options, table?.options.collation, clock)
  const hint = options.hint
  check(
    hint === undefined || typeof hint === 'string' || object(hint),
    'Hint must be a string or an object',
    9,
  )
  const spatial = geoFilter(query ?? {})
  const text = textFilter(query ?? {})
  if (text) check(table, 'Text search requires an index', 27)
  compile(spatial?.filter ?? query ?? {}, vars, text ? () => true : undefined)
  const filter = equalityList(query ?? {})
  const terms = queryTerms(filter)
  const values: any[] = []
  if (
    (!table && !bucketSource(state, name)) ||
    [...terms.values()].some((group) =>
      group.some(({ clause }) => object(clause) && Array.isArray(clause.$in) && !clause.$in.length),
    )
  ) {
    const plan: Plan = {
      stage: 'EOF',
      distinctKey: key,
      nReturned: 0,
      totalKeysExamined: 0,
      totalDocsExamined: 0,
    }
    return { values, plan }
  }
  const result = new TreeMap<any, true>((a, b) => cmp(a, b, vars))
  let bytes = 0
  const field = parts.at(-1)!
  function add(value: any, offset?: number) {
    if (result.get(value)) return
    bytes +=
      calculateObjectSize(
        { [offset === undefined ? field : String(offset)]: value },
        { ignoreUndefined: false },
      ) - 5
    check(bytes < maxReplySize, 'distinct too big, 16mb cap', 17217)
    result.set(value, true)
  }
  const canScan =
    !text && !spatial && table && !table.options.viewOn && !table.series && eligible(terms, vars)
  const cache = canScan
    ? prepareCache(
        table,
        filter,
        options,
        vars,
        {
          projection: {
            ...(projected !== '_id' && !projected.startsWith('_id.') && { _id: 0 }),
            [projected]: 1,
          },
        },
        explain ? 'explain' : 'execute',
      )
    : undefined
  const scan = canScan
    ? choose(
        cache?.table ?? table,
        key,
        filter,
        terms,
        cache ? { ...options, hint: cache.hint } : options,
        vars,
      )
    : undefined
  let plan: Plan
  if (scan && table) {
    const { index, column, matches } = scan
    const covered = index.collation === 'simple' && position < 0
    plan = {
      ...describeScan({ index, direction: 1 }),
      ...cache?.report,
      stage: 'DISTINCT_SCAN',
      distinctKey: key,
      distinctProjection: projected,
    }
    if (covered) {
      plan.covered = true
      plan.projectionStage = projectionPath.length > 1 ? 'PROJECTION_DEFAULT' : 'PROJECTION_COVERED'
    } else if (!Object.keys(filter).length)
      plan.projectionStage = projectionPath.length > 1 ? 'PROJECTION_DEFAULT' : 'PROJECTION_SIMPLE'
    scanDistinct(index, column, terms, matches, plan, (id, tuple) => {
      if (!covered) {
        plan.totalDocsExamined++
        const doc = table.docs.get(id)!
        if (!explain) joinKeys(doc, parts, add)
      } else if (!explain) {
        checkTraversal(projectionPath, vars)
        const value = tuple[column]
        if (Array.isArray(value)) value.forEach(add)
        else add(value)
      }
    })
  } else {
    const input = readCollection(
      state,
      name,
      filter,
      withPolicy(
        {
          hint,
          let: options.let,
          collation: options.collation,
        },
        policyOf(options),
      ),
      access,
      explain,
      false,
      false,
      key,
    )
    plan = input.plan.view ? input.plan : { ...input.plan, distinctKey: key }
    if (!explain) for (const row of input.rows) joinKeys(row, parts, add)
    else if (plan.view?.pipeline) {
      let expanded = 0
      for (const row of input.rows) {
        const start = expanded
        joinKeys(row, parts, () => expanded++)
        if (expanded === start) expanded++
      }
      const stage = (step: Doc, nReturned: number) => ({
        step,
        nReturned,
        executionTimeMillisEstimate: 0,
      })
      const path = '$_internalUnwoundArray'
      plan.view.pipeline.stages.push(
        stage(
          {
            $replaceRoot: {
              newRoot: {
                _internalUnwoundArray: { $_internalFindAllValuesAtPath: [{ $const: key }] },
              },
            },
          },
          input.rows.length,
        ),
        stage({ $unwind: { path, preserveNullAndEmptyArrays: true } }, expanded),
        stage(
          { $group: { _id: { $const: null }, distinct: { $addToSet: path } } },
          Number(!!expanded),
        ),
      )
    }
  }
  if (!explain) {
    for (const [value] of result) values.push(clone(value))
    // The final size check includes the OP_MSG header, flags and section
    // kind, before the body builder writes its closing zero.
    check(
      21 + calculateObjectSize({ values }) - 1 < maxReplySize,
      'distinct too big, 16mb cap',
      31299,
    )
  }
  return { values, plan }
}
