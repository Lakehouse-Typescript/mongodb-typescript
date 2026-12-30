import { viewPipeline } from '../catalog/view-plan.js'
import { expressionFields } from '../query/planning/covered.js'
import { carryMetadata } from '../metadata.js'
import {
  checkTraversal,
  aggregationPath as path,
  joinKeys,
  writePath as write,
} from './aggregation-path.js'
import { Long } from '../bson/bson.js'
import { expression, validateExpression } from '../expressions/expressions.js'
import { collationKey, cmp } from '../query/options.js'
import { compile, isRegex } from '../query/query.js'
import { TreeMap } from '../storage/tree.js'
import { now } from '../metrics.js'
import { unwinder } from './unwind.js'
import type { Lookup } from './pipeline.js'
import type { GraphStats } from './join-read.js'
import { check, compare, numeric, object, values, type Doc } from '../values.js'

function parse(spec: Doc, vars: Doc) {
  check(object(spec), 'Expected $graphLookup object', 9)
  if (object(spec.from)) {
    for (const [k, v] of Object.entries(spec.from)) {
      check(k === 'coll' || k === 'db', 'Unknown namespace option', 40415)
      check(typeof v === 'string', 'Expected namespace string', 14)
    }
  }
  check(typeof spec.from === 'string', 'Expected collection name in $graphLookup', 9)
  check(
    spec.from && !spec.from.startsWith('.') && !spec.from.includes('\0'),
    'Invalid namespace',
    73,
  )
  let limit = Infinity
  for (const [name, v] of Object.entries(spec)) {
    switch (name) {
      case 'from':
        break
      case 'as':
      case 'connectFromField':
      case 'connectToField':
      case 'depthField':
        check(typeof v === 'string', 'Expected string for ' + name, object(v) ? 13111 : 40103)
        break
      case 'startWith':
        validateExpression(v, vars)
        break
      case 'maxDepth':
        check(numeric(v), 'Expected numeric maxDepth', 40100)
        limit = Number(v)
        check(!(limit <= -1), 'Expected nonnegative maxDepth', 40101)
        check(
          Number.isInteger(limit) && limit <= Number(Long.MAX_VALUE),
          'Expected integral maxDepth',
          40102,
        )
        break
      case 'restrictSearchWithMatch':
        check(object(v), 'Expected restriction document', 40185)
        break
      default:
        check(false, 'Unknown $graphLookup argument ' + name, 40104)
    }
  }
  check(
    spec.as && spec.connectFromField && spec.connectToField && Object.hasOwn(spec, 'startWith'),
    'Incomplete $graphLookup specification',
    40105,
  )
  const output = path(spec.as, vars)
  const outgoing = path(spec.connectFromField, vars)
  const incoming = path(spec.connectToField, vars)
  const depth = spec.depthField === undefined ? undefined : path(spec.depthField, vars)
  compile(spec.restrictSearchWithMatch, vars)
  return { output, outgoing, incoming, depth, limit }
}

// A following inclusion projection needs only the original fields it
// retains and the fields used to compute the starting keys.
export function graphProjection(spec: Doc, projection: Doc) {
  if (
    !object(spec) ||
    !object(projection) ||
    !Object.values(projection).some((v) => v === 1 || v === true) ||
    typeof spec.as !== 'string' ||
    spec.as.includes('.') ||
    spec.as === '_id'
  )
    return
  const names = new Set<string>()
  if (projection._id !== 0 && projection._id !== false) names.add('_id')
  for (const [name, value] of Object.entries(projection)) {
    if (name === '_id' && (value === 0 || value === false)) continue
    if (name.includes('.') || name.startsWith('$') || (value !== 1 && value !== true)) return
    if (name !== spec.as) names.add(name)
  }
  if (
    !expressionFields(spec.startWith, names) ||
    !names.size ||
    [...names].some((name) => name.includes('.'))
  )
    return
  return {
    ...Object.fromEntries([...names].map((name) => [name, 1])),
    ...(!names.has('_id') && { _id: 0 }),
  }
}

export function graphLookup(
  rows: Doc[],
  spec: Doc,
  lookup: Lookup,
  vars: Doc,
  expand?: Doc | string,
  requested = Infinity,
  nesting = 1,
) {
  const { output, outgoing, incoming, depth, limit } = parse(spec, vars)
  const emit = expand === undefined ? undefined : unwinder(expand, vars)
  const startTime = now()
  const stats: GraphStats | undefined = lookup.graphs
    ? {
        indexesUsed: [],
        totalKeysExamined: 0,
        totalDocsExamined: 0,
        collectionScans: 0,
        searches: 0,
        cacheHits: 0,
        nReturned: rows.length,
        executionTimeMillisEstimate: 0,
        ...(expand !== undefined && { unwound: 0 }),
      }
    : undefined
  if (stats) lookup.graphs!.set(spec, stats)
  if (!rows.length || lookup.plannerOnly) {
    lookup(spec.from, true)
    return []
  }
  const order = (a: any, b: any) => cmp(a, b, vars)
  const target = spec.connectToField
  const restrict = spec.restrictSearchWithMatch
  const view = lookup.foreignView?.(spec.from, vars)
  lookup.checkForeign?.(spec.from, [], vars, nesting, true)
  const read = view ? undefined : lookup.reader?.(spec.from, [{ $match: {} }], spec)
  const foreign = view || read ? undefined : lookup(spec.from)
  const cache = new TreeMap<any, Doc[]>(order)
  const collated = collationKey(vars) !== 'simple'
  // Each depth issues one membership query for the uncached frontier.
  // A null edge can match a missing child only if the path also exists.
  function search(keys: any[]) {
    const hasNull = keys.includes(null)
    const patterns = keys.filter(isRegex)
    const literals = patterns.length ? keys.filter((key) => !isRegex(key)) : keys
    const clauses: Doc[] = patterns.map((pattern) => ({ [target]: pattern }))
    if (literals.length)
      clauses.push({ [target]: { $in: literals, ...(hasNull && { $exists: true }) } })
    const match = clauses.length === 1 ? clauses[0] : { $or: clauses }
    const filter = restrict && Object.keys(restrict).length ? { $and: [match, restrict] } : match
    if (stats) stats.searches++
    if (view)
      return view.read(
        viewPipeline([...view.stages, { $match: filter }]),
        { ...vars },
        nesting,
        stats,
      )
    if (!read) return foreign!.filter(compile(filter, vars))
    const points = filter === match && !patterns.length ? { field: target, keys } : undefined
    const found = read(filter, vars, stats, points).rows
    return hasNull && points
      ? found.filter((doc) => values(doc, target).some((v) => v !== undefined))
      : found
  }
  const results: Doc[] = []
  for (const row of rows) {
    const start = expression(spec.startWith, row, vars)
    const result: Doc[] = []
    // Connections use the query collation. Visited ids retain binary identity.
    const visited = new TreeMap<any, boolean>(compare)
    let frontier = new TreeMap<any, boolean>(order)
    const enqueue = (key: any) => {
      if (key !== undefined) frontier.set(key, true)
    }
    if (Array.isArray(start)) start.forEach(enqueue)
    else enqueue(start)
    for (let level = 0; frontier.size; level++) {
      const pending = frontier
      frontier = new TreeMap<any, boolean>(order)
      const cached = collated ? new TreeMap<Doc, boolean>(order) : undefined
      const misses: any[] = []
      const visit = (source: Doc) => {
        if (visited.get(source._id)) return
        check(Object.hasOwn(source, '_id'), 'Expected _id for $graphLookup deduplication', 40271)
        visited.set(source._id, true)
        if (depth) checkTraversal(depth, vars)
        const hit = depth ? write(source, depth, Long.fromNumber(level)) : source
        result.push(hit)
        if (level < limit) joinKeys(hit, outgoing, enqueue)
      }
      for (const [key] of pending) {
        const entries = cache.get(key)
        if (!entries) {
          misses.push(key)
          continue
        }
        pending.set(key, false)
        if (stats) stats.cacheHits++
        for (const doc of entries) {
          // Cache hits form a set of collated documents before id deduplication.
          if (cached?.get(doc)) continue
          cached?.set(doc, true)
          visit(doc)
        }
      }
      if (!misses.length) continue
      for (const doc of search(misses)) {
        visit(doc)
        // A regex, an entire array or a missing child can satisfy the query
        // without contributing that same value to the cache.
        joinKeys(doc, incoming, (key) => {
          if (!pending.get(key)) return
          const entries = cache.get(key)
          if (!entries) cache.set(key, [doc])
          else if (entries.at(-1) !== doc) entries.push(doc)
        })
      }
    }
    checkTraversal(output, vars)
    const joined = carryMetadata(vars, row, write(row, output, result))
    if (!emit) results.push(joined)
    else {
      emit(joined, results, requested)
      if (results.length >= requested) break
    }
  }
  if (stats) {
    stats.indexesUsed.sort()
    if (expand !== undefined) stats.unwound = results.length
    stats.executionTimeMillisEstimate = Math.max(0, Math.floor(now() - startTime))
  }
  return results
}
