import { strictApi } from '../commands/api-index.js'
import { now, recordRead } from '../metrics.js'
import { implies, queryTerms } from './bounds.js'
import type { FindOptions } from '../query/cursor.js'
import { FindMetadata, hasMetadata } from '../query/find-options.js'
import { describeScan, recordId, select, type Table, type Plan } from './indexes.js'
import { textMetadata } from '../metadata.js'
import { compile, isRegex } from '../query/query.js'
import { textFilter, textQuery } from './text-query.js'
import { check, object, put, type Doc } from '../values.js'

function equality(clause: any) {
  if (isRegex(clause)) return
  if (!object(clause) || !Object.keys(clause).some((k) => k.startsWith('$'))) return clause
  if (Object.hasOwn(clause, '$eq')) return clause.$eq
  if (Array.isArray(clause.$in) && clause.$in.length === 1 && !isRegex(clause.$in[0]))
    return clause.$in[0]
}

// Follow just the path to the single text clause. Each sibling of an OR
// needs its own indexed access path, with all enclosing conjunctions intact.
function splitText(doc: Doc): { main: Doc; others: Doc[] } {
  if (Object.hasOwn(doc, '$text')) return { main: doc, others: [] }
  for (const key of ['$and', '$or']) {
    const parts = doc[key]
    if (!Array.isArray(parts)) continue
    const at = parts.findIndex((p) => textFilter(p))
    if (at < 0) continue
    const { main, others } = splitText(parts[at])
    const shared = { ...doc }
    delete shared[key]
    const clauses = Object.keys(shared).length ? [shared] : []
    const siblings = parts.filter((_, i) => i !== at)
    if (key === '$and') clauses.push(...siblings)
    else others.push(...siblings)
    const constrain = (branch: Doc) => (clauses.length ? { $and: [branch, ...clauses] } : branch)
    return { main: constrain(main), others: others.map(constrain) }
  }
  check(false, 'Missing text query')
}

export function textRead(
  t: Table | undefined,
  filter: Doc,
  expression: NonNullable<ReturnType<typeof textFilter>>,
  vars: Doc,
  find?: FindOptions,
) {
  const index = t && [...t.indexes.values()].find((i) => i.text)
  check(t && index?.text, 'Text search needs a text index', 27)
  const spec = index.spec,
    text = index.text
  const query = textQuery(text, expression.spec)
  check(!spec.hidden && !Reflect.has(vars, strictApi), 'Text index is unavailable', 291)
  const metadata = new FindMetadata(false, !!t.options.clusteredIndex)
  const { main, others } = expression.disjunction ? splitText(filter) : { main: filter, others: [] }
  // Scores become available to projections only after the match is evaluated.
  const scope = { ...vars, [textMetadata]: new WeakMap() }
  const match = compile(main, scope, () => true)
  const predicates = queryTerms(main)
  check(
    !spec.partialFilterExpression || implies(predicates, spec.partialFilterExpression, vars),
    'Partial text index requires its filter',
    291,
  )
  const indexPrefix: Doc = {}
  const prefix = text.prefix.map((k) => {
    const key = predicates
      .get(k)
      ?.map(({ clause }) => equality(clause))
      .find((v) => v !== undefined)
    check(key !== undefined, 'Compound text index requires prefix equality', 291)
    put(indexPrefix, k, key)
    return key
  })
  const plan: Plan = {
    ...describeScan({ index, direction: -1 }),
    stage: 'TEXT_MATCH',
    indexPrefix,
    parsedTextQuery: query.parsed,
    textIndexVersion: text.version,
  }
  if (find?.sort) plan.inMemorySort = true
  if (find?.projection || find?.showRecordId) plan.projectionStage = 'PROJECTION_DEFAULT'
  if (find?.returnKey) plan.returnKey = true
  // Relevance can increase when a later term matches a document already
  // returned. Only an unordered page without score consumers may stop early.
  const target =
    !others.length && find?.limit && !find.sort && !hasMetadata(find.projection)
      ? (find.skip ?? 0) + Math.abs(find.limit)
      : Infinity
  const seen = new Set<number>()
  const rows: Doc[] = []
  const { directions, compareValues } = index.pattern
  terms: for (const term of query.terms) {
    const bound = [...prefix, term]
    const locate = (tuple: any[]) => {
      for (let i = 0; i < bound.length; i++) {
        const difference = compareValues(tuple[i], bound[i])
        if (difference) return difference * directions[i]
      }
      return 0
    }
    for (const [tuple, ids] of index.buckets.range(locate, true)) {
      const score = Number(tuple[bound.length])
      for (const [id] of ids.range(() => 0, true)) {
        plan.totalKeysExamined!++
        const row = t.docs.get(id)!
        if (seen.has(id)) {
          const previous = metadata.sources.get(row)
          if (previous) previous.score = previous.score! + score
          continue
        }
        seen.add(id)
        plan.totalDocsExamined++
        if (!query.matches(row) || !match(row)) continue
        metadata.sources.set(row, { id, score })
        rows.push(row)
        if (rows.length >= target) break terms
      }
    }
  }
  if (others.length) {
    const returned = new Set(rows)
    const inputs: Plan[] = [{ ...plan, nReturned: rows.length }]
    for (const branch of others) {
      const read = select(t, branch, {}, vars)
      check(
        read.plan.stage !== 'COLLSCAN',
        'Every alternative to a text query requires an index',
        291,
      )
      inputs.push(read.plan)
      plan.totalKeysExamined! += read.plan.totalKeysExamined ?? 0
      plan.totalDocsExamined += read.plan.totalDocsExamined
      for (const row of read.rows) {
        if (returned.has(row)) continue
        returned.add(row)
        metadata.remember(row, recordId(t, row))
        rows.push(row)
      }
    }
    plan.stage = 'OR'
    plan.inputStages = inputs
  }
  Reflect.set(vars, textMetadata, metadata.sources)
  plan.nReturned = rows.length
  return { rows, metadata, plan, ordered: false, skipped: false }
}

export function joinedText(
  t: Table | undefined,
  filter: Doc,
  vars: Doc,
  checking: boolean,
  explain: boolean,
) {
  if (checking) {
    compile(filter, vars, () => false)
    Reflect.set(vars, textMetadata, new WeakMap())
    return []
  }
  const start = now()
  const { plan, rows } = select(t, filter, {}, vars)
  if (!explain) recordRead(t, start, plan)
  return rows
}
