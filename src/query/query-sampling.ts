import { identical } from '../write/update-diff.js'
import { UUID, calculateObjectSize } from '../bson/bson.js'
import type { Table } from '../indexes/indexes.js'
import { check, clone, equal, numeric, object, type Doc } from '../values.js'

export type QueryAnalyzerOptions = { mode: 'off' } | { mode: 'full'; samplesPerSecond: number }
interface Configuration {
  mode: 'off' | 'full'
  samplesPerSecond: number
}
export interface QueryAnalyzerResult {
  newConfiguration: QueryAnalyzerOptions
  oldConfiguration?: Configuration
}
interface Analyzer extends Configuration {
  _id: string
  collUuid: UUID
  startTime: Date
  stopTime?: Date
}
export interface SampledQuery {
  _id: UUID
  ns: string
  collectionUuid: UUID
  cmdName: 'find' | 'aggregate' | 'count' | 'distinct' | 'findAndModify' | 'update' | 'delete'
  cmd: Doc
  expireAt: Date
}
export interface Sample {
  query: SampledQuery
  updatedPaths?: string[]
}
export interface QueryAnalysis {
  analyzers: Analyzer[]
  samples: Sample[]
  budgets?: Record<string, { time: number; tokens: number }>
}
export const analysisRouting = Symbol('shard key routing')
export const analysisCatalog = Symbol('query analysis catalog')
export function removeAnalyzers(current: QueryAnalysis, removed: Set<string>) {
  const budgets = { ...current.budgets }
  const analyzers = current.analyzers.filter((a) => {
    if (!removed.has(a._id)) return true
    delete budgets[a.collUuid.toString()]
    return false
  })
  return { ...current, analyzers, budgets }
}
export function analysisNamespace(ns: unknown) {
  check(typeof ns === 'string', 'Expected namespace', 14)
  const dot = ns.indexOf('.')
  check(
    dot > 0 && dot < ns.length - 1 && !ns.includes('\0') && !ns.includes('$'),
    'Invalid namespace',
    73,
  )
  const db = ns.slice(0, dot),
    coll = ns.slice(dot + 1)
  check(
    !['admin', 'local', 'config'].includes(db) && !coll.startsWith('system.'),
    'Cannot analyze internal collections',
    20,
  )
  return { db, coll }
}
export function analysisTable(t?: Table): asserts t is Table {
  check(t, 'The namespace does not exist', 26)
  check(!t.options.viewOn, 'Operation not supported for a view', 166)
  check(!t.series, 'Operation not supported for a time-series collection', 20)
}
export function configureAnalyzer(
  current: QueryAnalysis | undefined,
  ns: string,
  t: Table | undefined,
  options: Doc,
) {
  const { mode, samplesPerSecond } = options
  check(Object.hasOwn(options, 'mode'), 'Missing mode', 40414)
  check(typeof mode === 'string', 'Expected mode string', 14)
  check(mode === 'off' || mode === 'full', 'Invalid query analyzer mode')
  const specified = Object.hasOwn(options, 'samplesPerSecond')
  check(!specified || numeric(samplesPerSecond), 'Expected numeric sample rate', 14)
  const rate = Number(samplesPerSecond)
  check(
    mode === 'full' ? specified && rate > 0 && rate <= 50 : !specified,
    'Full mode needs a rate greater than zero and at most fifty. Off mode takes no rate.',
    72,
  )
  analysisTable(t)
  const analyzers = current?.analyzers ?? []
  const old = analyzers.find((x) => x._id === ns && equal(t.uuid, x.collUuid))
  const result: QueryAnalyzerResult = {
    newConfiguration: mode === 'off' ? { mode } : { mode, samplesPerSecond: rate },
  }
  if (mode === 'off' && old?.mode !== 'full') return { result }
  if (old) result.oldConfiguration = { mode: old.mode, samplesPerSecond: old.samplesPerSecond }
  const row: Analyzer =
    mode === 'off'
      ? { ...old!, mode, stopTime: new Date() }
      : {
          _id: ns,
          collUuid: t.uuid,
          mode,
          samplesPerSecond: rate,
          startTime: old?.mode === 'full' ? old.startTime : new Date(),
        }
  return {
    result,
    analysis: {
      budgets: current?.budgets,
      analyzers: [...analyzers.filter((a) => a._id !== ns), row],
      samples: liveSamples(current),
    },
  }
}

export function liveSamples(current?: QueryAnalysis, now = Date.now()) {
  return current?.samples.filter((s) => s.query.expireAt.getTime() > now) ?? []
}
export function sampleSource(spec: unknown) {
  check(object(spec), 'Expected $listSampledQueries options document', 6876000)
  if (Object.hasOwn(spec, 'namespace')) analysisNamespace(spec.namespace)
  return spec.namespace as string | undefined
}
export function listSamples(current: QueryAnalysis | undefined, ns?: string) {
  return liveSamples(current)
    .filter((s) => ns === undefined || ns === s.query.ns)
    .map((s) => clone(s.query))
}
const lifetime = 7 * 86400000
const commands = new Set([
  'find',
  'aggregate',
  'count',
  'distinct',
  'update',
  'delete',
  'findAndModify',
  'findandmodify',
])
export function enabledAnalyzer(current: QueryAnalysis | undefined, cmd: Doc, db: string) {
  if (!current || cmd.autocommit === false || cmd.explain) return
  const op = Object.keys(cmd)[0]
  if (!commands.has(op) || typeof cmd[op] !== 'string' || cmd.pipeline?.[0]?.$changeStream) return
  return current.analyzers.find((a) => a.mode === 'full' && a._id === db + '.' + cmd[op])
}
// The router owns the original command. Pass its per-statement changes
// through the write executor without adding fields to the BSON payload.
export const sampledChanges = Symbol('sampled update paths')
export type SampledChanges = Set<string>[]
export function changeSets(cmd: Doc): SampledChanges | undefined {
  return Reflect.get(cmd, sampledChanges)
}
export function sampleOptions(cmd: Doc) {
  const changes = changeSets(cmd)
  return changes && { [sampledChanges]: changes }
}
export function changedPaths(paths: Set<string>, before: Doc, after: Doc, prefix = '') {
  for (const k of new Set([...Object.keys(before), ...Object.keys(after)])) {
    const path = prefix + k
    if (!Object.hasOwn(before, k) || !Object.hasOwn(after, k)) {
      paths.add(path)
      continue
    }
    const a = before[k],
      b = after[k]
    if (Object.is(a, b)) continue
    if (object(a) && object(b)) changedPaths(paths, a, b, path + '.')
    else if (!identical(a, b)) paths.add(path)
  }
}
export function captureSamples(
  current: QueryAnalysis | undefined,
  cmd: Doc,
  db: string,
  t: Table | undefined,
  result: Doc,
): Sample[] {
  const analyzer = enabledAnalyzer(current, cmd, db)
  if (!analyzer || !t || !equal(t.uuid, analyzer.collUuid)) return []
  const op = Object.keys(cmd)[0],
    coll = cmd[op],
    cmdName = (op === 'findandmodify' ? 'findAndModify' : op) as SampledQuery['cmdName']
  const samples: Sample[] = []
  const expireAt = new Date(Date.now() + lifetime)
  const parts = op === 'update' ? cmd.updates : op === 'delete' ? cmd.deletes : [cmd]
  if (!Array.isArray(parts)) return []
  for (const [i, part] of parts.entries()) {
    if (result.writeErrors?.some((e: Doc) => e.index === i)) {
      if (cmd.ordered !== false) break
      continue
    }
    const id = new UUID()
    let body: Doc
    if (op === 'update' || op === 'delete') {
      const update = op === 'update'
      const entry = {
        ...part,
        ...(update && { multi: !!part.multi, upsert: !!part.upsert }),
        sampleId: id,
      }
      body = {
        [op]: coll,
        bypassDocumentValidation: !!cmd.bypassDocumentValidation,
        ordered: cmd.ordered ?? true,
        [op + 's']: [entry],
        $db: db,
      }
    } else if (cmdName === 'findAndModify') {
      body = {
        findAndModify: coll,
        query: cmd.query ?? {},
        remove: !!cmd.remove,
        upsert: !!cmd.upsert,
        new: !!cmd.new,
        sampleId: id,
        $db: db,
      }
      for (const k of ['sort', 'fields', 'update', 'arrayFilters', 'hint', 'collation'])
        if (cmd[k] != null) body[k] = cmd[k]
    } else {
      const aggregate = op === 'aggregate'
      const filter = aggregate ? cmd.pipeline?.[0]?.$match : op === 'find' ? cmd.filter : cmd.query
      body = {
        filter: filter ?? {},
        collation: cmd.collation ?? (aggregate ? { locale: 'simple' } : {}),
      }
    }
    if (cmd.let) body.let = cmd.let
    try {
      const query = {
        _id: id,
        ns: analyzer._id,
        collectionUuid: t.uuid,
        cmdName,
        cmd: clone(body),
        expireAt,
      }
      const updatedPaths = changeSets(cmd)?.[i]
      if (calculateObjectSize(query) < 16 * 1024 * 1024)
        samples.push({ query, ...(updatedPaths?.size && { updatedPaths: [...updatedPaths] }) })
    } catch {
      // A command may fit the BSON limits while its sample envelope exceeds them.
      // Collection operations have already succeeded at this point.
    }
  }
  return samples
}

// Persist the token bucket with the sampled commands so simultaneous routers
// draw from one namespace budget, even across leadership changes.
export function appendSamples(
  current: QueryAnalysis | undefined,
  batch: Sample[],
): QueryAnalysis | undefined {
  if (!current || !batch.length) return
  const now = Date.now()
  const budgets = { ...current.budgets }
  let samples: Sample[] | undefined
  for (const sample of batch) {
    const { ns, collectionUuid } = sample.query
    const config = current.analyzers.find(
      (a) => a._id === ns && a.mode === 'full' && equal(a.collUuid, collectionUuid),
    )
    if (!config) continue
    const rate = config.samplesPerSecond,
      capacity = Math.max(1, 2 * rate)
    const id = config.collUuid.toString()
    const last = budgets[id]
    const tokens =
      last && last.time >= config.startTime.getTime()
        ? Math.min(capacity, last.tokens + (rate * Math.max(0, now - last.time)) / 1000)
        : capacity
    if (tokens < 1) continue
    budgets[id] = { time: now, tokens: tokens - 1 }
    samples ??= liveSamples(current, now)
    samples.push(sample)
  }
  if (samples) return { ...current, samples, budgets }
}
