import { primaryName } from '../catalog/clustered.js'
import { parseConcern } from '../replication/read-concern.js'
import type { SessionId } from '../write/sessions.js'
import { documentEncoder, type UUID } from '../bson/bson.js'
import type { CappedLimit } from '../catalog/capped.js'
import { commandTimeout } from '../expressions/convert-numeric.js'
import type { Access } from '../database.js'
import type { State, Table } from '../indexes/indexes.js'
import { MD5 } from '../security/md5.js'
import { now } from '../metrics.js'
import { wireOperation, type Running } from '../operations.js'
import { mountedDatabase, statisticsHost } from '../aggregation/window/statistics.js'
import { check, clone, compare, object, put, type Doc } from '../values.js'

export interface DbHashOptions {
  collections?: readonly string[]
  maxTimeMS?: CappedLimit
  readConcern?: { level?: 'local' }
  comment?: unknown
}
export interface DbHashResult {
  host: string
  collections: Record<string, string>
  capped: string[]
  uuids: Record<string, UUID>
  md5: string
  timeMillis: number
}

function physicalCollections(state: State, database: string, names: Set<string>) {
  const entries: [string, Table][] = []
  if (database === 'local') return entries
  for (const [logical, t] of state) {
    if (t.options.viewOn) continue
    const name = t.series ? 'system.buckets.' + logical : logical
    if (names.size && !names.has(name)) continue
    if (name === 'system.profile' || name.startsWith('tmp.mr.') || name.startsWith('system.drop.'))
      continue
    entries.push([name, t])
  }
  // UTF-8 order is significant even for numeric-looking collection names.
  return entries.sort(([a], [b]) => compare(a, b))
}
function* records(t: Table): Generator<Doc> {
  if (t.series) {
    yield* t.series.pack(t.options.timeseries!, t.docs)
    return
  }
  const id = t.indexes.get(primaryName(t))
  if (!id && t.options.capped) {
    yield* t.docs.values()
    return
  }
  check(id, 'Missing _id index', 27)
  for (const [, ids] of id.buckets) for (const [rid] of ids) yield t.docs.get(rid)!
}
const encoder = new TextEncoder()
export async function databaseHash(
  access: Access,
  options: DbHashOptions,
  session?: SessionId,
): Promise<DbHashResult> {
  check(!access.inTransaction(), 'Cannot run dbHash in a transaction', 263)
  check(object(options), 'Expected dbHash options', 14)
  const concern = parseConcern(options.readConcern)
  check(
    !access.snapshotSession &&
      (!concern.level || concern.level === 'local') &&
      !concern.afterClusterTime,
    'dbHash requires local read concern',
    72,
  )
  const wire: Running | undefined = Reflect.get(options, wireOperation)
  const database = Reflect.get(options, mountedDatabase) ?? access.databaseName()
  const names = new Set<string>()
  // The legacy command treats a non-array filter like an omitted filter.
  if (Array.isArray(options.collections))
    for (const name of options.collections) {
      check(typeof name === 'string', 'Collection names must be strings')
      names.add(name)
    }
  const timeout = options.maxTimeMS === undefined ? 0 : commandTimeout(options.maxTimeMS)
  const operations = access.operations()
  const op =
    wire ??
    operations.begin({ dbHash: 1, ...options, ...(session && { lsid: session }), $db: database })
  const interrupt = () => {
    op.interrupted = true
  }
  op.interrupt = interrupt
  const deadline = timeout ? op.started + timeout : undefined
  const inspect = () => {
    check(!op.interrupted, 'Operation was interrupted', 11601)
    const time = now()
    check(deadline === undefined || time < deadline, 'operation exceeded time limit', 50)
    return time
  }
  try {
    // Hold the immutable catalog root for the whole scan, including across
    // yields. A concurrent commit publishes new roots for subsequent reads.
    const state = await access.read((state) => state, {
      command: { dbHash: 1 },
      options: { ...options, [wireOperation]: op },
      deadline,
    })
    op.interrupt = interrupt
    const encode = documentEncoder()
    const start = inspect()
    let lastYield = start
    const total = new MD5()
    const collections: Record<string, string> = {},
      uuids: Record<string, UUID> = {},
      capped: string[] = []
    let rows = 0,
      bytes = 0
    const chunkSize = 256 * 1024
    async function pause() {
      await new Promise<void>((resolve) => setTimeout(resolve, 0))
      lastYield = inspect()
    }
    for (const [name, t] of physicalCollections(state, database, names)) {
      if (inspect() - lastYield >= 8) await pause()
      const digest = new MD5()
      for (const row of records(t)) {
        const bson = encode(row)
        rows++
        for (let offset = 0; offset < bson.length; offset += chunkSize) {
          const chunk = bson.length <= chunkSize ? bson : bson.subarray(offset, offset + chunkSize)
          digest.raw(chunk)
          bytes += chunk.length
          if (rows % 64 === 0 || bytes >= chunkSize) {
            bytes = 0
            if (inspect() - lastYield >= 8) await pause()
          }
        }
      }
      const hash = digest.hex()
      put(collections, name, hash)
      put(uuids, name, clone(t.uuid))
      if (t.options.capped) capped.push(name)
      total.raw(encoder.encode(hash))
    }
    const timeMillis = Math.max(0, Math.floor(inspect() - start))
    return {
      host: Reflect.get(options, statisticsHost) ?? 'embedded',
      collections,
      capped,
      uuids,
      md5: total.hex(),
      timeMillis,
    }
  } finally {
    op.interrupt = undefined
    if (!wire) operations.end(op)
  }
}
