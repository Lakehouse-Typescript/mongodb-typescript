import { explainWrite } from '../commands/write-command.js'
import { modifyCommand } from '../commands/modify-command.js'
import { metadataCatalog, validateMetadata } from '../commands/api-metadata.js'
import { shardDatabaseList, shardDatabaseStats } from './shard-databases.js'
import { bucketSource } from '../catalog/views.js'
import { collectionStats, statsRows } from '../aggregation/window/statistics.js'
import type { ShardTotals } from './shard-distribution.js'
import type { RouterTurn } from './router-turn.js'
import { fieldValue } from './shard-key.js'
import type { Positioned } from './shard-changes.js'
import { join } from 'node:path'
import { mkdir, readdir, unlink } from 'node:fs/promises'
import { fileStorage } from '../storage/file.js'
import { readSnapshot, restore, snapshot, tables } from '../storage/storage.js'
import { calculateObjectSize, deserialize, serialize } from '../bson/bson.js'
import { EmbeddedClient, clientGroup } from '../client.js'
import { explain } from '../query/explain.js'
import { findById, select, type State } from '../indexes/indexes.js'
import { check, equal, MongoError, type Doc } from '../values.js'

export type ShardRequest =
  | { action: 'open'; directory: string; generation: string; member?: number; turn?: RouterTurn }
  | { action: 'vote'; term: number; candidate: number; generation: string }
  | { action: 'decision'; term: number; candidate: number; data: Uint8Array }
  | { action: 'install'; generation: string; data: Uint8Array }
  | { action: 'explain'; generation: string; db: string; command: Uint8Array }
  | { action: 'read' | 'collect'; generation: string }
  | { action: 'stats'; generation: string; detail?: Uint8Array; host?: string }
  | { action: 'prepare'; generation: string; data: Uint8Array; term?: number; candidate?: number }
  | { action: 'watch'; generation: string; db: string; coll?: string }
  | { action: 'events'; generation: string; after: number; until: number }
  | { action: 'lookup'; generation: string; db: string; coll: string; key: Uint8Array }
  | {
      action: 'catalog'
      generation: string
      db?: string
      distribution?: boolean
      namespaces?: string[]
    }
  | {
      action: 'query'
      generation: string
      db: string
      coll: string
      filter: Uint8Array
      apiStrict?: boolean
      profile?: boolean
      limit?: number
      skip?: number
    }

export function shardEngine(pinned?: { generation: string; bytes: Uint8Array }) {
  let directory: string
  let member: number | undefined
  let term = 0,
    candidate = -1,
    ballot: Uint8Array | undefined
  const votes = () => fileStorage(join(directory, 'vote.bson'))
  const filename = (generation: string) => join(directory, generation + '.bson')
  let cached: { generation: string; roots: Map<string, State>; events: Positioned[] } | undefined
  async function unpack(data: Uint8Array, generation: string) {
    const image = await readSnapshot(data)
    check(
      Buffer.from(data.subarray(0, 32)).toString('hex') === generation &&
        image.format === 'mdbts-shard-1' &&
        Array.isArray(image.databases),
      'Incorrect shard image',
      14,
    )
    return image
  }
  async function load(data: Uint8Array, generation: string) {
    const image = await unpack(data, generation)
    const roots = new Map<string, State>()
    for (const { name, tables } of image.databases) {
      check(typeof name === 'string' && !roots.has(name), 'Invalid shard database', 14)
      roots.set(name, restore(tables))
    }
    const events: Positioned[] = image.events ?? []
    check(
      Array.isArray(events) &&
        events.every(
          (row, i) =>
            Number.isSafeInteger(row?.position) &&
            row.position > (events[i - 1]?.position ?? 0) &&
            typeof row.entry?.shard === 'string',
        ),
      'Invalid shard change history',
      14,
    )
    return { generation, roots, events }
  }
  return async (msg: ShardRequest) => {
    if (pinned && msg.action !== 'open') {
      check(
        'generation' in msg &&
          msg.generation === pinned.generation &&
          ['read', 'stats', 'catalog', 'query', 'watch', 'events', 'lookup', 'explain'].includes(
            msg.action,
          ),
        'Operation outside the pinned shard snapshot',
        20,
      )
      if (msg.action === 'read') return pinned.bytes
    }
    if (msg.action === 'open') {
      directory = msg.directory
      if (!pinned) await mkdir(directory, { recursive: true })
      member = msg.member
      if (member !== undefined) {
        ballot = await (await votes()).load()
        if (ballot) {
          const saved = await readSnapshot(ballot)
          check(
            saved.member === member &&
              Number.isSafeInteger(saved.term) &&
              saved.term > 0 &&
              Number.isInteger(saved.candidate),
            'Invalid persisted shard election vote',
            14,
          )
          term = saved.term
          candidate = saved.candidate
        }
      }
      // Admission already verified the immutable image. Decode tables and
      // indexes only on a voter selected to execute a query.
      if (pinned) check(pinned.generation === msg.generation, 'Incorrect shard snapshot', 14)
      if (pinned || !msg.generation) return { term, candidate, current: true }
    }
    if (msg.action === 'vote') {
      check(
        member !== undefined && Number.isSafeInteger(msg.term) && msg.term > 0,
        'Invalid voter term',
        14,
      )
      if (msg.term < term || (msg.term === term && msg.candidate !== candidate)) return false
      if (msg.generation && cached?.generation !== msg.generation) {
        const bytes = await (await fileStorage(filename(msg.generation))).load()
        if (!bytes) return false
        cached = await load(bytes, msg.generation)
      }
      if (msg.term === term) return true
      const next = await snapshot({ term: msg.term, member, candidate: msg.candidate })
      await (await votes()).save(next, ballot)
      ballot = next
      candidate = msg.candidate
      term = msg.term
      return true
    }
    if (msg.action === 'decision') {
      check(
        member === undefined || (term === msg.term && candidate === msg.candidate),
        'Stale shard primary',
        10107,
      )
      const record = await readSnapshot(msg.data)
      check(record.format === 'mdbts-shard-decision-1', 'Invalid decision record', 14)
      const file = await fileStorage(join(directory, 'decision.bson'))
      const prior = await file.load()
      if (prior && Buffer.from(prior).equals(msg.data)) return
      await file.save(msg.data, prior)
      return
    }
    check(/^[a-f0-9]{64}$/.test(msg.generation), 'Invalid shard generation', 14)
    if (msg.action === 'collect') {
      for (const file of await readdir(directory))
        if (/^[a-f0-9]{64}\.bson$/.test(file) && file !== msg.generation + '.bson')
          await unlink(join(directory, file))
      return
    }
    if (msg.action === 'catalog') {
      // Pinned readers can report metadata or count the requested rows
      // directly from the snapshot without rebuilding secondary indexes.
      const databases = []
      const totals: ShardTotals[] = []
      const requested = new Set(msg.namespaces)
      const entry = (name: string, t: { uuid: unknown; options: unknown }) => ({
        name,
        uuid: t.uuid,
        options: t.options,
        rows: [],
        buckets: [],
        indexes: [],
      })
      if (cached?.generation === msg.generation) {
        for (const [name, state] of cached.roots)
          if (msg.distribution) {
            for (const [coll, t] of state)
              if (requested.has(name + '.' + coll))
                totals.push({ ns: name + '.' + coll, count: t.docs.size, bytes: t.dataSize })
          } else if (msg.db === undefined || name === msg.db)
            databases.push({ name, tables: Array.from(state, ([coll, t]) => entry(coll, t)) })
      } else {
        const data = pinned?.bytes ?? (await (await fileStorage(filename(msg.generation))).load())
        check(data, 'Missing catalog generation', 14)
        const image = await unpack(data, msg.generation)
        for (const { name, tables: packed } of image.databases)
          if (msg.distribution) {
            for (const item of packed as ReturnType<typeof tables>) {
              if (!item.rows || !requested.has(name + '.' + item.name)) continue
              let bytes = 0
              for (const row of item.rows) bytes += calculateObjectSize(row)
              totals.push({ ns: name + '.' + item.name, count: item.rows.length, bytes })
            }
          } else if (msg.db === undefined || name === msg.db)
            databases.push({
              name,
              tables: packed.map((t: ReturnType<typeof tables>[number]) => entry(t.name, t)),
            })
      }
      if (msg.distribution) return serialize({ generation: msg.generation, totals })
      return snapshot({ generation: msg.generation, databases })
    }
    if (msg.action === 'stats' && msg.detail) {
      const request = deserialize(msg.detail, { promoteLongs: false })
      if (request.kind === 'validateDBMetadata') {
        let databases
        if (cached?.generation === msg.generation) {
          databases = metadataCatalog(cached.roots, request.options)
        } else {
          // A pinned generation already stores the definitions beside the data.
          const bytes =
            pinned?.bytes ?? (await (await fileStorage(filename(msg.generation))).load())
          check(bytes, 'Missing shard generation', 14)
          databases = (await unpack(bytes, msg.generation)).databases
        }
        const result = validateMetadata(databases, request.options)
        return serialize({ generation: msg.generation, result })
      }
      const list = request.kind === 'listDatabases'
      // An admitted read can decode just one database. A names-only listing
      // skips table and index reconstruction on every shard.
      let roots = cached?.generation === msg.generation ? cached.roots : undefined
      if (!roots) {
        const data = pinned?.bytes ?? (await (await fileStorage(filename(msg.generation))).load())
        check(data, 'Missing shard generation', 14)
        const image = await unpack(data, msg.generation)
        roots = new Map()
        for (const { name, tables } of image.databases) {
          if (list && request.namesOnly) {
            if (tables.length) request.empty.push(name)
          } else if (list || name === request.db) roots.set(name, restore(tables))
        }
      }
      if (list) {
        const result = shardDatabaseList(roots, request.options, request.empty)
        return serialize({ generation: msg.generation, result })
      }
      if (request.kind === 'dbStats') {
        const result = await shardDatabaseStats(
          roots,
          directory,
          request.db,
          request.options,
          request.copies,
        )
        return serialize({ generation: msg.generation, result })
      }
      const { db, coll, stage, scale, explain, plannerOnly } = request
      const host = msg.host!
      const state = roots.get(db) ?? new Map()
      const rows = stage
        ? statsRows(state, coll, stage, { db, host, transaction: false, explain }, plannerOnly)
        : [collectionStats(state.get(coll) ?? bucketSource(state, coll), db + '.' + coll, scale)]
      return serialize({ generation: msg.generation, host, rows })
    }
    if (
      msg.action === 'query' ||
      msg.action === 'explain' ||
      msg.action === 'events' ||
      msg.action === 'lookup' ||
      msg.action === 'watch'
    ) {
      if (cached?.generation !== msg.generation) {
        const data = pinned?.bytes ?? (await (await fileStorage(filename(msg.generation))).load())
        check(data, 'Missing shard generation', 14)
        cached = await load(data, msg.generation)
      }
      if (msg.action === 'watch') {
        const table = msg.coll ? cached.roots.get(msg.db)?.get(msg.coll) : undefined
        check(
          !table?.series && !table?.options.viewOn,
          'Cannot watch a view or time-series collection',
          166,
        )
        return
      }
      if (msg.action === 'events')
        return serialize({
          rows: cached.events.filter((r) => r.position > msg.after && r.position <= msg.until),
        })
      if (msg.action === 'lookup') {
        const { documentKey, collectionUUID } = deserialize(msg.key, {
          promoteLongs: false,
          preserveDoubles: 'integral',
        })
        const table = cached.roots.get(msg.db)?.get(msg.coll)
        if (!table || (collectionUUID && !equal(collectionUUID, table.uuid))) return
        const row = findById(table, documentKey._id)
        if (
          row &&
          Object.entries(documentKey).every(([path, value]) => equal(fieldValue(row, path), value))
        )
          return serialize(row)
        return
      }
      if (msg.action === 'explain') {
        const { body, verbosity } = deserialize(msg.command, {
          promoteLongs: false,
          preserveDoubles: 'integral',
        })
        const client = new EmbeddedClient({ ttlMonitorIntervalMS: 0 })
        try {
          const state = cached.roots.get(msg.db)
          const op = Object.keys(body)[0]
          const name = body[op]
          check(state && state.has(name), 'Missing routed collection', 14)
          client[clientGroup].mountPartitions(
            new Map([[msg.db, new Map([[name, state.get(name)!]])]]),
          )
          const collection = client.db(msg.db).collection(name)
          if (op === 'update' || op === 'delete')
            return serialize(await explainWrite(collection, body, verbosity ?? 'allPlansExecution'))
          if (op === 'findAndModify' || op === 'findandmodify')
            return serialize(
              await modifyCommand(collection, body, false, verbosity ?? 'allPlansExecution'),
            )
          check(op === 'find', 'Expected a routed find or write preview', 14)
          // Like the router, explain validates the UUID type without binding a find cursor.
          delete body.collectionUUID
          const cursor = collection.find(body.filter, body)
          const plan = await cursor.explain(verbosity ?? 'executionStats')
          return serialize(explain(plan, body, verbosity))
        } finally {
          await client.close()
        }
      }
      const t = cached.roots.get(msg.db)?.get(msg.coll)
      check(t && !t.series && !t.options.viewOn, 'Missing routed collection', 14)
      const filter = deserialize(msg.filter, { promoteLongs: false, preserveDoubles: 'integral' })
      const options: Doc = msg.apiStrict ? { apiStrict: true } : {}
      const {
        rows: matches,
        plan,
        skipped,
      } = select(
        t,
        filter,
        options,
        undefined,
        msg.limit || msg.skip ? { limit: msg.limit, skip: msg.skip } : undefined,
      )
      const [item] = tables(new Map([[msg.coll, t]]))
      item.rows = msg.skip && !skipped ? matches.slice(msg.skip) : matches
      delete item.recordIds
      delete item.nextId
      return snapshot({
        databases: [{ name: msg.db, tables: [item] }],
        ...(msg.profile && {
          scan: {
            skipped: !!msg.skip,
            docsExamined: plan.totalDocsExamined,
            keysExamined: plan.totalKeysExamined ?? 0,
          },
        }),
      })
    }
    const store = await fileStorage(filename(msg.generation))
    const current = pinned?.bytes ?? (await store.load())
    if (msg.action === 'install') {
      const image = await load(msg.data, msg.generation)
      await store.save(msg.data, current)
      cached = image
      return
    }
    if (msg.action === 'open') {
      if (!current && member !== undefined) return { term, candidate, current: false }
      check(current, 'Missing shard generation', 14)
      try {
        cached = await load(current, msg.generation)
      } catch (error) {
        if (member !== undefined && error instanceof MongoError && error.code === 14)
          return { term, candidate, current: false }
        throw error
      }
      return { term, candidate, current: true }
    }
    if (msg.action === 'prepare') {
      check(
        member === undefined || (term === msg.term && candidate === msg.candidate),
        'Stale shard primary',
        10107,
      )
      const prepared = await load(current ?? msg.data, msg.generation)
      if (!current) await store.save(msg.data, undefined)
      cached = prepared
      return
    }
    check(current, 'Missing shard generation', 14)
    if (msg.action === 'read') return current
    cached = await load(current, msg.generation)
    return [...cached.roots].flatMap(([name, state]) =>
      Array.from(state, ([coll, t]) => ({
        ns: name + '.' + coll,
        count: t.docs.size,
        bytes: t.dataSize,
      })),
    )
  }
}
