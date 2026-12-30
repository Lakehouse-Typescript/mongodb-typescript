import { recordEmptyCopies } from './shard-databases.js'
import type { ShardScan } from '../query/query-stats.js'
import { validateIndexes } from './shard-keys.js'
import type { RouterTurn } from './router-turn.js'
import {
  bindNetwork,
  routerOwnership,
  validateNetwork,
  type ShardNetwork,
} from './shard-network.js'
import {
  mergeHistory,
  partitionHistory,
  recoverHistory,
  lookupTargets,
  type Positioned,
} from './shard-changes.js'
import { decision, recoverDecision } from './shard-decision.js'
import { openCatalog } from '../cluster/config-servers.js'
import { validTags, validModes, type Tags, type Pattern } from '../replication/peer-membership.js'
import { calculateObjectSize, ObjectId, serialize, deserialize } from '../bson/bson.js'
import { createHash } from 'node:crypto'
import { basename, join } from 'node:path'
import { FileCommitError, fileStorage } from '../storage/file.js'
import { readSnapshot, restore, snapshot, tables } from '../storage/storage.js'
import { check, clone, equal, key, type Doc } from '../values.js'
import { extract, locate } from './shard-key.js'
import { primary, validateRouting, type ShardCatalog, type Roots } from './shard-catalog.js'
import { shardReplicas, SnapshotUnavailable, type ShardReadPreference } from './shard-replicas.js'
import type { Entry, History } from '../change-streams/changes.js'

type Packed = ReturnType<typeof tables>[number]
type Image = Map<string, Packed[]>
function pack(image: Image, db: string, item: Packed) {
  let list = image.get(db)
  if (!list) image.set(db, (list = []))
  list.push(item)
}
function imagesFor(c: ShardCatalog, roots: Roots, selected: string[]) {
  const images = new Map(selected.map((id) => [id, new Map<string, Packed[]>()]))
  c.views = (c.views ?? []).filter((ns) => !images.has(primary(c, ns.slice(0, ns.indexOf('.')))))
  const ids = new Set<string>()
  for (const s of c.shards) {
    if (images.has(s._id)) s.ids = []
    else for (const id of s.ids) ids.add(id)
  }
  for (const [db, state] of roots) {
    if (!state.size) continue
    if (!c.databases.some((d) => d._id === db))
      c.databases.push({ _id: db, primary: primary(c, db) })
    for (const item of tables(state)) {
      const ns = db + '.' + item.name
      const r = c.collections.find((r) => r._id === ns)
      if (!r || r.unsplittable) {
        if (item.options.viewOn) c.views.push(ns)
        if (r)
          check(
            equal(r.uuid, item.uuid) && !!r.buckets === !!item.options.timeseries,
            'Inconsistent tracked collection metadata',
            14,
          )
        const image = images.get(r?.chunks[0].shard ?? primary(c, db))
        check(image, 'Missing primary shard for ' + ns, 70)
        pack(image, db, item)
        continue
      }
      const t = state.get(item.name)!
      check(equal(r.uuid, t.uuid), 'Cannot replace a sharded collection', 72)
      const partitions = new Map<string, Doc[]>()
      for (const owner of new Set(r.chunks.map((chunk) => chunk.shard))) {
        const image = images.get(owner)
        if (!image) continue
        const rows: Doc[] = []
        partitions.set(owner, rows)
        pack(image, db, { ...item, rows, recordIds: undefined, nextId: undefined })
      }
      const oldSizes = new Map(r.chunks.filter((x) => x.jumbo).map((x) => [x, x.bytes]))
      for (const chunk of r.chunks)
        if (partitions.has(chunk.shard)) {
          chunk.bytes = 0
          chunk.changedAt ??= new Date()
        }
      for (const row of item.rows!) {
        const chunk = locate(r, extract(r.key, row))
        const owner = chunk.shard
        chunk.bytes = (chunk.bytes ?? 0) + calculateObjectSize(row)
        const part = partitions.get(owner)
        check(part, 'Missing destination for shard key', 61)
        // The merged embedded index needs one unambiguous _id per namespace.
        const digest = createHash('sha256')
          .update(ns)
          .update('\0')
          .update(key(row._id))
          .digest('base64')
        check(!ids.has(digest), 'Duplicate _id across shards', 11000)
        ids.add(digest)
        c.shards.find((s) => s._id === owner)!.ids.push(digest)
        part.push(row)
      }
      for (const [chunk, bytes] of oldSizes) if (bytes !== chunk.bytes) delete chunk.jumbo
      validateIndexes(t, r)
    }
  }
  return images
}
async function assemble(images: Uint8Array[], generations?: string[], scan?: ShardScan) {
  const merged = new Map<string, Map<string, Packed>>()
  for (const [i, data] of images.entries()) {
    const image = await readSnapshot(data)
    if (scan && image.scan) {
      scan.docsExamined += image.scan.docsExamined
      scan.keysExamined += image.scan.keysExamined
      if (image.scan.skipped) scan.skipped = true
    }
    if (generations)
      check(image.generation === generations[i], 'Shard catalog revision mismatch', 14)
    for (const { name, tables } of image.databases) {
      let db = merged.get(name)
      if (!db) merged.set(name, (db = new Map()))
      for (const t of tables as Packed[]) {
        const old = db.get(t.name)
        if (!old) db.set(t.name, t)
        else {
          check(
            old.rows &&
              t.rows &&
              equal(t.uuid, old.uuid) &&
              equal(t.indexes, old.indexes) &&
              (!generations || equal(t.options, old.options)),
            'Inconsistent shard metadata',
            14,
          )
          for (const row of t.rows) old.rows.push(row)
        }
      }
    }
  }
  return new Map([...merged].map(([name, db]) => [name, restore([...db.values()])]))
}
export type SnapshotTargets = (catalog: ShardCatalog) => readonly string[]
export async function openShards(
  directory: string,
  emptyHistory: History,
  requested: readonly string[] | undefined,
  replicasPerShard: number | undefined,
  replicaTags: readonly Tags[] | undefined,
  writeConcernModes: Record<string, Pattern> | undefined,
  configServers: number | undefined,
  network: ShardNetwork | undefined,
  schedule: <T>(work: () => Promise<T>) => Promise<T>,
  afterLoss: (work: () => Promise<void>) => void,
) {
  if (network !== undefined) {
    const { names, count } = validateNetwork(network)
    check(
      !requested ||
        (names.length === requested.length && requested.every((n) => names.includes(n))),
      'Network endpoints must match the requested shards',
      72,
    )
    requested ??= names
    check(
      replicasPerShard === undefined || replicasPerShard === count,
      'Network voter count differs from replicasPerShard',
      72,
    )
    replicasPerShard = count
  }
  if (replicaTags !== undefined) {
    check(
      Array.isArray(replicaTags) && Array.from(replicaTags).every(validTags),
      'Expected string-valued replica tags',
      93,
    )
    replicasPerShard ??= replicaTags.length
    check(replicaTags.length === replicasPerShard, 'Expected one tag document per replica', 93)
  }
  if (replicasPerShard !== undefined)
    check(
      Number.isSafeInteger(replicasPerShard) && replicasPerShard >= 1 && replicasPerShard <= 7,
      'Expected one to seven voting members per shard',
    )
  check(typeof directory === 'string' && directory.length, 'Expected a cluster directory')
  const shared = !!network?.routerGroup
  let turn: RouterTurn | undefined
  let reading = false
  let file: Awaited<ReturnType<typeof openCatalog>>
  const lock = await fileStorage(join(directory, 'router'))
  const release = await lock.acquireBackup!(undefined)
  const hosts = new Map<string, ReturnType<typeof shardReplicas>>()
  let catalog: ShardCatalog
  let revision: Uint8Array | undefined
  let closed = false,
    sequence = 0,
    uncertain = false
  function guard() {
    file.guard()
    check(!uncertain, 'Reopen the router to resolve the interrupted shard decision', 91)
  }
  function generation(id: string) {
    return catalog.shards.find((s) => s._id === id)!.generation
  }
  async function close() {
    if (closed) return
    closed = true
    try {
      await Promise.all([...hosts.values()].map((h) => h.stop()))
    } finally {
      try {
        await file?.close()
      } finally {
        await release()
      }
    }
  }
  async function collect(selected = Array.from(hosts.keys())) {
    await Promise.allSettled(
      catalog.shards.map(async (s) => {
        const h = hosts.get(s._id)!
        if (selected.includes(s._id)) await h.collect()
      }),
    )
  }
  async function mount(
    selected: string[],
    query?:
      | {
          db: string
          coll: string
          filter: Uint8Array
          apiStrict?: boolean
          limit?: number
          skip?: number
        }
      | { catalog: true; db?: string },
    preference?: ShardReadPreference,
    scan?: ShardScan,
  ): Promise<Roots> {
    if (query && 'catalog' in query) {
      const revisions = selected.map(generation)
      const images = await Promise.all(
        selected.map((id, i) =>
          hosts
            .get(id)!
            .call<Uint8Array>(
              { action: 'catalog', generation: revisions[i], db: query.db },
              preference,
            ),
        ),
      )
      return assemble(images, revisions)
    }
    if (query)
      return assemble(
        await Promise.all(
          selected.map((id) =>
            hosts.get(id)!.call<Uint8Array>(
              {
                action: 'query',
                generation: generation(id),
                ...query,
                ...(scan && { profile: true }),
              },
              preference,
            ),
          ),
        ),
        undefined,
        scan,
      )
    const data = await Promise.all(
      selected.map((id) =>
        hosts.get(id)!.call<Uint8Array>({ action: 'read', generation: generation(id) }, preference),
      ),
    )
    for (const [i, id] of selected.entries())
      check(
        Buffer.from(data[i].subarray(0, 32)).toString('hex') === generation(id),
        'Shard revision mismatch',
        14,
      )
    return assemble(data)
  }
  const decode = (bytes: Uint8Array) =>
    deserialize(bytes, { promoteLongs: false, preserveDoubles: 'integral' })
  function readEvents(
    after: number,
    until: number,
    preference?: ShardReadPreference,
    source = catalog,
  ) {
    return Promise.all(
      [...hosts].map(async ([id, host]) => {
        const data = await host.call<Uint8Array>(
          {
            action: 'events',
            generation: source.shards.find((s) => s._id === id)!.generation,
            after,
            until,
          },
          preference,
        )
        const rows: Positioned[] = decode(data).rows
        check(
          rows.every((r) => r.entry.shard === id),
          'Incorrect shard history owner',
          14,
        )
        return rows
      }),
    )
  }
  async function page(h: History, after: number, preference: ShardReadPreference) {
    guard()
    return mergeHistory(h, after, Math.min(h.position, after + 32), (start, end) =>
      readEvents(start, end, preference),
    )
  }
  async function lookup(entry: Entry, preference: ShardReadPreference) {
    guard()
    const key = serialize({ documentKey: entry.documentKey, collectionUUID: entry.collectionUUID })
    const rows = await Promise.all(
      lookupTargets(catalog, entry).map((id) =>
        hosts.get(id)!.call<Uint8Array | undefined>(
          {
            action: 'lookup',
            generation: generation(id),
            db: entry.db!,
            coll: entry.coll!,
            key,
          },
          preference,
        ),
      ),
    )
    const row = rows.find(Boolean)
    return row ? decode(row) : null
  }
  async function publish(next: ShardCatalog, roots: Roots, selected: string[], dataWrite = false) {
    guard()
    check(!reading, 'Read-only router snapshot', 20)
    if (!dataWrite && roots.size) recordEmptyCopies(catalog, next, roots)
    const images = imagesFor(next, roots, selected)
    const { pages, saved } = partitionHistory(next.history)
    for (const [id, events] of pages)
      check(
        images.has(id) || events.at(-1)!.position <= (catalog.history?.position ?? 0),
        'Missing shard history participant',
        14,
      )
    validateRouting(next)
    const dataOnly =
      file.config &&
      !shared &&
      dataWrite &&
      selected.length > 0 &&
      next.collections.length === catalog.collections.length &&
      next.collections.every(
        (r, i) =>
          r._id === catalog.collections[i]._id && equal(r.uuid, catalog.collections[i].uuid),
      ) &&
      equal(next.databases, catalog.databases) &&
      equal(next.views, catalog.views)
    if (file.config && !dataOnly) {
      await file.primary()
      next.epoch = new ObjectId().toHexString()
    }
    // Prepare immutable generations before publishing one decision for all
    // participants. A placement change checkpoints the data into a new epoch.
    const prepared = await Promise.allSettled(
      [...images].map(async ([id, image]) => {
        const data = await snapshot({
          format: 'mdbts-shard-1',
          events: pages.get(id) ?? [],
          databases: Array.from(image, ([name, tables]) => ({ name, tables })),
        })
        const hash = Buffer.from(data.subarray(0, 32)).toString('hex')
        next.shards.find((s) => s._id === id)!.generation = hash
        if (hash !== generation(id)) return hosts.get(id)!.prepare(hash, data)
      }),
    )
    for (const result of prepared) if (result.status === 'rejected') throw result.reason
    const coordinator =
      selected.find((id) => generation(id) !== next.shards.find((s) => s._id === id)!.generation) ??
      selected[0]
    const record = { ...next, history: saved }
    const bytes = dataOnly
      ? await decision(record, sequence + 1, coordinator)
      : await snapshot(record)
    for (const result of prepared) if (result.status === 'fulfilled') result.value?.verify()
    let error
    if (dataOnly) {
      try {
        await hosts.get(coordinator)!.decide(bytes)
      } catch (e) {
        uncertain = true
        throw e
      }
      sequence++
    } else {
      try {
        await file.save(bytes, revision)
      } catch (e) {
        if (!(e instanceof FileCommitError)) throw e
        error = e
      }
      revision = bytes
      sequence = 0
    }
    catalog = next
    for (const result of prepared) if (result.status === 'fulfilled') result.value?.commit()
    if (!error) await collect(selected)
    return error
  }
  async function save(roots: Roots, history: History, selected: string[], dropDB?: string) {
    const next = { ...clone({ ...catalog, history: undefined }), history }
    next.collections = next.collections.filter((r) => {
      const dot = r._id.indexOf('.')
      if (r.unsplittable) {
        if (!selected.includes(r.chunks[0].shard)) return true
        const db = r._id.slice(0, dot)
        const state = roots.get(db)
        if (!state) return false
        const current = state.get(r._id.slice(dot + 1))
        if (current && equal(current.uuid, r.uuid)) return true
        // A same-database rename retains its UUID. A drop, including a
        // replaced rename target, retires only the former identity.
        for (const [name, table] of state)
          if (equal(table.uuid, r.uuid)) {
            r._id = db + '.' + name
            return true
          }
        return false
      }
      return (
        !r.chunks.every((chunk) => selected.includes(chunk.shard)) ||
        roots.get(r._id.slice(0, dot))?.has(r._id.slice(dot + 1))
      )
    })
    next.zones = next.zones?.filter((z) => {
      if (dropDB && z.ns.startsWith(dropDB + '.')) return false
      return (
        !catalog.collections.some((c) => c._id === z.ns) ||
        next.collections.some((c) => c._id === z.ns)
      )
    })
    if (dropDB) next.databases = next.databases.filter((d) => d._id !== dropDB)
    return publish(next, roots, selected, true)
  }
  try {
    const ownership = await routerOwnership(directory, !!network)
    const remoteConfig = network?.configServers
      ? { network, owner: await ownership.claim(undefined, network.routerGroup) }
      : undefined
    file = await openCatalog(directory, configServers, schedule, ownership.layout, remoteConfig)
    if (shared) turn = await file.enter!()
    revision = await file.load()
    check(!ownership.layout || revision, 'Missing committed network shard catalog', 14)
    catalog = revision
      ? ((await readSnapshot(revision)) as ShardCatalog)
      : {
          format: 'mdbts-routing-1',
          replicasPerShard: replicasPerShard ?? 1,
          ...(replicaTags && { replicaTags: clone([...replicaTags]) }),
          ...(writeConcernModes !== undefined && { writeConcernModes: clone(writeConcernModes) }),
          history: emptyHistory,
          databases: [],
          views: [],
          collections: [],
          shards: (requested ?? ['shard0', 'shard1']).map((_id) => ({
            _id,
            generation: '',
            ids: [],
          })),
        }
    validateRouting(catalog)
    check(
      !revision || !!catalog.network === !!network,
      'Network shard configuration must match the saved catalog',
      72,
    )
    const count = catalog.replicasPerShard ?? 1
    check(
      Number.isSafeInteger(count) && count >= 1 && count <= 7,
      'Invalid voter count in shard catalog',
      14,
    )
    check(
      replicasPerShard === undefined || replicasPerShard === count,
      'Replica count differs from the saved catalog',
      72,
    )
    const tags = catalog.replicaTags ?? Array.from({ length: count }, () => ({}))
    check(
      Array.isArray(tags) && tags.length === count && tags.every(validTags),
      'Invalid replica tags in shard catalog',
      14,
    )
    if (catalog.writeConcernModes !== undefined)
      check(
        validModes(
          catalog.writeConcernModes,
          tags.map((tags) => ({ tags })),
        ) && Object.values(catalog.writeConcernModes).every((p) => Object.keys(p).length > 0),
        'Invalid tag count or unknown replica set tag',
        revision ? 14 : 93,
      )
    check(
      replicaTags === undefined || equal(replicaTags, tags),
      'Replica tags differ from saved catalog',
      72,
    )
    check(
      writeConcernModes === undefined || equal(writeConcernModes, catalog.writeConcernModes ?? {}),
      'Write concern modes differ from saved catalog',
      72,
    )
    const names = catalog.shards.map((s) => s._id)
    check(
      !requested || equal(names, [...requested]),
      'Cluster members differ from the saved catalog',
      72,
    )
    check(
      names.length <= 64 &&
        new Set(names).size === names.length &&
        names.every((id) => typeof id === 'string' && /^[a-zA-Z0-9_-]{1,64}$/.test(id)),
      'Invalid shard names',
    )
    if (revision)
      check(
        catalog.shards.every((s) => /^[a-f0-9]{64}$/.test(s.generation) && Array.isArray(s.ids)),
        'Missing shard generation',
        14,
      )
    if (network)
      catalog.network = bindNetwork(
        await ownership.claim(catalog.network),
        network,
        names,
        catalog.network,
      )
    for (const id of names) {
      const host = shardReplicas(
        id,
        join(directory, 'shards', id),
        tags,
        afterLoss,
        network && { network, identity: catalog.network!, turn: shared ? () => turn : undefined },
      )
      hosts.set(id, host)
    }
    const recovered =
      revision && file.config && !shared ? await recoverDecision(catalog, hosts) : undefined
    if (recovered) validateRouting(catalog)
    for (const [id, host] of hosts) await host.open(generation(id))
    if (catalog.history) catalog.history = await recoverHistory(catalog.history, readEvents)
    if (recovered) {
      // Complete a decision interrupted between the first durable copy and
      // the majority acknowledgment before serving it or collecting old data.
      await recovered.host.decide(recovered.bytes)
      sequence = recovered.sequence
    }
    // Only a durable baseline counts as an empty decision. Re-establish the
    // winning record first so an interrupted repair always has a valid source.
    if (file.config && !shared)
      for (const host of hosts.values()) {
        if (host === recovered?.host) continue
        await host.decide(
          await snapshot({
            format: 'mdbts-shard-decision-1',
            epoch: '',
            sequence: 0,
            coordinator: host.id,
          }),
        )
      }
    if (!revision) {
      const error = await publish(clone(catalog), new Map(), names)
      if (error) throw error
    } else await collect()
    // A network router has no local shards/ directory. Remember the exact
    // catalog layout before accepting a write, so losing it cannot bootstrap
    // a fresh empty generation over the members' existing databases.
    if (catalog.network)
      await ownership.confirm(
        catalog.network.owner,
        file.config ? basename(file.config.directory) : 'catalog.bson',
      )
    if (shared) await leave()
    async function leave() {
      if (reading) {
        reading = false
        await Promise.all([...hosts.values()].map((h) => h.unpin()))
      } else {
        turn = undefined
        await file.leave!()
      }
    }
    async function enter(scope?: SnapshotTargets, attempt = 0): Promise<boolean> {
      guard()
      const snapshotRead = !!scope
      if (!snapshotRead) turn = await file.enter!()
      reading = snapshotRead
      try {
        const current =
          turn &&
          revision &&
          Buffer.from(revision.subarray(0, 32)).toString('hex') === turn.revision
            ? revision
            : await file.load(snapshotRead ? revision : undefined)
        const changed =
          !revision ||
          !current ||
          !Buffer.from(revision.subarray(0, 32)).equals(current.subarray(0, 32))
        check(current, 'Missing shared routing catalog', 14)
        check(
          !turn || Buffer.from(current.subarray(0, 32)).toString('hex') === turn.revision,
          'Configuration changed during admission',
          10107,
        )
        const next: ShardCatalog = changed
          ? ((await readSnapshot(current)) as ShardCatalog)
          : catalog
        if (changed) {
          validateRouting(next)
          check(
            equal(next.network, catalog.network) &&
              equal(
                next.shards.map((s) => s._id),
                names,
              ) &&
              next.replicasPerShard === count &&
              equal(next.replicaTags, catalog.replicaTags) &&
              equal(next.writeConcernModes, catalog.writeConcernModes),
            'Shared router configuration changed',
            72,
          )
        }
        // Drain every open before giving up the turn. A slower participant
        // must never install an old fence after the next command has started.
        // A new journal can contain events from every shard. Otherwise an
        // indexed read only needs the voters selected by the routing table.
        const selected = scope && !(changed && next.history) ? new Set(scope(next)) : undefined
        const opened = await Promise.allSettled(
          next.shards
            .filter((s) => !selected || selected.has(s._id))
            .map((s) => hosts.get(s._id)!.admit(s.generation, snapshotRead)),
        )
        for (const result of opened) if (result.status === 'rejected') throw result.reason
        if (changed) {
          if (next.history)
            next.history = await recoverHistory(next.history, (after, until) =>
              readEvents(after, until, undefined, next),
            )
          catalog = next
          revision = current
        }
        return changed
      } catch (error) {
        await leave()
        // A writer may retire a file between majority confirmation and pin.
        // Refresh once, then use normal exclusive admission to repair or elect.
        if (snapshotRead && error instanceof SnapshotUnavailable)
          return enter(attempt === 0 ? scope : undefined, attempt + 1)
        throw error
      }
    }
    return {
      enter: shared ? enter : undefined,
      leave,
      hosts,
      config: file.config,
      guard,
      get uncertain() {
        return uncertain
      },
      names,
      count,
      close,
      mount,
      page,
      lookup,
      publish,
      save,
      generation,
      get catalog() {
        return catalog
      },
    }
  } catch (e) {
    await close()
    throw e
  }
}
