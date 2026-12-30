import type { RouterTurn } from '../sharding/router-turn.js'
import { configConnection, type ConfigNetwork } from './config-network.js'
import { mkdir, readdir, rename } from 'node:fs/promises'
import { join } from 'node:path'
import { setTimeout as delay } from 'node:timers/promises'
import { ObjectId } from '../bson/bson.js'
import { clusterWorker } from './cluster-worker.js'
import type { ConfigRequest, ConfigReply, ConfigStatus } from './config-engine.js'
import { fileStorage } from '../storage/file.js'
import { check, MongoError } from '../values.js'

export interface ConfigServer {
  readonly id: number
  readonly address?: string
  readonly pid: number | undefined
  readonly primary: boolean
  readonly online: boolean
  readonly directory: string
  stop(): Promise<void>
  restart(): Promise<void>
  repair(): Promise<void>
  status(): Promise<ConfigStatus>
}
export interface ConfigReplicaSet {
  readonly members: readonly ConfigServer[]
  readonly primary: ConfigServer | undefined
  readonly term: number
  readonly directory: string
  stepDown(): Promise<void>
}

type Schedule = <T>(work: () => Promise<T>) => Promise<T>
const digest = (data?: Uint8Array) =>
  data ? Buffer.from(data.subarray(0, 32)).toString('hex') : ''
const electionError = () =>
  new MongoError(133, 'No primary available for the configuration replica set')
function transient(e: unknown) {
  return e instanceof MongoError && [6, 50, 91, 125, 133, 10107, 262].includes(e.code)
}

export async function openCatalog(
  directory: string,
  requested: number | undefined,
  schedule: Schedule,
  networkLayout?: string,
  remote?: ConfigNetwork,
) {
  check(
    requested === undefined || (Number.isInteger(requested) && requested >= 1 && requested <= 7),
    'Expected one to seven configuration servers',
  )
  const entries = await readdir(directory)
  const configs = entries.filter((name) => name.startsWith('config-'))
  const saved = configs[0]?.match(/^config-([1-7])-([a-f0-9]{24})$/)
  check(!configs.length || (configs.length === 1 && saved), 'Invalid configuration directory', 14)
  const legacy = entries.includes('catalog.bson')
  check(!(saved && legacy), 'Conflicting catalog layouts', 14)
  const initialized = entries.includes('shards') || !!networkLayout
  if (remote) {
    const { network } = remote
    const count = network.configServers!.length
    check(
      !saved && !legacy && (requested === undefined || requested === count),
      'Configuration server count or layout mismatch',
      72,
    )
    const layout = 'remote-' + count + '-' + network.clusterId
    check(
      !networkLayout || networkLayout === layout,
      'Remote configuration layout differs from the saved catalog',
      72,
    )
    return openSet(layout, network.clusterId, count, initialized, schedule, remote)
  }
  check(
    !networkLayout?.startsWith('remote-'),
    'Supply the saved configuration server endpoints',
    72,
  )
  check(!networkLayout || entries.includes(networkLayout), 'Missing network shard catalog', 14)
  check(saved || legacy || !initialized, 'Missing configuration catalog', 14)
  if (legacy || (!saved && requested === undefined)) {
    check(requested === undefined, 'Open a new directory for configuration servers', 72)
    const file = await fileStorage(join(directory, 'catalog.bson'))
    return {
      load: file.load,
      save: file.save,
      close: async () => {},
      config: undefined,
      enter: undefined,
      leave: undefined,
      guard: () => {},
      primary: undefined,
    }
  }
  const count = saved ? Number(saved[1]) : requested!
  check(
    requested === undefined || requested === count,
    'Configuration server count differs from the saved layout',
    72,
  )
  const setId = saved?.[2] ?? new ObjectId().toHexString()
  const root = join(directory, 'config-' + count + '-' + setId)
  await mkdir(root, { recursive: true })
  return openSet(root, setId, count, initialized, schedule)
}

async function openSet(
  directory: string,
  setId: string,
  count: number,
  initialized: boolean,
  schedule: Schedule,
  remote?: ConfigNetwork,
) {
  const majority = Math.floor(count / 2) + 1
  let term = 0,
    closed = false,
    uncertain = false
  const paths = Array.from({ length: count }, (_, i) => join(directory, 'member-' + i))
  const roles = paths.map(() => ({ term: 0, primary: false }))
  function receive(from: number, msg: ConfigReply): Promise<unknown> {
    if (msg.action === 'role') {
      term = Math.max(term, msg.term)
      roles[from] = { term: msg.term, primary: msg.primary }
      return Promise.resolve()
    }
    return workers[msg.target].call({ action: 'receive', from, body: msg.body }, 2400)
  }
  let timer: ReturnType<typeof setInterval> | undefined
  const paused = new Set<number>()
  const damaged = new Set<number>()
  const links =
    remote &&
    paths.map((_, id) =>
      configConnection(remote, id, (state) => {
        if (!state) {
          roles[id].primary = false
          return
        }
        term = Math.max(term, state.term)
        roles[id] = { term: state.term, primary: state.primary }
      }),
    )
  const workers =
    links ??
    paths.map((_, i) =>
      clusterWorker<ConfigRequest, ConfigReply>(
        new URL('./config-process.js', import.meta.url),
        'Configuration server ' + i,
        (msg) => receive(i, msg),
        () => {
          roles[i].primary = false
        },
      ),
    )
  const active = () => workers.filter((w) => w.pid).length
  function leader() {
    if (active() < majority) return
    const i = roles.findIndex((r, i) => r.primary && r.term === term && workers[i].pid)
    if (i !== -1) return i
  }
  function guard() {
    check(!closed, 'Configuration servers closed', 91)
    check(!uncertain, 'Reopen the router to resolve an interrupted configuration commit', 91)
  }
  async function launch(id: number, repair = false) {
    roles[id].primary = false
    try {
      await workers[id].start({ action: 'open', directory: paths[id], id, setId, count, repair })
      damaged.delete(id)
    } catch (error) {
      if (links && error instanceof MongoError && error.code === 14) damaged.add(id)
      throw error
    }
  }
  async function stop(id: number) {
    roles[id].primary = false
    const w = workers[id]
    if (!remote && w.pid) await w.call({ action: 'close' }, 3000).catch(() => {})
    await w.stop()
  }
  async function close() {
    closed = true
    clearInterval(timer)
    await Promise.all(workers.map((_, id) => stop(id)))
  }
  const status = (id: number) => workers[id].call<ConfigStatus>({ action: 'status' }, 3000)
  async function elect(exclude?: number) {
    if (active() < majority) throw electionError()
    const states = await Promise.all(
      workers.map(async (w, id) => {
        if (!w.pid || id === exclude) return
        const state = await status(id).catch(() => undefined)
        if (state) return { id, ...state }
      }),
    )
    const candidates = states
      .filter((s) => s !== undefined)
      .sort((a, b) => b.lastTerm - a.lastTerm || b.index - a.index)
    for (const candidate of candidates) {
      if (leader() !== undefined) break
      await workers[candidate.id].call({ action: 'stepUp' }, 3200).catch(() => {})
    }
  }
  async function primary() {
    guard()
    const until = Date.now() + 10000
    let campaign = 0
    for (;;) {
      if (active() < majority) throw electionError()
      const id = leader()
      if (id !== undefined) return id
      if (Date.now() >= until) throw electionError()
      // During lost-reply recovery, nominate the freshest survivor immediately.
      // The candidate still needs durable votes and a majority append.
      if (Date.now() >= campaign) {
        await elect()
        campaign = Date.now() + 1000
      } else await delay(25)
    }
  }
  async function load(cached?: Uint8Array): Promise<Uint8Array | undefined> {
    for (let attempt = 0; ; attempt++) {
      const id = await primary()
      try {
        const known = cached && digest(cached)
        const result = await workers[id].call<Uint8Array | string | undefined>({
          action: 'read',
          known,
        })
        if (typeof result !== 'string') return result
        check(cached && result === known, 'Unexpected configuration revision', 14)
        return cached
      } catch (error) {
        if (attempt >= 2 || !transient(error)) throw error
        await delay(40)
      }
    }
  }
  let held: { id: number; turn: RouterTurn } | undefined
  async function enter() {
    check(!held && links && remote?.network.routerGroup, 'Invalid router admission', 112)
    for (let attempt = 0; ; attempt++) {
      const id = await primary()
      try {
        const turn = await links[id].call<RouterTurn>({ action: 'enter' })
        held = { id, turn }
        return turn
      } catch (error) {
        if (attempt >= 2 || !transient(error)) throw error
        await delay(40)
      }
    }
  }
  async function leave() {
    const prev = held
    held = undefined
    if (prev) await workers[prev.id].call({ action: 'leave' }, 3000).catch(() => {})
  }
  async function save(data: Uint8Array, previous?: Uint8Array) {
    const id = held?.id ?? (await primary())
    const expected = digest(previous)
    const turn = held?.turn
    check(!remote?.network.routerGroup || turn, 'Missing router turn', 10107)
    if (turn)
      check(
        workers[id].pid && leader() === id && turn.term === term,
        'Configuration primary changed before publication',
        112,
      )
    try {
      await workers[id].call({ action: 'publish', data, previous: expected, turn })
    } catch (error) {
      if (turn && error instanceof MongoError && error.code === 112) throw error
      // A lost primary reply can follow a successful majority append. Only
      // a confirmed leader can distinguish that decision from an abort.
      let current: string
      try {
        current = digest(await load())
      } catch {
        // Shared routers take a new majority snapshot on the next command.
        // Never replay a lost write whose publication is still ambiguous.
        if (turn) throw new MongoError(64, 'Configuration commit outcome unknown')
        uncertain = true
        throw new MongoError(91, 'Configuration commit outcome unknown. Reopen the router.')
      }
      if (current === digest(data)) return
      if (current !== expected) {
        if (turn)
          throw new MongoError(64, 'Configuration advanced before publication could be confirmed')
        uncertain = true
        throw new MongoError(112, 'Configuration changed. Reopen the router.')
      }
      throw error
    }
  }
  async function catchUp(id: number) {
    if (active() < majority) return
    if (leader() === undefined) await elect()
    const revision = digest(await load())
    const until = Date.now() + 10000
    while ((await status(id)).revision !== revision) {
      check(Date.now() < until, 'Configuration server catch-up timed out', 50)
      await delay(25)
    }
  }
  async function restart(id: number, repair = false) {
    check(!closed, 'Configuration servers closed', 91)
    if (links) {
      if (repair) {
        check(!workers[id].pid, 'Stop the configuration member before repair', 72)
        check(await load(), 'Repair requires an existing majority catalog', 14)
      }
      paused.add(id)
      try {
        await stop(id)
        await launch(id, repair)
        await catchUp(id)
      } finally {
        paused.delete(id)
      }
      return
    }
    if (repair) {
      check(!workers[id].pid, 'Stop the configuration member before repair', 72)
      await load()
      try {
        await rename(paths[id], paths[id] + '.saved-' + new ObjectId().toHexString())
      } catch (e) {
        if ((e as NodeJS.ErrnoException).code !== 'ENOENT') throw e
      }
    }
    if (!repair) {
      const files: string[] = await readdir(paths[id]).catch(() => [])
      check(files.includes('peer.bson'), 'Use repair() to replace a lost configuration voter', 14)
    }
    await stop(id)
    await launch(id)
    await catchUp(id)
  }
  const members: ConfigServer[] = workers.map((w, id) =>
    Object.freeze({
      id,
      get directory() {
        return links?.[id].directory ?? paths[id]
      },
      address: links?.[id].address,
      get primary() {
        return leader() === id
      },
      get pid() {
        return w.pid
      },
      get online() {
        return !!w.pid
      },
      status: () => status(id),
      stop: () =>
        schedule(async () => {
          if (links) {
            paused.add(id)
            if (leader() === id && active() > 1)
              await workers[id].call({ action: 'stepDown' }).catch(() => {})
          }
          await stop(id)
          if (active() >= majority && leader() === undefined) {
            await elect()
            await primary()
          }
        }),
      restart: () => schedule(() => restart(id)),
      repair: () => schedule(() => restart(id, true)),
    }),
  )
  const config: ConfigReplicaSet = Object.freeze({
    directory,
    members: Object.freeze(members),
    get primary() {
      const id = leader()
      return id === undefined ? undefined : members[id]
    },
    get term() {
      return term
    },
    stepDown: () =>
      schedule(async () => {
        const id = await primary()
        check(active() >= 2, 'No configuration secondary available', 189)
        await workers[id].call({ action: 'stepDown' })
        await elect(id)
        check((await primary()) !== id, 'Configuration election did not change primary', 189)
      }),
  })
  try {
    const opened = await Promise.allSettled(
      paths.map(async (path, id) => {
        if (initialized && !remote)
          check(
            (await readdir(path)).includes('peer.bson'),
            'Missing configuration voter state',
            14,
          )
        await launch(id)
      }),
    )
    if (links)
      for (const result of opened) {
        if (
          result.status === 'rejected' &&
          !transient(result.reason) &&
          (!(result.reason instanceof MongoError) || result.reason.code !== 14)
        )
          throw result.reason
      }
    check(active() >= majority, 'Missing a majority of valid configuration voters', 14)
    await elect()
    await primary()
    // Repair a lost copy only after the original quorum has elected a leader.
    for (const [id, result] of opened.entries())
      if (!remote && result.status === 'rejected' && initialized) {
        if ((result.reason as NodeJS.ErrnoException).code === 'ENOENT') await restart(id, true)
      }
    if (links && remote) {
      timer = setInterval(() => {
        for (const [id, connection] of links.entries()) {
          if (closed || paused.has(id) || damaged.has(id) || connection.busy) continue
          const work = connection.pid ? status(id) : launch(id)
          void work.catch(() => {
            roles[id].primary = false
          })
        }
      }, remote.network.reconnectIntervalMS ?? 500)
      timer.unref()
    }
    return { config, load, save, guard, close, primary, enter, leave }
  } catch (error) {
    await close()
    throw error
  }
}
