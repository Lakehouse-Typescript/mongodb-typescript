import type { TLSSocket } from 'node:tls'
import type { ConfigWire } from './config-member.js'
import type { ConfigRequest, ConfigStatus } from './config-engine.js'
import { dialMember, link, type ShardNetwork } from '../sharding/shard-network.js'
import { defaultHost, hostName, hostPort } from '../replication/peer-address.js'
import { check, MongoError } from '../values.js'

export interface ConfigNetwork {
  network: ShardNetwork
  owner: string
}
export function configConnection(
  { network, owner }: ConfigNetwork,
  id: number,
  observe: (state: ConfigStatus | undefined) => void,
) {
  const endpoints = network.configServers!,
    endpoint = endpoints[id]
  const address = hostPort(hostName(endpoint.host ?? defaultHost), endpoint.port)
  const timeout = network.connectTimeoutMS ?? 3000
  let active: ReturnType<typeof link<ConfigWire, never>> | undefined
  let pid: number | undefined,
    directory = 'tls://' + address,
    opening: Promise<void> | undefined
  let pending: TLSSocket | undefined
  let busy = 0
  async function stop() {
    pending?.destroy()
    await opening?.catch(() => {})
    const prior = active
    active = undefined
    pid = undefined
    observe(undefined)
    if (prior) {
      prior.socket.destroy()
      await prior.drained
    }
  }
  async function attach(repair: boolean) {
    const socket = await dialMember(endpoint, network.tls, timeout, (s) => {
      pending = s
    })
    const connection = link<ConfigWire, never>(socket, async () => {
      throw new MongoError(13, 'Unexpected configuration request')
    })
    active = connection
    socket.once('close', () => {
      if (active === connection) {
        active = undefined
        pid = undefined
        observe(undefined)
      }
    })
    try {
      const info = await connection.channel.call<{
        pid: number
        directory: string
        state: ConfigStatus
      }>(
        {
          action: 'attach',
          clusterId: network.clusterId,
          id,
          owner,
          routerGroup: network.routerGroup,
          pins: endpoints.map((m) => m.fingerprint256),
          repair,
        },
        repair ? 30000 : timeout,
      )
      check(
        active === connection &&
          !socket.destroyed &&
          Number.isSafeInteger(info?.pid) &&
          info.pid > 0 &&
          typeof info.directory === 'string' &&
          info.state,
        'Invalid configuration handshake',
        6,
      )
      directory = info.directory
      pid = info.pid
      observe(info.state)
    } catch (error) {
      socket.destroy()
      await connection.drained
      throw error
    }
  }
  async function call<T = void>(request: ConfigRequest, ms = 30000): Promise<T> {
    const current = active
    check(current && pid && !current.socket.destroyed, 'Configuration voter unavailable', 6)
    check(
      request.action !== 'receive' && request.action !== 'open' && request.action !== 'close',
      'Invalid remote configuration request',
      59,
    )
    busy++
    try {
      const result = await current.channel.call<T>(request, ms)
      if (active === current) {
        if (request.action === 'status') observe(result as ConfigStatus)
        if (request.action === 'stepUp' || request.action === 'stepDown')
          await call({ action: 'status' }, timeout)
      }
      return result
    } catch (error) {
      if (error instanceof MongoError && [6, 91, 50].includes(error.code)) current.socket.destroy()
      if (active === current && error instanceof MongoError && error.code === 10107)
        observe(undefined)
      throw error
    } finally {
      busy--
    }
  }
  async function start(request: Extract<ConfigRequest, { action: 'open' }>) {
    if (pid && active && !active.socket.destroyed) return
    return (opening ??= attach(!!request.repair).finally(() => {
      opening = undefined
      pending = undefined
    }))
  }
  return {
    address,
    get directory() {
      return directory
    },
    get pid() {
      return active && !active.socket.destroyed ? pid : undefined
    },
    get busy() {
      return !!busy || !!opening
    },
    start,
    call,
    stop,
  }
}
