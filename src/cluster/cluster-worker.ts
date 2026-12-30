import { fork } from 'node:child_process'
import { Channel } from '../replication/replica-channel.js'
import { check } from '../values.js'

export function clusterWorker<Request, Response = never>(
  script: URL,
  label: string,
  receive: (message: Response) => Promise<unknown>,
  onLoss: () => void,
) {
  function launch() {
    const child = fork(script, [], {
      serialization: 'advanced',
      execArgv: [],
      stdio: ['ignore', 'inherit', 'inherit', 'ipc'],
    })
    const channel: Channel<Request, Response> = new Channel(
      (packet, done) => child.send(packet, done),
      receive,
    )
    child.on('message', channel.receive)
    const exited = new Promise<void>((resolve) => {
      child.once('error', () => {
        if (!child.pid) resolve()
      })
      child.once('exit', () => resolve())
    })
    const launched = { child, channel, exited }
    void exited.then(() => {
      channel.close()
      if (worker === launched) {
        worker = undefined
        onLoss()
      }
    })
    return launched
  }
  let worker: ReturnType<typeof launch> | undefined
  async function stop() {
    const w = worker
    worker = undefined
    if (!w) return
    if (w.child.connected) w.child.disconnect()
    await w.exited
  }
  async function call<T = void>(request: Request, timeout = 30000) {
    check(worker?.child.connected, label + ' is unavailable', 6)
    return worker.channel.call<T>(request, timeout)
  }
  return {
    stop,
    call,
    get pid() {
      return worker?.child.connected ? worker.child.pid : undefined
    },
    async start<T = void>(request: Request) {
      await stop()
      worker = launch()
      try {
        return await call<T>(request)
      } catch (error) {
        await stop()
        throw error
      }
    },
  }
}
