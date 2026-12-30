import { configEngine, type ConfigRequest, type ConfigReply } from './config-engine.js'
import { Channel } from '../replication/replica-channel.js'
import { serialize, deserialize } from '../bson/bson.js'
import { check } from '../values.js'

let engine: Awaited<ReturnType<typeof configEngine>> | undefined
const channel: Channel<ConfigReply, ConfigRequest> = new Channel(
  (packet, done) => process.send!(packet, done),
  async (msg) => {
    if (msg.action === 'open') {
      check(!engine, 'Configuration server already started', 72)
      engine = await configEngine(msg, {
        async call(target, message) {
          const data = await channel.call<Uint8Array>(
            { action: 'send', target, body: serialize(message) },
            2500,
          )
          return deserialize(data, { promoteLongs: false })
        },
        role(primary, term) {
          void channel.call({ action: 'role', primary, term }).catch(() => {})
        },
        failed() {
          process.exit(1)
        },
      })
      return
    }
    check(engine, 'Configuration server is starting', 91)
    return engine.dispatch(msg)
  },
)
process.on('message', channel.receive)
process.once('disconnect', () => process.exit(0))
