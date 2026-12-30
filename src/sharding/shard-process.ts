import { Channel } from '../replication/replica-channel.js'
import { shardEngine, type ShardRequest } from './shard-engine.js'

const channel = new Channel<never, ShardRequest>(
  (packet, done) => process.send!(packet, done),
  shardEngine(),
)
process.on('message', channel.receive)
process.once('disconnect', () => process.exit(0))
