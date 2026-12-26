import { setImmediate } from 'node:timers/promises'

export interface WirePeer {
  readonly destroyed: boolean
}

// Let other connections make progress and retire work for disconnected peers.
export async function yieldIO(peer?: WirePeer) {
  await setImmediate()
  if (peer?.destroyed) throw new Error('Connection closed')
}
