import { join } from 'node:path'
import { readdir } from 'node:fs/promises'
import { fileStorage } from '../storage/file.js'
import { readSnapshot, snapshot } from '../storage/storage.js'
import { check, object } from '../values.js'

export interface RouterTurn {
  term: number
  sequence: number
  revision: string
}

export function validateGroup(group?: string) {
  check(
    group === undefined || (typeof group === 'string' && /^[0-9a-f]{24}$/.test(group)),
    'Expected a 24-digit hexadecimal router group',
    72,
  )
}

// Admission is local to one confirmed config primary. A new election starts
// a higher durable term, so old tickets can never outrank its first request.
export function routerTurns() {
  let sequence = 0
  let tail = Promise.resolve()
  let current: { session: object; release(): void; turn: RouterTurn } | undefined
  function leave(session?: object) {
    if (current && (!session || current.session === session)) {
      current.release()
      current = undefined
    }
  }
  return {
    leave,
    async enter(session: object, confirm: () => Promise<{ term: number; revision: string }>) {
      check(current?.session !== session, 'Router already holds a turn', 112)
      const prior = tail
      let release!: () => void
      tail = new Promise<void>((resolve) => {
        release = resolve
      })
      await prior
      try {
        const { term, revision } = await confirm()
        const turn = { term, revision, sequence: ++sequence }
        const timer = setTimeout(() => leave(session), 30000)
        timer.unref()
        current = {
          session,
          turn,
          release() {
            clearTimeout(timer)
            release()
          },
        }
        return turn
      } catch (error) {
        release()
        throw error
      }
    },
    validate(session: object, turn?: RouterTurn) {
      check(
        current?.session === session &&
          current.turn.term === turn?.term &&
          current.turn.sequence === turn.sequence,
        'Router turn expired',
        112,
      )
    },
  }
}

function validTurn(value: unknown): value is Pick<RouterTurn, 'term' | 'sequence'> {
  return (
    object(value) &&
    Number.isSafeInteger(value.term) &&
    value.term > 0 &&
    Number.isSafeInteger(value.sequence) &&
    value.sequence > 0
  )
}

// Persist the highest admitted turn before accepting a new router's requests.
// A disconnected former primary can neither collect a newer generation nor
// reinstall a stale ballot, including after a data service restart.
export async function shardFence(directory: string) {
  const file = await fileStorage(join(directory, 'router-turn.bson'))
  let bytes = await file.load()
  let last = bytes && (await readSnapshot(bytes))
  check(
    !bytes || (typeof last?.initialized === 'boolean' && validTurn(last)),
    'Invalid router turn on disk',
    14,
  )
  if (!bytes)
    check(
      !(await readdir(directory)).some((name) => /^[a-f0-9]{64}\.bson$/.test(name)),
      'Missing router turn for an existing shard',
      14,
    )
  let active: object | undefined
  return {
    async enter(session: object, turn: RouterTurn | undefined, initialized: boolean) {
      check(validTurn(turn), 'Missing router turn', 72)
      // A replacement router may have an empty local directory. Its voters
      // still remember whether an existing configuration catalog is required.
      check(!last?.initialized || initialized, 'Missing shared configuration catalog', 14)
      if (last && turn.term === last.term && turn.sequence === last.sequence && active === session)
        return
      check(
        !last ||
          turn.term > last.term ||
          (turn.term === last.term && turn.sequence > last.sequence),
        'Stale router turn',
        10107,
      )
      const record = { term: turn.term, sequence: turn.sequence, initialized }
      const next = await snapshot(record)
      await file.save(next, bytes)
      bytes = next
      last = record
      active = session
    },
    check(session: object) {
      check(session === active, 'Stale router turn', 10107)
    },
  }
}
