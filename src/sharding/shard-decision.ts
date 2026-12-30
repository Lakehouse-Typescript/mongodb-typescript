import type { ShardCatalog } from './shard-catalog.js'
import type { shardReplicas } from './shard-replicas.js'
import { readSnapshot, snapshot } from '../storage/storage.js'
import { check, MongoError, type Doc } from '../values.js'

// A configuration epoch fixes collection identities, chunk boundaries and
// placement. Ordinary writes only advance data generations within that epoch.
export async function decision(c: ShardCatalog, sequence: number, coordinator: string) {
  return snapshot({
    format: 'mdbts-shard-decision-1',
    epoch: c.epoch,
    sequence,
    coordinator,
    data: c.shards.map(({ generation, ids }) => ({ generation, ids })),
    sizes: c.collections.map((r) =>
      r.chunks.map(({ bytes, jumbo, changedAt }) => ({ bytes, jumbo, changedAt })),
    ),
    history: c.history,
  })
}

type Group = ReturnType<typeof shardReplicas>
export async function recoverDecision(c: ShardCatalog, hosts: Map<string, Group>) {
  let latest: { bytes: Uint8Array; record: Doc } | undefined
  check(typeof c.epoch === 'string' && /^[a-f0-9]{24}$/.test(c.epoch), 'Invalid routing epoch', 14)
  for (const host of hosts.values()) {
    let readable = 0
    for (const m of host.members) {
      let bytes, record
      try {
        bytes = await m.host.recover()
        if (!bytes) continue
        record = await readSnapshot(bytes)
        if (record.format !== 'mdbts-shard-decision-1' || record.coordinator !== host.id) continue
        readable++
      } catch (error) {
        if (m.host.address && error instanceof MongoError && [18, 72, 112].includes(error.code))
          throw error
        continue
      }
      if (record.epoch !== c.epoch) continue
      check(
        Number.isSafeInteger(record.sequence) && record.sequence > 0,
        'Invalid shard decision',
        14,
      )
      if (!latest || record.sequence > latest.record.sequence) latest = { bytes, record }
      else if (record.sequence === latest.record.sequence)
        check(
          Buffer.from(bytes.subarray(0, 32)).equals(latest.bytes.subarray(0, 32)),
          'Conflicting shard decisions',
          14,
        )
    }
    check(readable >= host.majority, 'No readable majority for shard decisions', 14)
  }
  if (!latest) return
  const { data, sizes, history, coordinator, sequence } = latest.record
  check(
    Array.isArray(data) &&
      data.length === c.shards.length &&
      Array.isArray(sizes) &&
      sizes.length === c.collections.length,
    'Invalid shard decision shape',
    14,
  )
  for (const [i, s] of c.shards.entries()) {
    const item = data[i]
    check(
      /^[a-f0-9]{64}$/.test(item?.generation) && Array.isArray(item.ids),
      'Invalid data generation',
      14,
    )
    s.generation = item.generation
    s.ids = item.ids
  }
  for (const [i, r] of c.collections.entries()) {
    check(
      Array.isArray(sizes[i]) && sizes[i].length === r.chunks.length,
      'Invalid range statistics',
      14,
    )
    for (const [j, chunk] of r.chunks.entries()) {
      const { bytes, jumbo, changedAt } = sizes[i][j]
      chunk.bytes = bytes
      chunk.jumbo = jumbo
      chunk.changedAt = changedAt
    }
  }
  c.history = history
  return { sequence: sequence as number, bytes: latest.bytes, host: hosts.get(coordinator)! }
}
