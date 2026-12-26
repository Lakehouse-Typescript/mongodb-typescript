import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { MongoClient } from 'mongodb'
import { fixture, until } from './peer-fixture.mjs'
import { startReplicaMember, startReplicaSet, startProcessReplicaSet } from '../dist/server.js'

export async function localReplica(options) {
  if (process.argv.includes('--peers')) return independent(options)
  if (!process.argv.includes('--processes')) return startReplicaSet(options)
  const directory = await mkdtemp(join(tmpdir(), 'mongodb-ts-process-'))
  const clean = () => rm(directory, { recursive: true, force: true })
  try {
    const set = await startProcessReplicaSet({ ...options, directory })
    const close = set.close
    set.close = () => close().finally(clean)
    return set
  } catch (error) {
    await clean()
    throw error
  }
}

// The comparison fixtures expect member zero to be the initial primary.
// Use the driver election command so each voter runs its normal election.
async function independent({ members: count, elections }) {
  const f = await fixture(count, elections === false ? 10000 : 1500)
  const members = []
  const close = async () => {
    await Promise.all(members.map((m) => m.close()))
    await f.close()
  }
  try {
    for (const config of f.configs) {
      const member = await startReplicaMember({ ...config, setName: 'rs0' })
      members.push({ uri: member.directUri, close: member.close })
    }
    const voters = members.map((m) => new MongoClient(m.uri, { serverSelectionTimeoutMS: 5000 }))
    try {
      await voters[0].db('admin').command({ replSetStepUp: 1 })
      await until(async () => {
        const hello = await Promise.all(voters.map((v) => v.db('admin').command({ hello: 1 })))
        return hello[0].isWritablePrimary && hello.every((h) => h.primary === hello[0].me)
      })
    } finally {
      await Promise.all(voters.map((v) => v.close()))
    }
    return { members, close }
  } catch (error) {
    await close()
    throw error
  }
}
