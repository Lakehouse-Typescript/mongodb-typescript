import assert from 'node:assert/strict'
import { setTimeout as delay } from 'node:timers/promises'
import { MongoClient } from 'mongodb'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'

async function exercise(client) {
  const db = client.db('sales'),
    admin = client.db('admin')
  await db.collection('items').insertOne({ _id: 1 })
  const results = []
  async function record(command, target = admin) {
    let entry
    try {
      const { operationTime, $clusterTime, ...r } = await target.command(command, {
        promoteValues: false,
      })
      entry = Object.fromEntries(
        Object.entries(r).map(([k, v]) => [k, v?._bsontype ? [v._bsontype, Number(v)] : v]),
      )
    } catch (e) {
      if (!Number.isInteger(Number(e.code))) throw e
      entry = { code: Number(e.code), codeName: e.codeName }
    }
    results.push({ command, entry })
  }
  const lock = { fsync: 1, lock: true },
    unlock = { fsyncUnlock: 1 }
  async function state() {
    const { inprog, info, fsyncLock } = await admin.command({
      currentOp: 1,
      desc: 'fsyncLockWorker',
    })
    results.push({
      info,
      fsyncLock,
      worker: inprog.map(({ op, desc, ns, active, waitingForLock, isFromUserConnection }) => ({
        op,
        desc,
        ns,
        active,
        waitingForLock,
        isFromUserConnection,
      })),
    })
  }
  async function release() {
    for (let i = 0; i < 10; i++) {
      try {
        if (!Number((await admin.command(unlock)).lockCount)) return
      } catch (e) {
        if (e.code === 20) return
        throw e
      }
    }
  }
  // A failed assertion must leave the reference server able to shut down.
  const timer = setTimeout(() => {
    void release()
  }, 15000)
  try {
    await state()
    for (const cmd of [
      unlock,
      { fsync: 1 },
      { fsync: 1, async: true },
      { fsync: 1, lock: null },
      { fsync: 1, lock: 0 },
      { fsync: 1, unknown: 1 },
    ])
      await record(cmd)
    for (const cmd of [lock, unlock]) {
      await record(cmd, db)
      for (const maxTimeMS of [-1, 0.7, 2147483648, 'a', null, true])
        await record({ ...cmd, maxTimeMS })
      for (const options of [
        { writeConcern: { w: 1 } },
        { readConcern: { level: 'majority' } },
        { apiVersion: '1', apiStrict: true },
      ])
        await record({ ...cmd, ...options })
    }
    for (const cmd of [
      lock,
      { fsync: 1, lock: 'false' },
      { fsync: 1, lock: 1, async: true },
      { fsync: 1 },
      unlock,
    ])
      await record(cmd)
    await state()
    for (const cmd of [
      { insert: 'items', documents: [{ _id: 2 }] },
      { update: 'items', updates: [{ q: {}, u: { $set: { x: 1 } } }] },
      { delete: 'items', deletes: [{ q: {}, limit: 1 }] },
      { validate: 'items' },
      { validate: 'items', metadata: true },
      { create: 'new' },
      { drop: 'missing' },
    ])
      await record({ ...cmd, maxTimeMS: 60 }, db)
    const queued = db.command({
      insert: 'items',
      documents: [{ _id: 3 }],
      comment: 'paused batch',
      maxTimeMS: 6000,
    })
    try {
      let waiting
      for (let n = 0; n < 250 && !waiting; n++) {
        waiting = (
          await admin.command({
            currentOp: 1,
            waitingForLock: true,
            'command.comment': 'paused batch',
          })
        ).inprog[0]
        if (!waiting) await delay(5)
      }
      assert(waiting)
      const { ns, op, active, waitingForLock, locks } = waiting
      results.push({ ns, op, active, waitingForLock, global: locks.Global })
      await record(unlock)
      await state()
      results.push(await db.collection('items').find().toArray())
      await record(unlock)
      results.push({ inserted: Number((await queued).n) })
    } finally {
      await release()
      await queued
    }
    await state()
    await record(unlock)
    results.push(await db.collection('items').find().sort({ _id: 1 }).toArray())
    return results
  } finally {
    clearTimeout(timer)
    await release()
  }
}
for (const replicaSet of [false, true]) {
  const ref = await reference({ replicaSet })
  const local = await startServer({ transactions: replicaSet })
  const client = new MongoClient(local.uri, { promoteLongs: false })
  try {
    const expected = await exercise(ref.client)
    const actual = await exercise(client)
    assert.deepEqual(actual, expected)
    console.log(replicaSet ? 'Replica set' : 'Standalone', expected.length, 'backup checks matched')
  } finally {
    await client.close()
    await local.close()
    await ref.close()
  }
}
