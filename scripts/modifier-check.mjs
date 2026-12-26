import assert from 'node:assert/strict'
import { BSON, MongoClient } from 'mongodb'
import { MongoDB, serialize, deserialize } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import { reference } from './reference.mjs'

export async function compareModifiers(suite) {
  const oracle = await reference()
  const server = await startServer({ database: 'modifiers' })
  const driver = new MongoClient(server.uri)
  const local = MongoDB.memory()
  const collections = [oracle.client.db('modifiers'), local, driver.db()].map((db) =>
    db.collection('rows'),
  )
  let checked = 0,
    errors = 0
  const raw = { promoteValues: false, bsonRegExp: true }
  async function check(doc, update, filter = {}, options = {}) {
    // Use the same operand types on all three paths. Compare exact stored
    // bytes so numeric widths, field order and the first collated value matter.
    const bytes = BSON.serialize({ doc: { _id: 1, ...doc }, update, filter, options })
    const results = await Promise.all(
      collections.map(async (c, i) => {
        const args =
          i === 1
            ? deserialize(bytes, {
                promoteLongs: false,
                preserveDoubles: 'integral',
                bsonRegExp: true,
              })
            : BSON.deserialize(bytes, raw)
        await c.replaceOne({ _id: 1 }, args.doc, { upsert: true })
        let outcome
        try {
          const r = await c.updateOne(args.filter, args.update, args.options)
          outcome = { matched: r.matchedCount, modified: r.modifiedCount }
        } catch (e) {
          if (!Number.isInteger(e.code)) throw e
          outcome = { code: e.code }
        }
        const row = await c.findOne({ _id: 1 }, raw)
        return { outcome, bytes: Buffer.from(i === 1 ? serialize(row) : BSON.serialize(row)) }
      }),
    )
    try {
      assert.deepEqual(results[1], results[0])
      assert.deepEqual(results[2], results[0])
    } catch (error) {
      console.dir(
        {
          doc,
          update,
          filter,
          options,
          results: results.map(({ outcome, bytes }) => ({
            outcome,
            row: BSON.deserialize(bytes, raw),
          })),
        },
        { depth: 8 },
      )
      throw error
    }
    checked++
    if (results[0].outcome.code) errors++
  }

  try {
    await suite(check, collections)
    console.log({ checked, errors })
  } finally {
    await driver.close()
    await server.close()
    await local.close()
    await oracle.close()
  }
}
