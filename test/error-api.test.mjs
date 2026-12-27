import assert from 'node:assert/strict'
import { test } from 'node:test'
import { MongoError, isMongoError } from '@lakehouse-typescript/mongodb-typescript/errors'
import { isMongoError as fromRoot } from '@lakehouse-typescript/mongodb-typescript'

test('MongoError matches by class and code', () => {
  assert.equal(fromRoot, isMongoError)
  const error = new MongoError(11000, 'Duplicate key')
  assert.equal(isMongoError(error, -1), false)
  assert.equal(isMongoError(error, -1, 11000), true)
  assert.ok(isMongoError(error, 11000))
  assert.ok(isMongoError(error))
  assert.equal(isMongoError({ code: 11000 }), false)
  assert.equal(isMongoError(null), false)
})
