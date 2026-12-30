import { MongoError } from './values.js'

export { MongoError, MongoInvalidArgumentError } from './values.js'
export { BulkWriteError } from './catalog/collection.js'
export { ClientBulkWriteError } from './client.js'
export { IndexConversionError } from './commands/collmod.js'
export { FileCommitError } from './storage/file.js'
export { GridFSError } from './storage/gridfs.js'
export { BSONError } from './bson/bson-types.js'

/** Match MongoError and optionally narrow its code. */
export function isMongoError<Code extends MongoError['code']>(
  error: unknown,
  code: Code,
  ...others: Code[]
): error is MongoError & { readonly code: Code }
export function isMongoError(error: unknown, ...codes: MongoError['code'][]): error is MongoError
export function isMongoError(error: unknown, ...codes: MongoError['code'][]): error is MongoError {
  return error instanceof MongoError && (codes.length === 0 || codes.includes(error.code))
}
