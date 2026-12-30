import * as bson from './bson.js'
import { defaultBSONDepth } from './bson-depth.js'
export * from './bson-types.js'
export type { SerializeOptions, DeserializeOptions } from './bson.js'

// Standalone BSON helpers retain their own limit, independent of database settings.
const depth = {
  limit: defaultBSONDepth,
  kind: 'codec' as const,
  overflow: (): never => {
    throw new bson.BSONError('Circular or deeply nested document')
  },
}
export function serialize(doc: bson.Document, options?: bson.SerializeOptions) {
  return bson.serialize(doc, options, depth)
}
export function calculateObjectSize(doc: bson.Document, options?: bson.SerializeOptions) {
  return bson.calculateObjectSize(doc, options, depth)
}
export function deserialize(data: Uint8Array, options?: bson.DeserializeOptions) {
  return bson.deserialize(data, options, undefined, defaultBSONDepth)
}
