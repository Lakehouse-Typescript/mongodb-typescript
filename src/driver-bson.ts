import {
  BSONRegExp,
  BSONSymbol,
  Code,
  Decimal128,
  Double,
  Int32,
  MaxKey,
  MinKey,
  ObjectId,
  Timestamp,
} from './bson-types.js'

// Driver values can come from a separate installation of bson. Its shared
// symbols distinguish them from documents with an ordinary _bsontype field.
const type = Symbol.for('@@mdb.bson.type')
const version = Symbol.for('@@mdb.bson.version')
export function driverType(value: any): string | undefined {
  return value[type] ?? (value[version] ? value._bsontype : undefined)
}

// Binary is read directly by both encoders so sizing never copies a payload.
export function driverValue(value: any, tag: string) {
  switch (tag) {
    case 'Long':
      return value.toBigInt()
    case 'Timestamp':
      return new Timestamp(value.toBigInt())
    case 'Int32':
      return new Int32(value.value)
    case 'Double':
      return new Double(value.value)
    case 'Decimal128':
      return new Decimal128(value.bytes)
    case 'ObjectId':
      return new ObjectId(value.id)
    case 'BSONRegExp':
      return new BSONRegExp(value.pattern, value.options)
    case 'BSONSymbol':
      return new BSONSymbol(value.value)
    case 'Code':
      return new Code(value.code, value.scope)
    case 'MinKey':
      return new MinKey()
    case 'MaxKey':
      return new MaxKey()
    case 'DBRef':
      return {
        $ref: value.collection,
        $id: value.oid,
        ...(value.db == null ? {} : { $db: value.db }),
        ...value.fields,
      }
    default:
      return value
  }
}
