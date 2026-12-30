import { bucketRows, type TimeSeriesOptions } from './timeseries.js'
import { compile } from '../query/query.js'
import { check, object, own, put, type, type Doc } from '../values.js'
import { BSONError } from '../bson/bson.js'

const booleanOptions: Record<string, number> = {
  includeMinTimeAsMetadata: 6460208,
  includeMaxTimeAsMetadata: 6460209,
  assumeNoMixedSchemaData: 6067202,
  usesExtendedRange: 6646901,
  fixedBuckets: 7823300,
  sbeCompatible: 8796100,
}
function fieldSet(value: any, code: number) {
  check(Array.isArray(value), 'Expected an array of field names', code)
  for (const name of value) {
    check(typeof name === 'string', 'Expected a field name', code + 1)
    check(!name.includes('.'), 'Expected a single top-level field', code + 2)
  }
  return new Set<string>(value)
}
export function unpackBuckets(input: Doc[], options: unknown, vars: Doc) {
  check(object(options), 'Expected bucket unpacking options', 5346500)
  let included: (key: string) => boolean = () => true
  let projection = false
  let computed = new Set<string>()
  let event: ((v: Doc) => boolean) | undefined
  let whole: ((v: Doc) => boolean) | undefined
  for (const [name, value] of Object.entries(options)) {
    switch (name) {
      case 'timeField':
        check(typeof value === 'string', 'Expected a time field', 5346504)
        break
      case 'metaField':
        check(typeof value === 'string', 'Expected a metadata field', 5346505)
        check(!value.includes('.'), 'Expected one metadata field', 5545700)
        break
      case 'bucketMaxSpanSeconds':
        check(type(value) === 'int', 'Expected an integer bucket span', 5510600)
        check(Number(value) > 0, 'Expected a positive bucket span', 5510601)
        break
      case 'include':
      case 'exclude': {
        check(!projection, 'Specify either include or exclude', 5408000)
        const names = fieldSet(value, 5346501)
        included = (k) => names.has(k) === (name === 'include')
        projection = true
        break
      }
      case 'computedMetaProjFields':
        computed = fieldSet(value, 5509900)
        break
      case 'eventFilter':
      case 'wholeBucketFilter': {
        check(object(value), 'Expected a bucket filter', name === 'eventFilter' ? 7026902 : 7026903)
        if (name === 'eventFilter') event = compile(value, vars)
        else whole = compile(value, vars)
        break
      }
      default:
        check(Object.hasOwn(booleanOptions, name), 'Unknown bucket option ' + name, 5346506)
        check(typeof value === 'boolean', 'Expected a boolean option', booleanOptions[name])
    }
  }
  check(Object.hasOwn(options, 'timeField'), 'Missing timeField', 5346508)
  check(Object.hasOwn(options, 'bucketMaxSpanSeconds'), 'Missing bucketMaxSpanSeconds', 5510602)
  const spec = options as TimeSeriesOptions
  const out: Doc[] = []
  for (const bucket of input) {
    const all = !event || whole?.(bucket)
    let rows: Doc[]
    try {
      rows = bucketRows(bucket, spec, (k) => included(k) && !computed.has(k))
    } catch (e) {
      if (e instanceof BSONError) check(false, e.message, 5857700)
      throw e
    }
    for (const row of rows) {
      for (const key of computed)
        if (included(key) && Object.hasOwn(bucket, key)) put(row, key, own(bucket, key))
      if (all || event!(row)) out.push(row)
    }
  }
  return out
}
