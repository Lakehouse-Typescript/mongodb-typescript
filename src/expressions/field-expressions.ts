import { check, object, own, put, type Doc } from '../values.js'

export function fieldArguments(op: string, arg: any) {
  const get = op === '$getField',
    set = op === '$setField'
  if (get && (!object(arg) || Object.keys(arg)[0]?.startsWith('$')))
    return { field: arg, input: '$$CURRENT' }
  check(object(arg), 'Expected object for ' + op, 4161100)
  for (const key of Object.keys(arg))
    check(
      key === 'field' || key === 'input' || (set && key === 'value'),
      'Unknown option for ' + op,
      get ? 3041701 : 4161101,
    )
  check(Object.hasOwn(arg, 'field'), 'Missing field', get ? 3041702 : 4161102)
  if (set) check(Object.hasOwn(arg, 'value'), 'Missing value', 4161103)
  check(Object.hasOwn(arg, 'input'), 'Missing input', get ? 3041703 : 4161109)
  if (!get) {
    const field = arg.field
    check(
      typeof field !== 'string' || !field.startsWith('$'),
      'Expected a literal field name',
      4161108,
    )
    const literal =
      object(field) && (Object.hasOwn(field, '$literal') || Object.hasOwn(field, '$const'))
    check(
      literal || (!object(field) && !Array.isArray(field)),
      'Expected a constant field name',
      4161106,
    )
    const name = literal
      ? Object.hasOwn(field, '$literal')
        ? field.$literal
        : field.$const
      : field
    check(typeof name === 'string', 'Expected a string field name', 4161107)
    check(!name.includes('\0'), 'Invalid field name', 9534700)
  }
  return arg
}

export function fieldExpression(op: string, arg: any, ev: (v: any) => any) {
  const spec: Doc = fieldArguments(op, arg)
  const name = ev(spec.field)
  check(typeof name === 'string', 'Expected a string field name', 3041704)
  const value = ev(spec.input)
  if (op === '$getField')
    return value === null ? null : object(value) ? own(value, name) : undefined
  if (value == null) return null
  check(object(value), 'Expected an input document', 4161105)
  const out = { ...value }
  const next = op === '$unsetField' ? undefined : ev(spec.value)
  if (next === undefined) delete out[name]
  else put(out, name, next)
  return out
}
