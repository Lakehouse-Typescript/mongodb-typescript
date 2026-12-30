import { splitStage, validateSplit } from './change-streams/split-event.js'
import { aggregationPath } from './aggregation/aggregation-path.js'
import { expression, validateExpression } from './expressions/expressions.js'
import { projector, unsetFields } from './query/projection.js'
import { check, fail, object, own, put, type Doc } from './values.js'

interface Assignment {
  children: Map<string, Assignment>
  evaluate?: (row: Doc) => any
}

// One tree for both dotted names and nested object syntax. All expressions
// read the stage input, even when an earlier assignment overwrites a field.
function addFields(spec: unknown, vars: Doc, optimize: boolean) {
  check(object(spec), 'Expected an object for field assignments', 40272)
  const root: Assignment = { children: new Map() }
  function parse(parent: Assignment, fields: Doc, prefix = 0) {
    for (const [key, value] of Object.entries(fields)) {
      if (parent !== root) {
        check(!key.includes('.'), 'Dotted field in a nested assignment', 40183)
        check(key.length, 'Empty subfield name', 40353)
      }
      let node = parent
      const parts = aggregationPath(key, vars, prefix)
      for (const part of parts) {
        check(!node.evaluate, 'Conflicting field assignments', 40176)
        let child = node.children.get(part)
        if (!child) node.children.set(part, (child = { children: new Map() }))
        node = child
      }
      if (object(value)) {
        const keys = Object.keys(value)
        if (!keys.length) continue
        if (!keys.some((k) => k.startsWith('$'))) {
          parse(node, value, prefix + parts.length)
          continue
        }
        check(keys.length === 1, 'Expected one expression operator', 40181)
      }
      check(!node.children.size && !node.evaluate, 'Conflicting field assignments', 40176)
      validateExpression(value, vars, { optimize })
      node.evaluate = (row) => expression(value, row, vars)
    }
  }
  parse(root, spec)
  function apply(node: Assignment, source: any, row: Doc): any {
    if (node.evaluate) return node.evaluate(row)
    if (!node.children.size && node !== root) return {}
    if (Array.isArray(source)) return source.map((item) => apply(node, item, row))
    const out: Doc = object(source) ? { ...source } : {}
    for (const [name, child] of node.children) {
      const result = apply(child, own(out, name), row)
      if (result === undefined) delete out[name]
      else put(out, name, result)
    }
    return out
  }
  return (row: Doc): Doc => apply(root, row, row)
}

const readStages = new Set([
  splitStage,
  '$match',
  '$skip',
  '$limit',
  '$sample',
  '$sort',
  '$sortByCount',
  '$count',
  '$unwind',
  '$group',
  '$bucket',
  '$bucketAuto',
  '$facet',
  '$lookup',
  '$graphLookup',
  '$unionWith',
  '$_internalUnpackBucket',
  '$densify',
  '$fill',
  '$setWindowFields',
  '$out',
  '$merge',
  '$redact',
  '$geoNear',
  '$collStats',
  '$indexStats',
  '$planCacheStats',
])

export function knownStage(op: string) {
  return (
    readStages.has(op) ||
    [
      '$documents',
      '$project',
      '$set',
      '$addFields',
      '$unset',
      '$replaceWith',
      '$replaceRoot',
    ].includes(op)
  )
}

export function transform(stage: Doc, vars: Doc, update = false): (d: Doc) => Doc {
  check(object(stage) && Object.keys(stage).length === 1, 'Expected one pipeline stage', 40323)
  const [op, arg] = Object.entries(stage)[0]
  switch (op) {
    case '$project':
      return projector(arg, vars, false, {}, !update)
    case '$set':
    case '$addFields':
      return addFields(arg, vars, !update)
    case '$unset':
      return unsetFields(arg, vars)
    case '$replaceWith':
    case '$replaceRoot': {
      if (op === '$replaceRoot') {
        check(object(arg), 'Expected $replaceRoot options', 40229)
        check(
          Object.keys(arg).every((k) => k === 'newRoot'),
          'Unknown $replaceRoot option',
          40415,
        )
        check(Object.hasOwn(arg, 'newRoot'), 'Expected newRoot', 40414)
      }
      const replacement = op === '$replaceRoot' ? arg.newRoot : arg
      validateExpression(replacement, vars, { optimize: !update })
      return (row) => {
        const next = expression(replacement, row, vars)
        check(object(next), 'Replacement must be a document', 40228)
        return next
      }
    }
    case splitStage:
      validateSplit(arg)
      fail(20, splitStage + ' requires a change stream')
    default:
      if (update && op === '$documents') fail(73, '$documents requires a collectionless pipeline')
      if (update && readStages.has(op)) fail(72, op + ' cannot run within an update')
      fail(40324, 'Unsupported pipeline stage ' + op)
  }
}
