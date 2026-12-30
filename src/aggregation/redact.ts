import { expression, validateExpression } from '../expressions/expressions.js'
import { carryMetadata } from '../metadata.js'
import { check, object, put, type Doc } from '../values.js'

// Only documents have a policy decision. Arrays preserve their shape and scalar
// elements, including null, even when every document in them is pruned.
export function redactor(policy: any, vars: Doc) {
  const scope = { ...vars, KEEP: 'keep', DESCEND: 'descend', PRUNE: 'prune' }
  validateExpression(policy, scope, { optimize: true })

  function visit(value: any, root: Doc): any {
    if (Array.isArray(value)) {
      let copy: any[] | undefined
      for (let i = 0; i < value.length; i++) {
        const child = visit(value[i], root)
        if (child !== value[i]) copy ??= value.slice(0, i)
        if (copy && child !== undefined) copy.push(child)
      }
      return copy ?? value
    }
    if (!object(value)) return value
    const decision = expression(policy, root, { ...scope, CURRENT: value })
    if (decision === 'keep') return value
    if (decision === 'prune') return undefined
    check(decision === 'descend', '$redact requires $$KEEP, $$PRUNE or $$DESCEND', 17053)

    // Copy only changed ancestors. Sibling decisions must see the original $$ROOT.
    let copy: Doc | undefined
    for (const [key, child] of Object.entries(value)) {
      const next = visit(child, root)
      if (next === child) continue
      copy ??= { ...value }
      if (next === undefined) delete copy[key]
      else put(copy, key, next)
    }
    return copy ?? value
  }

  return (row: Doc): Doc | undefined => {
    const result = visit(row, row)
    return result && carryMetadata(vars, row, result)
  }
}
