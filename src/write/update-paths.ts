import { comparePaths, type Modifier, type ModifierLog } from './update-diff.js'
import { check, own, type Doc } from '../values.js'

export function arrayFilterPart(key: string) {
  return key.startsWith('$[') && key.endsWith(']')
}

export type ArrayFilters = Map<string, (item: any) => boolean>
export interface PathNode {
  children?: Map<string, PathNode>
  filtered?: boolean
  terminal?: boolean
  action?: Modifier
}

export function registerPath(root: PathNode, parts: string[], action?: Modifier) {
  const path = parts.join('.')
  let node = root
  for (const key of parts) {
    const filtered = arrayFilterPart(key)
    check(
      !node.terminal && (node.filtered === undefined || node.filtered === filtered),
      'Conflicting updates at ' + path,
      40,
    )
    node.filtered = filtered
    const children: Map<string, PathNode> = (node.children ??= new Map())
    let next = children.get(key)
    if (!next) children.set(key, (next = {}))
    node = next
  }
  check(!node.terminal && !node.children, 'Conflicting updates at ' + path, 40)
  node.terminal = true
  node.action = action
}

function ordered(children: Map<string, PathNode>) {
  return new Map([...children].sort(([a], [b]) => comparePaths(a, b)))
}

// Two identifiers can select the same element. Combine their subtrees before
// inspecting any nested arrays, so conflicts also surface on empty arrays.
function merge(a: PathNode, b: PathNode, path: string): PathNode {
  check(a.children && b.children && a.filtered === b.filtered, 'Conflicting updates at ' + path, 40)
  const children = new Map(a.children)
  for (const [key, child] of b.children) {
    const previous = children.get(key)
    children.set(key, previous ? merge(previous, child, path + '.' + key) : child)
  }
  return { children: ordered(children), filtered: a.filtered }
}

export function dynamicPaths(root: PathNode, filters: ArrayFilters) {
  function prepare(node: PathNode) {
    if (!node.children) return
    node.children = ordered(node.children)
    for (const child of node.children.values()) prepare(child)
  }
  prepare(root)
  return (
    doc: Doc,
    index: number | undefined,
    apply: (action: Modifier) => void,
    log?: ModifierLog,
  ) => {
    function walk(node: PathNode, value: any, path: string) {
      if (!node.children) {
        const action = node.action
        // A rename reserves both paths and runs at the destination.
        if (action)
          apply(action.op === '$rename' || action.path === path ? action : { ...action, path })
        return
      }
      if (node.filtered) {
        check(
          value !== undefined,
          "The path '" + path + "' must exist in the document in order to apply array updates.",
        )
        check(Array.isArray(value), 'Cannot apply array updates to non-array element at ' + path)
        let matched = 0
        for (let i = 0; i < value.length; i++) {
          let selected: PathNode | undefined
          for (const [part, branch] of node.children) {
            const match = part === '$[]' ? undefined : filters.get(part.slice(2, -1))
            if (match && !match(value[i])) continue
            selected = selected ? merge(selected, branch, path + '.' + i) : branch
          }
          if (!selected) continue
          // Even a branch with no matching descendant counts when MongoDB
          // decides how much of this array to include in the change event.
          if (++matched === 2 && log) (log.multiple ??= new Set()).add(path)
          walk(selected, value[i], path + '.' + i)
        }
        return
      }
      // Explicit numeric paths and the legacy positional operator can
      // resolve to the same key. Keep object fields such as "01" literal.
      let children = node.children
      if (
        children.has('$') ||
        (Array.isArray(value) && [...children.keys()].some((k) => /^0[0-9]+$/.test(k)))
      ) {
        const resolved = new Map<string, PathNode>()
        for (const [part, branch] of children) {
          let key = part
          if (part === '$') {
            check(
              index !== undefined,
              'The positional operator did not find the match needed from the query.',
            )
            key = String(index)
          } else if (Array.isArray(value) && /^0[0-9]+$/.test(part))
            key = part.replace(/^0+(?=\d)/, '')
          const previous = resolved.get(key)
          resolved.set(key, previous ? merge(previous, branch, path + '.' + key) : branch)
        }
        children = ordered(resolved)
      }
      for (const [key, branch] of children)
        walk(branch, own(value, key), path ? path + '.' + key : key)
    }
    walk(root, doc, '')
  }
}
