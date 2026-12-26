// Immutable AVL nodes allow a writer to share the untouched subtrees with active readers.
type Tree<K, V> = Node<K, V> | undefined
class Node<K, V> {
  readonly height: number
  readonly size: number
  readonly totalWeight: number
  constructor(
    readonly key: K,
    readonly value: V,
    readonly left?: Node<K, V>,
    readonly right?: Node<K, V>,
    readonly weight = 1,
  ) {
    this.height = 1 + Math.max(left?.height ?? 0, right?.height ?? 0)
    this.totalWeight = weight + (left?.totalWeight ?? 0) + (right?.totalWeight ?? 0)
    this.size = 1 + (left?.size ?? 0) + (right?.size ?? 0)
  }
  withChildren(left: Tree<K, V>, right: Tree<K, V>) {
    return new Node(this.key, this.value, left, right, this.weight)
  }
}
function tilt<K, V>(root: Node<K, V>) {
  return (root.left?.height ?? 0) - (root.right?.height ?? 0)
}
function rotateRight<K, V>(root: Node<K, V>) {
  const left = root.left!
  return left.withChildren(left.left, root.withChildren(left.right, root.right))
}
function rotateLeft<K, V>(root: Node<K, V>) {
  const right = root.right!
  return right.withChildren(root.withChildren(root.left, right.left), right.right)
}
function balance<K, V>(n: Node<K, V>) {
  const diff = tilt(n)
  if (diff > 1) {
    if (tilt(n.left!) < 0) n = n.withChildren(rotateLeft(n.left!), n.right)
    return rotateRight(n)
  }
  if (diff < -1) {
    if (tilt(n.right!) > 0) n = n.withChildren(n.left, rotateRight(n.right!))
    return rotateLeft(n)
  }
  return n
}
type Compare<K> = (a: K, b: K) => number
export class TreeMap<K, V> {
  constructor(
    private readonly compare: Compare<K>,
    protected root?: Node<K, V>,
  ) {}
  empty() {
    return new TreeMap<K, V>(this.compare)
  }
  fork() {
    return new TreeMap(this.compare, this.root)
  }
  // Merge two in-order traversals. Expand the taller subtree first so
  // shared nodes are still on both stacks when a rotation changes depth.
  changes(previous: TreeMap<K, V> | undefined, visit: (key: K, value: V | undefined) => void) {
    if (!previous?.root) {
      for (const [key, value] of this) visit(key, value)
      return
    }
    type Step = Node<K, V> | [Node<K, V>]
    const before: Step[] = [previous.root],
      after: Step[] = this.root ? [this.root] : []
    function expand(stack: Step[], node: Node<K, V>) {
      stack.pop()
      if (node.right) stack.push(node.right)
      stack.push([node])
      if (node.left) stack.push(node.left)
    }
    while (before.length || after.length) {
      const a = before.at(-1),
        b = after.at(-1)
      if (a === b) {
        before.pop()
        after.pop()
      } else if (a instanceof Node && (!(b instanceof Node) || a.height >= b.height)) {
        expand(before, a)
      } else if (b instanceof Node) expand(after, b)
      else {
        const left = Array.isArray(a) ? a[0] : undefined,
          right = b?.[0]
        const order = !left ? 1 : !right ? -1 : this.compare(left.key, right.key)
        if (order <= 0) before.pop()
        if (order >= 0) after.pop()
        if (order < 0) visit(left!.key, undefined)
        else if (order > 0 || left!.value !== right!.value) visit(right!.key, right!.value)
      }
    }
  }
  get size() {
    return this.root?.size ?? 0
  }
  // Check stored subtree statistics independently of rank and range lookups.
  verify(weight: (value: V) => number = () => 1) {
    const visit = (node: Tree<K, V>, lower?: Node<K, V>, upper?: Node<K, V>): boolean => {
      if (!node) return true
      const { left, right } = node
      return (
        (!lower || this.compare(lower.key, node.key) < 0) &&
        (!upper || this.compare(node.key, upper.key) < 0) &&
        Math.abs(tilt(node)) <= 1 &&
        node.height === 1 + Math.max(left?.height ?? 0, right?.height ?? 0) &&
        node.size === 1 + (left?.size ?? 0) + (right?.size ?? 0) &&
        node.weight === weight(node.value) &&
        node.totalWeight === node.weight + (left?.totalWeight ?? 0) + (right?.totalWeight ?? 0) &&
        visit(left, lower, node) &&
        visit(right, node, upper)
      )
    }
    return visit(this.root)
  }
  // Select an ordered value by its zero-based rank without scanning the tree.
  at(index: number): V | undefined {
    let node = this.root
    while (node) {
      const left = node.left?.size ?? 0
      if (index === left) return node.value
      if (index < left) node = node.left
      else {
        index -= left + 1
        node = node.right
      }
    }
    return undefined
  }
  get(key: K): V | undefined {
    let node = this.root
    while (node) {
      const c = this.compare(key, node.key)
      if (c === 0) return node.value
      node = c < 0 ? node.left : node.right
    }
    return undefined
  }
  set(key: K, value: V, weight = 1) {
    const insert = (n: Tree<K, V>): Node<K, V> => {
      if (!n) return new Node(key, value, undefined, undefined, weight)
      const c = this.compare(key, n.key)
      if (c === 0) return new Node(key, value, n.left, n.right, weight)
      return balance(
        c < 0 ? n.withChildren(insert(n.left), n.right) : n.withChildren(n.left, insert(n.right)),
      )
    }
    this.root = insert(this.root)
  }
  delete(key: K) {
    const remove = (n: Tree<K, V>, target: K): Tree<K, V> => {
      if (!n) return
      const c = this.compare(target, n.key)
      if (c < 0) return balance(n.withChildren(remove(n.left, target), n.right))
      if (c > 0) return balance(n.withChildren(n.left, remove(n.right, target)))
      if (!n.left) return n.right
      if (!n.right) return n.left
      let next = n.right
      while (next.left) next = next.left
      return balance(next.withChildren(n.left, remove(n.right, next.key)))
    }
    this.root = remove(this.root, key)
  }
  // A posting list contributes its record count to the rank in an index.
  // Return the offset within that list, including for repeated keys.
  weightedAt(rank: number): [V, number] | undefined {
    let node = this.root
    while (node) {
      const left = node.left?.totalWeight ?? 0
      if (rank < left) node = node.left
      else if (rank < left + node.weight) return [node.value, rank - left]
      else {
        rank -= left + node.weight
        node = node.right
      }
    }
    return undefined
  }
  // The first entry at or beyond a monotone seek point. A caller can
  // advance past an entire key prefix without walking its descendants.
  seek(position: (key: K) => number): [K, V] | undefined {
    let node = this.root
    let first: Tree<K, V>
    while (node) {
      if (position(node.key) < 0) node = node.right
      else {
        first = node
        node = node.left
      }
    }
    return first && [first.key, first.value]
  }
  // A monotone predicate returns negative below the range, zero inside, and positive above.
  rangeSize(position: (key: K) => number, weighted = false) {
    function rank(n: Tree<K, V>, inclusive: boolean): number {
      if (!n) return 0
      const c = position(n.key)
      if (c < 0 || (inclusive && c === 0)) {
        const before = weighted ? (n.left?.totalWeight ?? 0) + n.weight : (n.left?.size ?? 0) + 1
        return before + rank(n.right, inclusive)
      }
      return rank(n.left, inclusive)
    }
    return rank(this.root, true) - rank(this.root, false)
  }
  *range(position: (key: K) => number, reverse = false): Generator<[K, V]> {
    function* visit(n: Tree<K, V>): Generator<[K, V]> {
      if (!n) return
      const c = position(n.key)
      if (reverse ? c <= 0 : c >= 0) yield* visit(reverse ? n.right : n.left)
      if (c === 0) yield [n.key, n.value]
      if (reverse ? c >= 0 : c <= 0) yield* visit(reverse ? n.left : n.right)
    }
    yield* visit(this.root)
  }
  [Symbol.iterator]() {
    return this.range(() => 0)
  }
  *values() {
    for (const [, v] of this) yield v
  }
}
