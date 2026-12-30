// Maintain one pending key per nonempty scan. Only resume the winning
// iterator after the caller asks for another result.
export function* mergeScans<T>(inputs: Iterator<T>[], compare: (a: T, b: T) => number) {
  type Entry = { input: Iterator<T>; value: T }
  const heap: Entry[] = []
  function insert(at: number, entry: Entry) {
    while (at > 0) {
      const parent = (at - 1) >>> 1
      if (compare(entry.value, heap[parent].value) >= 0) break
      heap[at] = heap[parent]
      at = parent
    }
    heap[at] = entry
  }
  function advance(input: Iterator<T>) {
    const next = input.next()
    if (!next.done) insert(heap.length, { input, value: next.value })
  }
  for (const input of inputs) advance(input)
  while (heap.length) {
    const first = heap[0]
    yield first.value
    const last = heap.pop()!
    if (heap.length) {
      // Match the classic executor's priority queue on equal sort keys.
      // Promote the right child on ties, then sift the last entry back up.
      let at = 0
      while (2 * at + 1 < heap.length) {
        let child = 2 * at + 1
        if (child + 1 < heap.length && compare(heap[child].value, heap[child + 1].value) >= 0)
          child++
        heap[at] = heap[child]
        at = child
      }
      insert(at, last)
    }
    advance(first.input)
  }
}
