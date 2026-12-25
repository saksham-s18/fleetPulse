export interface Everything<T> {
  items: T[]
  total: number
  /** False when the list is longer than what was read. */
  complete: boolean
}

const AT_ONCE = 4

/** Reads a paginated list up to `maxPages`, a few pages at a time. */
export async function readAll<T>(
  read: (page: number) => Promise<{ items: T[]; total: number; pages: number }>,
  maxPages: number,
): Promise<Everything<T>> {
  const first = await read(1)
  const last = Math.min(first.pages, maxPages)
  const items = [...first.items]
  for (let page = 2; page <= last; page += AT_ONCE) {
    const numbers = Array.from({ length: Math.min(AT_ONCE, last - page + 1) }, (_, i) => page + i)
    for (const answer of await Promise.all(numbers.map(read))) items.push(...answer.items)
  }
  return { items, total: first.total, complete: first.pages <= maxPages }
}
