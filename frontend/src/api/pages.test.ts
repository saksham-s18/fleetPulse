import { describe, expect, it } from 'vitest'
import { readAll } from './pages'

function source(total: number, size: number) {
  const asked: number[] = []
  return {
    asked,
    read: (page: number) => {
      asked.push(page)
      const items = Array.from(
        { length: Math.max(0, Math.min(size, total - (page - 1) * size)) },
        (_, index) => (page - 1) * size + index,
      )
      return Promise.resolve({ items, total, pages: Math.ceil(total / size) })
    },
  }
}

describe('reading a whole list', () => {
  it('asks for every page once', async () => {
    const { asked, read } = source(250, 100)

    const all = await readAll(read, 10)

    expect(all.items).toHaveLength(250)
    expect(all.complete).toBe(true)
    expect(asked).toEqual([1, 2, 3])
  })

  it('stops at the limit, and says so', async () => {
    const all = await readAll(source(1000, 100).read, 3)

    expect(all).toMatchObject({ total: 1000, complete: false })
    expect(all.items).toHaveLength(300)
  })
})
