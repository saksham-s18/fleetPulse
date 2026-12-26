import { useCallback, useEffect, useMemo, useState } from 'react'
import { useLocation, useNavigation, useSearchParams } from 'react-router'

/** The current time, moving on every `interval` milliseconds. */
export function useNow(interval = 1000): number {
  const [now, setNow] = useState(() => Date.now())
  useEffect(() => {
    const timer = setInterval(() => setNow(Date.now()), interval)
    return () => clearInterval(timer)
  }, [interval])
  return now
}

/** `value`, once it has not changed for `delay` milliseconds. */
export function useDebounced<T>(value: T, delay = 300): T {
  const [settled, setSettled] = useState(value)
  useEffect(() => {
    const timer = setTimeout(() => setSettled(value), delay)
    return () => clearTimeout(timer)
  }, [value, delay])
  return settled
}

/** Filters and page number kept in the address, so a view can be shared and gone back to. */
export function useFilters<K extends string>(names: readonly K[]) {
  const [params, setParams] = useSearchParams()
  const { pathname } = useLocation()
  const target = useNavigation().location
  // Somebody has clicked on a link, and the code of that page is on its way.
  const leaving = target !== undefined && target.pathname !== pathname
  const key = names.join()
  const values = useMemo(
    () =>
      Object.fromEntries(key.split(',').map((name) => [name, params.get(name) ?? ''])) as Record<
        K,
        string
      >,
    [key, params],
  )
  const page = Math.max(1, Math.trunc(Number(params.get('page'))) || 1)

  const update = useCallback(
    (changes: Partial<Record<K | 'page', string>>) => {
      // Would take the place of that navigation: a search is applied with a delay.
      if (leaving) return
      setParams(
        (current) => {
          const next = new URLSearchParams(current)
          // Another filter means another list: page 7 of the old one is meaningless.
          next.delete('page')
          for (const [name, value] of Object.entries<string | undefined>(changes)) {
            if (value) next.set(name, value)
            else next.delete(name)
          }
          return next
        },
        // At once: the router otherwise shows a new address when the page has time
        // for it, and until then a ticked box would jump back.
        { replace: true, flushSync: true },
      )
    },
    [setParams, leaving],
  )
  const setPage = useCallback(
    (next: number) =>
      setParams((current) => {
        const changed = new URLSearchParams(current)
        if (next > 1) changed.set('page', String(next))
        else changed.delete('page')
        return changed
      }),
    [setParams],
  )
  const active = Object.values(values).some((value) => value !== '')
  return { values, page, active, update, setPage }
}

/**
 * Leaves out empty filters: the API refuses an empty value rather than ignoring it.
 * `T` is what the parameter takes; the API checks a value typed into the address.
 */
// eslint-disable-next-line @typescript-eslint/no-unnecessary-type-parameters -- named by callers
export function given<T extends string>(value: string): T | undefined {
  return value === '' ? undefined : (value as T)
}
