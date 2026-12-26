import { useMemo } from 'react'
import { api, call } from '@/api/client'
import { readAll } from '@/api/pages'
import { useRead } from '@/api/queries'
import { useAccess } from '@/auth/access'
import { statusLabel, type Freshness } from '@/components/Status'
import { config } from '@/config'
import { duration } from '@/lib/format'
import { useNow } from '@/lib/hooks'
import type { MapMarker } from './MapView'
import { ageAt, freshnessOf, mergeFleet, type FleetEntry } from './positions'

const DIRECTORY_PAGES = 30
const DIRECTORY_PAGE_SIZE = 100
const POSITION_PAGES = 30
/** The most that REDIS_LOCATION_MAX_PAGE_SIZE allows unless it was changed. */
const POSITION_PAGE_SIZE = 100
const DIRECTORY_REFRESH_MS = 5 * 60_000
/** Ages are shown in steps this long; a map redrawn every second helps nobody. */
const CLOCK_MS = 5_000

export interface LiveEntry extends FleetEntry {
  age: number | null
  freshness: Freshness
}

/** Below this a heading is noise. */
const MOVING_KMH = 5

/** The vehicle as the map draws it; `null` when it never reported a position. */
export function markerOf({ id, registration, location, freshness, age }: LiveEntry) {
  return location
    ? ({
        id,
        position: [location.latitude, location.longitude],
        label: registration,
        note: `${statusLabel('freshness', freshness)}, ${duration(age)} ago`,
        freshness,
        heading: location.speed_kmh >= MOVING_KMH ? (location.heading ?? null) : null,
      } satisfies MapMarker)
    : null
}

/**
 * Every vehicle with its newest position. Positions are asked for at a fixed pace, never
 * twice at once, and not while the tab is hidden. The directory (names, types) changes
 * rarely and is read less often.
 */
export function useFleet(enabled = true) {
  const { settings } = useAccess()
  const directory = useRead(
    ['fleet', 'directory'],
    (signal) =>
      readAll(
        (page) =>
          call(
            api.GET('/api/v1/vehicles', {
              signal,
              params: { query: { page, page_size: DIRECTORY_PAGE_SIZE } },
            }),
          ),
        DIRECTORY_PAGES,
      ),
    { enabled, staleTime: DIRECTORY_REFRESH_MS, refetchInterval: DIRECTORY_REFRESH_MS },
  )
  const positions = useRead(
    ['fleet', 'positions'],
    async (signal) => {
      // The answers of several pages are as old as the first request.
      const askedAt = Date.now()
      const all = await readAll(
        (page) =>
          call(
            api.GET('/api/v1/locations', {
              signal,
              params: { query: { page, page_size: POSITION_PAGE_SIZE } },
            }),
          ).then((answer) => ({ ...answer, pages: answer.total_pages })),
        POSITION_PAGES,
      )
      return { ...all, askedAt }
    },
    { enabled, refetchInterval: config().liveRefreshSeconds * 1000, staleTime: 0 },
  )
  const now = useNow(CLOCK_MS)

  const merged = useMemo(
    () => mergeFleet(directory.data?.items ?? [], positions.data?.items ?? []),
    [directory.data, positions.data],
  )
  const askedAt = positions.data?.askedAt ?? 0
  const entries = useMemo<LiveEntry[]>(
    () =>
      merged.map((entry) => {
        const age = entry.location && ageAt(entry.location, askedAt, now)
        return { ...entry, age, freshness: freshnessOf(entry.location, age, settings) }
      }),
    [merged, askedAt, now, settings],
  )
  return { directory, positions, entries }
}
