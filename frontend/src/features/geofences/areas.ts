import { useMemo } from 'react'
import { api, call } from '@/api/client'
import { readAll } from '@/api/pages'
import { useRead } from '@/api/queries'
import type { Schemas } from '@/api/types'
import type { AreaShape, MapArea } from '@/features/map/MapView'
import type { Format } from '@/lib/format'

export type Geofence = Schemas['GeofenceRead']

const PAGES = 5
const NONE: MapArea[] = []

export function shapeOf(geofence: Geofence): AreaShape {
  if (geofence.shape === 'circle')
    return {
      kind: 'circle',
      center: [geofence.center_latitude ?? 0, geofence.center_longitude ?? 0],
      radius: geofence.radius_meters ?? 0,
    }
  return {
    kind: 'polygon',
    points: (geofence.vertices ?? []).map(({ latitude, longitude }) => [latitude, longitude]),
  }
}

export function areaOf(geofence: Geofence): MapArea {
  return {
    id: geofence.id,
    label: geofence.name,
    shape: shapeOf(geofence),
    active: geofence.is_active,
  }
}

/** Active geofences, as the background of another map. */
export function useAreas(enabled: boolean): MapArea[] {
  const geofences = useRead(
    ['geofences', 'active'],
    (signal) =>
      readAll(
        (page) =>
          call(
            api.GET('/api/v1/geofences', {
              signal,
              params: { query: { page, page_size: 100, is_active: true } },
            }),
          ),
        PAGES,
      ),
    { enabled, staleTime: 60_000 },
  )
  return useMemo(
    () => (enabled ? (geofences.data?.items.map(areaOf) ?? NONE) : NONE),
    [enabled, geofences.data],
  )
}

/** Short distances in metres, longer ones as the organization measures. */
export function lengthText(metres: number, format: Format): string {
  return metres < 1000 ? `${format.number(metres)} m` : format.distanceKm(metres / 1000)
}

export function describeShape(geofence: Geofence, format: Format): string {
  return geofence.shape === 'circle'
    ? `Circle, radius ${lengthText(geofence.radius_meters ?? 0, format)}`
    : `Outline with ${geofence.vertices?.length ?? 0} corners`
}

export function describeNotices({ notify_on_enter: enter, notify_on_exit: exit }: Geofence) {
  if (enter && exit) return 'On entry and exit'
  if (enter) return 'On entry'
  return exit ? 'On exit' : 'Nobody'
}
