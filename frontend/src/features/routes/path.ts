import { api, call } from '@/api/client'
import { useRead } from '@/api/queries'
import type { Schemas } from '@/api/types'
import type { LatLng } from '@/features/map/MapView'

export type Route = Schemas['RouteRead']
export type Revision = Schemas['RouteRevisionRead']

export interface Stop {
  name: string
  position: LatLng
}

export function stopsOf({ stops }: Revision): Stop[] {
  return stops.flatMap(({ latitude, longitude, name }) =>
    typeof latitude === 'number' && typeof longitude === 'number'
      ? [{ name: typeof name === 'string' ? name : '', position: [latitude, longitude] }]
      : [],
  )
}

/** The path that was planned: its geometry, or the straight line through its stops. */
export function plannedPath(revision: Revision): LatLng[] {
  if (!revision.geometry) return stopsOf(revision).map((stop) => stop.position)
  return revision.geometry.flatMap(([latitude, longitude]) =>
    latitude === undefined || longitude === undefined
      ? []
      : [[latitude, longitude] satisfies LatLng],
  )
}

export function useRoute(id: string) {
  return useRead(['routes', id], (signal) =>
    call(api.GET('/api/v1/routes/{route_id}', { signal, params: { path: { route_id: id } } })),
  )
}
