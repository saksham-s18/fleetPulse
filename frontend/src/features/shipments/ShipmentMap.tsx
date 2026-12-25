import { useMemo } from 'react'
import { api, call } from '@/api/client'
import { ApiError } from '@/api/errors'
import { useRead } from '@/api/queries'
import type { Schemas, Shipment } from '@/api/types'
import { useAccess } from '@/auth/access'
import { Panel } from '@/components/Page'
import { ErrorState, Notice } from '@/components/States'
import { Status, statusLabel } from '@/components/Status'
import { config } from '@/config'
import {
  MapView,
  type LatLng,
  type MapLine,
  type MapMarker,
  type MapPlace,
} from '@/features/map/MapView'
import { ageAt, freshnessOf } from '@/features/map/positions'
import { duration } from '@/lib/format'
import { useNow } from '@/lib/hooks'

const TRACK_POINTS = 200
const CLOCK_MS = 5_000

/** The path that was planned: its geometry, or the straight line through its stops. */
function planned(revision: Schemas['RouteRevisionRead']): LatLng[] {
  const points = revision.geometry ?? revision.stops.map((stop) => [stop.latitude, stop.longitude])
  return points.flatMap(([latitude, longitude]) =>
    typeof latitude === 'number' && typeof longitude === 'number'
      ? [[latitude, longitude] satisfies LatLng]
      : [],
  )
}

export function ShipmentMap({
  shipment,
  route,
  vehicle,
}: {
  shipment: Shipment
  route: Schemas['ShipmentRouteRead'] | null
  /** The vehicle carrying it now. */
  vehicle: { id: string; registration: string } | null
}) {
  const { can, settings, format } = useAccess()
  const now = useNow(CLOCK_MS)
  const live = shipment.status === 'in_transit'
  const revision = useRead(
    ['routes', route?.route_id, 'revisions', route?.revision],
    (signal) =>
      call(
        api.GET('/api/v1/routes/{route_id}/revisions/{revision}', {
          signal,
          params: { path: { route_id: route?.route_id ?? '', revision: route?.revision ?? 0 } },
        }),
      ),
    { enabled: route !== null, staleTime: Infinity },
  )
  const track = useRead(
    ['shipments', shipment.id, 'track'],
    (signal) =>
      call(
        api.GET('/api/v1/shipments/{shipment_id}/locations/history', {
          signal,
          params: {
            path: { shipment_id: shipment.id },
            query: { sort: 'desc', page_size: TRACK_POINTS },
          },
        }),
      ),
    {
      enabled: can('history:read') && shipment.status !== 'created',
      ...(live ? { refetchInterval: 60_000 } : {}),
    },
  )
  const position = useRead(
    ['fleet', 'position', vehicle?.id],
    async (signal) => {
      const askedAt = Date.now()
      try {
        const location = await call(
          api.GET('/api/v1/locations/{vehicle_id}', {
            signal,
            params: { path: { vehicle_id: vehicle?.id ?? '' } },
          }),
        )
        return { location, askedAt }
      } catch (error) {
        if (error instanceof ApiError && error.status === 404) return { location: null, askedAt }
        throw error
      }
    },
    {
      enabled: vehicle !== null && live && can('location:read'),
      refetchInterval: config().liveRefreshSeconds * 1000,
      staleTime: 0,
    },
  )

  const places = useMemo<MapPlace[]>(
    () =>
      [shipment.origin, shipment.destination].flatMap(({ latitude, longitude, name }, index) =>
        latitude != null && longitude != null
          ? [
              {
                position: [latitude, longitude] satisfies LatLng,
                label: name ?? (index === 0 ? 'Origin' : 'Destination'),
              },
            ]
          : [],
      ),
    [shipment.origin, shipment.destination],
  )
  const lines = useMemo<MapLine[]>(() => {
    const travelled = (track.data?.items ?? []).map<LatLng>((item) => [
      item.latitude,
      item.longitude,
    ])
    return [
      ...(revision.data ? [{ kind: 'plan' as const, points: planned(revision.data) }] : []),
      ...(travelled.length > 1 ? [{ kind: 'track' as const, points: travelled }] : []),
    ]
  }, [revision.data, track.data])

  const location = live && vehicle ? (position.data?.location ?? null) : null
  const age = location && ageAt(location, position.data?.askedAt ?? 0, now)
  const freshness = freshnessOf(location, age, settings)
  const markers = useMemo<MapMarker[]>(
    () =>
      location && vehicle
        ? [
            {
              id: vehicle.id,
              position: [location.latitude, location.longitude],
              label: vehicle.registration,
              note: `${statusLabel('freshness', freshness)}, ${duration(age)} ago`,
              freshness,
              heading: location.speed_kmh > 5 ? (location.heading ?? null) : null,
            },
          ]
        : [],
    [location, vehicle, freshness, age],
  )
  const failed = position.error ?? revision.error ?? track.error
  return (
    <Panel
      title="On the map"
      flush
      actions={
        live &&
        vehicle &&
        position.data && (
          <span className="status">
            <Status of="freshness" value={freshness} />
            {age !== null && <span className="muted">{duration(age)} ago</span>}
          </span>
        )
      }
    >
      {failed && <ErrorState error={failed} />}
      <MapView
        inline
        label={`Map of shipment ${shipment.reference}`}
        markers={markers}
        lines={lines}
        places={places}
      />
      <ul className="legend legend--padded">
        {lines.some((line) => line.kind === 'plan') && (
          <li>
            <span className="legend__line" style={{ background: 'var(--line-strong)' }} />
            Planned route
          </li>
        )}
        {lines.some((line) => line.kind === 'track') && (
          <li>
            <span className="legend__line" style={{ background: 'var(--accent)' }} />
            Travelled
          </li>
        )}
      </ul>
      {track.data && track.data.total > track.data.items.length && (
        <Notice>
          The line shows the newest {format.number(track.data.items.length)} of{' '}
          {format.number(track.data.total)} reported positions.
        </Notice>
      )}
    </Panel>
  )
}
