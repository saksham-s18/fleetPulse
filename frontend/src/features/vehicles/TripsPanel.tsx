import { useState } from 'react'
import { api, call } from '@/api/client'
import { useRead } from '@/api/queries'
import type { Schemas } from '@/api/types'
import { useAccess } from '@/auth/access'
import { Button } from '@/components/Button'
import { Dialog } from '@/components/Dialog'
import { Facts, Panel } from '@/components/Page'
import { Empty, Notice, QueryView } from '@/components/States'
import { Pager, Table } from '@/components/Table'
import { MapView, type MapLine, type MapPlace } from '@/features/map/MapView'
import { ShipmentLink } from '@/features/shared/names'
import { duration, humanize, MISSING } from '@/lib/format'

type Trip = Schemas['TripRead']
const HISTORY_POINTS = 200

function lasted(start: string, end: string | null): string {
  return end ? duration((Date.parse(end) - Date.parse(start)) / 1000) : 'Under way'
}

export function TripsPanel({ vehicleId }: { vehicleId: string }) {
  const { format } = useAccess()
  const [page, setPage] = useState(1)
  const [stopsPage, setStopsPage] = useState(1)
  const [trip, setTrip] = useState<Trip | null>(null)
  const path = { vehicle_id: vehicleId }
  const trips = useRead(
    ['vehicles', vehicleId, 'trips', page],
    (signal) =>
      call(
        api.GET('/api/v1/vehicles/{vehicle_id}/trips', {
          signal,
          params: { path, query: { page, page_size: 10 } },
        }),
      ),
    { keep: true },
  )
  const stops = useRead(
    ['vehicles', vehicleId, 'stops', stopsPage],
    (signal) =>
      call(
        api.GET('/api/v1/vehicles/{vehicle_id}/stops', {
          signal,
          params: { path, query: { page: stopsPage, page_size: 10 } },
        }),
      ),
    { keep: true },
  )
  return (
    <>
      <Panel title="Trips" flush>
        <QueryView query={trips}>
          {(data) =>
            data.items.length === 0 ? (
              <Empty title="No trips yet">
                A trip starts when the vehicle begins to move and ends after a long stop.
              </Empty>
            ) : (
              <>
                <Table
                  caption="Trips"
                  rows={data.items}
                  rowKey={(item) => item.id}
                  columns={[
                    { header: 'Started', cell: (item) => format.dateTime(item.started_at) },
                    { header: 'Duration', cell: (item) => lasted(item.started_at, item.ended_at) },
                    {
                      header: 'Distance',
                      numeric: true,
                      cell: (item) => format.distanceKm(item.distance_m / 1000),
                    },
                    {
                      header: 'Ended because',
                      cell: (item) => (item.end_reason ? humanize(item.end_reason) : MISSING),
                    },
                    {
                      header: 'Shipment',
                      cell: (item) =>
                        item.shipment_id ? <ShipmentLink id={item.shipment_id} /> : 'None',
                    },
                    {
                      header: '',
                      cell: (item) => (
                        <Button small onClick={() => setTrip(item)}>
                          Show trip
                        </Button>
                      ),
                    },
                  ]}
                />
                <Pager page={data} onPage={setPage} noun={['trip', 'trips']} />
              </>
            )
          }
        </QueryView>
      </Panel>
      <Panel title="Stops" flush>
        <QueryView query={stops}>
          {(data) =>
            data.items.length === 0 ? (
              <Empty title="No stops yet" />
            ) : (
              <>
                <Table
                  caption="Stops"
                  rows={data.items}
                  rowKey={(item) => item.id}
                  columns={[
                    { header: 'From', cell: (item) => format.dateTime(item.started_at) },
                    {
                      header: 'Duration',
                      cell: (item) =>
                        item.gap_inferred
                          ? 'Not known, no signal'
                          : lasted(item.started_at, item.ended_at).replace(
                              'Under way',
                              'Still there',
                            ),
                    },
                    { header: 'Long stop', cell: (item) => (item.prolonged ? 'Yes' : 'No') },
                    {
                      header: 'Place',
                      cell: (item) => `${item.latitude.toFixed(5)}, ${item.longitude.toFixed(5)}`,
                    },
                  ]}
                />
                <Pager page={data} onPage={setStopsPage} noun={['stop', 'stops']} />
              </>
            )
          }
        </QueryView>
      </Panel>
      {trip && <TripDialog trip={trip} onClose={() => setTrip(null)} />}
    </>
  )
}

function TripDialog({ trip, onClose }: { trip: Trip; onClose: () => void }) {
  const { format } = useAccess()
  const detail = useRead(['trips', trip.id], (signal) =>
    call(api.GET('/api/v1/trips/{trip_id}', { signal, params: { path: { trip_id: trip.id } } })),
  )
  const track = useRead(['trips', trip.id, 'track'], (signal) =>
    call(
      api.GET('/api/v1/vehicles/{vehicle_id}/locations/history', {
        signal,
        params: {
          path: { vehicle_id: trip.vehicle_id },
          query: {
            from: trip.started_at,
            ...(trip.ended_at ? { to: trip.ended_at } : {}),
            sort: 'asc',
            page_size: HISTORY_POINTS,
          },
        },
      }),
    ),
  )
  return (
    <Dialog title={`Trip of ${format.dateTime(trip.started_at)}`} onClose={onClose}>
      <Facts
        facts={[
          ['Duration', lasted(trip.started_at, trip.ended_at)],
          ['Distance', format.distanceKm(trip.distance_m / 1000)],
          ['Stops', detail.data ? format.number(detail.data.stops.length) : MISSING],
        ]}
      />
      <QueryView query={track} lines={6}>
        {(positions) => {
          const points = positions.items.map<[number, number]>((item) => [
            item.latitude,
            item.longitude,
          ])
          const lines: MapLine[] = points.length > 1 ? [{ kind: 'track', points }] : []
          const places: MapPlace[] = [
            { position: [trip.start_latitude, trip.start_longitude], label: 'Start' },
            ...(trip.end_latitude != null && trip.end_longitude != null
              ? [
                  {
                    position: [trip.end_latitude, trip.end_longitude] as [number, number],
                    label: 'End',
                  },
                ]
              : []),
          ]
          return (
            <div className="stack">
              {positions.pages > 1 && (
                <Notice>
                  The line shows the first {format.number(HISTORY_POINTS)} of{' '}
                  {format.number(positions.total)} recorded positions.
                </Notice>
              )}
              <MapView label="Map of the trip" inline lines={lines} places={places} />
            </div>
          )
        }}
      </QueryView>
    </Dialog>
  )
}
