import { ChevronLeft } from 'lucide-react'
import { useCallback, useMemo } from 'react'
import { api, call } from '@/api/client'
import { useRead } from '@/api/queries'
import { useAccess } from '@/auth/access'
import { Button, ButtonLink } from '@/components/Button'
import { SearchFilter, SelectFilter } from '@/components/Filters'
import { Facts, useTitle } from '@/components/Page'
import { Plate } from '@/components/Plate'
import { Empty, ErrorState, Loading, Notice, OutdatedNotice, QueryView } from '@/components/States'
import { Status, StatusIcon, statusLabel, statusOptions } from '@/components/Status'
import { TripLine } from '@/components/TripLine'
import { config } from '@/config'
import { duration, humanize } from '@/lib/format'
import { useFilters } from '@/lib/hooks'
import { useAreas } from '@/features/geofences/areas'
import { MapView, type MapMarker } from './MapView'
import { matchFilters } from './positions'
import { markerOf, useFleet, type LiveEntry } from './useFleet'

const COUNTED = ['live', 'stale', 'offline', 'none'] as const

export function LiveMapPage() {
  useTitle('Live map')
  const { directory, positions, entries } = useFleet()
  const { can } = useAccess()
  const { values, update, active } = useFilters([
    'q',
    'freshness',
    'delivery',
    'vehicle',
    'geofences',
  ])
  const { q, freshness, delivery, vehicle: selectedId, geofences } = values

  const shown = useMemo(
    () =>
      entries.filter((entry) =>
        matchFilters(entry, entry.freshness, { search: q, freshness, delivery }),
      ),
    [entries, q, freshness, delivery],
  )
  const selected = entries.find((entry) => entry.id === selectedId) ?? null
  const markers = useMemo<MapMarker[]>(
    () =>
      // The selected vehicle stays on the map even when a filter hides it from the list.
      (selected && !shown.includes(selected) ? [...shown, selected] : shown).flatMap(
        (entry) => markerOf(entry) ?? [],
      ),
    [shown, selected],
  )
  const select = useCallback((id: string) => update({ vehicle: id }), [update])
  const areas = useAreas(can('geofence:read') && geofences !== 'hidden')

  const failure = positions.data ? (directory.data ? null : directory.error) : positions.error
  const loading = !directory.data || !positions.data
  return (
    <div className="live">
      <section className="live__side" aria-label="Vehicles">
        <h1>Live map</h1>
        {failure ? (
          <ErrorState
            error={failure}
            onRetry={() => {
              void positions.refetch()
              void directory.refetch()
            }}
          />
        ) : loading ? (
          <Loading lines={8} label="Loading vehicles" />
        ) : selected ? (
          <VehiclePanel entry={selected} onClose={() => update({ vehicle: '' })} />
        ) : (
          <>
            <ul className="live__counts" aria-label="Vehicles by signal">
              {COUNTED.map((kind) => (
                <li key={kind} className="status">
                  <StatusIcon of="freshness" value={kind} />
                  {entries.filter((entry) => entry.freshness === kind).length}{' '}
                  {statusLabel('freshness', kind).toLowerCase()}
                </li>
              ))}
            </ul>
            <div className="filters">
              <SearchFilter
                label="Registration"
                value={q}
                maxLength={32}
                onChange={(value) => update({ q: value })}
              />
              <SelectFilter
                label="Signal"
                value={freshness}
                options={statusOptions('freshness')}
                onChange={(value) => update({ freshness: value })}
              />
              <SelectFilter
                label="Delivery"
                value={delivery}
                options={[
                  { value: 'yes', label: 'On a delivery' },
                  { value: 'no', label: 'Not on a delivery' },
                ]}
                onChange={(value) => update({ delivery: value })}
              />
              {can('geofence:read') && (
                <label className="check">
                  <input
                    type="checkbox"
                    checked={geofences !== 'hidden'}
                    onChange={(event) =>
                      update({ geofences: event.target.checked ? '' : 'hidden' })
                    }
                  />
                  <span>Show geofences</span>
                </label>
              )}
            </div>
            {shown.length === 0 ? (
              <Empty
                title={active ? 'No vehicle matches' : 'No vehicles yet'}
                action={
                  active ? (
                    <Button onClick={() => update({ q: '', freshness: '', delivery: '' })}>
                      Clear filters
                    </Button>
                  ) : (
                    <ButtonLink to="/vehicles">Go to vehicles</ButtonLink>
                  )
                }
              />
            ) : (
              <ul className="live__list" aria-label={`${shown.length} vehicles`}>
                {shown.map((entry) => (
                  <li key={entry.id}>
                    <VehicleButton entry={entry} onSelect={select} />
                  </li>
                ))}
              </ul>
            )}
          </>
        )}
      </section>
      <div className="live__map">
        <div className="live__notice">
          {positions.isError && positions.data && (
            <OutdatedNotice
              since={positions.data.askedAt}
              onRetry={() => void positions.refetch()}
            />
          )}
          {(positions.data?.complete === false || directory.data?.complete === false) && (
            <Notice tone="warning">
              Your fleet is larger than this map can show. Some vehicles are missing here; find them
              under Vehicles.
            </Notice>
          )}
        </div>
        <MapView
          label="Map of vehicle positions"
          areas={areas}
          markers={markers}
          selected={selected?.id ?? null}
          onSelect={select}
        />
      </div>
    </div>
  )
}

function VehicleButton({ entry, onSelect }: { entry: LiveEntry; onSelect: (id: string) => void }) {
  const { format } = useAccess()
  const { location } = entry
  return (
    <button type="button" className="live__item" onClick={() => onSelect(entry.id)}>
      <span>
        <Plate registration={entry.registration} />
      </span>
      <Status of="freshness" value={entry.freshness} />
      <small>
        {entry.vehicle?.status === 'inactive' && 'Deactivated. '}
        {location
          ? entry.freshness === 'live'
            ? format.speed(location.speed_kmh)
            : `Last seen at ${format.speed(location.speed_kmh)}`
          : 'Has not reported yet'}
      </small>
      <small>{location && `${duration(entry.age)} ago`}</small>
    </button>
  )
}

function VehiclePanel({ entry, onClose }: { entry: LiveEntry; onClose: () => void }) {
  const { format, can } = useAccess()
  const params = { path: { vehicle_id: entry.id } }
  const refresh = { refetchInterval: config().liveRefreshSeconds * 1000 }
  const overview = useRead(
    ['vehicles', entry.id, 'overview'],
    (signal) => call(api.GET('/api/v1/vehicles/{vehicle_id}/overview', { params, signal })),
    refresh,
  )
  const movement = useRead(
    ['vehicles', entry.id, 'intelligence'],
    (signal) => call(api.GET('/api/v1/vehicles/{vehicle_id}/intelligence', { params, signal })),
    refresh,
  )
  const { location, freshness } = entry
  return (
    <div className="live__detail">
      <div>
        <Button look="quiet" small onClick={onClose}>
          <ChevronLeft size={16} aria-hidden />
          All vehicles
        </Button>
      </div>
      <div className="page-head__title">
        <h2 aria-label={`Vehicle ${entry.registration}`}>
          <Plate registration={entry.registration} large />
        </h2>
        <Status of="freshness" value={freshness} />
      </div>
      {freshness === 'stale' && (
        <Notice tone="warning">
          This is where it was {duration(entry.age)} ago. It may be somewhere else now.
        </Notice>
      )}
      {freshness === 'offline' && (
        <Notice tone="critical">
          Nothing has been heard for {duration(entry.age)}. The map shows its last known position.
        </Notice>
      )}
      {freshness === 'none' && (
        <Notice>This vehicle has never reported a position, so it is not on the map.</Notice>
      )}
      <Facts
        facts={[
          ['Last GPS update', location ? format.dateTime(location.recorded_at) : 'Never'],
          [
            freshness === 'live' ? 'Speed' : 'Speed then',
            location ? format.speed(location.speed_kmh) : null,
          ],
          [
            'Position',
            location && `${location.latitude.toFixed(5)}, ${location.longitude.toFixed(5)}`,
          ],
          [
            'Movement',
            movement.data &&
              (movement.data.state === 'unknown'
                ? 'Not assessed'
                : `${humanize(movement.data.state)} since ${format.shortDateTime(movement.data.state_since)}`),
          ],
        ]}
      />
      <QueryView query={overview} lines={3}>
        {({ vehicle, driver, device, active_delivery: activeDelivery }) => (
          <div className="stack">
            <Facts
              facts={[
                ['Type', humanize(vehicle.vehicle_type)],
                ['Status', <Status key="status" of="vehicle" value={vehicle.status} />],
                ['Usual driver', driver?.full_name ?? 'None'],
                ['Device', device ? (device.label ?? device.serial_number) : 'None registered'],
              ]}
            />
            {activeDelivery && can('shipment:read') && (
              <DeliverySummary shipmentId={activeDelivery.shipment_id} />
            )}
          </div>
        )}
      </QueryView>
      <ButtonLink to={`/vehicles/${entry.id}`}>Open vehicle</ButtonLink>
    </div>
  )
}

function DeliverySummary({ shipmentId }: { shipmentId: string }) {
  const { format } = useAccess()
  const params = { path: { shipment_id: shipmentId } }
  const shipment = useRead(['shipments', shipmentId], (signal) =>
    call(api.GET('/api/v1/shipments/{shipment_id}', { params, signal })),
  )
  const progress = useRead(
    ['shipments', shipmentId, 'intelligence'],
    (signal) => call(api.GET('/api/v1/shipments/{shipment_id}/intelligence', { params, signal })),
    { refetchInterval: config().liveRefreshSeconds * 1000 },
  )
  return (
    <QueryView query={shipment} lines={3}>
      {(data) => (
        <section className="stack" aria-label="Current delivery">
          <h3>Delivering {data.reference}</h3>
          <TripLine
            origin={data.origin.name ?? 'Origin'}
            destination={data.destination.name ?? 'Destination'}
            progress={progress.data?.route.progress ?? null}
          />
          <Facts
            facts={[
              ['Expected arrival', format.dateTime(progress.data?.eta.eta)],
              [
                'Against deadline',
                progress.data && (
                  <Status key="delay" of="delay" value={progress.data.delay.status} />
                ),
              ],
            ]}
          />
          <ButtonLink to={`/shipments/${shipmentId}`}>Open shipment</ButtonLink>
        </section>
      )}
    </QueryView>
  )
}
