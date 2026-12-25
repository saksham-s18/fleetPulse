import { Pencil } from 'lucide-react'
import { useState } from 'react'
import { Link, useParams } from 'react-router'
import { api, call } from '@/api/client'
import { useChange, useCommand, useRead } from '@/api/queries'
import type { Schemas } from '@/api/types'
import { useAccess } from '@/auth/access'
import { Button, ButtonLink } from '@/components/Button'
import { ConfirmDialog, Dialog } from '@/components/Dialog'
import { changedValues, EntityForm } from '@/components/Form'
import { Facts, Page, Panel, Tabs } from '@/components/Page'
import { Plate } from '@/components/Plate'
import { Notice, QueryView } from '@/components/States'
import { Status } from '@/components/Status'
import { ActivityList } from '@/features/shared/ActivityList'
import { AssignmentTable } from '@/features/shared/AssignmentTable'
import { DriverPicker } from '@/features/shared/pickers'
import { duration, humanize, MISSING } from '@/lib/format'
import { FUELS, vehicleBody, vehicleFields, vehicleValues } from './form'
import { MaintenancePanel } from './MaintenancePanel'
import { TripsPanel } from './TripsPanel'

type Overview = Schemas['VehicleOverview']
type Open = 'edit' | 'driver' | 'release' | 'deactivate' | null

const REFRESH_MS = 30_000

export function VehiclePage() {
  const { vehicleId = '', tab = '' } = useParams()
  const params = { path: { vehicle_id: vehicleId } }
  const overview = useRead(
    ['vehicles', vehicleId, 'overview'],
    (signal) => call(api.GET('/api/v1/vehicles/{vehicle_id}/overview', { params, signal })),
    { refetchInterval: REFRESH_MS },
  )
  const back = { to: '/vehicles', label: 'Vehicles' }
  if (!overview.data) {
    return (
      <Page title="Vehicle" back={back}>
        <div className="panel">
          <QueryView query={overview}>{() => null}</QueryView>
        </div>
      </Page>
    )
  }
  return <Loaded overview={overview.data} tab={tab} failing={overview.isError} />
}

function Loaded({ overview, tab, failing }: { overview: Overview; tab: string; failing: boolean }) {
  const { can } = useAccess()
  const { vehicle, driver } = overview
  const [open, setOpen] = useState<Open>(null)
  const close = () => setOpen(null)
  const path = { vehicle_id: vehicle.id }
  const base = `/vehicles/${vehicle.id}`

  const save = useChange(
    (body: Schemas['VehicleUpdate']) =>
      call(api.PATCH('/api/v1/vehicles/{vehicle_id}', { params: { path }, body })),
    'Vehicle saved',
  )
  const activate = useCommand(
    () =>
      call(
        api.PATCH('/api/v1/vehicles/{vehicle_id}/status', {
          params: { path },
          body: { status: 'active' },
        }),
      ),
    'Vehicle is active again',
  )
  const deactivate = useChange(
    () => call(api.POST('/api/v1/vehicles/{vehicle_id}/deactivate', { params: { path } })),
    'Vehicle deactivated',
  )
  const release = useChange(
    () => call(api.DELETE('/api/v1/vehicles/{vehicle_id}/driver', { params: { path } })),
    'The vehicle has no usual driver now',
  )

  const values = vehicleValues(vehicle)
  const write = can('vehicle:write')
  return (
    <Page
      title={vehicle.registration_number}
      heading={
        <>
          <h1>
            <Plate registration={vehicle.registration_number} large />
          </h1>
          <Status of="vehicle" value={vehicle.status} />
        </>
      }
      note={humanize(vehicle.vehicle_type)}
      back={{ to: '/vehicles', label: 'Vehicles' }}
      actions={
        <>
          {can('location:read') && (
            <ButtonLink to={`/map?vehicle=${vehicle.id}`}>Show on map</ButtonLink>
          )}
          {write && (
            <Button onClick={() => setOpen('edit')}>
              <Pencil size={16} aria-hidden />
              Edit
            </Button>
          )}
          {write && vehicle.status === 'inactive' && (
            <Button look="primary" disabled={activate.busy} onClick={() => activate.run(undefined)}>
              Activate
            </Button>
          )}
          {write && vehicle.status !== 'inactive' && (
            <Button onClick={() => setOpen('deactivate')}>Deactivate</Button>
          )}
        </>
      }
    >
      <Tabs
        label="Vehicle"
        tabs={[
          { to: base, label: 'Overview', end: true },
          ...(can('history:read') ? [{ to: `${base}/trips`, label: 'Trips and stops' }] : []),
          { to: `${base}/maintenance`, label: 'Maintenance' },
          ...(can('assignment:read') ? [{ to: `${base}/deliveries`, label: 'Deliveries' }] : []),
          ...(can('history:read') ? [{ to: `${base}/activity`, label: 'Changes' }] : []),
          ...(can('analytics:read', 'shipment:read')
            ? [{ to: `/analytics/vehicles/${vehicle.id}`, label: 'Figures' }]
            : []),
        ]}
      />
      {failing && <Notice tone="warning">This page is not updating at the moment.</Notice>}
      {tab === '' && (
        <OverviewTab
          overview={overview}
          onDriver={() => setOpen('driver')}
          onRelease={() => setOpen('release')}
        />
      )}
      {tab === 'trips' && <TripsPanel vehicleId={vehicle.id} />}
      {tab === 'maintenance' && <MaintenancePanel vehicle={vehicle} />}
      {tab === 'deliveries' && <Deliveries vehicleId={vehicle.id} />}
      {tab === 'activity' && <Activity vehicleId={vehicle.id} />}

      {open === 'edit' && (
        <Dialog title="Edit vehicle" onClose={close}>
          <EntityForm
            groups={vehicleFields}
            initial={values}
            action="Save changes"
            onCancel={close}
            onSubmit={async (after) => {
              const changes = changedValues(values, after)
              if (Object.keys(changes).length > 0) await save.mutateAsync(vehicleBody(changes))
              close()
            }}
          />
        </Dialog>
      )}
      {open === 'driver' && <AssignDriver vehicle={vehicle} current={driver} onClose={close} />}
      {open === 'release' && (
        <ConfirmDialog
          title="Remove the usual driver?"
          action="Remove driver"
          onConfirm={() => release.mutateAsync(undefined)}
          onClose={close}
        >
          {driver?.full_name} will no longer be the usual driver of {vehicle.registration_number}.
          Deliveries that are under way are not affected.
        </ConfirmDialog>
      )}
      {open === 'deactivate' && (
        <ConfirmDialog
          title={`Deactivate ${vehicle.registration_number}?`}
          action="Deactivate vehicle"
          danger
          onConfirm={() => deactivate.mutateAsync(undefined)}
          onClose={close}
        >
          It can no longer be assigned, and its usual driver is released. Its device goes on
          reporting, so you can still find it. You can activate it again.
        </ConfirmDialog>
      )}
    </Page>
  )
}

function OverviewTab({
  overview,
  onDriver,
  onRelease,
}: {
  overview: Overview
  onDriver: () => void
  onRelease: () => void
}) {
  const { can, format } = useAccess()
  const { vehicle, driver, device, last_position: position, maintenance } = overview
  const assign = can('assignment:write') && vehicle.status !== 'inactive'
  return (
    <div className="columns">
      <div className="stack">
        <Panel title="Position">
          {position ? (
            <div className="stack">
              {position.is_stale && (
                <Notice tone="warning">
                  Out of date: this is where it was {duration(position.age_seconds)} ago.
                </Notice>
              )}
              <Facts
                facts={[
                  ['Last GPS update', format.dateTime(position.recorded_at)],
                  [position.is_stale ? 'Speed then' : 'Speed', format.speed(position.speed_kmh)],
                  [
                    'Coordinates',
                    `${position.latitude.toFixed(5)}, ${position.longitude.toFixed(5)}`,
                  ],
                ]}
              />
            </div>
          ) : (
            <p className="muted">This vehicle has never reported a position.</p>
          )}
        </Panel>
        {overview.active_delivery && can('shipment:read') && (
          <CurrentDelivery delivery={overview.active_delivery} />
        )}
        <Panel title="Vehicle data">
          <Facts
            facts={[
              ['Type', humanize(vehicle.vehicle_type)],
              ['Fuel', vehicle.fuel_type ? FUELS[vehicle.fuel_type] : MISSING],
              [
                'Payload',
                vehicle.capacity_kg == null ? MISSING : `${format.number(vehicle.capacity_kg)} kg`,
              ],
              [
                'Volume',
                vehicle.capacity_volume_m3 == null
                  ? MISSING
                  : `${format.number(vehicle.capacity_volume_m3, 1)} m³`,
              ],
              ['Added', format.date(vehicle.created_at)],
              ['Last changed', format.dateTime(vehicle.updated_at)],
            ]}
          />
        </Panel>
      </div>
      <div className="stack">
        <Panel
          title="Usual driver"
          actions={
            assign && (
              <>
                <Button small onClick={onDriver}>
                  {driver ? 'Change' : 'Choose driver'}
                </Button>
                {driver && (
                  <Button small onClick={onRelease}>
                    Remove
                  </Button>
                )}
              </>
            )
          }
        >
          {driver ? (
            <Facts
              facts={[
                [
                  'Name',
                  <Link key="name" to={`/drivers/${driver.id}`}>
                    {driver.full_name}
                  </Link>,
                ],
                [
                  'Availability',
                  <Status key="availability" of="availability" value={driver.availability} />,
                ],
              ]}
            />
          ) : (
            <p className="muted">Nobody drives this vehicle regularly.</p>
          )}
        </Panel>
        <Panel title="Device">
          {device ? (
            <Facts
              facts={[
                [
                  'Serial number',
                  <Link key="device" to={`/devices/${device.id}`}>
                    {device.serial_number}
                  </Link>,
                ],
                ['Status', <Status key="status" of="device" value={device.status} />],
              ]}
            />
          ) : (
            <p className="muted">No device is registered for this vehicle.</p>
          )}
        </Panel>
        <Panel title="Maintenance">
          <Facts
            facts={[
              ['In progress', maintenance.current?.title ?? 'Nothing'],
              [
                'Next',
                maintenance.next_scheduled
                  ? `${maintenance.next_scheduled.title}, ${
                      maintenance.next_scheduled.scheduled_for
                        ? format.dateTime(maintenance.next_scheduled.scheduled_for)
                        : 'no date'
                    }`
                  : 'Nothing scheduled',
              ],
            ]}
          />
        </Panel>
      </div>
    </div>
  )
}

function CurrentDelivery({ delivery }: { delivery: Schemas['ActiveDelivery'] }) {
  const { format } = useAccess()
  const shipment = useRead(['shipments', delivery.shipment_id], (signal) =>
    call(
      api.GET('/api/v1/shipments/{shipment_id}', {
        signal,
        params: { path: { shipment_id: delivery.shipment_id } },
      }),
    ),
  )
  return (
    <Panel title="Current delivery">
      <QueryView query={shipment} lines={2}>
        {(data) => (
          <Facts
            facts={[
              [
                'Shipment',
                <Link key="link" to={`/shipments/${data.id}`}>
                  {data.reference}
                </Link>,
              ],
              ['Status', <Status key="status" of="shipment" value={data.status} />],
              ['To', data.destination.name],
              ['Assigned', format.dateTime(delivery.assigned_at)],
            ]}
          />
        )}
      </QueryView>
    </Panel>
  )
}

function AssignDriver({
  vehicle,
  current,
  onClose,
}: {
  vehicle: Schemas['VehicleRead']
  current: Overview['driver']
  onClose: () => void
}) {
  const [driver, setDriver] = useState('')
  const pair = useChange(
    (driver_id: string) =>
      call(
        api.PUT('/api/v1/vehicles/{vehicle_id}/driver', {
          params: { path: { vehicle_id: vehicle.id } },
          body: { driver_id },
        }),
      ),
    (pairing) => `${pairing.driver.full_name} usually drives ${vehicle.registration_number}`,
  )
  return (
    <Dialog title={`Usual driver of ${vehicle.registration_number}`} onClose={onClose}>
      <EntityForm
        groups={[]}
        action="Set driver"
        onCancel={onClose}
        onSubmit={async () => {
          if (!driver) return
          await pair.mutateAsync(driver)
          onClose()
        }}
      >
        {current && <p>{current.full_name} is replaced.</p>}
        <DriverPicker value={driver} onChange={setDriver} />
      </EntityForm>
    </Dialog>
  )
}

function Deliveries({ vehicleId }: { vehicleId: string }) {
  const [page, setPage] = useState(1)
  const params = { path: { vehicle_id: vehicleId }, query: { page, page_size: 20 } }
  const assignments = useRead(
    ['vehicles', vehicleId, 'assignments', page],
    (signal) => call(api.GET('/api/v1/vehicles/{vehicle_id}/assignments', { params, signal })),
    { keep: true },
  )
  return (
    <Panel title="Deliveries" flush>
      <AssignmentTable
        query={assignments}
        onPage={setPage}
        without="vehicle"
        empty="This vehicle has not been assigned a shipment yet"
      />
    </Panel>
  )
}

function Activity({ vehicleId }: { vehicleId: string }) {
  const [page, setPage] = useState(1)
  const params = { path: { vehicle_id: vehicleId }, query: { page, page_size: 20 } }
  const activity = useRead(
    ['vehicles', vehicleId, 'activity', page],
    (signal) => call(api.GET('/api/v1/vehicles/{vehicle_id}/activity', { params, signal })),
    { keep: true },
  )
  return (
    <Panel title="Changes" flush>
      <ActivityList query={activity} onPage={setPage} />
    </Panel>
  )
}
