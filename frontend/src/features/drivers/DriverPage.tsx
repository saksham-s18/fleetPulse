import { Pencil } from 'lucide-react'
import { useState } from 'react'
import { Link, useParams } from 'react-router'
import { api, call } from '@/api/client'
import { useChange, useCommand, useRead } from '@/api/queries'
import type { Schemas } from '@/api/types'
import { useAccess } from '@/auth/access'
import { Button } from '@/components/Button'
import { ConfirmDialog, Dialog } from '@/components/Dialog'
import { SelectFilter } from '@/components/Filters'
import { changedValues, EntityForm } from '@/components/Form'
import { Facts, Page, Panel, Tabs } from '@/components/Page'
import { Plate } from '@/components/Plate'
import { Empty, Notice, QueryView } from '@/components/States'
import { Status, statusOptions } from '@/components/Status'
import { Pager, Table } from '@/components/Table'
import { ActivityList } from '@/features/shared/ActivityList'
import { AssignmentTable } from '@/features/shared/AssignmentTable'
import { humanize, MISSING } from '@/lib/format'
import { driverChanges, driverFields, driverValues } from './form'

export function DriverPage() {
  const { driverId = '', tab = '' } = useParams()
  const overview = useRead(['drivers', driverId, 'overview'], (signal) =>
    call(
      api.GET('/api/v1/drivers/{driver_id}/overview', {
        signal,
        params: { path: { driver_id: driverId } },
      }),
    ),
  )
  if (!overview.data) {
    return (
      <Page title="Driver" back={{ to: '/drivers', label: 'Drivers' }}>
        <div className="panel">
          <QueryView query={overview}>{() => null}</QueryView>
        </div>
      </Page>
    )
  }
  return <Loaded overview={overview.data} tab={tab} />
}

function Loaded({ overview, tab }: { overview: Schemas['DriverOverview']; tab: string }) {
  const { can, format } = useAccess()
  const { driver, vehicle, active_delivery: delivery } = overview
  const [open, setOpen] = useState<'edit' | 'deactivate' | null>(null)
  const close = () => setOpen(null)
  const params = { path: { driver_id: driver.id } }
  const base = `/drivers/${driver.id}`

  const save = useChange(
    (body: Schemas['DriverUpdate']) =>
      call(api.PATCH('/api/v1/drivers/{driver_id}', { params, body })),
    'Driver saved',
  )
  const setAvailability = useCommand(
    (availability: Schemas['DriverAvailability']) =>
      call(
        api.PATCH('/api/v1/drivers/{driver_id}/availability', { params, body: { availability } }),
      ),
    'Availability changed',
  )
  const activate = useCommand(
    () =>
      call(api.PATCH('/api/v1/drivers/{driver_id}/status', { params, body: { status: 'active' } })),
    'Driver is active again',
  )
  const deactivate = useChange(
    () => call(api.POST('/api/v1/drivers/{driver_id}/deactivate', { params })),
    'Driver deactivated',
  )

  const values = driverValues(driver)
  const write = can('driver:write')
  return (
    <Page
      title={driver.full_name}
      heading={
        <>
          <h1>{driver.full_name}</h1>
          <Status of="driver" value={driver.status} />
        </>
      }
      back={{ to: '/drivers', label: 'Drivers' }}
      actions={
        write && (
          <>
            <Button onClick={() => setOpen('edit')}>
              <Pencil size={16} aria-hidden />
              Edit
            </Button>
            {driver.status === 'inactive' ? (
              <Button
                look="primary"
                disabled={activate.busy}
                onClick={() => activate.run(undefined)}
              >
                Activate
              </Button>
            ) : (
              <Button onClick={() => setOpen('deactivate')}>Deactivate</Button>
            )}
          </>
        )
      }
    >
      <Tabs
        label="Driver"
        tabs={[
          { to: base, label: 'Overview', end: true },
          ...(can('assignment:read')
            ? [
                { to: `${base}/deliveries`, label: 'Deliveries' },
                { to: `${base}/vehicles`, label: 'Vehicles' },
              ]
            : []),
          ...(can('history:read') ? [{ to: `${base}/activity`, label: 'Changes' }] : []),
          ...(can('analytics:read', 'shipment:read')
            ? [{ to: `/analytics/drivers/${driver.id}`, label: 'Figures' }]
            : []),
        ]}
      />
      {tab === '' && (
        <div className="columns">
          <div className="stack">
            {driver.license_status === 'expired' && (
              <Notice tone="critical">
                The driving licence expired on {format.day(driver.license_expires_on)}.
              </Notice>
            )}
            {driver.license_status === 'expiring' && (
              <Notice tone="warning">
                The driving licence is valid until {format.day(driver.license_expires_on)}.
              </Notice>
            )}
            <Panel title="Driver data">
              <Facts
                facts={[
                  ['Phone', driver.phone ?? MISSING],
                  ['E-mail', driver.email ?? MISSING],
                  ['Licence number', driver.license_number],
                  ['Class', driver.license_class ?? MISSING],
                  ['Issued in', driver.license_issuing_country ?? MISSING],
                  ['Valid until', format.day(driver.license_expires_on)],
                  ['Added', format.date(driver.created_at)],
                ]}
              />
            </Panel>
          </div>
          <div className="stack">
            <Panel title="Now">
              <div className="stack">
                {can('driver:availability') && driver.status === 'active' ? (
                  <SelectFilter
                    label="Availability"
                    value={driver.availability ?? ''}
                    options={statusOptions('availability')}
                    all={driver.availability ? null : 'Not set'}
                    onChange={(value) =>
                      setAvailability.run(value as Schemas['DriverAvailability'])
                    }
                  />
                ) : (
                  driver.availability && <Status of="availability" value={driver.availability} />
                )}
                <Facts
                  facts={[
                    [
                      'Usual vehicle',
                      vehicle ? (
                        <Plate
                          key="vehicle"
                          registration={vehicle.registration_number}
                          to={`/vehicles/${vehicle.id}`}
                        />
                      ) : (
                        'None'
                      ),
                    ],
                    [
                      'Current delivery',
                      delivery ? (
                        <Link key="delivery" to={`/shipments/${delivery.shipment_id}`}>
                          Since {format.shortDateTime(delivery.assigned_at)}
                        </Link>
                      ) : (
                        'None'
                      ),
                    ],
                  ]}
                />
              </div>
            </Panel>
          </div>
        </div>
      )}
      {tab === 'deliveries' && <Deliveries driverId={driver.id} />}
      {tab === 'vehicles' && <Vehicles driverId={driver.id} />}
      {tab === 'activity' && <Activity driverId={driver.id} />}

      {open === 'edit' && (
        <Dialog title="Edit driver" onClose={close}>
          <EntityForm
            groups={driverFields}
            initial={values}
            action="Save changes"
            onCancel={close}
            onSubmit={async (after) => {
              const changes = changedValues(values, after)
              if (Object.keys(changes).length > 0) await save.mutateAsync(driverChanges(changes))
              close()
            }}
          />
        </Dialog>
      )}
      {open === 'deactivate' && (
        <ConfirmDialog
          title={`Deactivate ${driver.full_name}?`}
          action="Deactivate driver"
          danger
          onConfirm={() => deactivate.mutateAsync(undefined)}
          onClose={close}
        >
          They can no longer be assigned and are released from their usual vehicle. Their history is
          kept, and you can activate them again.
        </ConfirmDialog>
      )}
    </Page>
  )
}

function Deliveries({ driverId }: { driverId: string }) {
  const [page, setPage] = useState(1)
  const params = { path: { driver_id: driverId }, query: { page, page_size: 20 } }
  const assignments = useRead(
    ['drivers', driverId, 'assignments', page],
    (signal) => call(api.GET('/api/v1/drivers/{driver_id}/assignments', { params, signal })),
    { keep: true },
  )
  return (
    <Panel title="Deliveries" flush>
      <AssignmentTable
        query={assignments}
        onPage={setPage}
        without="driver"
        empty="This driver has not been assigned a shipment yet"
      />
    </Panel>
  )
}

function Vehicles({ driverId }: { driverId: string }) {
  const { format } = useAccess()
  const [page, setPage] = useState(1)
  const params = { path: { driver_id: driverId }, query: { page, page_size: 20 } }
  const history = useRead(
    ['drivers', driverId, 'vehicles', page],
    (signal) => call(api.GET('/api/v1/drivers/{driver_id}/vehicle-history', { params, signal })),
    { keep: true },
  )
  return (
    <Panel title="Usual vehicles" flush>
      <QueryView query={history}>
        {(data) =>
          data.items.length === 0 ? (
            <Empty title="This driver never had a usual vehicle" />
          ) : (
            <>
              <Table
                caption="Usual vehicles"
                rows={data.items}
                rowKey={(pairing) => pairing.id}
                columns={[
                  {
                    header: 'Vehicle',
                    cell: ({ vehicle }) => (
                      <Plate
                        registration={vehicle.registration_number}
                        to={`/vehicles/${vehicle.id}`}
                      />
                    ),
                  },
                  { header: 'From', cell: (pairing) => format.dateTime(pairing.assigned_at) },
                  {
                    header: 'To',
                    cell: (pairing) =>
                      pairing.ended_at ? format.dateTime(pairing.ended_at) : 'Now',
                  },
                  {
                    header: 'Ended because',
                    cell: (pairing) =>
                      pairing.end_reason ? humanize(pairing.end_reason) : MISSING,
                  },
                ]}
              />
              <Pager page={data} onPage={setPage} noun={['vehicle', 'vehicles']} />
            </>
          )
        }
      </QueryView>
    </Panel>
  )
}

function Activity({ driverId }: { driverId: string }) {
  const [page, setPage] = useState(1)
  const params = { path: { driver_id: driverId }, query: { page, page_size: 20 } }
  const activity = useRead(
    ['drivers', driverId, 'activity', page],
    (signal) => call(api.GET('/api/v1/drivers/{driver_id}/activity', { params, signal })),
    { keep: true },
  )
  return (
    <Panel title="Changes" flush>
      <ActivityList query={activity} onPage={setPage} />
    </Panel>
  )
}
