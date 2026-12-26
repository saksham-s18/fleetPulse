import { Pencil } from 'lucide-react'
import { useState } from 'react'
import { Link, useParams } from 'react-router'
import { api, call } from '@/api/client'
import { ApiError } from '@/api/errors'
import { useChange, useRead } from '@/api/queries'
import type { Assignment, Schemas, Shipment } from '@/api/types'
import { useAccess } from '@/auth/access'
import { Button } from '@/components/Button'
import { ConfirmDialog, Dialog } from '@/components/Dialog'
import { EntityForm } from '@/components/Form'
import { Facts, Page, Panel, Tabs } from '@/components/Page'
import { Plate } from '@/components/Plate'
import { Empty, Notice, QueryView } from '@/components/States'
import { Status } from '@/components/Status'
import { Pager, Table } from '@/components/Table'
import { TripLine } from '@/components/TripLine'
import { AlertFeed } from '@/features/alerts/AlertFeed'
import { AssignmentTable } from '@/features/shared/AssignmentTable'
import { duration, humanize, MISSING } from '@/lib/format'
import { AssignDialog, RouteDialog } from './dialogs'
import { eventDetail, eventTitle } from './events'
import { explainEta, lateness } from './explain'
import { shipmentChanges, shipmentFields, shipmentValues } from './form'
import { ShipmentMap } from './ShipmentMap'

type Open = 'edit' | 'assign' | 'release' | 'start' | 'deliver' | 'cancel' | 'route' | 'unroute'
const REFRESH_MS = 30_000

export function ShipmentPage() {
  const { shipmentId = '', tab = '' } = useParams()
  const params = { path: { shipment_id: shipmentId } }
  const shipment = useRead(
    ['shipments', shipmentId],
    (signal) => call(api.GET('/api/v1/shipments/{shipment_id}', { params, signal })),
    { refetchInterval: REFRESH_MS },
  )
  if (!shipment.data) {
    return (
      <Page title="Shipment" back={{ to: '/shipments', label: 'Shipments' }}>
        <div className="panel">
          <QueryView query={shipment}>{() => null}</QueryView>
        </div>
      </Page>
    )
  }
  return <Loaded shipment={shipment.data} tab={tab} />
}

function Loaded({ shipment, tab }: { shipment: Shipment; tab: string }) {
  const { can, settings } = useAccess()
  const [open, setOpen] = useState<Open | null>(null)
  const close = () => setOpen(null)
  const params = { path: { shipment_id: shipment.id } }
  const base = `/shipments/${shipment.id}`
  const { status } = shipment
  const closed = status === 'delivered' || status === 'cancelled'

  const assignment = useRead(
    ['shipments', shipment.id, 'assignment'],
    (signal) =>
      call(
        api.GET('/api/v1/shipments/{shipment_id}/assignments', {
          signal,
          params: { ...params, query: { active: true, page_size: 1 } },
        }),
      ).then((page) => page.items[0] ?? null),
    { enabled: can('assignment:read') },
  )
  const route = useRead(['shipments', shipment.id, 'route'], async (signal) => {
    try {
      return await call(api.GET('/api/v1/shipments/{shipment_id}/route', { params, signal }))
    } catch (error) {
      // The API says 404 for a shipment without a planned route.
      if (error instanceof ApiError && error.status === 404) return null
      throw error
    }
  })

  const save = useChange(
    (body: Schemas['ShipmentUpdate']) =>
      call(api.PATCH('/api/v1/shipments/{shipment_id}', { params, body })),
    'Shipment saved',
  )
  const setStatus = useChange(
    (next: Schemas['ShipmentStatus']) =>
      call(api.PATCH('/api/v1/shipments/{shipment_id}/status', { params, body: { status: next } })),
    (changed) =>
      ({
        created: 'Shipment is open again',
        assigned: 'Shipment assigned',
        in_transit: 'Trip started',
        delivered: 'Marked as delivered',
        cancelled: 'Shipment cancelled',
      })[changed.status],
  )
  const release = useChange(
    (id: string) =>
      call(
        api.POST('/api/v1/assignments/{assignment_id}/end', {
          params: { path: { assignment_id: id } },
        }),
      ),
    'Assignment ended',
  )
  const unroute = useChange(
    () => call(api.DELETE('/api/v1/shipments/{shipment_id}/route', { params })),
    'Planned route removed',
  )

  const write = can('shipment:write')
  const assign = can('assignment:write')
  const values = shipmentValues(shipment, settings.timezone)
  const current = assignment.data ?? null
  return (
    <Page
      title={shipment.reference}
      heading={
        <>
          <h1>{shipment.reference}</h1>
          <Status of="shipment" value={status} />
        </>
      }
      back={{ to: '/shipments', label: 'Shipments' }}
      actions={
        <>
          {write && !closed && (
            <>
              <Button onClick={() => setOpen('edit')}>
                <Pencil size={16} aria-hidden />
                Edit
              </Button>
              <Button onClick={() => setOpen('cancel')}>Cancel shipment</Button>
            </>
          )}
          {assign && status === 'created' && (
            <Button look="primary" onClick={() => setOpen('assign')}>
              Assign
            </Button>
          )}
          {write && status === 'assigned' && (
            <Button look="primary" onClick={() => setOpen('start')}>
              Start trip
            </Button>
          )}
          {write && status === 'in_transit' && (
            <Button look="primary" onClick={() => setOpen('deliver')}>
              Mark as delivered
            </Button>
          )}
        </>
      }
    >
      <Tabs
        label="Shipment"
        tabs={[
          { to: base, label: 'Overview', end: true },
          { to: `${base}/events`, label: 'Events' },
          ...(can('assignment:read') ? [{ to: `${base}/assignments`, label: 'Assignments' }] : []),
          { to: `${base}/routes`, label: 'Routes' },
          ...(can('analytics:read')
            ? [{ to: `/analytics/shipments/${shipment.id}`, label: 'Report' }]
            : []),
        ]}
      />
      {tab === '' && (
        <>
          {closed && current && (
            <Notice
              action={
                assign && (
                  <Button small onClick={() => setOpen('release')}>
                    End assignment
                  </Button>
                )
              }
            >
              {current.vehicle.registration_number} and {current.driver.full_name} are still
              assigned to this shipment. End the assignment so that they can take the next one.
            </Notice>
          )}
          <Progress shipment={shipment} />
          <div className="columns">
            <ShipmentMap
              shipment={shipment}
              route={route.data ?? null}
              vehicle={
                current && {
                  id: current.vehicle.id,
                  registration: current.vehicle.registration_number,
                }
              }
            />
            <div className="stack">
              {can('assignment:read') && (
                <Panel
                  title="Vehicle and driver"
                  actions={
                    current &&
                    assign &&
                    !closed && (
                      <Button small onClick={() => setOpen('release')}>
                        End assignment
                      </Button>
                    )
                  }
                >
                  <QueryView query={assignment} lines={2}>
                    {(data) => <Carrier assignment={data} />}
                  </QueryView>
                </Panel>
              )}
              <Panel
                title="Planned route"
                actions={
                  write &&
                  !closed && (
                    <>
                      <Button small onClick={() => setOpen('route')}>
                        {route.data ? 'Change' : 'Choose route'}
                      </Button>
                      {route.data && (
                        <Button small onClick={() => setOpen('unroute')}>
                          Remove
                        </Button>
                      )}
                    </>
                  )
                }
              >
                <QueryView query={route} lines={2}>
                  {(data) => <PlannedRoute route={data} />}
                </QueryView>
              </Panel>
              <Window shipment={shipment} />
              {can('alert:read') && <ShipmentAlerts shipmentId={shipment.id} />}
            </div>
          </div>
        </>
      )}
      {tab === 'events' && <Events shipmentId={shipment.id} />}
      {tab === 'assignments' && <Assignments shipmentId={shipment.id} />}
      {tab === 'routes' && <RouteHistory shipmentId={shipment.id} />}

      {open === 'edit' && (
        <Dialog title="Edit shipment" onClose={close}>
          <EntityForm
            groups={shipmentFields(settings.timezone)}
            initial={values}
            action="Save changes"
            onCancel={close}
            onSubmit={async (after) => {
              const changes = shipmentChanges(values, after, settings.timezone)
              if (Object.keys(changes).length > 0) await save.mutateAsync(changes)
              close()
            }}
          />
        </Dialog>
      )}
      {open === 'assign' && <AssignDialog shipment={shipment} onClose={close} />}
      {open === 'route' && (
        <RouteDialog shipment={shipment} current={route.data ?? null} onClose={close} />
      )}
      {open === 'start' && (
        <ConfirmDialog
          title={`Start the trip of ${shipment.reference}?`}
          action="Start trip"
          onConfirm={() => setStatus.mutateAsync('in_transit')}
          onClose={close}
        >
          The shipment is on its way from now on, and its arrival time is estimated. This cannot be
          undone.
        </ConfirmDialog>
      )}
      {open === 'deliver' && (
        <ConfirmDialog
          title={`Mark ${shipment.reference} as delivered?`}
          action="Mark as delivered"
          onConfirm={() => setStatus.mutateAsync('delivered')}
          onClose={close}
        >
          The current time is recorded as the time of delivery. This cannot be undone.
        </ConfirmDialog>
      )}
      {open === 'cancel' && (
        <ConfirmDialog
          title={`Cancel ${shipment.reference}?`}
          action="Cancel shipment"
          danger
          onConfirm={() => setStatus.mutateAsync('cancelled')}
          onClose={close}
        >
          A cancelled shipment cannot be opened again. Its history is kept.
        </ConfirmDialog>
      )}
      {open === 'release' && current && (
        <ConfirmDialog
          title="End the assignment?"
          action="End assignment"
          danger={!closed}
          onConfirm={() => release.mutateAsync(current.id)}
          onClose={close}
        >
          {releaseText(status, current)}
        </ConfirmDialog>
      )}
      {open === 'unroute' && (
        <ConfirmDialog
          title="Remove the planned route?"
          action="Remove route"
          danger
          onConfirm={() => unroute.mutateAsync(undefined)}
          onClose={close}
        >
          Arrival is then estimated from the straight line to the destination, and leaving the route
          is no longer noticed.
        </ConfirmDialog>
      )}
    </Page>
  )
}

function releaseText(status: Schemas['ShipmentStatus'], { vehicle, driver }: Assignment): string {
  const free = `${vehicle.registration_number} and ${driver.full_name} are free again.`
  if (status === 'assigned') return `${free} The shipment goes back to “Created”.`
  if (status === 'in_transit')
    return `${free} The shipment stays in transit without a vehicle: it cannot be assigned again, and its position is no longer known.`
  return free
}

function Progress({ shipment }: { shipment: Shipment }) {
  const { format } = useAccess()
  const intelligence = useRead(
    ['shipments', shipment.id, 'intelligence'],
    (signal) =>
      call(
        api.GET('/api/v1/shipments/{shipment_id}/intelligence', {
          signal,
          params: { path: { shipment_id: shipment.id } },
        }),
      ),
    { refetchInterval: REFRESH_MS },
  )
  const moving = shipment.status === 'in_transit'
  return (
    <Panel title="Progress">
      <QueryView query={intelligence}>
        {({ eta, delay, route }) => (
          <div className="stack">
            <TripLine
              origin={shipment.origin.name ?? 'Unnamed origin'}
              destination={shipment.destination.name ?? 'Unnamed destination'}
              progress={shipment.status === 'delivered' ? 1 : moving ? route.progress : null}
            />
            {shipment.status === 'delivered' ? (
              <Facts
                facts={[
                  ['Delivered', format.dateTime(shipment.delivered_at)],
                  ['Against the deadline', lateness(delay.delay_seconds) ?? 'No deadline was set'],
                ]}
              />
            ) : shipment.status === 'cancelled' ? (
              <p>This shipment was cancelled.</p>
            ) : moving ? (
              <>
                <Facts
                  facts={[
                    ['Assessment', <Status key="d" of="delay" value={delay.status} />],
                    ['Expected arrival', eta.eta ? format.dateTime(eta.eta) : 'Not known'],
                    [
                      'Certainty',
                      eta.confidence === 'unknown' ? 'Not known' : humanize(eta.confidence),
                    ],
                    ['Against the deadline', lateness(delay.delay_seconds) ?? MISSING],
                    [
                      'Distance left',
                      route.remaining_m === null
                        ? 'Not known'
                        : format.distanceKm(route.remaining_m / 1000),
                    ],
                    ['Estimated', format.dateTime(eta.computed_at)],
                  ]}
                />
                <ul className="muted">
                  {explainEta(eta, delay).map((text) => (
                    <li key={text}>{text}</li>
                  ))}
                </ul>
              </>
            ) : (
              <p className="muted">
                The arrival time is estimated once the shipment is in transit.
              </p>
            )}
          </div>
        )}
      </QueryView>
    </Panel>
  )
}

function Carrier({ assignment }: { assignment: Assignment | null }) {
  const { format } = useAccess()
  if (!assignment) return <p className="muted">Not assigned.</p>
  return (
    <Facts
      facts={[
        [
          'Vehicle',
          <Plate
            key="v"
            registration={assignment.vehicle.registration_number}
            to={`/vehicles/${assignment.vehicle.id}`}
          />,
        ],
        [
          'Driver',
          <Link key="d" to={`/drivers/${assignment.driver.id}`}>
            {assignment.driver.full_name}
          </Link>,
        ],
        ['Since', format.dateTime(assignment.assigned_at)],
      ]}
    />
  )
}

function PlannedRoute({ route }: { route: Schemas['ShipmentRouteRead'] | null }) {
  const { format } = useAccess()
  if (!route)
    return (
      <p className="muted">None. Arrival is estimated from the straight line to the destination.</p>
    )
  return (
    <Facts
      facts={[
        [
          'Route',
          <Link key="route" to={`/routes/${route.route_id}?version=${route.revision}`}>
            {`${route.route_name}, version ${route.revision}`}
          </Link>,
        ],
        ['Distance', format.distanceKm(route.distance_m / 1000)],
        ['Planned duration', duration(route.duration_s)],
      ]}
    />
  )
}

function Window({ shipment }: { shipment: Shipment }) {
  const { format, settings } = useAccess()
  return (
    <Panel title="Delivery window" note={`Times are in ${settings.timezone}.`}>
      <Facts
        facts={[
          ['Not before', format.dateTime(shipment.earliest_delivery_at)],
          ['Planned for', format.dateTime(shipment.expected_delivery_at)],
          ['At the latest', format.dateTime(shipment.latest_delivery_at)],
          ['Created', format.dateTime(shipment.created_at)],
        ]}
      />
    </Panel>
  )
}

function ShipmentAlerts({ shipmentId }: { shipmentId: string }) {
  const query = { shipment_id: shipmentId, page_size: 10 }
  const alerts = useRead(
    ['alerts', 'shipment', shipmentId],
    (signal) => call(api.GET('/api/v1/alerts', { signal, params: { query } })),
    { refetchInterval: REFRESH_MS },
  )
  return (
    <Panel title="Alerts" flush>
      <QueryView query={alerts} lines={2}>
        {(data) =>
          data.items.length === 0 ? (
            <Empty title="No alerts for this shipment" />
          ) : (
            <AlertFeed alerts={data.items} />
          )
        }
      </QueryView>
    </Panel>
  )
}

function Events({ shipmentId }: { shipmentId: string }) {
  const { format } = useAccess()
  const [page, setPage] = useState(1)
  const events = useRead(
    ['shipments', shipmentId, 'events', page],
    (signal) =>
      call(
        api.GET('/api/v1/shipments/{shipment_id}/intelligence/events', {
          signal,
          params: { path: { shipment_id: shipmentId }, query: { page, page_size: 25 } },
        }),
      ),
    { keep: true },
  )
  return (
    <Panel title="Events" note="What was noticed on the way, newest first." flush>
      <QueryView query={events}>
        {(data) =>
          data.items.length === 0 ? (
            <Empty title="Nothing happened yet">
              Changes of the arrival time, delays and route deviations are listed here once the
              shipment is on its way.
            </Empty>
          ) : (
            <>
              <ol className="steps steps--padded">
                {data.items.map((event) => (
                  <li key={event.id}>
                    <strong>{eventTitle(event.event_type)}</strong>
                    <time className="steps__time" dateTime={event.occurred_at}>
                      {format.dateTime(event.occurred_at)}
                    </time>
                    <p>{eventDetail(event, format)}</p>
                  </li>
                ))}
              </ol>
              <Pager page={data} onPage={setPage} noun={['event', 'events']} />
            </>
          )
        }
      </QueryView>
    </Panel>
  )
}

function Assignments({ shipmentId }: { shipmentId: string }) {
  const [page, setPage] = useState(1)
  const assignments = useRead(
    ['shipments', shipmentId, 'assignments', page],
    (signal) =>
      call(
        api.GET('/api/v1/shipments/{shipment_id}/assignments', {
          signal,
          params: { path: { shipment_id: shipmentId }, query: { page, page_size: 20 } },
        }),
      ),
    { keep: true },
  )
  return (
    <Panel title="Assignments" flush>
      <AssignmentTable
        query={assignments}
        onPage={setPage}
        without="shipment"
        empty="This shipment has not been assigned yet"
      />
    </Panel>
  )
}

function RouteHistory({ shipmentId }: { shipmentId: string }) {
  const { format } = useAccess()
  const [page, setPage] = useState(1)
  const history = useRead(
    ['shipments', shipmentId, 'route-history', page],
    (signal) =>
      call(
        api.GET('/api/v1/shipments/{shipment_id}/route-history', {
          signal,
          params: { path: { shipment_id: shipmentId }, query: { page, page_size: 20 } },
        }),
      ),
    { keep: true },
  )
  return (
    <Panel title="Planned routes" flush>
      <QueryView query={history}>
        {(data) =>
          data.items.length === 0 ? (
            <Empty title="No route was ever planned for this shipment" />
          ) : (
            <>
              <Table
                caption="Planned routes, newest first"
                rows={data.items}
                rowKey={(item) => item.id}
                columns={[
                  {
                    header: 'Route',
                    cell: (item) => (
                      <Link to={`/routes/${item.route_id}?version=${item.revision}`}>
                        {`${item.route_name}, version ${item.revision}`}
                      </Link>
                    ),
                  },
                  {
                    header: 'Distance',
                    numeric: true,
                    cell: (item) => format.distanceKm(item.distance_m / 1000),
                  },
                  { header: 'From', cell: (item) => format.dateTime(item.assigned_at) },
                  {
                    header: 'To',
                    cell: (item) => (item.ended_at ? format.dateTime(item.ended_at) : 'Now'),
                  },
                ]}
              />
              <Pager page={data} onPage={setPage} noun={['route', 'routes']} />
            </>
          )
        }
      </QueryView>
    </Panel>
  )
}
