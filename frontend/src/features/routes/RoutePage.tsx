import { Pencil } from 'lucide-react'
import { useMemo, useState } from 'react'
import { Link, useNavigate, useParams } from 'react-router'
import { api, call } from '@/api/client'
import { useChange, useCommand, useRead } from '@/api/queries'
import type { Schemas } from '@/api/types'
import { useAccess } from '@/auth/access'
import { Button, ButtonLink } from '@/components/Button'
import { ConfirmDialog, Dialog } from '@/components/Dialog'
import { SelectFilter } from '@/components/Filters'
import { EntityForm } from '@/components/Form'
import { Facts, Page, Panel } from '@/components/Page'
import { Plate } from '@/components/Plate'
import { Empty, ErrorState, Notice, QueryView } from '@/components/States'
import { Status } from '@/components/Status'
import { Pager, Table } from '@/components/Table'
import { LineLegend } from '@/features/map/LineLegend'
import { MapView, type LatLng, type MapLine, type MapPlace } from '@/features/map/MapView'
import { ShipmentPicker } from '@/features/shared/pickers'
import { duration, MISSING } from '@/lib/format'
import { useFilters } from '@/lib/hooks'
import { plannedPath, stopsOf, useRoute, type Revision, type Route } from './path'

type Use = Schemas['RouteUse']
type Open = 'rename' | 'use' | 'delete' | null

const BACK = { to: '/routes', label: 'Routes' }
const TRACK_POINTS = 200

export function RoutePage() {
  const { routeId = '' } = useParams()
  const route = useRoute(routeId)
  if (!route.data) {
    return (
      <Page title="Route" back={BACK}>
        <div className="panel">
          <QueryView query={route}>{() => null}</QueryView>
        </div>
      </Page>
    )
  }
  return <Loaded route={route.data} />
}

function Loaded({ route }: { route: Route }) {
  const { can, format } = useAccess()
  const navigate = useNavigate()
  const { values, update } = useFilters(['version'])
  const [open, setOpen] = useState<Open>(null)
  const [compared, setCompared] = useState<Use | null>(null)
  const close = () => setOpen(null)
  const path = { route_id: route.id }

  const version = Math.trunc(Number(values.version)) || route.current_revision
  const revision = useRead(
    ['routes', route.id, 'revisions', version],
    (signal) =>
      call(
        api.GET('/api/v1/routes/{route_id}/revisions/{revision}', {
          signal,
          params: { path: { ...path, revision: version } },
        }),
      ),
    // A version never changes; the newest came with the route.
    {
      staleTime: Infinity,
      ...(route.current && version === route.current_revision
        ? { initialData: route.current }
        : {}),
    },
  )

  const save = useChange(
    (body: Schemas['RouteUpdate']) =>
      call(api.PATCH('/api/v1/routes/{route_id}', { params: { path }, body })),
    'Route saved',
  )
  const toggle = useCommand(
    (is_active: boolean) =>
      call(api.PATCH('/api/v1/routes/{route_id}', { params: { path }, body: { is_active } })),
    ({ is_active }) => (is_active ? 'The route can be used again' : 'The route is paused'),
  )
  const remove = useChange(async () => {
    await call(api.DELETE('/api/v1/routes/{route_id}', { params: { path } }))
    await navigate('/routes')
  }, 'Route deleted')

  const write = can('route:write')
  return (
    <Page
      title={route.name}
      heading={
        <>
          <h1>{route.name}</h1>
          <Status of="inUse" value={route.is_active ? 'active' : 'paused'} />
        </>
      }
      note={route.description}
      back={BACK}
      actions={
        <>
          {write && (
            <>
              <ButtonLink to={`/routes/${route.id}/edit`}>
                <Pencil size={16} aria-hidden />
                Edit stops
              </ButtonLink>
              <Button onClick={() => setOpen('rename')}>Rename</Button>
              <Button disabled={toggle.busy} onClick={() => toggle.run(!route.is_active)}>
                {route.is_active ? 'Pause' : 'Resume'}
              </Button>
              <Button onClick={() => setOpen('delete')}>Delete</Button>
            </>
          )}
          {can('shipment:write', 'shipment:read') && route.is_active && (
            <Button look="primary" onClick={() => setOpen('use')}>
              Use for a shipment
            </Button>
          )}
        </>
      }
    >
      <div className="columns">
        <div className="stack">
          <RouteMap route={route} revision={revision.data} compared={compared} />
          {revision.isError && <ErrorState error={revision.error} />}
          {can('shipment:read', 'vehicle:read') && (
            <Shipments
              route={route}
              compared={compared?.id ?? null}
              onCompare={(use) => {
                setCompared(use)
                // Compared with the plan the shipment was given, not with a later one.
                if (use) update({ version: String(use.revision) })
              }}
            />
          )}
        </div>
        <Panel
          title="Plan"
          actions={
            route.current_revision > 1 && (
              <SelectFilter
                label="Version"
                value={String(version)}
                all={null}
                options={Array.from({ length: route.current_revision }, (_, index) => {
                  const number = route.current_revision - index
                  return {
                    value: String(number),
                    label: index === 0 ? `${number} (newest)` : String(number),
                  }
                })}
                onChange={(value) => update({ version: value })}
              />
            )
          }
        >
          <QueryView query={revision}>
            {(data) => (
              <>
                <Facts
                  facts={[
                    ['Distance', format.distanceKm(data.distance_m / 1000)],
                    ['Planned duration', duration(data.duration_s)],
                    [
                      'Path',
                      data.geometry
                        ? 'Imported, used as it was given'
                        : 'Straight lines between the stops, not roads',
                    ],
                    ['Version from', format.dateTime(data.created_at)],
                  ]}
                />
                <ol className="points points--read" aria-label="Stops">
                  {stopsOf(data).map(({ name, position }, index) => (
                    <li key={index}>
                      <span className="points__number" aria-hidden>
                        {index + 1}
                      </span>
                      <span>
                        {name && <strong>{name} </strong>}
                        <span className="muted">
                          {position.map((value) => value.toFixed(5)).join(', ')}
                        </span>
                      </span>
                    </li>
                  ))}
                </ol>
              </>
            )}
          </QueryView>
        </Panel>
      </div>
      {open === 'rename' && (
        <Dialog title={`Rename ${route.name}`} onClose={close}>
          <EntityForm
            groups={[
              {
                fields: [
                  { name: 'name', label: 'Name', required: true, maxLength: 120, wide: true },
                  { name: 'description', label: 'Description', maxLength: 500, wide: true },
                ],
              },
            ]}
            initial={{ name: route.name, description: route.description ?? '' }}
            action="Save"
            onCancel={close}
            onSubmit={async ({ name, description }) => {
              await save.mutateAsync({ name, description: description || null })
              close()
            }}
          />
        </Dialog>
      )}
      {open === 'use' && <UseDialog route={route} onClose={close} />}
      {open === 'delete' && (
        <ConfirmDialog
          title={`Delete ${route.name}?`}
          action="Delete route"
          danger
          onConfirm={() => remove.mutateAsync(undefined)}
          onClose={close}
        >
          Only a route that no shipment has ever used can be deleted. Pause the others: they can no
          longer be chosen, and their history stays.
        </ConfirmDialog>
      )}
    </Page>
  )
}

function RouteMap({
  route,
  revision,
  compared,
}: {
  route: Route
  revision: Revision | undefined
  compared: Use | null
}) {
  const { format } = useAccess()
  const shipmentId = compared?.shipment.id ?? ''
  const track = useRead(
    ['shipments', shipmentId, 'track'],
    (signal) =>
      call(
        api.GET('/api/v1/shipments/{shipment_id}/locations/history', {
          signal,
          params: {
            path: { shipment_id: shipmentId },
            query: { sort: 'desc', page_size: TRACK_POINTS },
          },
        }),
      ),
    { enabled: compared !== null },
  )
  const travelled = compared ? track.data : undefined
  const lines = useMemo<MapLine[]>(() => {
    const points = (travelled?.items ?? []).map<LatLng>((item) => [item.latitude, item.longitude])
    return [
      ...(revision ? [{ kind: 'plan' as const, points: plannedPath(revision) }] : []),
      ...(points.length > 1 ? [{ kind: 'track' as const, points }] : []),
    ]
  }, [revision, travelled])
  const places = useMemo<MapPlace[]>(
    () =>
      revision
        ? // The names are in the list beside it; here they would cover the lines.
          stopsOf(revision).map(({ position }, index) => ({ position, label: String(index + 1) }))
        : [],
    [revision],
  )
  return (
    <Panel title="On the map" flush>
      <MapView
        // Drawn anew when a journey joins the plan, so that both are in view.
        key={`${revision?.id} ${lines.length > 1 ? shipmentId : ''}`}
        inline
        label={`Map of ${route.name}`}
        lines={lines}
        places={places}
      />
      <LineLegend lines={lines} travelledBy={compared?.shipment.reference} />
      {compared && track.isError && <ErrorState error={track.error} />}
      {compared && travelled && travelled.items.length < 2 && (
        <Notice>{compared.shipment.reference} has not reported a journey yet.</Notice>
      )}
      {travelled && travelled.total > travelled.items.length && (
        <Notice>
          The line shows the newest {format.number(travelled.items.length)} of{' '}
          {format.number(travelled.total)} reported positions.
        </Notice>
      )}
    </Panel>
  )
}

function Shipments({
  route,
  compared,
  onCompare,
}: {
  route: Route
  compared: string | null
  onCompare: (use: Use | null) => void
}) {
  const { can, format } = useAccess()
  const [page, setPage] = useState(1)
  const [active, setActive] = useState('')
  const query = {
    page,
    page_size: 20,
    ...(active === '' ? {} : { active: active === 'true' }),
  }
  const uses = useRead(
    ['routes', route.id, 'shipments', query],
    (signal) =>
      call(
        api.GET('/api/v1/routes/{route_id}/shipments', {
          signal,
          params: { path: { route_id: route.id }, query },
        }),
      ),
    { keep: true },
  )
  return (
    <Panel
      title="Shipments"
      flush
      actions={
        <SelectFilter
          label="Show"
          value={active}
          options={[
            { value: 'true', label: 'Using it now' },
            { value: 'false', label: 'Used it before' },
          ]}
          onChange={(value) => {
            setActive(value)
            setPage(1)
          }}
        />
      }
    >
      <QueryView query={uses}>
        {(data) =>
          data.items.length === 0 ? (
            <Empty title={active ? 'No shipment to show' : 'No shipment has used this route yet'} />
          ) : (
            <>
              <Table
                caption="Shipments on this route, newest first"
                rows={data.items}
                rowKey={(use) => use.id}
                columns={[
                  {
                    header: 'Shipment',
                    cell: ({ shipment }) => (
                      <Link to={`/shipments/${shipment.id}`}>{shipment.reference}</Link>
                    ),
                  },
                  {
                    header: 'Status',
                    cell: ({ shipment }) => <Status of="shipment" value={shipment.status} />,
                  },
                  {
                    header: 'Vehicle',
                    cell: ({ vehicle }) =>
                      vehicle ? (
                        <Plate
                          registration={vehicle.registration_number}
                          to={`/vehicles/${vehicle.id}`}
                        />
                      ) : (
                        MISSING
                      ),
                  },
                  { header: 'Version', numeric: true, cell: ({ revision }) => revision },
                  {
                    header: 'Used',
                    cell: (use) =>
                      `${format.shortDateTime(use.assigned_at)} – ${use.ended_at ? format.shortDateTime(use.ended_at) : 'now'}`,
                  },
                  ...(can('history:read')
                    ? [
                        {
                          header: '',
                          cell: (use: Use) => (
                            <Button
                              small
                              aria-pressed={compared === use.id}
                              onClick={() => onCompare(compared === use.id ? null : use)}
                            >
                              {compared === use.id ? 'Hide' : 'Compare'}
                              <span className="visually-hidden">
                                {' '}
                                the journey of {use.shipment.reference}
                              </span>
                            </Button>
                          ),
                        },
                      ]
                    : []),
                ]}
              />
              <Pager page={data} onPage={setPage} noun={['shipment', 'shipments']} />
            </>
          )
        }
      </QueryView>
    </Panel>
  )
}

function UseDialog({ route, onClose }: { route: Route; onClose: () => void }) {
  const [shipment, setShipment] = useState('')
  const assign = useChange(
    () =>
      call(
        api.PUT('/api/v1/shipments/{shipment_id}/route', {
          params: { path: { shipment_id: shipment } },
          body: { route_id: route.id },
        }),
      ),
    'The shipment follows this route now',
  )
  return (
    <Dialog title={`Use ${route.name} for a shipment`} onClose={onClose}>
      <EntityForm
        groups={[]}
        action="Use this route"
        onCancel={onClose}
        onSubmit={async () => {
          await assign.mutateAsync(undefined)
          onClose()
        }}
      >
        <ShipmentPicker value={shipment} onChange={setShipment} />
        <p className="muted">
          It replaces the route the shipment has now. The vehicle that carries the shipment is then
          measured against version {route.current_revision}.
        </p>
      </EntityForm>
    </Dialog>
  )
}
