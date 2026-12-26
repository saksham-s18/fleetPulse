import { Pencil } from 'lucide-react'
import { useMemo, useState } from 'react'
import { useNavigate, useParams } from 'react-router'
import { api, call } from '@/api/client'
import { useChange, useCommand, useRead } from '@/api/queries'
import type { Schemas } from '@/api/types'
import { useAccess } from '@/auth/access'
import { Button, ButtonLink } from '@/components/Button'
import { ConfirmDialog } from '@/components/Dialog'
import { SelectFilter } from '@/components/Filters'
import { Facts, Page, Panel } from '@/components/Page'
import { Empty, QueryView } from '@/components/States'
import { Status } from '@/components/Status'
import { Pager, Table } from '@/components/Table'
import { AlertDialog } from '@/features/alerts/AlertDialog'
import { MapView } from '@/features/map/MapView'
import { VehicleLink } from '@/features/shared/names'
import { duration } from '@/lib/format'
import { given } from '@/lib/hooks'
import { areaOf, describeNotices, describeShape, type Geofence } from './areas'

const REFRESH_MS = 30_000
const BACK = { to: '/geofences', label: 'Geofences' }

export function useGeofence(id: string) {
  return useRead(['geofences', id], (signal) =>
    call(
      api.GET('/api/v1/geofences/{geofence_id}', {
        signal,
        params: { path: { geofence_id: id } },
      }),
    ),
  )
}

export function GeofencePage() {
  const { geofenceId = '' } = useParams()
  const geofence = useGeofence(geofenceId)
  if (!geofence.data) {
    return (
      <Page title="Geofence" back={BACK}>
        <div className="panel">
          <QueryView query={geofence}>{() => null}</QueryView>
        </div>
      </Page>
    )
  }
  return <Loaded geofence={geofence.data} />
}

function Loaded({ geofence }: { geofence: Geofence }) {
  const { can, format } = useAccess()
  const navigate = useNavigate()
  const [deleting, setDeleting] = useState(false)
  const params = { path: { geofence_id: geofence.id } }
  const areas = useMemo(() => [areaOf(geofence)], [geofence])

  const toggle = useCommand(
    (on: boolean) =>
      call(
        on
          ? api.POST('/api/v1/geofences/{geofence_id}/activate', { params })
          : api.POST('/api/v1/geofences/{geofence_id}/deactivate', { params }),
      ),
    ({ is_active }) => (is_active ? 'The geofence is active again' : 'The geofence is paused'),
  )
  const remove = useChange(async () => {
    await call(api.DELETE('/api/v1/geofences/{geofence_id}', { params }))
    // Before everything on screen is read again: this page is about to have no data.
    await navigate('/geofences')
  }, 'Geofence deleted')

  return (
    <Page
      title={geofence.name}
      heading={
        <>
          <h1>{geofence.name}</h1>
          <Status of="inUse" value={geofence.is_active ? 'active' : 'paused'} />
        </>
      }
      note={geofence.description}
      back={BACK}
      actions={
        can('geofence:write') && (
          <>
            <ButtonLink to={`/geofences/${geofence.id}/edit`}>
              <Pencil size={16} aria-hidden />
              Edit
            </ButtonLink>
            <Button disabled={toggle.busy} onClick={() => toggle.run(!geofence.is_active)}>
              {geofence.is_active ? 'Pause' : 'Resume'}
            </Button>
            <Button onClick={() => setDeleting(true)}>Delete</Button>
          </>
        )
      }
    >
      <div className="columns">
        <div className="stack">
          <Panel title="On the map" flush>
            <MapView
              key={geofence.updated_at}
              inline
              label={`Map of ${geofence.name}`}
              areas={areas}
            />
          </Panel>
          {can('alert:read') && <History geofence={geofence} />}
        </div>
        <div className="stack">
          <Panel title="Settings">
            <Facts
              facts={[
                [
                  'Applies to',
                  geofence.vehicle_id ? (
                    <VehicleLink key="vehicle" id={geofence.vehicle_id} />
                  ) : (
                    'Every vehicle'
                  ),
                ],
                ['Area', describeShape(geofence, format)],
                ['Notifies people', describeNotices(geofence)],
                [
                  'Counts a crossing',
                  geofence.dwell_seconds === 0
                    ? 'At once'
                    : `After ${duration(geofence.dwell_seconds)} on the other side`,
                ],
                ['Created', format.date(geofence.created_at)],
                ['Last changed', format.dateTime(geofence.updated_at)],
              ]}
            />
          </Panel>
          <Inside geofence={geofence} />
        </div>
      </div>
      {deleting && (
        <ConfirmDialog
          title={`Delete ${geofence.name}?`}
          action="Delete geofence"
          danger
          onConfirm={() => remove.mutateAsync(undefined)}
          onClose={() => setDeleting(false)}
        >
          Vehicles are no longer checked against it. Alerts it already raised are kept. To stop it
          for a while only, pause it instead.
        </ConfirmDialog>
      )}
    </Page>
  )
}

function Inside({ geofence }: { geofence: Geofence }) {
  const { can, format } = useAccess()
  const [page, setPage] = useState(1)
  const vehicles = useRead(
    ['geofences', geofence.id, 'inside', page],
    (signal) =>
      call(
        api.GET('/api/v1/geofences/{geofence_id}/vehicles', {
          signal,
          params: {
            path: { geofence_id: geofence.id },
            query: { state: 'inside', page, page_size: 10 },
          },
        }),
      ),
    { keep: true, refetchInterval: REFRESH_MS, enabled: can('geofence:read') },
  )
  return (
    <Panel
      title="Vehicles inside"
      flush
      {...(geofence.is_active ? {} : { note: 'As it was when the geofence was paused.' })}
    >
      <QueryView query={vehicles} lines={2}>
        {(data) =>
          data.items.length === 0 ? (
            <Empty title="No vehicle is inside">
              A vehicle counts from its first position after the geofence was drawn.
            </Empty>
          ) : (
            <>
              <Table
                caption="Vehicles inside"
                rows={data.items}
                rowKey={(state) => state.vehicle_id}
                columns={[
                  {
                    header: 'Vehicle',
                    cell: (state) => <VehicleLink id={state.vehicle_id} />,
                  },
                  {
                    header: 'Since',
                    cell: (state) =>
                      state.state_changed_at
                        ? format.shortDateTime(state.state_changed_at)
                        : 'Before it was watched',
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

function History({ geofence }: { geofence: Geofence }) {
  const { format } = useAccess()
  const [page, setPage] = useState(1)
  const [type, setType] = useState('')
  const [open, setOpen] = useState<string | null>(null)
  const query = {
    geofence_id: geofence.id,
    type: given<Schemas['AlertType']>(type),
    page,
    page_size: 20,
  }
  const alerts = useRead(
    ['alerts', 'geofence', query],
    (signal) => call(api.GET('/api/v1/alerts', { signal, params: { query } })),
    { keep: true, refetchInterval: REFRESH_MS },
  )
  return (
    <Panel
      title="Entries and exits"
      note="Newest first. Each one is an alert; resolved alerts are removed after a while."
      flush
      actions={
        <SelectFilter
          label="Show"
          value={type}
          all="Both"
          options={[
            { value: 'GEOFENCE_ENTER', label: 'Entered' },
            { value: 'GEOFENCE_EXIT', label: 'Left' },
          ]}
          onChange={(value) => {
            setType(value)
            setPage(1)
          }}
        />
      }
    >
      <QueryView query={alerts}>
        {(data) =>
          data.items.length === 0 ? (
            <Empty title="No vehicle has crossed the boundary yet" />
          ) : (
            <>
              <Table
                caption="Entries and exits"
                rows={data.items}
                rowKey={(alert) => alert.id}
                columns={[
                  {
                    header: 'What',
                    cell: (alert) => (
                      <button type="button" className="link" onClick={() => setOpen(alert.id)}>
                        {alert.type === 'GEOFENCE_ENTER' ? <span>Entered</span> : <span>Left</span>}
                      </button>
                    ),
                  },
                  { header: 'Vehicle', cell: (alert) => <VehicleLink id={alert.vehicle_id} /> },
                  { header: 'When', cell: (alert) => format.dateTime(alert.occurred_at) },
                  {
                    header: 'Alert',
                    cell: (alert) => <Status of="alert" value={alert.status} />,
                  },
                ]}
              />
              <Pager page={data} onPage={setPage} noun={['crossing', 'crossings']} />
            </>
          )
        }
      </QueryView>
      {open && <AlertDialog alertId={open} onClose={() => setOpen(null)} />}
    </Panel>
  )
}
