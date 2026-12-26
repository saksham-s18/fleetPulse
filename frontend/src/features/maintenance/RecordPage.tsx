import { useParams } from 'react-router'
import { api, call } from '@/api/client'
import { useRead } from '@/api/queries'
import { useAccess } from '@/auth/access'
import { Button, ButtonLink } from '@/components/Button'
import { Facts, Page, Panel } from '@/components/Page'
import { Plate } from '@/components/Plate'
import { QueryView } from '@/components/States'
import { Status } from '@/components/Status'
import { humanize, MISSING } from '@/lib/format'
import { KINDS, useMaintenance } from './useMaintenance'

const BACK = { to: '/maintenance', label: 'Maintenance' }

export function RecordPage() {
  const { maintenanceId = '' } = useParams()
  const { format } = useAccess()
  const { write, actions, schedule, dialogs } = useMaintenance()
  const record = useRead(['maintenance', maintenanceId], (signal) =>
    call(
      api.GET('/api/v1/maintenance/{maintenance_id}', {
        signal,
        params: { path: { maintenance_id: maintenanceId } },
      }),
    ),
  )
  const work = record.data
  if (!work) {
    return (
      <Page title="Maintenance" back={BACK}>
        <div className="panel">
          <QueryView query={record}>{() => null}</QueryView>
        </div>
      </Page>
    )
  }
  const { vehicle } = work
  const open = work.status === 'scheduled' || work.status === 'in_progress'
  return (
    <Page
      title={work.title}
      heading={
        <>
          <h1>{work.title}</h1>
          <Status of="maintenance" value={work.status} />
          {work.due && work.due !== 'later' && <Status of="due" value={work.due} />}
        </>
      }
      note={KINDS[work.kind]}
      back={BACK}
      actions={
        write &&
        (open ? (
          actions(work, vehicle)
        ) : (
          <Button onClick={() => schedule(vehicle)}>Schedule more for this vehicle</Button>
        ))
      }
    >
      <div className="columns columns--even">
        <Panel title="Work">
          <Facts
            facts={[
              [
                'Scheduled for',
                work.scheduled_for ? format.dateTime(work.scheduled_for) : 'No date',
              ],
              ['Started', format.dateTime(work.started_at)],
              [
                work.status === 'cancelled' ? 'Cancelled' : 'Finished',
                format.dateTime(work.finished_at),
              ],
              ['Notes', work.notes ?? MISSING],
              ['Recorded', format.dateTime(work.created_at)],
              ['Last changed', format.dateTime(work.updated_at)],
            ]}
          />
        </Panel>
        <Panel
          title="Vehicle"
          actions={
            <ButtonLink small to={`/vehicles/${vehicle.id}/maintenance`}>
              All its maintenance
            </ButtonLink>
          }
        >
          <Facts
            facts={[
              [
                'Registration',
                <Plate
                  key="plate"
                  registration={vehicle.registration_number}
                  to={`/vehicles/${vehicle.id}`}
                />,
              ],
              ['Type', humanize(vehicle.vehicle_type)],
              ['Status', <Status key="status" of="vehicle" value={vehicle.status} />],
            ]}
          />
        </Panel>
      </div>
      {dialogs}
    </Page>
  )
}
