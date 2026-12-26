import { Plus } from 'lucide-react'
import { Link, useParams } from 'react-router'
import { api, call } from '@/api/client'
import { useRead } from '@/api/queries'
import type { Schemas } from '@/api/types'
import { useAccess } from '@/auth/access'
import { NotFoundPage } from '@/app/Guard'
import { Button } from '@/components/Button'
import { SearchFilter, SelectFilter } from '@/components/Filters'
import { optionsFrom } from '@/components/Form'
import { Page, Tabs } from '@/components/Page'
import { Plate } from '@/components/Plate'
import { Empty, QueryView } from '@/components/States'
import { Status, statusOptions } from '@/components/Status'
import { Pager, Table, type Column } from '@/components/Table'
import { MISSING } from '@/lib/format'
import { given, useFilters } from '@/lib/hooks'
import { KINDS, useMaintenance } from './useMaintenance'

type FleetWork = Schemas['FleetMaintenanceRead']
type View = 'planned' | 'running' | 'history'

const REFRESH_MS = 60_000
const VIEWS: Record<
  View,
  { statuses: Schemas['MaintenanceStatus'][]; sort: Schemas['MaintenanceSort']; none: string }
> = {
  planned: { statuses: ['scheduled'], sort: 'scheduled', none: 'Nothing is planned' },
  running: { statuses: ['in_progress'], sort: 'scheduled', none: 'No vehicle is in the workshop' },
  history: {
    statuses: ['completed', 'cancelled'],
    sort: 'finished',
    none: 'No maintenance has been finished yet',
  },
}

export function MaintenancePage() {
  const { view = 'planned' } = useParams()
  // A key, so that filters typed in one view do not linger in the next.
  return view in VIEWS ? <Listing key={view} view={view as View} /> : <NotFoundPage />
}

function Listing({ view }: { view: View }) {
  const { format } = useAccess()
  const { write, actions, schedule, dialogs } = useMaintenance()
  const { values, page, active, update, setPage } = useFilters(['q', 'kind', 'due', 'status'])
  const { statuses, sort, none } = VIEWS[view]
  const chosen = statuses.find((status) => status === values.status)
  const query = {
    page,
    page_size: 25,
    sort,
    status: chosen ? [chosen] : statuses,
    q: given(values.q),
    kind: given<Schemas['MaintenanceKind']>(values.kind),
    due: view === 'planned' ? given<Schemas['MaintenanceDue']>(values.due) : undefined,
  }
  const work = useRead(
    ['maintenance', 'list', query],
    (signal) => call(api.GET('/api/v1/maintenance', { signal, params: { query } })),
    { keep: true, refetchInterval: REFRESH_MS },
  )
  const add = write && (
    <Button look="primary" onClick={() => schedule(null)}>
      <Plus size={18} aria-hidden />
      Schedule maintenance
    </Button>
  )
  return (
    <Page title="Maintenance" actions={add}>
      <Summary />
      <Tabs
        label="Maintenance"
        tabs={[
          { to: '/maintenance', label: 'Planned', end: true },
          { to: '/maintenance/running', label: 'In the workshop' },
          { to: '/maintenance/history', label: 'Service history' },
        ]}
      />
      <div className="filters">
        <SearchFilter
          label="Work or vehicle"
          value={values.q}
          maxLength={64}
          onChange={(q) => update({ q })}
        />
        <SelectFilter
          label="Kind"
          value={values.kind}
          options={optionsFrom(KINDS)}
          onChange={(kind) => update({ kind })}
        />
        {view === 'planned' && (
          <SelectFilter
            label="Due"
            value={values.due}
            options={statusOptions('due')}
            onChange={(due) => update({ due })}
          />
        )}
        {view === 'history' && (
          <SelectFilter
            label="Status"
            value={values.status}
            options={statusOptions('maintenance').filter(({ value }) =>
              statuses.some((status) => status === value),
            )}
            onChange={(status) => update({ status })}
          />
        )}
      </div>
      <section className="panel" aria-label="Maintenance">
        <QueryView query={work} lines={8}>
          {(data) =>
            data.items.length === 0 ? (
              active ? (
                <Empty
                  title="No maintenance matches these filters"
                  action={
                    <Button onClick={() => update({ q: '', kind: '', due: '', status: '' })}>
                      Clear filters
                    </Button>
                  }
                />
              ) : (
                <Empty title={none} action={view === 'planned' && add}>
                  {view === 'planned' &&
                    'Give work a date, and managers are reminded before and after it.'}
                </Empty>
              )
            ) : (
              <>
                <Table
                  caption="Maintenance"
                  rows={data.items}
                  rowKey={(item) => item.id}
                  columns={[
                    {
                      header: 'What',
                      cell: (item) => (
                        <Link to={`/maintenance/record/${item.id}`}>{item.title}</Link>
                      ),
                    },
                    {
                      header: 'Vehicle',
                      cell: ({ vehicle }) => (
                        <Plate
                          registration={vehicle.registration_number}
                          to={`/vehicles/${vehicle.id}`}
                        />
                      ),
                    },
                    { header: 'Kind', cell: (item) => KINDS[item.kind] },
                    ...COLUMNS[view](format),
                    ...(write && view !== 'history'
                      ? [{ header: '', cell: (item: FleetWork) => actions(item, item.vehicle) }]
                      : []),
                  ]}
                />
                <Pager page={data} onPage={setPage} noun={['record', 'records']} />
              </>
            )
          }
        </QueryView>
      </section>
      {dialogs}
    </Page>
  )
}

type Formatter = ReturnType<typeof useAccess>['format']

const COLUMNS: Record<View, (format: Formatter) => Column<FleetWork>[]> = {
  planned: (format) => [
    { header: 'Due', cell: ({ due }) => (due ? <Status of="due" value={due} /> : MISSING) },
    { header: 'Scheduled', cell: (item) => format.dateTime(item.scheduled_for) },
  ],
  running: (format) => [
    { header: 'Scheduled', cell: (item) => format.dateTime(item.scheduled_for) },
    { header: 'Since', cell: (item) => format.dateTime(item.started_at) },
  ],
  history: (format) => [
    { header: 'Status', cell: (item) => <Status of="maintenance" value={item.status} /> },
    { header: 'Finished', cell: (item) => format.dateTime(item.finished_at) },
    { header: 'Notes', cell: (item) => item.notes ?? MISSING },
  ],
}

/** How much there is to do; each figure opens the work it counts. */
function Summary() {
  const { format } = useAccess()
  const summary = useRead(
    ['maintenance', 'summary'],
    (signal) => call(api.GET('/api/v1/maintenance/summary', { signal })),
    { refetchInterval: REFRESH_MS },
  )
  return (
    <section className="panel" aria-label="Work to do">
      <QueryView query={summary} lines={2}>
        {(data) => (
          <ul className="counts">
            {[
              ['Overdue', data.overdue, '?due=overdue'],
              [`Due within ${data.due_within_days} days`, data.due_soon, '?due=due_soon'],
              ['Later', data.later, '?due=later'],
              ['No date', data.undated, '?due=undated'],
              ['In the workshop', data.in_progress, '/running'],
            ].map(([label, count, to]) => (
              <li key={label}>
                <Link to={`/maintenance${to}`}>
                  <span>{label}</span> <strong>{format.number(Number(count))}</strong>
                </Link>
              </li>
            ))}
          </ul>
        )}
      </QueryView>
    </section>
  )
}
