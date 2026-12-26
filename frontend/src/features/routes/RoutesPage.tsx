import { Plus } from 'lucide-react'
import { Link } from 'react-router'
import { api, call } from '@/api/client'
import { useRead } from '@/api/queries'
import { useAccess } from '@/auth/access'
import { Button, ButtonLink } from '@/components/Button'
import { SearchFilter, SelectFilter } from '@/components/Filters'
import { Page } from '@/components/Page'
import { Empty, QueryView } from '@/components/States'
import { Status, statusOptions } from '@/components/Status'
import { Pager, Table } from '@/components/Table'
import { duration } from '@/lib/format'
import { given, useFilters } from '@/lib/hooks'

export function RoutesPage() {
  const { can, format } = useAccess()
  const { values, page, active, update, setPage } = useFilters(['q', 'status'])
  const query = {
    page,
    page_size: 25,
    q: given(values.q),
    is_active: values.status === '' ? undefined : values.status === 'active',
  }
  const routes = useRead(
    ['routes', 'list', query],
    (signal) => call(api.GET('/api/v1/routes', { signal, params: { query } })),
    { keep: true },
  )
  const add = can('route:write') && (
    <ButtonLink look="primary" to="/routes/new">
      <Plus size={18} aria-hidden />
      Plan a route
    </ButtonLink>
  )
  return (
    <Page
      title="Routes"
      note="Plans that shipments follow. A route drawn here runs in straight lines between the stops, not along roads."
      actions={add}
    >
      <div className="filters">
        <SearchFilter
          label="Name"
          value={values.q}
          maxLength={120}
          onChange={(q) => update({ q })}
        />
        <SelectFilter
          label="Status"
          value={values.status}
          options={statusOptions('inUse')}
          onChange={(status) => update({ status })}
        />
      </div>
      <section className="panel" aria-label="Routes">
        <QueryView query={routes} lines={8}>
          {(data) =>
            data.items.length === 0 ? (
              active ? (
                <Empty
                  title="No route matches these filters"
                  action={
                    <Button onClick={() => update({ q: '', status: '' })}>Clear filters</Button>
                  }
                />
              ) : (
                <Empty title="No routes yet" action={add}>
                  With a route, FleetPulse says when a vehicle leaves its plan and estimates its
                  arrival along the stops.
                </Empty>
              )
            ) : (
              <>
                <Table
                  caption="Routes"
                  rows={data.items}
                  rowKey={(route) => route.id}
                  columns={[
                    {
                      header: 'Name',
                      cell: (route) => <Link to={`/routes/${route.id}`}>{route.name}</Link>,
                    },
                    { header: 'Stops', numeric: true, cell: (route) => route.stop_count },
                    {
                      header: 'Distance',
                      numeric: true,
                      cell: (route) => format.distanceKm(route.distance_m / 1000),
                    },
                    {
                      header: 'Planned duration',
                      numeric: true,
                      cell: (route) => duration(route.duration_s),
                    },
                    {
                      header: 'Version',
                      numeric: true,
                      cell: (route) => `v${route.current_revision}`,
                    },
                    {
                      header: 'Status',
                      cell: (route) => (
                        <Status of="inUse" value={route.is_active ? 'active' : 'paused'} />
                      ),
                    },
                    { header: 'Last changed', cell: (route) => format.date(route.updated_at) },
                  ]}
                />
                <Pager page={data} onPage={setPage} noun={['route', 'routes']} />
              </>
            )
          }
        </QueryView>
      </section>
    </Page>
  )
}
