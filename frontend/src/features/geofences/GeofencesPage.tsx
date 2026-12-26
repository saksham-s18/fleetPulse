import { Plus } from 'lucide-react'
import { useCallback, useMemo } from 'react'
import { Link, useNavigate } from 'react-router'
import { api, call } from '@/api/client'
import { useRead } from '@/api/queries'
import type { Schemas } from '@/api/types'
import { useAccess } from '@/auth/access'
import { Button, ButtonLink } from '@/components/Button'
import { SearchFilter, SelectFilter } from '@/components/Filters'
import { Page } from '@/components/Page'
import { Empty, QueryView } from '@/components/States'
import { Status, statusOptions } from '@/components/Status'
import { Pager, Table } from '@/components/Table'
import { MapView } from '@/features/map/MapView'
import { VehicleLink } from '@/features/shared/names'
import { given, useFilters } from '@/lib/hooks'
import { areaOf, describeNotices, describeShape, type Geofence } from './areas'

const NONE: Geofence[] = []

export function GeofencesPage() {
  const { can, format } = useAccess()
  const navigate = useNavigate()
  const { values, page, active, update, setPage } = useFilters(['q', 'status', 'shape'])
  const query = {
    page,
    page_size: 25,
    q: given(values.q),
    is_active: values.status === '' ? undefined : values.status === 'active',
    shape: given<Schemas['GeofenceShape']>(values.shape),
  }
  const geofences = useRead(
    ['geofences', 'list', query],
    (signal) => call(api.GET('/api/v1/geofences', { signal, params: { query } })),
    { keep: true },
  )
  const items = geofences.data?.items ?? NONE
  const areas = useMemo(() => items.map(areaOf), [items])
  const show = useCallback((id: string) => void navigate(`/geofences/${id}`), [navigate])
  const add = can('geofence:write') && (
    <ButtonLink look="primary" to="/geofences/new">
      <Plus size={18} aria-hidden />
      New geofence
    </ButtonLink>
  )
  return (
    <Page
      title="Geofences"
      note="Areas on the map. FleetPulse records when a vehicle enters or leaves one."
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
        <SelectFilter
          label="Shape"
          value={values.shape}
          options={[
            { value: 'circle', label: 'Circle' },
            { value: 'polygon', label: 'Outline' },
          ]}
          onChange={(shape) => update({ shape })}
        />
      </div>
      <section className="panel" aria-label="Geofences">
        <QueryView query={geofences} lines={8}>
          {(data) =>
            data.items.length === 0 ? (
              active ? (
                <Empty
                  title="No geofence matches these filters"
                  action={
                    <Button onClick={() => update({ q: '', status: '', shape: '' })}>
                      Clear filters
                    </Button>
                  }
                />
              ) : (
                <Empty title="No geofences yet" action={add}>
                  Draw one around a depot or a customer to see when vehicles arrive and leave.
                </Empty>
              )
            ) : (
              <>
                {/* Another page or filter shows other areas, so the view starts afresh. */}
                <MapView
                  key={data.items.map((item) => item.id).join()}
                  inline
                  label="Map of these geofences"
                  areas={areas}
                  onArea={show}
                />
                <Table
                  caption="Geofences"
                  rows={data.items}
                  rowKey={(geofence) => geofence.id}
                  columns={[
                    {
                      header: 'Name',
                      cell: (geofence) => (
                        <Link to={`/geofences/${geofence.id}`}>{geofence.name}</Link>
                      ),
                    },
                    {
                      header: 'Applies to',
                      cell: (geofence) =>
                        geofence.vehicle_id ? (
                          <VehicleLink id={geofence.vehicle_id} />
                        ) : (
                          'Every vehicle'
                        ),
                    },
                    { header: 'Area', cell: (geofence) => describeShape(geofence, format) },
                    { header: 'Notifies', cell: describeNotices },
                    {
                      header: 'Status',
                      cell: (geofence) => (
                        <Status of="inUse" value={geofence.is_active ? 'active' : 'paused'} />
                      ),
                    },
                  ]}
                />
                <Pager page={data} onPage={setPage} noun={['geofence', 'geofences']} />
              </>
            )
          }
        </QueryView>
      </section>
    </Page>
  )
}
