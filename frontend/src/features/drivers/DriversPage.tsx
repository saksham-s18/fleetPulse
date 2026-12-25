import { Plus } from 'lucide-react'
import { useState } from 'react'
import { Link, useNavigate } from 'react-router'
import { api, call } from '@/api/client'
import { useChange, useRead } from '@/api/queries'
import type { Schemas } from '@/api/types'
import { useAccess } from '@/auth/access'
import { Button } from '@/components/Button'
import { Dialog } from '@/components/Dialog'
import { SearchFilter, SelectFilter } from '@/components/Filters'
import { EntityForm } from '@/components/Form'
import { Page } from '@/components/Page'
import { Empty, QueryView } from '@/components/States'
import { Status, statusOptions } from '@/components/Status'
import { Pager, Table } from '@/components/Table'
import { MISSING } from '@/lib/format'
import { given, useFilters } from '@/lib/hooks'
import { driverFields, newDriver } from './form'

export function DriversPage() {
  const { can, format } = useAccess()
  const { values, page, active, update, setPage } = useFilters([
    'q',
    'status',
    'availability',
    'license_status',
  ])
  const [adding, setAdding] = useState(false)
  const query = {
    page,
    page_size: 25,
    q: given(values.q),
    status: given<Schemas['DriverStatus']>(values.status),
    availability: given<Schemas['DriverAvailability']>(values.availability),
    license_status: given<Schemas['LicenseStatus']>(values.license_status),
  }
  const drivers = useRead(
    ['drivers', 'list', query],
    (signal) => call(api.GET('/api/v1/drivers', { signal, params: { query } })),
    { keep: true },
  )
  const add = can('driver:write') && (
    <Button look="primary" onClick={() => setAdding(true)}>
      <Plus size={18} aria-hidden />
      Add driver
    </Button>
  )
  return (
    <Page title="Drivers" actions={add}>
      <div className="filters">
        <SearchFilter
          label="Name, licence or e-mail"
          value={values.q}
          maxLength={100}
          onChange={(q) => update({ q })}
        />
        <SelectFilter
          label="Status"
          value={values.status}
          options={statusOptions('driver')}
          onChange={(status) => update({ status })}
        />
        <SelectFilter
          label="Availability"
          value={values.availability}
          options={statusOptions('availability')}
          onChange={(availability) => update({ availability })}
        />
        <SelectFilter
          label="Licence"
          value={values.license_status}
          options={statusOptions('license')}
          onChange={(license_status) => update({ license_status })}
        />
      </div>
      <section className="panel" aria-label="Drivers">
        <QueryView query={drivers} lines={8}>
          {(data) =>
            data.items.length === 0 ? (
              active ? (
                <Empty
                  title="No driver matches these filters"
                  action={
                    <Button
                      onClick={() =>
                        update({ q: '', status: '', availability: '', license_status: '' })
                      }
                    >
                      Clear filters
                    </Button>
                  }
                />
              ) : (
                <Empty title="No drivers yet" action={add}>
                  Shipments are assigned to a vehicle and a driver.
                </Empty>
              )
            ) : (
              <>
                <Table
                  caption="Drivers"
                  rows={data.items}
                  rowKey={(driver) => driver.id}
                  columns={[
                    {
                      header: 'Name',
                      cell: (driver) => (
                        <Link to={`/drivers/${driver.id}`}>{driver.full_name}</Link>
                      ),
                    },
                    {
                      header: 'Status',
                      cell: (driver) => <Status of="driver" value={driver.status} />,
                    },
                    {
                      header: 'Availability',
                      cell: (driver) =>
                        driver.availability ? (
                          <Status of="availability" value={driver.availability} />
                        ) : (
                          MISSING
                        ),
                    },
                    {
                      header: 'Licence',
                      cell: (driver) => (
                        <Status of="license" value={driver.license_status ?? 'unknown'} />
                      ),
                    },
                    {
                      header: 'Valid until',
                      cell: (driver) => format.day(driver.license_expires_on),
                    },
                    { header: 'Phone', cell: (driver) => driver.phone ?? MISSING },
                  ]}
                />
                <Pager page={data} onPage={setPage} noun={['driver', 'drivers']} />
              </>
            )
          }
        </QueryView>
      </section>
      {adding && <AddDriver onClose={() => setAdding(false)} />}
    </Page>
  )
}

function AddDriver({ onClose }: { onClose: () => void }) {
  const navigate = useNavigate()
  const create = useChange(
    (body: Schemas['DriverCreate']) => call(api.POST('/api/v1/drivers', { body })),
    (driver) => `${driver.full_name} added`,
  )
  return (
    <Dialog title="Add driver" onClose={onClose}>
      <EntityForm
        groups={driverFields}
        action="Add driver"
        onCancel={onClose}
        onSubmit={async (values) => {
          const driver = await create.mutateAsync(newDriver(values))
          void navigate(`/drivers/${driver.id}`)
        }}
      />
    </Dialog>
  )
}
