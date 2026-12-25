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
import { given, useFilters } from '@/lib/hooks'
import { shipmentBody, shipmentFields } from './form'

const REFRESH_MS = 60_000

export function ShipmentsPage() {
  const { can, format } = useAccess()
  const { values, page, active, update, setPage } = useFilters(['q', 'status'])
  const [adding, setAdding] = useState(false)
  const query = {
    page,
    page_size: 25,
    q: given(values.q),
    status: given<Schemas['ShipmentStatus']>(values.status),
  }
  const shipments = useRead(
    ['shipments', 'list', query],
    (signal) => call(api.GET('/api/v1/shipments', { signal, params: { query } })),
    { keep: true, refetchInterval: REFRESH_MS },
  )
  const add = can('shipment:write') && (
    <Button look="primary" onClick={() => setAdding(true)}>
      <Plus size={18} aria-hidden />
      Create shipment
    </Button>
  )
  return (
    <Page title="Shipments" actions={add}>
      <div className="filters">
        <SearchFilter
          label="Reference"
          value={values.q}
          maxLength={64}
          onChange={(q) => update({ q })}
        />
        <SelectFilter
          label="Status"
          value={values.status}
          options={statusOptions('shipment')}
          onChange={(status) => update({ status })}
        />
      </div>
      <section className="panel" aria-label="Shipments">
        <QueryView query={shipments} lines={8}>
          {(data) =>
            data.items.length === 0 ? (
              active ? (
                <Empty
                  title="No shipment matches these filters"
                  action={
                    <Button onClick={() => update({ q: '', status: '' })}>Clear filters</Button>
                  }
                />
              ) : (
                <Empty title="No shipments yet" action={add}>
                  Create one, then assign it to a vehicle and a driver.
                </Empty>
              )
            ) : (
              <>
                <Table
                  caption="Shipments, newest first"
                  rows={data.items}
                  rowKey={(shipment) => shipment.id}
                  columns={[
                    {
                      header: 'Reference',
                      cell: (shipment) => (
                        <Link to={`/shipments/${shipment.id}`}>{shipment.reference}</Link>
                      ),
                    },
                    {
                      header: 'Status',
                      cell: (shipment) => <Status of="shipment" value={shipment.status} />,
                    },
                    {
                      header: 'Trip',
                      cell: ({ origin, destination }) =>
                        `${origin.name ?? 'Unnamed origin'} to ${destination.name ?? 'unnamed destination'}`,
                    },
                    {
                      header: 'Deadline',
                      cell: (shipment) =>
                        format.dateTime(
                          shipment.latest_delivery_at ?? shipment.expected_delivery_at,
                        ),
                    },
                    {
                      header: 'Delivered',
                      cell: (shipment) => format.dateTime(shipment.delivered_at),
                    },
                  ]}
                />
                <Pager page={data} onPage={setPage} noun={['shipment', 'shipments']} />
              </>
            )
          }
        </QueryView>
      </section>
      {adding && <CreateShipment onClose={() => setAdding(false)} />}
    </Page>
  )
}

function CreateShipment({ onClose }: { onClose: () => void }) {
  const { settings } = useAccess()
  const navigate = useNavigate()
  const create = useChange(
    (body: Schemas['ShipmentCreate']) => call(api.POST('/api/v1/shipments', { body })),
    (shipment) => `Shipment ${shipment.reference} created`,
  )
  return (
    <Dialog title="Create shipment" onClose={onClose}>
      <EntityForm
        groups={shipmentFields(settings.timezone)}
        action="Create shipment"
        onCancel={onClose}
        onSubmit={async (values) => {
          const shipment = await create.mutateAsync(shipmentBody(values, settings.timezone))
          void navigate(`/shipments/${shipment.id}`)
        }}
      />
    </Dialog>
  )
}
