import { Plus } from 'lucide-react'
import { useState } from 'react'
import { useNavigate } from 'react-router'
import { api, call } from '@/api/client'
import { useChange, useRead } from '@/api/queries'
import type { Schemas } from '@/api/types'
import { useAccess } from '@/auth/access'
import { Button } from '@/components/Button'
import { Dialog } from '@/components/Dialog'
import { SearchFilter, SelectFilter } from '@/components/Filters'
import { EntityForm } from '@/components/Form'
import { Page } from '@/components/Page'
import { Plate } from '@/components/Plate'
import { Empty, QueryView } from '@/components/States'
import { Status, statusOptions } from '@/components/Status'
import { Pager, Table } from '@/components/Table'
import { humanize, MISSING } from '@/lib/format'
import { given, useFilters } from '@/lib/hooks'
import { FUELS, vehicleBody, vehicleFields } from './form'

const YES_NO = [
  { value: 'true', label: 'With' },
  { value: 'false', label: 'Without' },
]
const flag = (value: string) => (value === '' ? undefined : value === 'true')

export function VehiclesPage() {
  const { can, format } = useAccess()
  const { values, page, active, update, setPage } = useFilters([
    'q',
    'status',
    'fuel_type',
    'has_driver',
    'has_device',
  ])
  const [adding, setAdding] = useState(false)
  const query = {
    page,
    page_size: 25,
    q: given(values.q),
    status: given<Schemas['VehicleStatus']>(values.status),
    fuel_type: given<Schemas['FuelType']>(values.fuel_type),
    has_driver: flag(values.has_driver),
    has_device: flag(values.has_device),
  }
  const vehicles = useRead(
    ['vehicles', 'list', query],
    (signal) => call(api.GET('/api/v1/vehicles', { signal, params: { query } })),
    { keep: true },
  )
  const add = can('vehicle:write') && (
    <Button look="primary" onClick={() => setAdding(true)}>
      <Plus size={18} aria-hidden />
      Add vehicle
    </Button>
  )
  return (
    <Page title="Vehicles" actions={add}>
      <div className="filters">
        <SearchFilter
          label="Registration"
          value={values.q}
          maxLength={32}
          onChange={(q) => update({ q })}
        />
        <SelectFilter
          label="Status"
          value={values.status}
          options={statusOptions('vehicle')}
          onChange={(status) => update({ status })}
        />
        <SelectFilter
          label="Fuel"
          value={values.fuel_type}
          options={Object.entries(FUELS).map(([value, label]) => ({ value, label }))}
          onChange={(fuel_type) => update({ fuel_type })}
        />
        <SelectFilter
          label="Usual driver"
          value={values.has_driver}
          options={YES_NO}
          onChange={(has_driver) => update({ has_driver })}
        />
        <SelectFilter
          label="Device"
          value={values.has_device}
          options={YES_NO}
          onChange={(has_device) => update({ has_device })}
        />
      </div>
      <section className="panel" aria-label="Vehicles">
        <QueryView query={vehicles} lines={8}>
          {(data) =>
            data.items.length === 0 ? (
              active ? (
                <Empty
                  title="No vehicle matches these filters"
                  action={
                    <Button
                      onClick={() =>
                        update({ q: '', status: '', fuel_type: '', has_driver: '', has_device: '' })
                      }
                    >
                      Clear filters
                    </Button>
                  }
                />
              ) : (
                <Empty title="No vehicles yet" action={add}>
                  Add your vehicles first. Then fit each one with a device, and its position appears
                  on the live map.
                </Empty>
              )
            ) : (
              <>
                <Table
                  caption="Vehicles"
                  rows={data.items}
                  rowKey={(vehicle) => vehicle.id}
                  columns={[
                    {
                      header: 'Registration',
                      cell: (vehicle) => (
                        <Plate
                          registration={vehicle.registration_number}
                          to={`/vehicles/${vehicle.id}`}
                        />
                      ),
                    },
                    { header: 'Type', cell: (vehicle) => humanize(vehicle.vehicle_type) },
                    {
                      header: 'Status',
                      cell: (vehicle) => <Status of="vehicle" value={vehicle.status} />,
                    },
                    {
                      header: 'Fuel',
                      cell: (vehicle) => (vehicle.fuel_type ? FUELS[vehicle.fuel_type] : MISSING),
                    },
                    {
                      header: 'Payload',
                      numeric: true,
                      cell: (vehicle) =>
                        vehicle.capacity_kg == null
                          ? MISSING
                          : `${format.number(vehicle.capacity_kg)} kg`,
                    },
                    {
                      header: 'Added',
                      numeric: true,
                      cell: (vehicle) => format.date(vehicle.created_at),
                    },
                  ]}
                />
                <Pager page={data} onPage={setPage} noun={['vehicle', 'vehicles']} />
              </>
            )
          }
        </QueryView>
      </section>
      {adding && <AddVehicle onClose={() => setAdding(false)} />}
    </Page>
  )
}

function AddVehicle({ onClose }: { onClose: () => void }) {
  const navigate = useNavigate()
  const create = useChange(
    (body: Schemas['VehicleCreate']) => call(api.POST('/api/v1/vehicles', { body })),
    (vehicle) => `${vehicle.registration_number} added`,
  )
  return (
    <Dialog title="Add vehicle" onClose={onClose}>
      <EntityForm
        groups={vehicleFields}
        action="Add vehicle"
        onCancel={onClose}
        onSubmit={async (values) => {
          const vehicle = await create.mutateAsync({
            ...vehicleBody(values),
            registration_number: values.registration_number,
            vehicle_type: values.vehicle_type,
            status: 'active',
          })
          void navigate(`/vehicles/${vehicle.id}`)
        }}
      />
    </Dialog>
  )
}
