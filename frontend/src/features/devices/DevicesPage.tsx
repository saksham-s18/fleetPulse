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
import { Page, Panel } from '@/components/Page'
import { Empty, Notice, QueryView } from '@/components/States'
import { Status, statusOptions } from '@/components/Status'
import { Pager, Table } from '@/components/Table'
import { VehicleLink } from '@/features/shared/names'
import { humanize, MISSING } from '@/lib/format'
import { given, useFilters } from '@/lib/hooks'
import { deviceBody, deviceFields } from './form'

export function DevicesPage() {
  const { can } = useAccess()
  const { values, page, active, update, setPage } = useFilters(['q', 'status', 'bound'])
  const [adding, setAdding] = useState(false)
  const query = {
    page,
    page_size: 25,
    q: given(values.q),
    status: given<Schemas['DeviceStatus']>(values.status),
    bound: values.bound === '' ? undefined : values.bound === 'true',
  }
  const devices = useRead(
    ['devices', 'list', query],
    (signal) => call(api.GET('/api/v1/devices', { signal, params: { query } })),
    { keep: true },
  )
  const add = can('device:write') && (
    <Button look="primary" onClick={() => setAdding(true)}>
      <Plus size={18} aria-hidden />
      Register device
    </Button>
  )
  return (
    <Page title="Devices" note="The trackers that report where your vehicles are." actions={add}>
      <div className="filters">
        <SearchFilter
          label="Serial number, label or model"
          value={values.q}
          maxLength={100}
          onChange={(q) => update({ q })}
        />
        <SelectFilter
          label="Status"
          value={values.status}
          options={statusOptions('device')}
          onChange={(status) => update({ status })}
        />
        <SelectFilter
          label="Vehicle"
          value={values.bound}
          options={[
            { value: 'true', label: 'In a vehicle' },
            { value: 'false', label: 'Not in a vehicle' },
          ]}
          onChange={(bound) => update({ bound })}
        />
      </div>
      <section className="panel" aria-label="Devices">
        <QueryView query={devices} lines={8}>
          {(data) =>
            data.items.length === 0 ? (
              active ? (
                <Empty
                  title="No device matches these filters"
                  action={
                    <Button onClick={() => update({ q: '', status: '', bound: '' })}>
                      Clear filters
                    </Button>
                  }
                />
              ) : (
                <Empty title="No devices yet" action={add}>
                  Register a device, bind it to a vehicle and give it a credential. From then on the
                  vehicle reports its position.
                </Empty>
              )
            ) : (
              <>
                <Table
                  caption="Devices"
                  rows={data.items}
                  rowKey={(device) => device.id}
                  columns={[
                    {
                      header: 'Serial number',
                      cell: (device) => (
                        <Link to={`/devices/${device.id}`}>{device.serial_number}</Link>
                      ),
                    },
                    { header: 'Label', cell: (device) => device.label ?? MISSING },
                    { header: 'Model', cell: (device) => device.model ?? MISSING },
                    {
                      header: 'Status',
                      cell: (device) => <Status of="device" value={device.status} />,
                    },
                    {
                      header: 'Vehicle',
                      cell: (device) =>
                        device.vehicle_id ? <VehicleLink id={device.vehicle_id} /> : 'None',
                    },
                  ]}
                />
                <Pager page={data} onPage={setPage} noun={['device', 'devices']} />
              </>
            )
          }
        </QueryView>
      </section>
      {can('device:read') && <Suspicious />}
      {adding && <RegisterDevice onClose={() => setAdding(false)} />}
    </Page>
  )
}

/** Refused sign-ins of devices. Shown only when there are any, or when it cannot be told. */
function Suspicious() {
  const { format } = useAccess()
  const suspicious = useRead(['devices', 'suspicious'], (signal) =>
    call(api.GET('/api/v1/devices/suspicious-activity', { signal })),
  )
  if (suspicious.data?.length === 0 || suspicious.isPending) return null
  return (
    <Panel title="Suspicious device activity" flush>
      <QueryView query={suspicious}>
        {(data) => (
          <>
            <Notice tone="warning">
              Somebody tried to report positions with credentials that were refused. If you do not
              recognize this, revoke the credential.
            </Notice>
            <Table
              caption="Suspicious device activity"
              rows={data}
              rowKey={(item) => item.credential_id}
              columns={[
                {
                  header: 'Credential',
                  cell: (item) =>
                    item.device_id ? (
                      <Link to={`/devices/${item.device_id}`}>{item.key_id}</Link>
                    ) : (
                      item.key_id
                    ),
                },
                {
                  header: 'Refused',
                  numeric: true,
                  cell: (item) => format.number(item.event_count),
                },
                {
                  header: 'Why',
                  cell: (item) => Object.keys(item.reasons).map(humanize).join(', '),
                },
                { header: 'Last', cell: (item) => format.dateTime(item.last_seen_at) },
              ]}
            />
          </>
        )}
      </QueryView>
    </Panel>
  )
}

function RegisterDevice({ onClose }: { onClose: () => void }) {
  const navigate = useNavigate()
  const create = useChange(
    (body: Schemas['DeviceCreate']) => call(api.POST('/api/v1/devices', { body })),
    (device) => `Device ${device.serial_number} registered`,
  )
  return (
    <Dialog title="Register device" onClose={onClose}>
      <EntityForm
        groups={[
          {
            fields: [
              { name: 'serial_number', label: 'Serial number', required: true, maxLength: 100 },
              ...deviceFields,
            ],
          },
        ]}
        action="Register device"
        onCancel={onClose}
        onSubmit={async ({ serial_number, ...values }) => {
          const device = await create.mutateAsync({ serial_number, ...deviceBody(values) })
          void navigate(`/devices/${device.id}`)
        }}
      />
    </Dialog>
  )
}
