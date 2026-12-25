import { Pencil } from 'lucide-react'
import { useState } from 'react'
import { Link, useParams } from 'react-router'
import { api, call } from '@/api/client'
import { useChange, useCommand, useRead } from '@/api/queries'
import type { Device, Schemas } from '@/api/types'
import { useAccess } from '@/auth/access'
import { Button } from '@/components/Button'
import { ConfirmDialog, Dialog } from '@/components/Dialog'
import { changedValues, EntityForm } from '@/components/Form'
import { Facts, Page, Panel, Tabs } from '@/components/Page'
import { Notice, QueryView } from '@/components/States'
import { Status } from '@/components/Status'
import { ActivityList } from '@/features/shared/ActivityList'
import { VehiclePicker } from '@/features/shared/pickers'
import { duration, MISSING } from '@/lib/format'
import { CredentialsPanel } from './CredentialsPanel'
import { deviceBody, deviceFields } from './form'

type Open = 'edit' | 'bind' | 'unbind' | 'disable' | 'retire' | null
const REFRESH_MS = 30_000

export function DevicePage() {
  const { deviceId = '', tab = '' } = useParams()
  const params = { path: { device_id: deviceId } }
  const device = useRead(['devices', deviceId], (signal) =>
    call(api.GET('/api/v1/devices/{device_id}', { params, signal })),
  )
  if (!device.data) {
    return (
      <Page title="Device" back={{ to: '/devices', label: 'Devices' }}>
        <div className="panel">
          <QueryView query={device}>{() => null}</QueryView>
        </div>
      </Page>
    )
  }
  return <Loaded device={device.data} tab={tab} />
}

function Loaded({ device, tab }: { device: Device; tab: string }) {
  const { can, format } = useAccess()
  const [open, setOpen] = useState<Open>(null)
  const close = () => setOpen(null)
  const params = { path: { device_id: device.id } }
  const base = `/devices/${device.id}`

  const save = useChange(
    (body: Schemas['DeviceUpdate']) =>
      call(api.PATCH('/api/v1/devices/{device_id}', { params, body })),
    'Device saved',
  )
  const unbind = useChange(
    () => call(api.POST('/api/v1/devices/{device_id}/unbind', { params })),
    'Device taken out of the vehicle',
  )
  const disable = useChange(
    (reason: string) =>
      call(api.POST('/api/v1/devices/{device_id}/disable', { params, body: { reason } })),
    'Device disabled',
  )
  const enable = useCommand(
    () => call(api.POST('/api/v1/devices/{device_id}/enable', { params })),
    'Device enabled. It needs a new credential to report.',
  )
  const retire = useChange(
    () => call(api.POST('/api/v1/devices/{device_id}/retire', { params })),
    'Device retired',
  )

  const values = {
    label: device.label ?? '',
    model: device.model ?? '',
    firmware_version: device.firmware_version ?? '',
  }
  const write = can('device:write') && device.status !== 'retired'
  return (
    <Page
      title={device.serial_number}
      heading={
        <>
          <h1>{device.serial_number}</h1>
          <Status of="device" value={device.status} />
        </>
      }
      note={device.label}
      back={{ to: '/devices', label: 'Devices' }}
      actions={
        write && (
          <>
            <Button onClick={() => setOpen('edit')}>
              <Pencil size={16} aria-hidden />
              Edit
            </Button>
            {device.status === 'active' && (
              <Button onClick={() => setOpen('disable')}>Disable</Button>
            )}
            {device.status === 'disabled' && (
              <Button look="primary" disabled={enable.busy} onClick={() => enable.run(undefined)}>
                Enable
              </Button>
            )}
            <Button onClick={() => setOpen('retire')}>Retire</Button>
          </>
        )
      }
    >
      <Tabs
        label="Device"
        tabs={[
          { to: base, label: 'Overview', end: true },
          ...(can('device_credential:read')
            ? [{ to: `${base}/credentials`, label: 'Credentials' }]
            : []),
          ...(can('history:read') ? [{ to: `${base}/activity`, label: 'Changes' }] : []),
        ]}
      />
      {tab === '' && (
        <div className="columns">
          <Health device={device} />
          <div className="stack">
            <Panel
              title="Vehicle"
              actions={
                write &&
                (device.vehicle_id ? (
                  <Button small onClick={() => setOpen('unbind')}>
                    Take out
                  </Button>
                ) : (
                  device.status === 'active' && (
                    <Button small onClick={() => setOpen('bind')}>
                      Put in a vehicle
                    </Button>
                  )
                ))
              }
            >
              {device.vehicle_id ? (
                <BoundVehicle vehicleId={device.vehicle_id} since={device.bound_at} />
              ) : (
                <p className="muted">This device is not in a vehicle, so it cannot report.</p>
              )}
            </Panel>
            <Panel title="Device data">
              <Facts
                facts={[
                  ['Model', device.model ?? MISSING],
                  ['Firmware', device.firmware_version ?? MISSING],
                  ['Registered', format.date(device.created_at)],
                ]}
              />
            </Panel>
          </div>
        </div>
      )}
      {tab === 'credentials' && can('device_credential:read') && (
        <CredentialsPanel device={device} />
      )}
      {tab === 'activity' && <Activity deviceId={device.id} />}

      {open === 'edit' && (
        <Dialog title="Edit device" onClose={close}>
          <EntityForm
            groups={[{ fields: deviceFields }]}
            initial={values}
            action="Save changes"
            onCancel={close}
            onSubmit={async (after) => {
              const changes = changedValues(values, after)
              if (Object.keys(changes).length > 0) await save.mutateAsync(deviceBody(changes))
              close()
            }}
          />
        </Dialog>
      )}
      {open === 'bind' && <Bind device={device} onClose={close} />}
      {open === 'unbind' && (
        <ConfirmDialog
          title="Take the device out of the vehicle?"
          action="Take out"
          danger
          onConfirm={() => unbind.mutateAsync(undefined)}
          onClose={close}
        >
          Its credentials are revoked at once and the vehicle stops reporting its position.
        </ConfirmDialog>
      )}
      {open === 'disable' && (
        <ConfirmDialog
          title={`Disable ${device.serial_number}?`}
          action="Disable device"
          danger
          reason={{ label: 'Reason', required: true, maxLength: 200 }}
          onConfirm={(reason) => disable.mutateAsync(reason)}
          onClose={close}
        >
          Its credentials are revoked at once and it can no longer report. You can enable it again,
          but it then needs a new credential.
        </ConfirmDialog>
      )}
      {open === 'retire' && (
        <ConfirmDialog
          title={`Retire ${device.serial_number}?`}
          action="Retire device"
          danger
          onConfirm={() => retire.mutateAsync(undefined)}
          onClose={close}
        >
          This cannot be undone. Its credentials are revoked and it is taken out of its vehicle. The
          history is kept.
        </ConfirmDialog>
      )}
    </Page>
  )
}

function Health({ device }: { device: Device }) {
  const { format } = useAccess()
  const health = useRead(
    ['devices', device.id, 'health'],
    (signal) =>
      call(
        api.GET('/api/v1/devices/{device_id}/health', {
          signal,
          params: { path: { device_id: device.id } },
        }),
      ),
    { refetchInterval: REFRESH_MS },
  )
  return (
    <Panel title="Health">
      <QueryView query={health}>
        {(data) => (
          <div className="stack">
            {data.suspicious && (
              <Notice tone="critical">
                {format.number(data.suspicious_events_24h)} sign-ins of this device were refused in
                the last 24 hours. Check who has its credential.
              </Notice>
            )}
            {device.vehicle_id && data.active_credentials === 0 && (
              <Notice tone="warning">
                Without a valid credential this device cannot report positions.
              </Notice>
            )}
            <Facts
              facts={[
                ['Connection', <Status key="c" of="connectivity" value={data.connectivity} />],
                [
                  'Last heard',
                  data.last_communication_at
                    ? format.dateTime(data.last_communication_at)
                    : 'Never',
                ],
                [
                  'Last position',
                  data.last_gps
                    ? `${duration(data.last_gps.age_seconds)} ago${data.last_gps.is_stale ? ', out of date' : ''}`
                    : 'None',
                ],
                ['Valid credentials', format.number(data.active_credentials)],
                ['Credentials valid until', format.dateTime(data.credentials_valid_until)],
              ]}
            />
          </div>
        )}
      </QueryView>
    </Panel>
  )
}

function BoundVehicle({ vehicleId, since }: { vehicleId: string; since: string | null }) {
  const { format } = useAccess()
  const vehicle = useRead(['vehicles', vehicleId], (signal) =>
    call(
      api.GET('/api/v1/vehicles/{vehicle_id}', {
        signal,
        params: { path: { vehicle_id: vehicleId } },
      }),
    ),
  )
  return (
    <QueryView query={vehicle} lines={2}>
      {(data) => (
        <Facts
          facts={[
            [
              'Registration',
              <Link key="vehicle" to={`/vehicles/${data.id}`}>
                {data.registration_number}
              </Link>,
            ],
            ['Since', format.dateTime(since)],
          ]}
        />
      )}
    </QueryView>
  )
}

function Bind({ device, onClose }: { device: Device; onClose: () => void }) {
  const [vehicle, setVehicle] = useState('')
  const bind = useChange(
    (vehicle_id: string) =>
      call(
        api.POST('/api/v1/devices/{device_id}/bind', {
          params: { path: { device_id: device.id } },
          body: { vehicle_id },
        }),
      ),
    'Device is in the vehicle. Give it a credential so that it can report.',
  )
  return (
    <Dialog title={`Put ${device.serial_number} in a vehicle`} onClose={onClose}>
      <EntityForm
        groups={[]}
        action="Put in vehicle"
        onCancel={onClose}
        onSubmit={async () => {
          if (!vehicle) return
          await bind.mutateAsync(vehicle)
          onClose()
        }}
      >
        <VehiclePicker withoutDevice value={vehicle} onChange={setVehicle} />
      </EntityForm>
    </Dialog>
  )
}

function Activity({ deviceId }: { deviceId: string }) {
  const [page, setPage] = useState(1)
  const params = { path: { device_id: deviceId }, query: { page, page_size: 20 } }
  const activity = useRead(
    ['devices', deviceId, 'activity', page],
    (signal) => call(api.GET('/api/v1/devices/{device_id}/activity', { params, signal })),
    { keep: true },
  )
  return (
    <Panel title="Changes" flush>
      <ActivityList query={activity} onPage={setPage} />
    </Panel>
  )
}
