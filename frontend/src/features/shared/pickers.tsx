import { humanize } from '@/lib/format'
import { api, call } from '@/api/client'
import type { Choice } from '@/components/Picker'
import { Picker } from '@/components/Picker'
import { Plate } from '@/components/Plate'
import { statusLabel } from '@/components/Status'

interface Props {
  value: string
  onChange: (id: string) => void
  /** Who is under way, with the reference of the shipment. */
  taken?: ReadonlyMap<string, string> | undefined
}

const FOUND = 20

export function VehiclePicker({
  value,
  onChange,
  taken,
  withoutDevice = false,
}: Props & { withoutDevice?: boolean }) {
  return (
    <Picker
      label="Vehicle"
      source={['vehicles', withoutDevice]}
      taken={taken}
      none={withoutDevice ? 'Every active vehicle already has a device.' : 'No active vehicles.'}
      value={value}
      onChange={onChange}
      find={(q, signal) =>
        call(
          api.GET('/api/v1/vehicles', {
            signal,
            params: {
              query: {
                q,
                status: 'active',
                page_size: FOUND,
                ...(withoutDevice ? { has_device: false } : {}),
              },
            },
          }),
        ).then((page) =>
          page.items.map<Choice>((vehicle) => ({
            id: vehicle.id,
            label: <Plate registration={vehicle.registration_number} />,
            note: humanize(vehicle.vehicle_type),
          })),
        )
      }
    />
  )
}

export function DriverPicker({
  value,
  onChange,
  taken,
  licensed = false,
}: Props & {
  /** Only people who may drive today. */
  licensed?: boolean
}) {
  return (
    <Picker
      label="Driver"
      source={['drivers', licensed]}
      taken={taken}
      none="No active drivers."
      value={value}
      onChange={onChange}
      find={(q, signal) =>
        call(
          api.GET('/api/v1/drivers', {
            signal,
            params: { query: { q, status: 'active', page_size: FOUND } },
          }),
        ).then((page) =>
          page.items.map<Choice>((driver) => ({
            id: driver.id,
            label: driver.full_name,
            note: [
              driver.availability && statusLabel('availability', driver.availability),
              driver.license_status === 'expired' && 'licence expired',
            ]
              .filter(Boolean)
              .join(', '),
            disabled: licensed && driver.license_status === 'expired',
          })),
        )
      }
    />
  )
}
