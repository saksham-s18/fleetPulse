import type { Schemas, Shipment } from '@/api/types'
import type { FieldGroup, FormValues } from '@/components/Form'
import { fromZonedInput, toZonedInput } from '@/lib/time'

type End = 'origin' | 'destination'
type Name =
  | 'reference'
  | `${End}.${'name' | 'latitude' | 'longitude'}`
  | 'earliest_delivery_at'
  | 'expected_delivery_at'
  | 'latest_delivery_at'
export type ShipmentValues = FormValues<Name>

function place(end: End, legend: string): FieldGroup<Name> {
  return {
    legend,
    fields: [
      { name: `${end}.name`, label: 'Name or address', required: true, maxLength: 200, wide: true },
      {
        name: `${end}.latitude`,
        label: 'Latitude',
        kind: 'number',
        required: true,
        min: -90,
        max: 90,
      },
      {
        name: `${end}.longitude`,
        label: 'Longitude',
        kind: 'number',
        required: true,
        min: -180,
        max: 180,
      },
    ],
  }
}

export function shipmentFields(timezone: string): FieldGroup<Name>[] {
  return [
    { fields: [{ name: 'reference', label: 'Reference', required: true, maxLength: 64 }] },
    place('origin', 'From'),
    place('destination', 'To'),
    {
      legend: `Delivery window (${timezone})`,
      fields: [
        { name: 'earliest_delivery_at', label: 'Not before', kind: 'datetime' },
        { name: 'expected_delivery_at', label: 'Planned for', kind: 'datetime' },
        {
          name: 'latest_delivery_at',
          label: 'At the latest',
          kind: 'datetime',
          hint: 'The deadline. Without it, the planned time counts',
        },
      ],
    },
  ]
}

export function shipmentValues(shipment: Shipment, timezone: string): ShipmentValues {
  const time = (value: string | null | undefined) => (value ? toZonedInput(value, timezone) : '')
  const { origin, destination } = shipment
  return {
    reference: shipment.reference,
    'origin.name': origin.name ?? '',
    'origin.latitude': origin.latitude?.toString() ?? '',
    'origin.longitude': origin.longitude?.toString() ?? '',
    'destination.name': destination.name ?? '',
    'destination.latitude': destination.latitude?.toString() ?? '',
    'destination.longitude': destination.longitude?.toString() ?? '',
    earliest_delivery_at: time(shipment.earliest_delivery_at),
    expected_delivery_at: time(shipment.expected_delivery_at),
    latest_delivery_at: time(shipment.latest_delivery_at),
  }
}

export function shipmentBody(values: ShipmentValues, timezone: string): Schemas['ShipmentCreate'] {
  const location = (end: End) => ({
    name: values[`${end}.name`],
    latitude: Number(values[`${end}.latitude`]),
    longitude: Number(values[`${end}.longitude`]),
  })
  const time = (value: string) => (value ? fromZonedInput(value, timezone) : null)
  return {
    reference: values.reference,
    origin: location('origin'),
    destination: location('destination'),
    earliest_delivery_at: time(values.earliest_delivery_at),
    expected_delivery_at: time(values.expected_delivery_at),
    latest_delivery_at: time(values.latest_delivery_at),
  }
}

/** Only what was changed; a place is always sent whole, because the API replaces it. */
export function shipmentChanges(
  before: ShipmentValues,
  after: ShipmentValues,
  timezone: string,
): Schemas['ShipmentUpdate'] {
  const changed = (prefix: string) =>
    (Object.keys(after) as Name[]).some(
      (name) => name.startsWith(prefix) && after[name] !== before[name],
    )
  return Object.fromEntries(
    Object.entries(shipmentBody(after, timezone)).filter(([name]) => changed(name)),
  )
}
