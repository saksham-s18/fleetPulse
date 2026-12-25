import type { FieldGroup, FormValues } from '@/components/Form'
import type { Schemas, Vehicle } from '@/api/types'

export const FUELS: Record<Schemas['FuelType'], string> = {
  diesel: 'Diesel',
  petrol: 'Petrol',
  electric: 'Electric',
  hybrid: 'Hybrid',
  cng: 'CNG',
  lpg: 'LPG',
  hydrogen: 'Hydrogen',
}

type Name =
  'registration_number' | 'vehicle_type' | 'fuel_type' | 'capacity_kg' | 'capacity_volume_m3'

export const vehicleFields: FieldGroup<Name>[] = [
  {
    fields: [
      { name: 'registration_number', label: 'Registration', required: true, maxLength: 32 },
      {
        name: 'vehicle_type',
        label: 'Type',
        required: true,
        maxLength: 50,
        hint: 'For example van, box truck or tractor unit',
      },
      {
        name: 'fuel_type',
        label: 'Fuel',
        kind: 'select',
        options: Object.entries(FUELS).map(([value, label]) => ({ value, label })),
      },
      { name: 'capacity_kg', label: 'Payload in kg', kind: 'number', min: 0, max: 1_000_000 },
      { name: 'capacity_volume_m3', label: 'Volume in m³', kind: 'number', min: 0, max: 10_000 },
    ],
  },
]

export function vehicleValues(vehicle: Vehicle): FormValues<Name> {
  return {
    registration_number: vehicle.registration_number,
    vehicle_type: vehicle.vehicle_type,
    fuel_type: vehicle.fuel_type ?? '',
    capacity_kg: vehicle.capacity_kg?.toString() ?? '',
    capacity_volume_m3: vehicle.capacity_volume_m3?.toString() ?? '',
  }
}

/** The body of a request from the fields given; an emptied field is cleared. */
export function vehicleBody(values: Partial<FormValues<Name>>) {
  const body: Schemas['VehicleUpdate'] = {}
  if (values.registration_number !== undefined)
    body.registration_number = values.registration_number
  if (values.vehicle_type !== undefined) body.vehicle_type = values.vehicle_type
  if (values.fuel_type !== undefined)
    body.fuel_type = (values.fuel_type || null) as Schemas['FuelType'] | null
  if (values.capacity_kg !== undefined) body.capacity_kg = numberOrNull(values.capacity_kg)
  if (values.capacity_volume_m3 !== undefined)
    body.capacity_volume_m3 = numberOrNull(values.capacity_volume_m3)
  return body
}

export function numberOrNull(text: string): number | null {
  return text.trim() === '' ? null : Number(text)
}
