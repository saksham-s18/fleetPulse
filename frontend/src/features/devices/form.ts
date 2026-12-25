import type { Schemas } from '@/api/types'
import type { Field, FormValues } from '@/components/Form'

export type DeviceField = 'label' | 'model' | 'firmware_version'

export const deviceFields: Field<DeviceField>[] = [
  { name: 'label', label: 'Label', maxLength: 100, hint: 'Your own name for it' },
  { name: 'model', label: 'Model', maxLength: 100 },
  { name: 'firmware_version', label: 'Firmware', maxLength: 50 },
]

/** The body of a request from the fields given; an emptied field is cleared. */
export function deviceBody(values: Partial<FormValues<DeviceField>>): Schemas['DeviceUpdate'] {
  return Object.fromEntries(Object.entries(values).map(([name, value]) => [name, value || null]))
}
