import type { Driver, Schemas } from '@/api/types'
import type { FieldGroup, FormValues } from '@/components/Form'

type Name =
  | 'full_name'
  | 'phone'
  | 'email'
  | 'license_number'
  | 'license_class'
  | 'license_issuing_country'
  | 'license_expires_on'

export const driverFields: FieldGroup<Name>[] = [
  {
    legend: 'Person',
    fields: [
      { name: 'full_name', label: 'Name', required: true, maxLength: 200 },
      { name: 'phone', label: 'Phone', kind: 'tel', maxLength: 32 },
      { name: 'email', label: 'E-mail', kind: 'email', maxLength: 320 },
    ],
  },
  {
    legend: 'Driving licence',
    fields: [
      { name: 'license_number', label: 'Number', required: true, maxLength: 64 },
      { name: 'license_class', label: 'Class', maxLength: 32 },
      {
        name: 'license_issuing_country',
        label: 'Issued in',
        maxLength: 2,
        hint: 'Two-letter country code, for example DE',
      },
      {
        name: 'license_expires_on',
        label: 'Valid until',
        kind: 'date',
        hint: 'With a date, you are told before it expires',
      },
    ],
  },
]

export function driverValues(driver: Driver): FormValues<Name> {
  return {
    full_name: driver.full_name,
    phone: driver.phone ?? '',
    email: driver.email ?? '',
    license_number: driver.license_number,
    license_class: driver.license_class ?? '',
    license_issuing_country: driver.license_issuing_country ?? '',
    license_expires_on: driver.license_expires_on ?? '',
  }
}

type Details = Pick<
  Schemas['DriverUpdate'],
  'phone' | 'email' | 'license_class' | 'license_expires_on' | 'license_issuing_country'
>

/** What may be missing; an emptied field is cleared. */
function details(values: Partial<FormValues<Name>>): Details {
  const body: Details = {}
  for (const name of ['phone', 'email', 'license_class', 'license_expires_on'] as const) {
    if (values[name] !== undefined) body[name] = values[name] || null
  }
  if (values.license_issuing_country !== undefined)
    body.license_issuing_country = values.license_issuing_country.toUpperCase() || null
  return body
}

export function newDriver(values: FormValues<Name>): Schemas['DriverCreate'] {
  const { full_name, license_number } = values
  return { ...details(values), full_name, license_number }
}

/** Only the fields that were changed. */
export function driverChanges(values: Partial<FormValues<Name>>): Schemas['DriverUpdate'] {
  const { full_name, license_number } = values
  return {
    ...details(values),
    ...(full_name === undefined ? {} : { full_name }),
    ...(license_number === undefined ? {} : { license_number }),
  }
}
