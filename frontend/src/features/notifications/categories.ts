import type { Schemas } from '@/api/types'

export const CATEGORIES: Record<Schemas['NotificationCategory'], { label: string; about: string }> =
  {
    shipment: { label: 'Shipments', about: 'Delays, recoveries and deliveries' },
    vehicle: {
      label: 'Vehicles',
      about: 'Route deviations, geofences, long stops and silent vehicles',
    },
    device: { label: 'Devices', about: 'Devices that no longer report' },
    maintenance: { label: 'Maintenance', about: 'Work that is due or overdue' },
    driver: { label: 'Drivers', about: 'Driving licences that expire' },
    security: { label: 'Security', about: 'Suspicious device sign-ins' },
    report: { label: 'Reports', about: 'Scheduled reports that are ready or failed' },
  }

export const categoryOptions = Object.entries(CATEGORIES).map(([value, { label }]) => ({
  value,
  label,
}))
